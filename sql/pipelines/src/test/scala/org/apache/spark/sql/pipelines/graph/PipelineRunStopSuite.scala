/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.spark.sql.pipelines.graph

import java.util.concurrent.{CountDownLatch, TimeoutException, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.Duration
import scala.util.Try

import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.pipelines.common.{FlowStatus, RunState}
import org.apache.spark.sql.pipelines.logging.{FlowProgress, PipelineEvent, RunProgress}
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, TestGraphRegistrationContext}
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.util.ThreadUtils

object PipelineRunStopSuite {

  /**
   * Blocks the UDF used by these tests until the test releases it, so that a flow stays RUNNING
   * until the run is stopped. This is a static because UDF closures are serialized to executors.
   */
  @volatile var gate: CountDownLatch = new CountDownLatch(1)

  /** Counted down by the UDF when it reaches the gate, so a test knows the run is executing. */
  @volatile var entered: CountDownLatch = new CountDownLatch(1)
}

class PipelineRunStopSuite extends ExecutionTest with SharedSparkSession {

  private def blockingUdf = org.apache.spark.sql.functions.udf((_: Long) => {
    PipelineRunStopSuite.entered.countDown()
    PipelineRunStopSuite.gate.await(2, TimeUnit.MINUTES)
    true
  })

  private def resetGate(): Unit = {
    PipelineRunStopSuite.gate = new CountDownLatch(1)
    PipelineRunStopSuite.entered = new CountDownLatch(1)
  }

  private def releaseGate(): Unit = PipelineRunStopSuite.gate.countDown()

  override def afterEach(): Unit = {
    releaseGate()
    spark.streams.active.foreach(q => Try(q.stop()))
    super.afterEach()
  }

  /** A streaming table whose micro-batch blocks until the gate is released. */
  private def streamingPipeline(
      input: MemoryStream[Long],
      flowName: String): TestGraphRegistrationContext = {
    new TestGraphRegistrationContext(spark) {
      registerTable(
        flowName,
        query = Option(dfFlowFunc(input.toDF().filter(blockingUdf(col("value")))))
      )
    }
  }

  private def newStreamingInput(): MemoryStream[Long] = {
    import testImplicits._
    val input = MemoryStream[Long]
    input.addData((0L until 10L): _*)
    input
  }

  /**
   * Waits until the thread is in a timed wait, such as the join a stop makes on the control thread.
   * The callback waits on this rather than on a sleep, so the stop is known to be in progress.
   */
  private def awaitTimedWaiting(thread: => Thread): Unit = {
    val deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1)
    while (thread == null || thread.getState != Thread.State.TIMED_WAITING) {
      assert(System.nanoTime() < deadline, "The thread never reached a timed wait.")
      Thread.sleep(5)
    }
  }

  /** Polls until the condition holds, and fails the test with the message after a minute. */
  private def awaitCondition(message: String)(condition: => Boolean): Unit = {
    val deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1)
    while (!condition) {
      assert(System.nanoTime() < deadline, message)
      Thread.sleep(10)
    }
  }

  private def runStates(updateContext: TestPipelineUpdateContext): Seq[RunState] = {
    updateContext.eventBuffer.getEvents.map(_.details).collect { case RunProgress(state) => state }
  }

  /** Runs `body` on a new thread. Returns the thread and the exception `body` threw, if any. */
  private def runInThread(body: => Unit): (Thread, AtomicReference[Throwable]) = {
    val error = new AtomicReference[Throwable]()
    val thread = new Thread(() => {
      try body
      catch { case e: Throwable => error.set(e) }
    })
    thread.start()
    (thread, error)
  }

  test("a stop that interrupts a flow during its startup reports CANCELED") {
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = streamingPipeline(input, "blocked_stream")
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    val startupEntered = new CountDownLatch(1)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
      override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
        startupEntered.countDown()
        // Held until a stop interrupts the control thread.
        Thread.sleep(60 * 1000)
        super.planAndStartFlow(flow)
      }
    }
    graphExecution.start()
    assert(startupEntered.await(60, TimeUnit.SECONDS), "The flow's startup was never entered.")

    val (stopper, stopError) = runInThread(graphExecution.stop())
    stopper.join(60 * 1000)

    assert(!stopper.isAlive, "stop() did not return.")
    assert(stopError.get() == null, s"stop() failed: ${stopError.get()}")
    assert(
      terminalReasons == Seq(RunCanceled()),
      s"The run reported $terminalReasons instead of a cancellation."
    )
  }

  test("an interrupt after every flow has completed reports completion once") {
    resetGate()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("completed_a", query = dfFlowFunc(spark.range(3).toDF("id")))
      registerMaterializedView("completed_b", query = readFlowFunc("completed_a"))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    // The second flow is planned only once the first has been recorded as successful. Its planning
    // interrupts the control thread, so the poll that follows is interrupted with every flow done.
    val dependent = fullyQualifiedIdentifier("completed_b")
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
      override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
        if (flow.identifier == dependent) {
          Thread.currentThread().interrupt()
          None
        } else {
          super.planAndStartFlow(flow)
        }
      }
    }
    graphExecution.start()
    graphExecution.awaitCompletion()

    assert(
      terminalReasons == Seq(RunCompletion()),
      s"The run reported $terminalReasons instead of exactly one completion."
    )
  }

  test("a terminal callback that throws after it records the outcome is not called again") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("finished_mv", query = dfFlowFunc(spark.range(3).toDF("id")))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = reason => {
        terminalReasons = terminalReasons :+ reason
        throw new IllegalStateException("The callback failed after it recorded the outcome.")
      })
    graphExecution.start()
    graphExecution.awaitCompletion()

    assert(
      terminalReasons == Seq(RunCompletion()),
      s"The run reported $terminalReasons instead of exactly one completion."
    )
  }

  test("a stop during the terminal callback does not interrupt the report") {
    resetGate()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("finished_mv", query = dfFlowFunc(spark.range(3).toDF("id")))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    // The completion callback blocks before it records the report, so a stop arrives while the
    // report is in progress. The stop must wait for the report, not interrupt it, or the run would
    // end without an outcome.
    val callbackEntered = new CountDownLatch(1)
    @volatile var stopperThread: Thread = null
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = reason => {
        callbackEntered.countDown()
        // Waits until the stop is joining the control thread, so it arrives during the report.
        awaitTimedWaiting(stopperThread)
        Thread.sleep(200)
        terminalReasons = terminalReasons :+ reason
      })
    graphExecution.start()
    assert(callbackEntered.await(60, TimeUnit.SECONDS), "The run never completed.")

    val (stopper, stopError) = runInThread(graphExecution.stop())
    stopperThread = stopper
    stopper.join(60 * 1000)

    assert(!stopper.isAlive, "stop() did not return.")
    assert(stopError.get() == null, s"stop() failed: ${stopError.get()}")
    assert(
      terminalReasons == Seq(RunCompletion()),
      s"The run reported $terminalReasons instead of exactly one completion."
    )
  }

  test("a second stop waits for the first stop to report the run") {
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = streamingPipeline(input, "blocked_stream")
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    val startupEntered = new CountDownLatch(1)
    val reportEntered = new CountDownLatch(1)
    @volatile var secondStopper: Thread = null
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = reason => {
        reportEntered.countDown()
        // Holds the first stop's report until the second stop is waiting for it.
        awaitTimedWaiting(secondStopper)
        terminalReasons = terminalReasons :+ reason
      }) {
      override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
        startupEntered.countDown()
        // Held until the first stop interrupts the control thread.
        Thread.sleep(60 * 1000)
        super.planAndStartFlow(flow)
      }
    }
    graphExecution.start()
    assert(startupEntered.await(60, TimeUnit.SECONDS), "The flow's startup was never entered.")

    val (firstStopper, firstError) = runInThread(graphExecution.stop())
    assert(reportEntered.await(60, TimeUnit.SECONDS), "The first stop never reported the run.")

    val (secondStopperThread, secondError) = runInThread(graphExecution.stop())
    secondStopper = secondStopperThread
    firstStopper.join(60 * 1000)
    secondStopper.join(60 * 1000)

    assert(!firstStopper.isAlive && !secondStopper.isAlive, "stop() did not return.")
    assert(firstError.get() == null, s"stop() failed: ${firstError.get()}")
    assert(secondError.get() == null, s"stop() failed: ${secondError.get()}")
    assert(
      terminalReasons == Seq(RunCanceled()),
      s"The run reported $terminalReasons instead of exactly one cancellation."
    )
  }

  test("stopPipeline returns while the terminal callback calls executionStarted") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("finished_mv", query = dfFlowFunc(spark.range(3).toDF("id")))
    }
    val callbackEntered = new CountDownLatch(1)
    @volatile var stopperThread: Thread = null
    @volatile var startedFromCallback: Option[Boolean] = None
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        // The completion event, which the control thread reports while a stop joins it, calls
        // executionStarted, which takes the execution monitor.
        event.details match {
          case RunProgress(state) if state == RunState.COMPLETED =>
            callbackEntered.countDown()
            awaitTimedWaiting(stopperThread)
            startedFromCallback = Some(pipelineExecution.executionStarted)
          case _ =>
        }
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
      updateContext.pipelineExecution.startPipeline()
      assert(callbackEntered.await(60, TimeUnit.SECONDS), "The run never completed.")
      val (stopper, stopError) = runInThread(updateContext.pipelineExecution.stopPipeline())
      stopperThread = stopper
      stopper.join(60 * 1000)

      assert(!stopper.isAlive, "stopPipeline() did not return.")
      assert(stopError.get() == null, s"stopPipeline() failed: ${stopError.get()}")
      assert(startedFromCallback == Some(true), "The terminal callback did not run.")
    }
  }

  test("stopping a run stops its streaming queries") {
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = streamingPipeline(input, "blocked_stream")
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    updateContext.pipelineExecution.startPipeline()
    // The UDF keeps the query active, since a triggered stream would otherwise finish on its own.
    assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")
    assert(spark.streams.active.nonEmpty, "The stream is not active before the stop.")

    updateContext.pipelineExecution.stopPipeline()

    assert(
      spark.streams.active.isEmpty,
      s"Streams are still active after the stop: ${spark.streams.active.map(_.name).toSeq}"
    )
  }

  test("stopping a run emits exactly one CANCELED run event") {
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = streamingPipeline(input, "blocked_stream")
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    updateContext.pipelineExecution.startPipeline()
    assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")

    updateContext.pipelineExecution.stopPipeline()
    updateContext.pipelineExecution.awaitCompletion()

    val states = runStates(updateContext)
    assert(states == Seq(RunState.CANCELED), s"The run reported $states.")
  }

  test("a stop whose flow cannot be stopped reports FailureStoppingFlow") {
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = streamingPipeline(input, "blocked_stream")
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
      override def stopFlow(pf: FlowExecution): Unit = {
        throw new IllegalStateException("The flow cannot be stopped.")
      }
    }
    graphExecution.start()
    assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")

    val thrown = intercept[RunTerminationException](graphExecution.stop())

    val expected = FailureStoppingFlow(Seq(fullyQualifiedIdentifier("blocked_stream")))
    assert(thrown.reason == expected, s"The stop threw ${thrown.reason}.")
    assert(terminalReasons == Seq(expected), s"The run reported $terminalReasons.")
  }

  test("runPipeline returns after a stop once the flows have stopped and the run is CANCELED") {
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = streamingPipeline(input, "blocked_stream")
    @volatile var runner: Thread = null
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        // Holds the flow's stop event until runPipeline has returned or is waiting for the report,
        // so that a run that returns before its flows stop is seen to do so.
        if (event.details == FlowProgress(FlowStatus.STOPPED)) {
          awaitCondition("runPipeline neither returned nor waited for the run's report.") {
            val state = runner.getState
            state == Thread.State.TERMINATED || state == Thread.State.TIMED_WAITING
          }
        }
        eventBuffer.addEvent(event)
      }
    }
    @volatile var eventsAtReturn: Seq[PipelineEvent] = Nil
    @volatile var streamsActiveAtReturn = true
    val (runnerThread, runError) = runInThread {
      updateContext.pipelineExecution.runPipeline()
      eventsAtReturn = updateContext.eventBuffer.getEvents
      streamsActiveAtReturn = spark.streams.active.nonEmpty
    }
    runner = runnerThread
    try {
      assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")
      updateContext.pipelineExecution.stopPipeline()
      runner.join(60 * 1000)

      assert(!runner.isAlive, "runPipeline did not return after the stop.")
      assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
      val stopped = eventsAtReturn.indexWhere(_.details == FlowProgress(FlowStatus.STOPPED))
      val canceled = eventsAtReturn.indexWhere(_.details == RunProgress(RunState.CANCELED))
      assert(stopped >= 0, "runPipeline returned before the flow's stop was reported.")
      assert(canceled > stopped, "The CANCELED run event did not follow the flow's stop.")
      assert(!streamsActiveAtReturn, "runPipeline returned while the stream was active.")
    } finally {
      releaseGate()
      runner.join(60 * 1000)
    }
  }

  test("an exception the CANCELED callback throws reaches runPipeline's caller, not the stop") {
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = streamingPipeline(input, "blocked_stream")
    val canceledError = new RuntimeException("The run was canceled.")
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        // Like the Spark Connect handler, which ends the run's request with an error on CANCELED.
        if (event.details == RunProgress(RunState.CANCELED)) throw canceledError
      }
    }
    val (runner, runError) = runInThread(updateContext.pipelineExecution.runPipeline())
    try {
      assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")
      updateContext.pipelineExecution.stopPipeline()
      runner.join(60 * 1000)

      assert(!runner.isAlive, "runPipeline did not return after the stop.")
      assert(runError.get() eq canceledError, s"runPipeline ended with ${runError.get()}.")
    } finally {
      releaseGate()
      runner.join(60 * 1000)
    }
  }

  test("a later runPipeline call that fails to start reports FAILED despite an earlier stop") {
    resetGate()
    val input = newStreamingInput()
    val sourceTable = fullyQualifiedIdentifier("stop_source").unquotedString
    spark.range(3).write.saveAsTable(sourceTable)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "blocked_stream",
        query = Option(dfFlowFunc(input.toDF().filter(blockingUdf(col("value")))))
      )
      registerMaterializedView("from_source", query = readFlowFunc(sourceTable))
    }
    val canceledError = new RuntimeException("The run was canceled.")
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        if (event.details == RunProgress(RunState.CANCELED)) throw canceledError
      }
    }
    val (runner, runError) = runInThread(updateContext.pipelineExecution.runPipeline())
    try {
      assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")
      updateContext.pipelineExecution.stopPipeline()
      runner.join(60 * 1000)
      assert(runError.get() eq canceledError, s"The first run ended with ${runError.get()}.")
    } finally {
      releaseGate()
      runner.join(60 * 1000)
    }

    // The next call fails to resolve the graph, before it starts a graph of its own, so neither
    // the earlier stop's report nor its callback exception belongs to it.
    spark.sql(s"DROP TABLE $sourceTable")
    updateContext.pipelineExecution.runPipeline()

    val states = runStates(updateContext)
    assert(states == Seq(RunState.CANCELED, RunState.FAILED), s"The runs reported $states.")
  }

  test("a terminal callback that stops the run does not wait for its own report") {
    resetGate()
    // Stops from the completion report, which the control thread publishes, and from the CANCELED
    // report, which the stopping thread publishes.
    @volatile var stopsFromCallback: Map[RunState, Try[Unit]] = Map.empty
    def stoppingOn(
        pipelineDef: TestGraphRegistrationContext,
        state: RunState): TestPipelineUpdateContext = {
      new TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot) {
        override val eventCallback: PipelineEvent => Unit = { event =>
          eventBuffer.addEvent(event)
          if (event.details == RunProgress(state)) {
            stopsFromCallback += state -> Try(pipelineExecution.stopPipeline())
          }
        }
      }
    }
    val finishedPipeline = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("finished_mv", query = dfFlowFunc(spark.range(3).toDF("id")))
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "10000") {
      val completing = stoppingOn(finishedPipeline, RunState.COMPLETED)
      completing.pipelineExecution.startPipeline()
      completing.pipelineExecution.awaitCompletion()

      val canceling = stoppingOn(streamingPipeline(newStreamingInput(), "blocked_stream"),
        RunState.CANCELED)
      canceling.pipelineExecution.startPipeline()
      assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")
      canceling.pipelineExecution.stopPipeline()
    }

    assert(
      stopsFromCallback.keySet == Set(RunState.COMPLETED, RunState.CANCELED),
      s"The callbacks did not both stop the run: $stopsFromCallback."
    )
    stopsFromCallback.foreach { case (state, stop) =>
      assert(stop.isSuccess, s"The stop from the $state callback failed: $stop")
    }
  }

  test("a stop that gives up on a control thread that does not exit reports the timeout") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("held_mv", query = dfFlowFunc(spark.range(3).toDF("id")))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    val startupEntered = new CountDownLatch(1)
    val releaseStartup = new CountDownLatch(1)
    @volatile var controlThread: Thread = null
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
      override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
        controlThread = Thread.currentThread()
        startupEntered.countDown()
        // Ignores the stop's interrupt, so the control thread outlives the stop's join.
        var released = false
        while (!released) {
          try released = releaseStartup.await(60, TimeUnit.SECONDS)
          catch { case _: InterruptedException => }
        }
        None
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
      graphExecution.start()
      assert(startupEntered.await(60, TimeUnit.SECONDS), "The flow's startup was never entered.")
      try {
        intercept[TimeoutException](graphExecution.stop())

        assert(controlThread.isAlive, "The control thread exited before the check.")
        assert(
          terminalReasons.map(_.getClass) == Seq(classOf[FailureStoppingFlow]) &&
            terminalReasons.head.cause.exists(_.isInstanceOf[TimeoutException]),
          s"The run reported $terminalReasons."
        )
      } finally {
        releaseStartup.countDown()
        controlThread.join(60 * 1000)
      }
      // Once the control thread exits, it does not report the run again.
      assert(!controlThread.isAlive, "The control thread did not exit once released.")
      assert(terminalReasons.size == 1, s"The run reported $terminalReasons.")
    }
  }

  test("stopping a run cancels its running batch job") {
    resetGate()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "blocked_mv",
        query = dfFlowFunc(spark.range(3).toDF("value").filter(blockingUdf(col("value"))))
      )
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    updateContext.pipelineExecution.startPipeline()
    assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The batch job never started.")

    updateContext.pipelineExecution.stopPipeline()

    awaitCondition("The batch job is still running after the stop.")(
      spark.sparkContext.statusTracker.getActiveJobIds().isEmpty
    )
  }

  test("a stop before a stream starts stops the stream") {
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = streamingPipeline(input, "blocked_stream")
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)
    val flow = initializedGraph.resolvedFlow(fullyQualifiedIdentifier("blocked_stream"))
    val execution = new FlowPlanner(
      initializedGraph,
      updateContext,
      _ => Trigger.ProcessingTime("1 second")
    ).plan(flow)

    // The stop arrives before the flow starts. Once executeInternal returns, a stream that the stop
    // reached is stopped, while a stream it missed is still running under the continuous trigger.
    execution.stop()
    val _ = execution.executeInternal()

    val query = execution.asInstanceOf[StreamingFlowExecution].getStreamingQuery
    assert(query.exception.isEmpty, s"The stream failed to start: ${query.exception}")
    assert(!query.isActive, "The stream is active after a stop that came before it started.")
  }

  test("a stop before a batch write begins prevents the write") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("unstarted_mv", query = dfFlowFunc(spark.range(3).toDF("value")))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)
    val flow = initializedGraph.resolvedFlow(fullyQualifiedIdentifier("unstarted_mv"))
    val execution = new FlowPlanner(initializedGraph, updateContext, _ => Trigger.AvailableNow())
      .plan(flow)

    execution.stop()
    ThreadUtils.awaitResult(execution.executeInternal(), Duration(60, TimeUnit.SECONDS))

    val tableName = fullyQualifiedIdentifier("unstarted_mv").unquotedString
    val rows = if (spark.catalog.tableExists(tableName)) spark.table(tableName).count() else 0L
    assert(rows == 0L, s"The write ran after a stop that came before it began: $rows rows.")
  }

  test("stopPipeline returns while a run is executing") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "blocked_stream").toDataflowGraph,
      storageRoot)
    val (runner, runError) = runInThread(updateContext.pipelineExecution.runPipeline())
    var stopper: Thread = null
    try {
      assert(
        PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS),
        "The run never reached its blocking UDF."
      )
      // Same sequence as session close: check that the run started, then stop it.
      val (stopThread, stopError) = runInThread {
        assert(updateContext.pipelineExecution.executionStarted)
        updateContext.pipelineExecution.stopPipeline()
      }
      stopper = stopThread
      stopper.join(30 * 1000)

      assert(!stopper.isAlive, "stopPipeline did not return within 30 seconds.")
      assert(stopError.get() == null, s"stopPipeline failed: ${stopError.get()}")
      runner.join(60 * 1000)
      assert(!runner.isAlive, "runPipeline did not return after the stop.")
      assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
      val states = runStates(updateContext)
      assert(states == Seq(RunState.CANCELED), s"The run reported $states.")
    } finally {
      releaseGate()
      runner.join(60 * 1000)
      if (stopper != null) stopper.join(60 * 1000)
    }
  }
}
