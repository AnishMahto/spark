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

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.Duration
import scala.util.Try

import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.pipelines.common.RunState
import org.apache.spark.sql.pipelines.logging.{PipelineEvent, RunProgress}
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

  /** Runs `body` on a new thread. Returns the thread and the exception `body` threw, if any. */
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

  private def runInThread(body: => Unit): (Thread, AtomicReference[Throwable]) = {
    val error = new AtomicReference[Throwable]()
    val thread = new Thread(() => {
      try body
      catch { case e: Throwable => error.set(e) }
    })
    thread.start()
    (thread, error)
  }

  test("a stop that interrupts a flow during its startup reports a failure") {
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
      terminalReasons == Seq(InterruptedRunFailure()),
      s"The run reported $terminalReasons instead of a failure."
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

  test("a stop during the startup failure report does not interrupt the report") {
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
    @volatile var secondStopperThread: Thread = null
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = reason => {
        reportEntered.countDown()
        // Waits until the second stop is joining the control thread, then publishes the report.
        awaitTimedWaiting(secondStopperThread)
        Thread.sleep(200)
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
    assert(reportEntered.await(60, TimeUnit.SECONDS), "The failure report was never entered.")

    val (secondStopper, secondError) = runInThread(graphExecution.stop())
    secondStopperThread = secondStopper
    firstStopper.join(60 * 1000)
    secondStopper.join(60 * 1000)

    assert(!firstStopper.isAlive && !secondStopper.isAlive, "stop() did not return.")
    assert(firstError.get() == null, s"stop() failed: ${firstError.get()}")
    assert(secondError.get() == null, s"stop() failed: ${secondError.get()}")
    assert(
      terminalReasons == Seq(InterruptedRunFailure()),
      s"The run reported $terminalReasons instead of exactly one failure."
    )
  }

  test("stopPipeline returns while the terminal callback calls executionStarted") {
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = streamingPipeline(input, "blocked_stream")
    @volatile var startedFromCallback: Option[Boolean] = None
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        // The terminal event calls executionStarted, which takes the execution monitor.
        event.details match {
          case RunProgress(state) if state == RunState.FAILED =>
            startedFromCallback = Some(pipelineExecution.executionStarted)
          case _ =>
        }
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
      updateContext.pipelineExecution.startPipeline()
      assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")
      val (stopper, stopError) = runInThread(updateContext.pipelineExecution.stopPipeline())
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
      // The stopped run reports one terminal event, and it is a failure, not a completion.
      val runStates = updateContext.eventBuffer.getEvents.map(_.details).collect {
        case RunProgress(state) => state
      }
      assert(runStates == Seq(RunState.FAILED), s"The run reported $runStates.")
    } finally {
      releaseGate()
      runner.join(60 * 1000)
      if (stopper != null) stopper.join(60 * 1000)
    }
  }
}
