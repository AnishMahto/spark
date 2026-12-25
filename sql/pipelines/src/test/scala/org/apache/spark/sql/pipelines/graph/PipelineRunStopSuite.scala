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
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import scala.concurrent.duration.Duration
import scala.util.Try

import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.pipelines.common.{FlowStatus, RunState}
import org.apache.spark.sql.pipelines.logging.{FlowProgress, FlowProgressEventLogger, PipelineEvent,
  RunProgress}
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

  /** Resolves and materializes the pipeline's graph, as a run does before it starts the graph. */
  private def initializeGraph(updateContext: TestPipelineUpdateContext): DataflowGraph = {
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    DatasetManager.materializeDatasets(resolvedGraph, updateContext)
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

  /**
   * Waits up to `millis` for the condition, without failing. Used only to give a run that returns
   * too early the time to do so, where the code under test never lets the condition hold.
   */
  private def awaitConditionFor(millis: Long)(condition: => Boolean): Unit = {
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis)
    while (!condition && System.nanoTime() < deadline) Thread.sleep(10)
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

  test("a stop during a flow's startup stops the flow once its startup returns") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "blocked_stream").toDataflowGraph,
      storageRoot)
    val startupEntered = new CountDownLatch(1)
    val releaseStartup = new CountDownLatch(1)
    @volatile var startupInterrupted = false
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
      override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
        startupEntered.countDown()
        // Held until the stop is waiting for the run, so the stop arrives during the startup.
        try releaseStartup.await(60, TimeUnit.SECONDS)
        catch { case _: InterruptedException => startupInterrupted = true }
        super.planAndStartFlow(flow)
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "30000") {
      graphExecution.start()
      assert(startupEntered.await(60, TimeUnit.SECONDS), "The flow's startup was never entered.")

      val (stopper, stopError) = runInThread(graphExecution.stop())
      awaitTimedWaiting(stopper)
      releaseStartup.countDown()
      stopper.join(60 * 1000)

      assert(!stopper.isAlive, "stop() did not return.")
      assert(stopError.get() == null, s"stop() failed: ${stopError.get()}")
      assert(!startupInterrupted, "The stop interrupted the flow's startup.")
      assert(
        terminalReasons.map(_.terminalState) == Seq(RunState.CANCELED),
        s"The run reported $terminalReasons instead of a cancellation."
      )
      assert(
        spark.streams.active.isEmpty,
        s"The stream that started during the stop is active: ${spark.streams.active.toSeq}"
      )
    }
  }

  test("a stop from a callback on the control thread only requests the stop") {
    resetGate()
    val blockedInput = newStreamingInput()
    val otherInput = newStreamingInput()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "blocked_stream",
        query = Option(dfFlowFunc(blockedInput.toDF().filter(blockingUdf(col("value")))))
      )
      registerTable("other_stream", query = Option(dfFlowFunc(otherInput.toDF())))
    }
    @volatile var stopFromCallback: Option[Try[Unit]] = None
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        // The control thread reports a flow's start while it starts the flow. Both flows are ready
        // together, so without the stop the other flow would start right after this one.
        if (event.details == FlowProgress(FlowStatus.STARTING) && stopFromCallback.isEmpty) {
          stopFromCallback = Some(Try(pipelineExecution.stopPipeline()))
        }
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "30000") {
      updateContext.pipelineExecution.startPipeline()
      updateContext.pipelineExecution.awaitCompletion()
    }

    assert(stopFromCallback.exists(_.isSuccess), s"The stop from the callback: $stopFromCallback")
    val started = updateContext.eventBuffer.getEvents
      .filter(_.details == FlowProgress(FlowStatus.STARTING))
      .map(_.origin.flowName)
    assert(started.size == 1, s"Flows started after the stop was requested: $started")
    val states = runStates(updateContext)
    assert(states == Seq(RunState.CANCELED), s"The run reported $states.")
    assert(
      spark.streams.active.isEmpty,
      s"Streams are active after the run: ${spark.streams.active.map(_.name).toSeq}"
    )
  }

  test("a stop from a flow's planning event starts no flow") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("planned_a", query = dfFlowFunc(spark.range(3).toDF("id")))
      registerMaterializedView("planned_b", query = dfFlowFunc(spark.range(3).toDF("id")))
    }
    @volatile var stopFromCallback: Option[Try[Unit]] = None
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        // The control thread reports a batch flow's planning just before it starts the flow.
        if (event.details == FlowProgress(FlowStatus.PLANNING) && stopFromCallback.isEmpty) {
          stopFromCallback = Some(Try(pipelineExecution.stopPipeline()))
        }
      }
    }
    updateContext.pipelineExecution.startPipeline()
    updateContext.pipelineExecution.awaitCompletion()

    assert(stopFromCallback.exists(_.isSuccess), s"The stop from the callback: $stopFromCallback")
    val started = updateContext.eventBuffer.getEvents
      .filter(_.details == FlowProgress(FlowStatus.STARTING))
      .map(_.origin.flowName)
    assert(started.isEmpty, s"Flows started after the stop was requested: $started")
    val states = runStates(updateContext)
    assert(states == Seq(RunState.CANCELED), s"The run reported $states.")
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

  test("an interrupt of the control thread stops the run's flows before it reports") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "blocked_stream").toDataflowGraph,
      storageRoot)
    @volatile var controlThread: Thread = null
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var streamsActiveAtReport = true
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => {
        streamsActiveAtReport = spark.streams.active.nonEmpty
        terminalReasons = terminalReasons :+ reason
      }) {
      override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
        controlThread = Thread.currentThread()
        super.planAndStartFlow(flow)
      }
    }
    graphExecution.start()
    assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")

    controlThread.interrupt()
    graphExecution.awaitCompletion()

    assert(
      terminalReasons == Seq(InterruptedRunFailure()),
      s"The run reported $terminalReasons instead of exactly one failure."
    )
    assert(!streamsActiveAtReport, "The run reported while its stream was active.")
  }

  test("a terminal callback that throws is not called again") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("finished_mv", query = dfFlowFunc(spark.range(3).toDF("id")))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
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

  test("a second stop waits for the report of the run that the first stop stopped") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "blocked_stream").toDataflowGraph,
      storageRoot)
    val reportEntered = new CountDownLatch(1)
    @volatile var secondStopper: Thread = null
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => {
        reportEntered.countDown()
        // Holds the report until the second stop is waiting for the run.
        awaitTimedWaiting(secondStopper)
        terminalReasons = terminalReasons :+ reason
      })
    graphExecution.start()
    assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")

    val (firstStopper, firstError) = runInThread(graphExecution.stop())
    assert(reportEntered.await(60, TimeUnit.SECONDS), "The stopped run never reported.")

    val (secondStopperThread, secondError) = runInThread(graphExecution.stop())
    secondStopper = secondStopperThread
    firstStopper.join(60 * 1000)
    secondStopper.join(60 * 1000)

    assert(!firstStopper.isAlive && !secondStopper.isAlive, "stop() did not return.")
    assert(firstError.get() == null, s"stop() failed: ${firstError.get()}")
    assert(secondError.get() == null, s"stop() failed: ${secondError.get()}")
    assert(
      terminalReasons.map(_.terminalState) == Seq(RunState.CANCELED),
      s"The run reported $terminalReasons instead of exactly one cancellation."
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
          case RunProgress(state) if state == RunState.CANCELED =>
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

  test("a stop whose flow cannot be stopped reports FailureStoppingFlow") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "blocked_stream").toDataflowGraph,
      storageRoot)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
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

  test("a stop that gives up on a control thread that does not exit reports the run once") {
    // The stopping thread skips the queued view, leaves the stream whose startup is held to the
    // control thread, and stops the running stream. An interrupt that the skip event leaves,
    // thrown or restored, must not replace the stop's timeout or cut its wait for the stream's
    // stop short. The startup is released during the report, and the control thread's wait for
    // that report is interrupted twice. A stop from the report's callback only requests the stop,
    // since the control thread waits for that report.
    Seq[(String, () => Unit)](
      "thrown" -> (() => throw new InterruptedException("The skip event was interrupted.")),
      "restored" -> (() => Thread.currentThread().interrupt())
    ).foreach { case (kind, interruptSkipEvent) =>
      resetGate()
      val input = newStreamingInput()
      val pipelineDef = new TestGraphRegistrationContext(spark) {
        Seq("first", "second").foreach { name =>
          registerTable(
            s"${kind}_$name",
            query = Option(dfFlowFunc(input.toDF().filter(blockingUdf(col("value")))))
          )
        }
        registerMaterializedView(s"${kind}_mv", query = readFlowFunc(s"${kind}_first"))
      }
      val updateContext = new TestPipelineUpdateContext(
        spark,
        pipelineDef.toDataflowGraph,
        storageRoot) {
        override val eventCallback: PipelineEvent => Unit = { event =>
          eventBuffer.addEvent(event)
          if (event.details == FlowProgress(FlowStatus.SKIPPED)) interruptSkipEvent()
        }
      }
      val startupEntered = new CountDownLatch(1)
      val releaseStartup = new CountDownLatch(1)
      val startups = new AtomicInteger()
      @volatile var controlThread: Thread = null
      @volatile var heldFlowName: String = null
      @volatile var startupReturned = false
      @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
      @volatile var execution: TriggeredGraphExecution = null
      @volatile var callbackStopError: Option[Throwable] = None
      def waitsUninterrupted(thread: Thread): Boolean = {
        thread.getState == Thread.State.WAITING && !thread.isInterrupted
      }
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext,
        onCompletion = { reason =>
          terminalReasons = terminalReasons :+ reason
          callbackStopError = Try(execution.stop()).failed.toOption
          // Only the stop that gave up reports. Its report is held until the control thread,
          // whose startup has returned, waits for the report, and then until that thread has
          // handled two interrupts.
          releaseStartup.countDown()
          awaitCondition("The control thread never waited for the report.") {
            startupReturned && waitsUninterrupted(controlThread)
          }
          (1 to 2).foreach { _ =>
            controlThread.interrupt()
            awaitCondition("The control thread did not handle the interrupt.") {
              !controlThread.isAlive || waitsUninterrupted(controlThread)
            }
          }
        }) {
        override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
          // The first stream starts and runs. The second one's startup is held past the stop's
          // wait for the control thread, even if interrupted.
          if (startups.incrementAndGet() == 2) {
            controlThread = Thread.currentThread()
            heldFlowName = flow.displayName
            startupEntered.countDown()
            var released = false
            while (!released) {
              try released = releaseStartup.await(60, TimeUnit.SECONDS)
              catch { case _: InterruptedException => }
            }
            try super.planAndStartFlow(flow) finally startupReturned = true
          } else {
            super.planAndStartFlow(flow)
          }
        }
      }
      execution = graphExecution
      withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
        graphExecution.start()
        assert(startupEntered.await(60, TimeUnit.SECONDS), "The second startup was never entered.")
        assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "No stream ran.")
        try {
          val thrown = intercept[Exception](graphExecution.stop())
          assert(
            thrown.isInstanceOf[TimeoutException],
            s"With a $kind interrupt, the stop threw $thrown.")
          assert(Thread.interrupted(), s"The stop did not restore the $kind interrupt.")
          assert(
            terminalReasons.map(_.getClass) == Seq(classOf[FailureStoppingFlow]) &&
              terminalReasons.head.cause.exists(_.isInstanceOf[TimeoutException]),
            s"With a $kind interrupt, the run reported $terminalReasons."
          )
        } finally {
          releaseStartup.countDown()
          controlThread.join(60 * 1000)
        }
        // The control thread that comes back stops the flow it started, despite the interrupts,
        // and reports nothing.
        assert(!controlThread.isAlive, "The control thread did not exit once released.")
        assert(terminalReasons.size == 1, s"The run reported $terminalReasons.")
        assert(callbackStopError.isEmpty, s"The callback's stop failed: $callbackStopError")
        val heldFlowStatuses = updateContext.eventBuffer.getEvents
          .filter(_.origin.flowName.contains(heldFlowName))
          .map(_.details)
          .collect { case FlowProgress(status) => status }
        assert(
          !heldFlowStatuses.contains(FlowStatus.SKIPPED) &&
            heldFlowStatuses.contains(FlowStatus.STOPPED),
          s"The flow whose startup was held had $heldFlowStatuses."
        )
        assert(
          spark.streams.active.isEmpty,
          s"With a $kind interrupt, streams are active: ${spark.streams.active.toSeq}"
        )
      }
    }
  }

  test("a flow that both a stop and an upstream failure skip is skipped once") {
    import testImplicits._
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("failing_src", query = dfFlowFunc(Seq(1, 2).toDF("x")))
      registerMaterializedView("first_mv", query = readFlowFunc("failing_src"))
      registerMaterializedView("second_mv", query = readFlowFunc("failing_src"))
    }
    val stopper = Thread.currentThread()
    val firstSkipEntered = new CountDownLatch(1)
    val reported = new CountDownLatch(1)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        // The control thread skips the source's downstream flows one at a time. During the first
        // skip, the stop gives up on it, skips the other flow and reports the run. This relies on
        // the test context's logger, a new one per event: with a run's shared logger, the stop's
        // skip event would wait for this callback, but the flow's state is taken first either way.
        if (event.details == FlowProgress(FlowStatus.SKIPPED) &&
            (Thread.currentThread() ne stopper) && firstSkipEntered.getCount > 0) {
          firstSkipEntered.countDown()
          assert(reported.await(60, TimeUnit.SECONDS), "The stop never reported the run.")
        }
      }
    }
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = { reason =>
        terminalReasons = terminalReasons :+ reason
        reported.countDown()
      }) {
      override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
        if (flow.identifier == fullyQualifiedIdentifier("failing_src")) {
          throw new IllegalStateException("The source failed to start.")
        }
        super.planAndStartFlow(flow)
      }
    }
    withSQLConf(
      SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000",
      SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "0") {
      graphExecution.start()
      assert(firstSkipEntered.await(60, TimeUnit.SECONDS), "No downstream flow was skipped.")
      intercept[TimeoutException](graphExecution.stop())
      graphExecution.awaitCompletion()

      val skipMessages = Seq("first_mv", "second_mv").map { name =>
        val skips = updateContext.eventBuffer.getEvents.filter { event =>
          event.details == FlowProgress(FlowStatus.SKIPPED) &&
            event.origin.flowName.contains(fullyQualifiedIdentifier(name).unquotedString)
        }
        assert(skips.size == 1, s"$name was skipped by ${skips.map(_.message)}.")
        skips.head.message
      }
      // One view was skipped by the stop, during the control thread's skip of the other.
      assert(
        skipMessages.count(_.endsWith("because the run was stopped.")) == 1,
        s"The views were skipped by $skipMessages.")
      assert(terminalReasons.size == 1, s"The run reported $terminalReasons.")
    }
  }

  test("a stop waits once per batch of flow stops for a wind-down that outlasts the timeout") {
    // The wind-down stops one flow at a time, and each flow's stop is held past one more of the
    // stop's waits for the control thread, as a slow flow stop would be, within its own bound.
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      Seq("first_slow", "second_slow").foreach { name =>
        registerTable(
          name,
          query = Option(dfFlowFunc(input.toDF().filter(blockingUdf(col("value")))))
        )
      }
    }
    val updateContext =
      TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flowStops = new AtomicInteger()
    val activeFlowStops = new AtomicInteger()
    val maxActiveFlowStops = new AtomicInteger()
    val controlThreadWaits = new AtomicInteger()
    @volatile var stopper: Thread = null
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
      override private[graph] def maxConcurrentFlowStops: Int = 1
      override def stopThread(thread: Thread): Unit = {
        controlThreadWaits.incrementAndGet()
        super.stopThread(thread)
      }
      override def stopFlow(pf: FlowExecution): Unit = {
        val active = activeFlowStops.incrementAndGet()
        maxActiveFlowStops.accumulateAndGet(active, (a, b) => math.max(a, b))
        try {
          // The n-th flow stop returns once the stop has begun its (n + 1)-th wait for the control
          // thread, or has given up.
          val stopNumber = flowStops.incrementAndGet()
          awaitCondition("The stop neither waited again nor gave up.") {
            controlThreadWaits.get() > stopNumber || (stopper != null && !stopper.isAlive)
          }
          super.stopFlow(pf)
        } finally {
          activeFlowStops.decrementAndGet()
        }
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
      graphExecution.start()
      awaitCondition("The streams never both ran.") {
        val states = graphExecution.pipelineState.values
        states.count(_ == TriggeredGraphExecution.StreamState.RUNNING) == 2
      }
      val (stopperThread, stopError) = runInThread(graphExecution.stop())
      stopper = stopperThread
      stopper.join(60 * 1000)
      assert(!stopper.isAlive, "The stop did not return.")
      assert(stopError.get() == null, s"The stop failed: ${stopError.get()}")
      assert(flowStops.get() == 2, s"The wind-down stopped ${flowStops.get()} flows.")
      assert(maxActiveFlowStops.get() == 1, s"${maxActiveFlowStops.get()} flow stops ran at once.")
      assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
      assert(spark.streams.active.isEmpty, s"Streams are active: ${spark.streams.active.toSeq}")
    }
  }

  test("a stop from a flow's STOPPED event only requests the stop") {
    resetGate()
    val input = newStreamingInput()
    @volatile var callbackThread: Thread = null
    val callbackStopReturned = new CountDownLatch(1)
    val updateContext = new TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "stopped_stream").toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        // The wind-down waits for the thread that stops the flow and records this event.
        if (event.details == FlowProgress(FlowStatus.STOPPED)) {
          callbackThread = Thread.currentThread()
          pipelineExecution.stopPipeline()
          callbackStopReturned.countDown()
        }
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
      updateContext.pipelineExecution.startPipeline()
      assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")
      val (stopper, stopError) = runInThread(updateContext.pipelineExecution.stopPipeline())
      try {
        assert(
          callbackStopReturned.await(30, TimeUnit.SECONDS),
          "The stop from the STOPPED event did not return.")
        stopper.join(30 * 1000)
        assert(!stopper.isAlive, "The stop did not return.")
      } finally {
        // A stop from the event that waits for the wind-down never returns. Interrupting it lets
        // the run end.
        if (callbackStopReturned.getCount > 0) Option(callbackThread).foreach(_.interrupt())
        stopper.join(60 * 1000)
      }
      assert(stopError.get() == null, s"The stop failed: ${stopError.get()}")
      val states = runStates(updateContext)
      assert(states == Seq(RunState.CANCELED), s"The run had $states.")
    }
  }

  test("a stop from an event callback that holds the run's event logger only requests the stop") {
    resetGate()
    val input = newStreamingInput()
    val quickInput = newStreamingInput()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "blocked_stream",
        query = Option(dfFlowFunc(input.toDF().filter(blockingUdf(col("value"))))))
      registerTable("quick_stream", query = Option(dfFlowFunc(quickInput.toDF())))
    }
    @volatile var callbackThread: Thread = null
    val callbackStopReturned = new CountDownLatch(1)
    val callbackStopError = new AtomicReference[Throwable]()
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        // The stream listener records the quick stream's completion while it holds the event
        // logger, which the wind-down needs to record its own events.
        if (event.details == FlowProgress(FlowStatus.COMPLETED) &&
            event.origin.flowName.exists(_.endsWith("quick_stream"))) {
          callbackThread = Thread.currentThread()
          try pipelineExecution.stopPipeline()
          catch { case e: Throwable => callbackStopError.set(e) }
          callbackStopReturned.countDown()
        }
      }
      // One logger for the run, as outside tests, so that its callbacks hold its monitor.
      override val flowProgressEventLogger: FlowProgressEventLogger =
        new FlowProgressEventLogger(eventCallback)
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
      updateContext.pipelineExecution.startPipeline()
      val (waiter, _) = runInThread(updateContext.pipelineExecution.awaitCompletion())
      try {
        assert(
          callbackStopReturned.await(30, TimeUnit.SECONDS),
          "The stop from the completion event did not return.")
        waiter.join(60 * 1000)
        assert(!waiter.isAlive, "The run did not end.")
      } finally {
        // A stop from the event that waits for the wind-down does not return. Interrupting it
        // lets the run end.
        if (callbackStopReturned.getCount > 0) Option(callbackThread).foreach(_.interrupt())
        waiter.join(60 * 1000)
      }
      assert(callbackStopError.get() == null, s"The stop failed: ${callbackStopError.get()}")
      val states = runStates(updateContext)
      assert(states == Seq(RunState.CANCELED), s"The run had $states.")
      assert(spark.streams.active.isEmpty, s"Streams are active: ${spark.streams.active.toSeq}")
    }
  }

  test("runPipeline returns only once a stop that gave up on the control thread has reported") {
    resetGate()
    val input = newStreamingInput()
    val startupEntered = new CountDownLatch(1)
    val releaseStartup = new CountDownLatch(1)
    @volatile var runner: Thread = null
    val updateContext = new TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "blocked_stream").toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        event.details match {
          case FlowProgress(FlowStatus.STARTING) =>
            // Holds the flow's startup, on the control thread, past the stop's wait for it.
            startupEntered.countDown()
            releaseStartup.await(60, TimeUnit.SECONDS)
          case RunProgress(RunState.FAILED) =>
            // The stop that gave up reports this. The control thread may now finish its startup,
            // and a runPipeline that does not wait for this report returns before it is recorded.
            releaseStartup.countDown()
            awaitConditionFor(3000)(runner.getState == Thread.State.TERMINATED)
          case _ =>
        }
        eventBuffer.addEvent(event)
      }
    }
    @volatile var statesAtReturn: Seq[RunState] = Nil
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
      val (runnerThread, runError) = runInThread {
        updateContext.pipelineExecution.runPipeline()
        statesAtReturn = runStates(updateContext)
      }
      runner = runnerThread
      try {
        assert(startupEntered.await(60, TimeUnit.SECONDS), "The flow's startup was never entered.")
        intercept[TimeoutException](updateContext.pipelineExecution.stopPipeline())
        runner.join(60 * 1000)

        assert(!runner.isAlive, "runPipeline did not return after the stop.")
        assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
        assert(statesAtReturn == Seq(RunState.FAILED), s"At return, the run had $statesAtReturn.")
        assert(
          spark.streams.active.isEmpty,
          s"The stream that started after the stop is active: ${spark.streams.active.toSeq}"
        )
      } finally {
        releaseStartup.countDown()
        releaseGate()
        runner.join(60 * 1000)
      }
    }
  }

  test("a skip event that fails during a stop does not keep the running flows from stopping") {
    Seq[(String, String, () => Unit)](
      ("failed", "fails", () => throw new IllegalStateException("The skip event failed.")),
      ("interrupted", "is interrupted",
        () => throw new InterruptedException("The skip event was interrupted.")),
      ("restored", "restores an interrupt", () => Thread.currentThread().interrupt())
    ).foreach { case (kind, skipEventOutcome, skipEventFailure) =>
      resetGate()
      val input = newStreamingInput()
      val pipelineDef = new TestGraphRegistrationContext(spark) {
        registerTable(
          s"${kind}_stream",
          query = Option(dfFlowFunc(input.toDF().filter(blockingUdf(col("value")))))
        )
        registerMaterializedView(s"${kind}_mv", query = readFlowFunc(s"${kind}_stream"))
      }
      val updateContext = new TestPipelineUpdateContext(
        spark,
        pipelineDef.toDataflowGraph,
        storageRoot) {
        override val eventCallback: PipelineEvent => Unit = { event =>
          eventBuffer.addEvent(event)
          // The stop skips the queued downstream flow before it stops the running stream.
          if (event.details == FlowProgress(FlowStatus.SKIPPED)) skipEventFailure()
        }
      }
      updateContext.pipelineExecution.startPipeline()
      assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")

      updateContext.pipelineExecution.stopPipeline()

      assert(
        spark.streams.active.isEmpty,
        s"When the skip event $skipEventOutcome, streams are active: " +
          spark.streams.active.map(_.name).toSeq
      )
      val states = runStates(updateContext)
      assert(
        states == Seq(RunState.CANCELED),
        s"When the skip event $skipEventOutcome, the run had $states.")
      val skipMessages = updateContext.eventBuffer.getEvents
        .filter(_.details == FlowProgress(FlowStatus.SKIPPED))
        .map(_.message)
      assert(
        skipMessages.size == 1 &&
          skipMessages.head.endsWith("SKIPPED because the run was stopped."),
        s"The stop's skip events were $skipMessages.")
    }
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
      // The stopped run reports one terminal event, and it is a cancellation, not a completion.
      val states = runStates(updateContext)
      assert(states == Seq(RunState.CANCELED), s"The run reported $states.")
    } finally {
      releaseGate()
      runner.join(60 * 1000)
      if (stopper != null) stopper.join(60 * 1000)
    }
  }

  test("runPipeline returns after a stop once the flows have stopped and the run is CANCELED") {
    resetGate()
    val input = newStreamingInput()
    @volatile var runner: Thread = null
    val updateContext = new TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "blocked_stream").toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        // Holds the flow's stop event until runPipeline has returned or is waiting for the run, so
        // that a runPipeline that returns before its flows stop is seen to do so.
        if (event.details == FlowProgress(FlowStatus.STOPPED)) {
          awaitCondition("runPipeline neither returned nor waited for the run.") {
            val state = runner.getState
            state == Thread.State.TERMINATED || state == Thread.State.WAITING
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
    Seq(
      "failed" -> new RuntimeException("The run was canceled."),
      "interrupted" -> new InterruptedException("The CANCELED callback was interrupted.")
    ).foreach { case (kind, canceledError) =>
      resetGate()
      val input = newStreamingInput()
      val updateContext = new TestPipelineUpdateContext(
        spark,
        streamingPipeline(input, s"${kind}_stream").toDataflowGraph,
        storageRoot) {
        override val eventCallback: PipelineEvent => Unit = { event =>
          eventBuffer.addEvent(event)
          // Like the Spark Connect handler, which ends the run's request with an error on
          // CANCELED.
          if (event.details == RunProgress(RunState.CANCELED)) throw canceledError
        }
      }
      val (runner, runError) = runInThread(updateContext.pipelineExecution.runPipeline())
      try {
        assert(
          PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS),
          "The stream never started.")
        updateContext.pipelineExecution.stopPipeline()
        runner.join(60 * 1000)

        assert(!runner.isAlive, "runPipeline did not return after the stop.")
        assert(runError.get() eq canceledError, s"runPipeline ended with ${runError.get()}.")
        val states = runStates(updateContext)
        assert(states == Seq(RunState.CANCELED), s"The run reported $states.")
      } finally {
        releaseGate()
        runner.join(60 * 1000)
      }
    }
  }

  test("interrupting runPipeline stops the run and reports CANCELED to its caller") {
    resetGate()
    val input = newStreamingInput()
    val canceledError = new RuntimeException("The run was canceled.")
    val updateContext = new TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "blocked_stream").toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        if (event.details == RunProgress(RunState.CANCELED)) throw canceledError
      }
    }
    @volatile var streamsActiveAtReturn = true
    val (runner, runError) = runInThread {
      try updateContext.pipelineExecution.runPipeline()
      finally streamsActiveAtReturn = spark.streams.active.nonEmpty
    }
    try {
      assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")
      // Spark Connect interrupts the thread of an operation to cancel it.
      runner.interrupt()
      runner.join(60 * 1000)

      assert(!runner.isAlive, "runPipeline did not return after it was interrupted.")
      assert(runError.get() eq canceledError, s"runPipeline ended with ${runError.get()}.")
      val states = runStates(updateContext)
      assert(states == Seq(RunState.CANCELED), s"The run reported $states.")
      assert(!streamsActiveAtReturn, "runPipeline returned while the stream was active.")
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

    // The next call fails to resolve the graph, before it starts a graph of its own, so the
    // earlier run's callback exception does not belong to it.
    spark.sql(s"DROP TABLE $sourceTable")
    updateContext.pipelineExecution.runPipeline()

    val states = runStates(updateContext)
    assert(states == Seq(RunState.CANCELED, RunState.FAILED), s"The runs reported $states.")
  }
}
