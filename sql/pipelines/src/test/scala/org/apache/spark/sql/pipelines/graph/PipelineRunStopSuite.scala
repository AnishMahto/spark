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

import java.io.InterruptedIOException
import java.nio.channels.ClosedByInterruptException
import java.nio.file.Files
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import scala.collection.concurrent.TrieMap
import scala.concurrent.Promise
import scala.util.Try

import org.apache.hadoop.fs.RawLocalFileSystem

import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions.{col, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.pipelines.common.{FlowStatus, RunState}
import org.apache.spark.sql.pipelines.graph.TriggeredGraphExecution.StreamState
import org.apache.spark.sql.pipelines.logging.{EventLevel, FlowProgress, FlowProgressEventLogger,
  PipelineEvent, RunProgress}
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, TestGraphRegistrationContext}
import org.apache.spark.sql.streaming.StreamingQueryListener
import org.apache.spark.sql.test.SharedSparkSession

object PipelineRunStopSuite {

  /**
   * Blocks the UDF used by these tests until the test releases it, so that a flow stays RUNNING
   * until the run is stopped. This is a static because UDF closures are serialized to executors.
   */
  @volatile var gate: CountDownLatch = new CountDownLatch(1)

  /** Counted down by the UDF when it reaches the gate, so a test knows the run is executing. */
  @volatile var entered: CountDownLatch = new CountDownLatch(1)

  /** When set, the next checkpoint directory a run creates is held until its latch is released. */
  @volatile var holdCheckpointMkdirs: Option[(CountDownLatch, CountDownLatch)] = None

  /** When set, the next checkpoint directory's creation runs this step on the creating thread. */
  @volatile var checkpointMkdirsStep: Option[() => Unit] = None

  /** When set, every task of the test's stream fails, so its query fails. */
  @volatile var failTasks: Boolean = false
  /** Counted down by each overlap test's job as it reaches the overlap gate. */
  @volatile var overlapEntered: CountDownLatch = new CountDownLatch(2)
  /** Holds the overlap test's jobs until the test releases them. */
  @volatile var overlapGate: CountDownLatch = new CountDownLatch(1)

  /** When set, creating a checkpoint directory fails with an interrupt-type I/O error. */
  @volatile var failCheckpointMkdirsWithInterruptedIO: Boolean = false

  def onMkdirs(path: String): Unit = {
    if (path.contains("_checkpoints")) {
      val step = checkpointMkdirsStep
      checkpointMkdirsStep = None
      step.foreach(_())
      holdCheckpointMkdirs.foreach { case (checkpointEntered, release) =>
        holdCheckpointMkdirs = None
        checkpointEntered.countDown()
        ExecutionTest.awaitRelease(release, "The checkpoint directory's hold")
      }
    }
  }
}

/** A local file system whose checkpoint directories a test can hold. */
class HoldingLocalFileSystem extends RawLocalFileSystem {
  override def mkdirs(f: org.apache.hadoop.fs.Path): Boolean = {
    val checkpointFailure = PipelineRunStopSuite.failCheckpointMkdirsWithInterruptedIO
    if (checkpointFailure && f.toString.contains("_checkpoints")) {
      throw new InterruptedIOException("The checkpoint directory's I/O was interrupted.")
    }
    PipelineRunStopSuite.onMkdirs(f.toString)
    super.mkdirs(f)
  }
}

class PipelineRunStopSuite extends ExecutionTest with SharedSparkSession {

  // The suite's tables live in its warehouse, which outlives a run that was killed before its
  // tests dropped their tables. Each run of the suite names its tables uniquely, so a leftover
  // table cannot fail a later run.
  private val tableSuffix = java.util.UUID.randomUUID().toString.replace("-", "")

  private def uniqueTable(name: String): String = s"${name}_$tableSuffix"

  private def blockingUdf = org.apache.spark.sql.functions.udf((_: Long) => {
    PipelineRunStopSuite.entered.countDown()
    ExecutionTest.awaitRelease(PipelineRunStopSuite.gate, "The UDF's gate")
    true
  })

  private def resetGate(): Unit = {
    PipelineRunStopSuite.gate = new CountDownLatch(1)
    PipelineRunStopSuite.entered = new CountDownLatch(1)
  }

  private def releaseGate(): Unit = PipelineRunStopSuite.gate.countDown()

  /**
   * Releases a batch write that was held past the run's report, waits for its job to end, and
   * fails if the job committed. A stopped job ends as an abort, so a commit means the write ran on.
   */
  /** Counts a job into the overlap test, then holds it until the test releases the overlap gate. */
  private def overlapUdf = org.apache.spark.sql.functions.udf((_: Long) => {
    PipelineRunStopSuite.overlapEntered.countDown()
    ExecutionTest.awaitRelease(PipelineRunStopSuite.overlapGate, "The overlap gate")
    true
  })

  /**
   * Returns the query as a proxy that holds its `awaitTermination` until the gate is released, and
   * otherwise delegates every call. The query runs and ends on its own, so a test can hold a
   * stream's attempt after its query has left the registry. The attempt completes when its
   * `awaitTermination` returns, which is when its query has terminated, so the held call keeps
   * the attempt open.
   */
  /**
   * Runs the test streams' attempts. The global pool is too small for the streams a test holds in a
   * stop, so a stop that is held there blocks the stops of the other streams.
   */
  /**
   * A streaming table write for the flow, built as the planner builds it. `wrap` changes the query
   * that the write starts, so a test can change what the query reports. `stopFails` makes the
   * write's own stop throw, so a test can fail a stop below `stopFlow`.
   */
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

  /** The checkpoint paths under a storage root, so a test can show that a reset rolled none. */
  private def checkpointPaths(root: String): Set[String] = {
    val paths = Files.walk(java.nio.file.Paths.get(root))
    try paths.toArray.map(_.toString).filter(_.contains("_checkpoints")).toSet
    finally paths.close()
  }

  /** Resolves and materializes the pipeline's graph, as a run does before it starts the graph. */
  private def initializeGraph(updateContext: TestPipelineUpdateContext): DataflowGraph = {
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    DatasetManager.materializeDatasets(resolvedGraph, updateContext)
  }

  /** Polls until the condition holds, and fails the test with the message after a minute. */
  private def awaitCondition(message: String)(condition: => Boolean): Unit = {
    val deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1)
    while (!condition) {
      assert(System.nanoTime() < deadline, message)
      Thread.sleep(10)
    }
  }

  /** Waits until the flow's execution has ended, so that its events are final. */
  private def awaitFlowEnd(graphExecution: TriggeredGraphExecution, name: String): Unit = {
    awaitCondition(s"The flow $name did not end.")(
      graphExecution.flowExecutions.get(fullyQualifiedIdentifier(name)).exists(_.isCompleted))
  }

  /**
   * Requests the stop of a started run, then waits for its control thread to report. A stop does
   * not wait, so a test that reads the run's outcome waits through this.
   */
  private def stopAndAwait(graphExecution: TriggeredGraphExecution): Unit = {
    graphExecution.stop()
    awaitReport(graphExecution.awaitCompletion())
  }

  /**
   * Requests the stop of a run that has started, then waits until the run has reported a terminal
   * state. A run that has not started reports nothing to wait for, so such a test calls
   * `requestStop()` directly.
   */
  private def stopAndAwait(updateContext: TestPipelineUpdateContext): Unit = {
    updateContext.pipelineExecution.requestStop()
    // The control thread reports, then removes its listener, before it ends, so joining it is the
    // same end point that the stop used to wait for.
    awaitReport(updateContext.pipelineExecution.awaitCompletion())
    val terminal = Seq(RunState.COMPLETED, RunState.FAILED, RunState.CANCELED)
    awaitCondition("The run did not report after its stop.")(
      runStates(updateContext).exists(terminal.contains))
  }

  test("a stop during a flow's startup stops the flow once its startup returns") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, uniqueTable("blocked_stream")).toDataflowGraph,
      storageRoot)
    val startupEntered = new CountDownLatch(1)
    val releaseStartup = new CountDownLatch(1)
    @volatile var startupInterrupted = false
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => {
        terminalReasons = terminalReasons :+ reason
      }) {
      override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
        startupEntered.countDown()
        // Held until the stop is requested, so the stop arrives during the startup.
        try ExecutionTest.awaitRelease(releaseStartup, "The startup hold")
        catch { case _: InterruptedException => startupInterrupted = true }
        super.planAndStartFlow(flow)
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "30000") {
      graphExecution.start()
      assert(startupEntered.await(60, TimeUnit.SECONDS), "The flow's startup was never entered.")

      graphExecution.stop()
      releaseStartup.countDown()
      awaitReport(graphExecution.awaitCompletion())

      assert(!startupInterrupted, "The stop interrupted the flow's startup.")
      // The flow is planned while the stop is requested, so it must end as STOPPED, once.
      val statuses = progressOf(updateContext, uniqueTable("blocked_stream"))
      assert(statuses.last == FlowStatus.STOPPED, s"The flow recorded $statuses.")
      assertTerminalEvents(
        updateContext.eventBuffer.getEvents,
        flowsNamed(uniqueTable("blocked_stream")),
        expectRunEvent = false)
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

  test("a stop records a running batch write as STOPPED after its RUNNING") {
    resetGate()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        uniqueTable("blocked_mv"),
        query = dfFlowFunc(spark.range(3).toDF("value").filter(blockingUdf(col("value"))))
      )
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    // The UDF's hold expires only after two minutes, far past this timeout, so only the stop's
    // cancel can end the job in time.
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "10000") {
      try {
        updateContext.pipelineExecution.startPipeline()
        assert(
          PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS),
          "The batch job never started.")
        // RUNNING is recorded before the write submits its job, so the job's start shows it.
        assert(
          progressOf(updateContext, uniqueTable("blocked_mv")) ==
            Seq(FlowStatus.QUEUED, FlowStatus.PLANNING, FlowStatus.STARTING, FlowStatus.RUNNING),
          s"The flow's events before the stop were " +
          s"${progressOf(updateContext, uniqueTable("blocked_mv"))}.")
        stopAndAwait(updateContext)
        assert(
          progressOf(updateContext, uniqueTable("blocked_mv")) ==
            Seq(
              FlowStatus.QUEUED, FlowStatus.PLANNING, FlowStatus.STARTING,
              FlowStatus.RUNNING, FlowStatus.STOPPED),
          s"The flow's events were ${progressOf(updateContext, uniqueTable("blocked_mv"))}.")
        assertTerminalEvents(
          updateContext.eventBuffer.getEvents,
          flowsNamed(uniqueTable("blocked_mv")))
      } finally {
        releaseGate()
      }
    }
  }

  test("each run's graph execution owns a flow pool of its own") {
    def newRun(): TriggeredGraphExecution = {
      val pipelineDef = new TestGraphRegistrationContext(spark) {
        registerMaterializedView(uniqueTable("pool_mv"), query = dfFlowFunc(spark.range(1).toDF()))
      }
      val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
      new TriggeredGraphExecution(initializeGraph(updateContext), updateContext)
    }
    assert(!(newRun().flowExecutionPool eq newRun().flowExecutionPool), "Two runs share a pool.")
  }

  test("cancelling one run's jobs by its tag leaves a concurrent run's held job running") {
    PipelineRunStopSuite.overlapEntered = new CountDownLatch(2)
    PipelineRunStopSuite.overlapGate = new CountDownLatch(1)
    def heldRun(flowName: String): TestPipelineUpdateContext = TestPipelineUpdateContext(
      spark,
      new TestGraphRegistrationContext(spark) {
        registerMaterializedView(
          flowName,
          query = dfFlowFunc(spark.range(1).toDF("value").select(overlapUdf(col("value")))))
      }.toDataflowGraph,
      storageRoot)
    val heldA = uniqueTable("held_a")
    val heldB = uniqueTable("held_b")
    val quickA = uniqueTable("quick_a")
    // Run A's quick flow ends while its held flow runs, so the pool worker that ran it goes idle.
    val runA = TestPipelineUpdateContext(
      spark,
      new TestGraphRegistrationContext(spark) {
        registerMaterializedView(
          heldA,
          query = dfFlowFunc(spark.range(1).toDF("value").select(overlapUdf(col("value")))))
        registerMaterializedView(quickA, query = dfFlowFunc(spark.range(1).toDF("value")))
      }.toDataflowGraph,
      storageRoot)
    val runB = heldRun(heldB)
    val graphA = new TriggeredGraphExecution(initializeGraph(runA), runA, onCompletion = _ => ())
    val graphB = new TriggeredGraphExecution(initializeGraph(runB), runB, onCompletion = _ => ())
    val tagA = uniqueTable("tag_a")
    val tagB = uniqueTable("tag_b")
    // A canceled flow would otherwise be retried, and the retry would replace the failed attempt.
    withSQLConf(SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "0") {
      try {
        // Connect's execute thread adds its job tag before it runs the pipeline, and the threads
        // it starts inherit the tag. The test thread plays that role for each run.
        spark.sparkContext.addJobTag(tagA)
        graphA.start()
        spark.sparkContext.removeJobTag(tagA)
        awaitFlowEnd(graphA, quickA)
        spark.sparkContext.addJobTag(tagB)
        graphB.start()
        spark.sparkContext.removeJobTag(tagB)
        assert(
          PipelineRunStopSuite.overlapEntered.await(60, TimeUnit.SECONDS),
          "The jobs never began.")

        // Connect cancels an operation's jobs by their job tag.
        spark.sparkContext.cancelJobsWithTag(tagA, "Run A was canceled.")
        awaitReport(graphA.awaitCompletion())
        assert(
          graphA.flowExecutions.get(fullyQualifiedIdentifier(heldA)).exists(_.exception.isDefined),
          "Run A's cancel did not reach its job.")
        assert(
          !graphB.flowExecutions.get(fullyQualifiedIdentifier(heldB)).exists(_.isCompleted),
          "Run B's held job ended when run A's jobs were canceled.")

        PipelineRunStopSuite.overlapGate.countDown()
        awaitReport(graphB.awaitCompletion())
        assert(
          progressOf(runB, heldB).contains(FlowStatus.COMPLETED),
          s"Run B's flow events were ${progressOf(runB, heldB)}.")
      } finally {
        PipelineRunStopSuite.overlapGate.countDown()
      }
    }
  }

  test("a stopped streaming query reports STOPPED, and its termination reports nothing more") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = new TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, uniqueTable("stopped_stream")).toDataflowGraph,
      storageRoot)
    val terminated = new CountDownLatch(1)
    val listener = new StreamingQueryListener {
      override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit = {}
      override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit = {}
      override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent): Unit =
        terminated.countDown()
    }
    spark.streams.addListener(listener)
    try {
      updateContext.pipelineExecution.startPipeline()
      assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")
      assert(spark.streams.active.nonEmpty, "The stream is not active before the stop.")
      stopAndAwait(updateContext)
      assert(
        spark.streams.active.isEmpty,
        s"Streams are still active after the stop: ${spark.streams.active.map(_.name).toSeq}")
      assert(
        runStates(updateContext) == Seq(RunState.CANCELED),
        s"The run reported ${runStates(updateContext)}.")
      assert(terminated.await(60, TimeUnit.SECONDS), "The stream's termination never arrived.")

      val statuses = flowStatuses(updateContext)
      assert(statuses.contains(FlowStatus.STOPPED), s"The flow ended as $statuses.")
      assert(!statuses.contains(FlowStatus.COMPLETED), s"The flow reported COMPLETED: $statuses.")
      // The stream's termination must add no event after the run reported.
      assertTerminalEvents(
        updateContext.eventBuffer.getEvents,
        flowsNamed(uniqueTable("stopped_stream")))
    } finally {
      spark.streams.removeListener(listener)
    }
  }

  test("a failed stream records FAILED, and its termination records no COMPLETED") {
    resetGate()
    val input = newStreamingInput()
    val flow = uniqueTable("failed_stream")
    val updateContext = new TestPipelineUpdateContext(
      spark,
      new TestGraphRegistrationContext(spark) {
        registerTable(
          flow,
          query = Option(dfFlowFunc(input.toDF().filter(gatedFailingUdf(col("value"))))))
      }.toDataflowGraph,
      storageRoot)
    val terminated = new CountDownLatch(1)
    val listener = new StreamingQueryListener {
      override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit = {}
      override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit = {}
      override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent): Unit =
        terminated.countDown()
    }
    @volatile var statusesAtReport: Seq[FlowStatus] = Nil
    PipelineRunStopSuite.failTasks = true
    try {
      withSQLConf(SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "0") {
        val graphExecution = new TriggeredGraphExecution(
          initializeGraph(updateContext),
          updateContext,
          onCompletion = _ => statusesAtReport = progressOf(updateContext, flow))
        graphExecution.start()
        assert(
          PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS),
          "The stream never started.")
        // Added after start(), so the run's stream listener is notified of the termination first.
        spark.streams.addListener(listener)
        releaseGate()
        awaitReport(graphExecution.awaitCompletion())
      }
      assert(terminated.await(60, TimeUnit.SECONDS), "The stream's termination never arrived.")
      val statusesAfter = progressOf(updateContext, flow)
      assert(
        statusesAtReport.contains(FlowStatus.FAILED) &&
          !statusesAtReport.contains(FlowStatus.COMPLETED),
        s"The run's end left $statusesAtReport.")
      assert(
        statusesAfter.contains(FlowStatus.FAILED) &&
          !statusesAfter.contains(FlowStatus.COMPLETED),
        s"The stream's termination left $statusesAfter.")
      assertTerminalEvents(
        updateContext.eventBuffer.getEvents,
        flowsNamed(flow),
        expectRunEvent = false)
    } finally {
      spark.streams.removeListener(listener)
      PipelineRunStopSuite.failTasks = false
    }
  }

  test("a stop whose flow cannot be stopped reports FailureStoppingFlow") {
    val flowName = uniqueTable("blocked_stream")
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(flowName, query = Option(dfFlowFunc(spark.readStream.format("rate").load())))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flows = TrieMap[String, FakeFlow]()
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
      override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
        val execution = new FakeFlow(flow.identifier, updateContext, onStop = () => {
          throw new IllegalStateException("The flow cannot be stopped.")
        })
        flows(flow.identifier.table) = execution
        updateContext.flowProgressEventLogger.recordStart(execution)
        execution.executeAsync()
        flowExecutions.put(flow.identifier, execution)
        execution
      }
    }
    graphExecution.start()
    awaitCondition("The flow never started.")(flows.contains(flowName))
    stopAndAwait(graphExecution)

    val expected = FailureStoppingFlow(Seq(fullyQualifiedIdentifier(flowName)))
    assert(terminalReasons == Seq(expected), s"The run reported $terminalReasons.")
    assert(
      progressOf(updateContext, flowName) ==
        Seq(FlowStatus.QUEUED, FlowStatus.STARTING, FlowStatus.FAILED),
      s"The flow's events were ${progressOf(updateContext, flowName)}.")
    val flowFqn = fullyQualifiedIdentifier(flowName).unquotedString
    val failures = updateContext.eventBuffer.getEvents
      .filter(e =>
        e.origin.flowName.contains(flowFqn) && e.details == FlowProgress(FlowStatus.FAILED))
      .map(_.message)
    assert(
      failures == Seq(s"Flow '$flowFqn' has failed to stop."),
      s"The FAILED messages were $failures.")
    // A stop once the run has ended, as when its session is closed later, changes nothing.
    graphExecution.stop()
    assert(
      terminalReasons == Seq(expected),
      s"A stop after the report changed the reported reasons: $terminalReasons.")
  }

  test("a successful stream records COMPLETED only once its attempt ends") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        uniqueTable("completed_stream"),
        query = Option(dfFlowFunc(spark.readStream.format("rate").load())))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flows = TrieMap[String, FakeFlow]()
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var held = false
    val polls = new CountDownLatch(2)
    // The scheduler waits on this between its polls. Two waits after the hold is set mean that one
    // full poll ran while the flow was held.
    val stopSignal = new CountDownLatch(1) {
      override def await(timeout: Long, unit: TimeUnit): Boolean = {
        if (held) polls.countDown()
        super.await(timeout, unit)
      }
    }
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason,
      stopSignal = stopSignal) {
      override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
        val execution = new FakeFlow(flow.identifier, updateContext)
        flows(flow.identifier.table) = execution
        updateContext.flowProgressEventLogger.recordStart(execution)
        execution.executeAsync()
        flowExecutions.put(flow.identifier, execution)
        execution
      }
    }
    graphExecution.start()
    awaitCondition("The stream never started.")(flows.contains(uniqueTable("completed_stream")))
    held = true
    val polled = polls.await(60, TimeUnit.SECONDS)
    assert(
      progressOf(updateContext, uniqueTable("completed_stream")) ==
        Seq(FlowStatus.QUEUED, FlowStatus.STARTING),
      s"A final event was recorded while the stream was held: " +
        s"${progressOf(updateContext, uniqueTable("completed_stream"))}.")
    assert(polled, "The scheduler never polled while the stream was held.")
    flows(uniqueTable("completed_stream")).result.trySuccess(())
    awaitReport(graphExecution.awaitCompletion())
    assert(
      progressOf(updateContext, uniqueTable("completed_stream")) ==
        Seq(FlowStatus.QUEUED, FlowStatus.STARTING, FlowStatus.COMPLETED),
      s"The stream's events were ${progressOf(updateContext, uniqueTable("completed_stream"))}.")
    assert(terminalReasons == Seq(RunCompletion()), s"The run reported $terminalReasons.")
  }

  test("a successful batch write records COMPLETED only once its attempt ends") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        uniqueTable("completed_mv"),
        query = dfFlowFunc(spark.range(1).toDF()))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flows = TrieMap[String, FakeFlow]()
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var held = false
    val polls = new CountDownLatch(2)
    // The scheduler waits on this between its polls. Two waits after the hold is set mean that one
    // full poll ran while the flow was held.
    val stopSignal = new CountDownLatch(1) {
      override def await(timeout: Long, unit: TimeUnit): Boolean = {
        if (held) polls.countDown()
        super.await(timeout, unit)
      }
    }
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason,
      stopSignal = stopSignal) {
      override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
        val execution = new FakeFlow(flow.identifier, updateContext)
        flows(flow.identifier.table) = execution
        updateContext.flowProgressEventLogger.recordStart(execution)
        execution.executeAsync()
        flowExecutions.put(flow.identifier, execution)
        execution
      }
    }
    graphExecution.start()
    awaitCondition("The write never started.")(flows.contains(uniqueTable("completed_mv")))
    held = true
    val polled = polls.await(60, TimeUnit.SECONDS)
    assert(
      progressOf(updateContext, uniqueTable("completed_mv")) ==
        Seq(FlowStatus.QUEUED, FlowStatus.PLANNING, FlowStatus.STARTING),
      s"A final event was recorded while the write was held: " +
        s"${progressOf(updateContext, uniqueTable("completed_mv"))}.")
    assert(polled, "The scheduler never polled while the write was held.")
    flows(uniqueTable("completed_mv")).result.trySuccess(())
    awaitReport(graphExecution.awaitCompletion())
    assert(
      progressOf(updateContext, uniqueTable("completed_mv")) ==
        Seq(FlowStatus.QUEUED, FlowStatus.PLANNING, FlowStatus.STARTING, FlowStatus.COMPLETED),
      s"The write's events were ${progressOf(updateContext, uniqueTable("completed_mv"))}.")
    assert(terminalReasons == Seq(RunCompletion()), s"The run reported $terminalReasons.")
  }

  test("a stop records no event for a flow that is waiting to be retried") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        uniqueTable("retried_mv"),
        query = dfFlowFunc(spark.range(3).toDF("id")))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    // The flow has a retry left, but its back-off outlasts the test.
    withSQLConf(
        SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "1",
        SQLConf.PIPELINES_WATCHDOG_MIN_RETRY_TIME_IN_SECONDS.key -> "3600",
        SQLConf.PIPELINES_WATCHDOG_MAX_RETRY_TIME_IN_SECONDS.key -> "3600") {
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext,
        onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
        override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
          throw new IllegalStateException("The flow failed to start.")
        }
      }
      graphExecution.start()
      // The stop comes once the flow's failure is recorded, so the flow is waiting to be retried.
      awaitCondition("The flow's failure was never recorded.")(
        progressOf(updateContext, uniqueTable("retried_mv")) ==
          Seq(FlowStatus.QUEUED, FlowStatus.PLANNING, FlowStatus.FAILED))
      stopAndAwait(graphExecution)
    }
    assert(
      progressOf(updateContext, uniqueTable("retried_mv")) ==
        Seq(FlowStatus.QUEUED, FlowStatus.PLANNING, FlowStatus.FAILED),
      s"The flow's events were ${progressOf(updateContext, uniqueTable("retried_mv"))}.")
    assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
  }

  test("a dependent of two failing flows is skipped once") {
    // Each parent's UDF fails when the parent runs, so both parents end as failures.
    val failingUdf = udf { (value: Long) =>
      if (value >= 0) throw new RuntimeException("The upstream failed.")
      value
    }
    val failedA = fullyQualifiedIdentifier(uniqueTable("failed_a")).quotedString
    val failedB = fullyQualifiedIdentifier(uniqueTable("failed_b")).quotedString
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        uniqueTable("failed_a"),
        query = dfFlowFunc(
          spark.range(3).toDF("value").select(failingUdf(col("value")).as("value"))))
      registerMaterializedView(
        uniqueTable("failed_b"),
        query = dfFlowFunc(
          spark.range(3).toDF("value").select(failingUdf(col("value")).as("value"))))
      registerMaterializedView(
        uniqueTable("dependent_mv"),
        query = sqlFlowFunc(
          spark,
          s"SELECT value FROM $failedA UNION ALL SELECT value FROM $failedB"))
    }
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot)
    withSQLConf(SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "0") {
      updateContext.pipelineExecution.runPipeline()
    }
    assert(progressOf(updateContext, uniqueTable("failed_a")).contains(FlowStatus.FAILED))
    assert(progressOf(updateContext, uniqueTable("failed_b")).contains(FlowStatus.FAILED))
    val dependentSkips = progressOf(updateContext, uniqueTable("dependent_mv"))
      .count(_ == FlowStatus.SKIPPED)
    assert(dependentSkips == 1, s"The dependent was skipped $dependentSkips times.")
    val flowNames =
      Seq(uniqueTable("failed_a"), uniqueTable("failed_b"), uniqueTable("dependent_mv"))
    assertTerminalEvents(updateContext.eventBuffer.getEvents, flowsNamed(flowNames: _*))
  }

  test("a stop skips a queued dependent of an ended failure with the stop's reason") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(uniqueTable("failed_mv"), query = dfFlowFunc(spark.range(1).toDF()))
      registerMaterializedView(
        uniqueTable("queued_mv"),
        query = readFlowFunc(uniqueTable("failed_mv")))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flows = TrieMap[String, FakeFlow]()
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    // The scheduler records a flow's end only when its poll wait ends, so an unbounded interval
    // leaves the stop as the only thing that ends the wait. With no retries the failure is not
    // waiting for one, so the queued dependent is not held back by it.
    withSQLConf(
      SQLConf.PIPELINES_STREAM_STATE_POLLING_INTERVAL.key -> Long.MaxValue.toString,
      SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "0") {
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext,
        onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
        override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
          val execution = new FakeFlow(flow.identifier, updateContext)
          flows(flow.identifier.table) = execution
          updateContext.flowProgressEventLogger.recordStart(execution)
          execution.executeAsync()
          flowExecutions.put(flow.identifier, execution)
          execution
        }
      }
      graphExecution.start()
      awaitCondition("The failed flow never started.")(flows.contains(uniqueTable("failed_mv")))
      flows(uniqueTable("failed_mv")).fail(new RuntimeException("The upstream failed."))
      awaitCondition("The failed flow never ended.")(flows(uniqueTable("failed_mv")).isCompleted)
      stopAndAwait(graphExecution)
    }
    assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
    assert(
      progressOf(updateContext, uniqueTable("queued_mv")) ==
        Seq(FlowStatus.QUEUED, FlowStatus.SKIPPED),
      s"The dependent's events were ${progressOf(updateContext, uniqueTable("queued_mv"))}.")
    val queuedName = fullyQualifiedIdentifier(uniqueTable("queued_mv")).unquotedString
    val skipMessages = updateContext.eventBuffer.getEvents
      .filter(e =>
        e.origin.flowName.contains(queuedName) && e.details == FlowProgress(FlowStatus.SKIPPED))
      .map(_.message)
    assert(
      skipMessages == Seq(s"Flow '$queuedName' SKIPPED because the run was stopped."),
      s"The skip events were $skipMessages.")
  }

  test("a fatal error in a flow's stop reports FailureStoppingFlow") {
    // The rule checked here: a stop that throws fails to stop, a fatal error included.
    val flowName = uniqueTable("fatal_stream")
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(flowName, query = Option(dfFlowFunc(spark.readStream.format("rate").load())))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flows = TrieMap[String, FakeFlow]()
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
      override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
        val execution = new FakeFlow(flow.identifier, updateContext, onStop = () => {
          // scalastyle:off throwerror
          throw new InternalError("The flow cannot be stopped.")
          // scalastyle:on throwerror
        })
        flows(flow.identifier.table) = execution
        updateContext.flowProgressEventLogger.recordStart(execution)
        execution.executeAsync()
        flowExecutions.put(flow.identifier, execution)
        execution
      }
    }
    graphExecution.start()
    awaitCondition("The flow never started.")(flows.contains(flowName))
    stopAndAwait(graphExecution)

    val expected = FailureStoppingFlow(Seq(fullyQualifiedIdentifier(flowName)))
    assert(terminalReasons == Seq(expected), s"The run reported $terminalReasons.")
  }

  test("a fatal error after a flow's stop reports FailureStoppingFlow naming the flow") {
    val flowName = uniqueTable("fatal_stream")
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(flowName, query = Option(dfFlowFunc(spark.readStream.format("rate").load())))
      // Reads the stream, so it stays queued while the stream runs.
      registerMaterializedView(
        uniqueTable("queued_mv"),
        query = readFlowFunc(flowName))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flows = TrieMap[String, FakeFlow]()
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
      override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
        // The stop ends the attempt, and then the stop fails.
        val result = Promise[Unit]()
        val execution = new FakeFlow(
          flow.identifier,
          updateContext,
          result = result,
          onStop = () => {
            result.trySuccess(())
            // scalastyle:off throwerror
            throw new InternalError("The flow's stop failed after the query stopped.")
            // scalastyle:on throwerror
          })
        flows(flow.identifier.table) = execution
        updateContext.flowProgressEventLogger.recordStart(execution)
        execution.executeAsync()
        flowExecutions.put(flow.identifier, execution)
        execution
      }
    }
    graphExecution.start()
    awaitCondition("The flow never started.")(flows.contains(flowName))
    stopAndAwait(graphExecution)

    val expected = FailureStoppingFlow(Seq(fullyQualifiedIdentifier(flowName)))
    assert(terminalReasons == Seq(expected), s"The run reported $terminalReasons.")
    assert(flows(flowName).isCompleted, "The flow's attempt did not end with its stop.")
  }

  test("a fatal error from a flow reaches the run as its cause, and other flows keep running") {
    // scalastyle:off throwerror
    val fatal = new InternalError("The flow cannot run.")
    // scalastyle:on throwerror
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(uniqueTable("fatal_mv"), query = dfFlowFunc(spark.range(1).toDF()))
      registerMaterializedView(
        uniqueTable("independent_mv"),
        query = dfFlowFunc(spark.range(1).toDF()))
      // Reads the failed flow, so it is skipped for the upstream failure.
      registerMaterializedView(
        uniqueTable("fatal_read_mv"),
        query = sqlFlowFunc(spark, s"SELECT * FROM ${uniqueTable("fatal_mv")}"))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flows = TrieMap[String, FakeFlow]()
    val fatalAttempts = new AtomicInteger()
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    // The retries are enabled, so a retry of the fatal error would start within a second. A retry
    // completes immediately, so the run still reports and the attempt count shows the retry.
    withSQLConf(
        SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "2",
        SQLConf.PIPELINES_WATCHDOG_MIN_RETRY_TIME_IN_SECONDS.key -> "1",
        SQLConf.PIPELINES_WATCHDOG_MAX_RETRY_TIME_IN_SECONDS.key -> "1") {
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext,
        onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
        override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
          val execution = new FakeFlow(flow.identifier, updateContext)
          val isFatalFlow = flow.identifier == fullyQualifiedIdentifier(uniqueTable("fatal_mv"))
          if (isFatalFlow && fatalAttempts.incrementAndGet() > 1) execution.result.trySuccess(())
          flows(flow.identifier.table) = execution
          updateContext.flowProgressEventLogger.recordStart(execution)
          execution.executeAsync()
          flowExecutions.put(flow.identifier, execution)
          execution
        }
      }
      graphExecution.start()
      awaitCondition("The flows never started.")(
        flows.contains(uniqueTable("fatal_mv")) && flows.contains(uniqueTable("independent_mv")))
      flows(uniqueTable("fatal_mv")).fail(fatal)
      awaitCondition("The fatal failure was never recorded.")(
        progressOf(updateContext, uniqueTable("fatal_mv")) ==
          Seq(FlowStatus.QUEUED, FlowStatus.PLANNING, FlowStatus.STARTING, FlowStatus.FAILED))
      // The attempt's exception is the fatal error itself, not a wrapper around it.
      assert(
        flows(uniqueTable("fatal_mv")).exception.contains(fatal),
        s"The attempt's exception was ${flows(uniqueTable("fatal_mv")).exception}.")
      // The independent flow completes only if the run keeps scheduling after the fatal error.
      flows(uniqueTable("independent_mv")).result.trySuccess(())
      awaitReport(graphExecution.awaitCompletion())
    }
    assert(
      fatalAttempts.get() == 1,
      s"The fatal error was retried: the flow was attempted ${fatalAttempts.get()} times.")
    val failedFlow = fullyQualifiedIdentifier(uniqueTable("fatal_mv")).unquotedString
    assert(
      terminalReasons == Seq(QueryExecutionFailure(failedFlow, 0, Some(fatal))),
      s"The run reported $terminalReasons.")
    val failures = updateContext.eventBuffer.getEvents.filter(e =>
      e.origin.flowName.contains(failedFlow) && e.details == FlowProgress(FlowStatus.FAILED))
    assert(
      failures.map(_.level) == Seq(EventLevel.ERROR),
      s"The FAILED event was logged at ${failures.map(_.level)}, not once at ERROR.")
    assert(
      failures.flatMap(_.error).exists(error =>
        Iterator.iterate(error)(_.getCause).takeWhile(_ != null).contains(fatal)),
      "The FAILED event does not carry the fatal error.")
    assert(
      progressOf(updateContext, uniqueTable("independent_mv")) ==
        Seq(FlowStatus.QUEUED, FlowStatus.PLANNING, FlowStatus.STARTING, FlowStatus.COMPLETED),
      s"The independent flow's events were " +
      s"${progressOf(updateContext, uniqueTable("independent_mv"))}.")
    assert(
      progressOf(updateContext, uniqueTable("fatal_read_mv")) ==
        Seq(FlowStatus.QUEUED, FlowStatus.SKIPPED),
      s"The reader's events were ${progressOf(updateContext, uniqueTable("fatal_read_mv"))}.")
  }

  test("a stop returns while a flow's stop is still running") {
    val stopEntered = new CountDownLatch(1)
    val releaseStop = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        uniqueTable("held_stop"),
        query = Option(dfFlowFunc(spark.readStream.format("rate").load())))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flows = TrieMap[String, FakeFlow]()
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
      override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
        val execution = new FakeFlow(flow.identifier, updateContext, onStop = () => {
          stopEntered.countDown()
          ExecutionTest.awaitRelease(releaseStop, "The flow's stop hold")
        })
        flows(flow.identifier.table) = execution
        updateContext.flowProgressEventLogger.recordStart(execution)
        execution.executeAsync()
        flowExecutions.put(flow.identifier, execution)
        execution
      }
    }
    graphExecution.start()
    awaitCondition("The flow never started.")(flows.contains(uniqueTable("held_stop")))
    // The stop is requested on its own thread, so a stop that waits would block only that thread.
    val (stopper, stopError) = runInThread(graphExecution.stop())
    try {
      assert(stopEntered.await(60, TimeUnit.SECONDS), "The flow's stop was never entered.")
      stopper.join(60 * 1000)
      assert(!stopper.isAlive, "The stop did not return while the flow's stop was held.")
    } finally {
      releaseStop.countDown()
      awaitReport(graphExecution.awaitCompletion())
    }
    assert(stopError.get() == null, s"The stop failed: ${stopError.get()}")
    assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
  }

  test("the scheduler reports only after a flow's stop returns") {
    val stopEntered = new CountDownLatch(1)
    val releaseStop = new CountDownLatch(1)
    val flows = TrieMap[String, FakeFlow]()
    @volatile var stopReturned = false
    @volatile var stopReturnedAtReport: Option[Boolean] = None
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        uniqueTable("held_stop"),
        query = Option(dfFlowFunc(spark.readStream.format("rate").load())))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = _ => stopReturnedAtReport = Some(stopReturned)) {
      override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
        val execution = new FakeFlow(flow.identifier, updateContext, onStop = () => {
          stopEntered.countDown()
          ExecutionTest.awaitRelease(releaseStop, "The flow's stop hold")
        }) {
          override def stop(): Unit = {
            super.stop()
            stopReturned = true
          }
        }
        flows(flow.identifier.table) = execution
        updateContext.flowProgressEventLogger.recordStart(execution)
        execution.executeAsync()
        flowExecutions.put(flow.identifier, execution)
        execution
      }
    }
    graphExecution.start()
    awaitCondition("The flow never started.")(flows.contains(uniqueTable("held_stop")))
    graphExecution.stop()
    assert(stopEntered.await(60, TimeUnit.SECONDS), "The flow's stop was never entered.")
    releaseStop.countDown()
    awaitReport(graphExecution.awaitCompletion())
    assert(
      stopReturnedAtReport == Some(true),
      "The run reported while its flow's stop was still running.")
  }

  test("runPipeline returns after a stop once the flows have stopped and the run is CANCELED") {
    // The flow's start is held at its STARTING event, before the flow runs, so no flow stop is in
    // progress while the run is held. The test requests the stop only once runPipeline is in its
    // report wait, and then holds the run past the termination timeout. A wait bounded by that
    // timeout returns while the run is still held. The micro-batch is held by the gate, so the
    // query cannot finish on its own before the stop reaches it.
    resetGate()
    val input = newStreamingInput()
    val startHeld = new CountDownLatch(1)
    val releaseStart = new CountDownLatch(1)
    val reportWaitEntered = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        uniqueTable("held_stream"),
        query = Option(dfFlowFunc(input.toDF().filter(blockingUdf(col("value"))))))
    }
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      // The hold sits in the logger, before STARTING is recorded, so no callback blocks.
      override lazy val flowProgressEventLogger: FlowProgressEventLogger =
        new FlowProgressEventLogger(eventCallback = eventCallback) {
          override def recordStart(flowExecution: FlowExecution): Unit = {
            startHeld.countDown()
            ExecutionTest.awaitRelease(releaseStart, "The start hold")
            super.recordStart(flowExecution)
          }
        }
      // Counts the caller's entry into its report wait, before the wait starts.
      override val pipelineExecution: PipelineExecution = new PipelineExecution(this) {
        override private[sql] def awaitCompletion(): Unit = {
          reportWaitEntered.countDown()
          super.awaitCompletion()
        }
      }
    }
    @volatile var eventsAtReturn: Seq[PipelineEvent] = Nil
    @volatile var streamsActiveAtReturn = true
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "500") {
      val (runner, runError) = runInThread {
        updateContext.pipelineExecution.runPipeline()
        eventsAtReturn = updateContext.eventBuffer.getEvents
        streamsActiveAtReturn = spark.streams.active.nonEmpty
      }
      try {
        assert(startHeld.await(60, TimeUnit.SECONDS), "The flow's start was never reached.")
        assert(
          reportWaitEntered.await(60, TimeUnit.SECONDS),
          "runPipeline never entered its report wait.")
        updateContext.pipelineExecution.requestStop()
        // The run stays held in its start, so runPipeline must still be waiting for its report.
        runner.join(2 * 1000)
        assert(runner.isAlive, "runPipeline returned before the run reported.")
      } finally {
        releaseStart.countDown()
        runner.join(60 * 1000)
        releaseGate()
      }
      assert(!runner.isAlive, "runPipeline did not return after the stop.")
      assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
    }
    val heldStream = fullyQualifiedIdentifier(uniqueTable("held_stream")).unquotedString
    assertTerminalEvents(eventsAtReturn, Seq(heldStream))
    assert(
      eventsAtReturn.exists(_.details == FlowProgress(FlowStatus.STOPPED)),
      "runPipeline returned before the flow's stop was reported.")
    assert(
      eventsAtReturn.exists(_.details == RunProgress(RunState.CANCELED)),
      "The run did not end CANCELED.")
    assert(!streamsActiveAtReturn, "runPipeline returned while the stream was active.")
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
        streamingPipeline(input, uniqueTable(s"${kind}_stream")).toDataflowGraph,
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
        stopAndAwait(updateContext)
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
      streamingPipeline(input, uniqueTable("blocked_stream")).toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        if (event.details == RunProgress(RunState.CANCELED)) throw canceledError
      }
    }
    @volatile var streamsActiveAtReturn = true
    @volatile var callerInterruptKept = false
    val (runner, runError) = runInThread {
      try updateContext.pipelineExecution.runPipeline()
      finally {
        streamsActiveAtReturn = spark.streams.active.nonEmpty
        callerInterruptKept = Thread.currentThread().isInterrupted
      }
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
      // The stream's STOPPED is recorded before the run's CANCELED event.
      val statusesAtCanceled = progressAtTerminal(updateContext, uniqueTable("blocked_stream"))
      assert(statusesAtCanceled.contains(FlowStatus.STOPPED), s"At CANCELED: $statusesAtCanceled.")
      assertTerminalEvents(
        updateContext.eventBuffer.getEvents,
        flowsNamed(uniqueTable("blocked_stream")))
      assert(!streamsActiveAtReturn, "runPipeline returned while the stream was active.")
      assert(callerInterruptKept, "runPipeline cleared the interrupt of its caller.")
    } finally {
      releaseGate()
      runner.join(60 * 1000)
    }
  }

  /**
   * A flow whose plan is built only when resolution reaches it, so that a test can hold setup at
   * that point. Setup has not changed any table or checkpoint by then.
   */
  private def heldFlowFunc(hold: () => Unit, input: MemoryStream[Long]): FlowFunction = {
    FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
      hold()
      input.toDF().filter(blockingUdf(col("value"))).logicalPlan
    }
  }

  private def flowStatuses(updateContext: TestPipelineUpdateContext): Seq[FlowStatus] = {
    updateContext.eventBuffer.getEvents.map(_.details).collect {
      case FlowProgress(status) => status
    }
  }

  test("a stop before the run starts ends it as CANCELED before any flow starts") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, uniqueTable("blocked_stream")).toDataflowGraph,
      storageRoot)

    updateContext.pipelineExecution.requestStop()
    updateContext.pipelineExecution.runPipeline()

    assert(runStates(updateContext) == Seq(RunState.CANCELED))
    assert(flowStatuses(updateContext).isEmpty, "A flow was recorded.")
    assert(spark.streams.active.isEmpty, "A stream started.")
  }

  test("a stop during setup is observed at a safe point, and the run ends as CANCELED") {
    resetGate()
    val input = newStreamingInput()
    val setupEntered = new CountDownLatch(1)
    val releaseSetup = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        uniqueTable("blocked_stream"),
        query = Option(heldFlowFunc(
          () => {
            setupEntered.countDown()
            ExecutionTest.awaitRelease(releaseSetup, "The setup hold")
            ()
          },
          input)))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val (runner, runError) = runInThread(updateContext.pipelineExecution.runPipeline())
    try {
      assert(setupEntered.await(60, TimeUnit.SECONDS), "Setup never reached the flow.")
      updateContext.pipelineExecution.requestStop()

      releaseSetup.countDown()
      runner.join(60 * 1000)
      assert(!runner.isAlive, "The run did not return.")
      assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
      assert(runStates(updateContext) == Seq(RunState.CANCELED))
      assert(flowStatuses(updateContext).isEmpty, "A flow was recorded.")
      assert(spark.streams.active.isEmpty, "A stream started.")
    } finally {
      releaseSetup.countDown()
      releaseGate()
      runner.join(60 * 1000)
    }
  }

  test("a stop after the graph is published is observed before any flow starts") {
    resetGate()
    val input = newStreamingInput()
    val startEntered = new CountDownLatch(1)
    val releaseStart = new CountDownLatch(1)
    val updateContext = new TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, uniqueTable("blocked_stream")).toDataflowGraph,
      storageRoot) {
      override lazy val flowProgressEventLogger: FlowProgressEventLogger =
        new FlowProgressEventLogger(eventCallback = eventCallback) {
          // Held once, in start(), after the graph is published and before its control thread runs.
          override def recordQueued(flow: ResolvedFlow): Unit = {
            if (startEntered.getCount > 0) {
              startEntered.countDown()
              ExecutionTest.awaitRelease(releaseStart, "The start hold")
            }
            super.recordQueued(flow)
          }
        }
    }
    val (runner, runError) = runInThread(updateContext.pipelineExecution.runPipeline())
    try {
      assert(startEntered.await(60, TimeUnit.SECONDS), "The run never reached start().")
      updateContext.pipelineExecution.requestStop()

      releaseStart.countDown()
      runner.join(60 * 1000)
      assert(!runner.isAlive, "The run did not return.")
      assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
      assert(runStates(updateContext) == Seq(RunState.CANCELED))
      val started = flowStatuses(updateContext).filter { status =>
        status == FlowStatus.STARTING || status == FlowStatus.RUNNING
      }
      assert(started.isEmpty, s"A flow started: $started")
      val queuedStatuses = progressOf(updateContext, uniqueTable("blocked_stream"))
      assert(
        queuedStatuses.contains(FlowStatus.SKIPPED),
        s"The stop did not skip the queued flow: $queuedStatuses.")
      assert(spark.streams.active.isEmpty, "A stream started.")
    } finally {
      releaseStart.countDown()
      releaseGate()
      runner.join(60 * 1000)
    }
  }

  test("a stop after the run is done leaves its outcome unchanged") {
    val updateContext = TestPipelineUpdateContext(
      spark,
      new TestGraphRegistrationContext(spark) {
        registerMaterializedView(
          uniqueTable("from_range"),
          query = dfFlowFunc(spark.range(3).toDF()))
      }.toDataflowGraph,
      storageRoot)
    updateContext.pipelineExecution.runPipeline()

    stopAndAwait(updateContext)

    assert(runStates(updateContext) == Seq(RunState.COMPLETED))
  }

  test("a stop during a failed run's wind-down leaves its outcome FAILED") {
    val stopEntered = new CountDownLatch(1)
    val releaseStop = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        uniqueTable("held_stream"),
        query = Option(dfFlowFunc(spark.readStream.format("rate").load())))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flows = TrieMap[String, FakeFlow]()
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
      override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
        val execution = new FakeFlow(flow.identifier, updateContext, onStop = () => {
          stopEntered.countDown()
          ExecutionTest.awaitRelease(releaseStop, "The flow's stop hold")
        })
        flows(flow.identifier.table) = execution
        updateContext.flowProgressEventLogger.recordStart(execution)
        execution.executeAsync()
        flowExecutions.put(flow.identifier, execution)
        execution
      }
    }
    // A negative poll interval fails the scheduler's loop after it starts the flow, so the run
    // winds down with its outcome already decided as FAILED.
    withSQLConf(SQLConf.PIPELINES_STREAM_STATE_POLLING_INTERVAL.key -> "-1") {
      try {
        graphExecution.start()
        assert(stopEntered.await(60, TimeUnit.SECONDS), "The wind-down never stopped the flow.")
        // The stop arrives while the wind-down holds the flow's stop.
        graphExecution.stop()
        releaseStop.countDown()
        awaitReport(graphExecution.awaitCompletion())
      } finally {
        releaseStop.countDown()
      }
    }
    assert(terminalReasons == Seq(UnexpectedRunFailure()), s"The run reported $terminalReasons.")
    assert(
      graphExecution.getRunTerminationReason == UnexpectedRunFailure(),
      s"The run's termination reason is ${graphExecution.getRunTerminationReason}.")
  }

  /** A logger whose queueing fails, so a run's graph is published and then its start fails. */
  test("a setup failure after a stop is requested reports CANCELED") {
    resetGate()
    val setupEntered = new CountDownLatch(1)
    val releaseSetup = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        uniqueTable("failing_stream"),
        query = Option(FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
          setupEntered.countDown()
          ExecutionTest.awaitRelease(releaseSetup, "The setup hold")
          throw new IllegalStateException("The flow failed to analyze.")
        }))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val (runner, runError) = runInThread(updateContext.pipelineExecution.runPipeline())
    try {
      assert(setupEntered.await(60, TimeUnit.SECONDS), "Setup never reached the flow.")
      updateContext.pipelineExecution.requestStop()

      releaseSetup.countDown()
      runner.join(60 * 1000)
      assert(!runner.isAlive, "The run did not return.")
      assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
      assert(runStates(updateContext) == Seq(RunState.CANCELED), s"${runStates(updateContext)}")
    } finally {
      releaseSetup.countDown()
      releaseGate()
      runner.join(60 * 1000)
    }
  }

  test("a fatal error in setup with a pending stop reports FAILED with its cause") {
    resetGate()
    val setupEntered = new CountDownLatch(1)
    val releaseSetup = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        uniqueTable("fatal_setup_table"),
        query = Option(FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
          setupEntered.countDown()
          releaseSetup.await(60, TimeUnit.SECONDS)
          // scalastyle:off throwerror
          throw new InternalError("The flow failed to analyze.")
          // scalastyle:on throwerror
        }))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val (runner, runError) = runInThread(updateContext.pipelineExecution.runPipeline())
    try {
      assert(setupEntered.await(60, TimeUnit.SECONDS), "Setup never reached the flow.")
      // The stop is pending when the fatal error is raised, so it must not turn the run CANCELED.
      updateContext.pipelineExecution.requestStop()
      releaseSetup.countDown()
      runner.join(60 * 1000)
      assert(!runner.isAlive, "The run did not return.")
      assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
      assert(runStates(updateContext) == Seq(RunState.FAILED), s"${runStates(updateContext)}")
      val failed = updateContext.eventBuffer.getEvents.filter(
        _.details == RunProgress(RunState.FAILED))
      assert(
        failed.exists(_.error.exists(_.isInstanceOf[InternalError])),
        s"The FAILED event lost its cause: ${failed.map(_.error)}.")
    } finally {
      releaseSetup.countDown()
      releaseGate()
      runner.join(60 * 1000)
    }
  }

  test("a stop before a checkpoint reset leaves the checkpoints and tables unchanged") {
    resetGate()
    releaseGate()
    val input = newStreamingInput()
    val resolving = new CountDownLatch(1)
    val releaseResolution = new CountDownLatch(1)
    @volatile var holdResolution = false
    def pipeline: DataflowGraph = {
      val context = new TestGraphRegistrationContext(spark) {
        registerTable(
          uniqueTable("resolution_held_stream"),
          query = Option(FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
            if (holdResolution) {
              resolving.countDown()
              ExecutionTest.awaitRelease(releaseResolution, "The resolution hold")
            }
            input.toDF().logicalPlan
          })
        )
      }
      context.toDataflowGraph
    }
    val root = Files.createTempDirectory("resolution-stop-checkpoints").toFile.getCanonicalPath
    val tableName = fullyQualifiedIdentifier(uniqueTable("resolution_held_stream")).quotedString
    // A first run that completes, so that a full refresh has a checkpoint to roll and rows to lose.
    val firstRun = TestPipelineUpdateContext(spark, pipeline, root)
    firstRun.pipelineExecution.runPipeline()
    assert(runStates(firstRun) == Seq(RunState.COMPLETED), s"${runStates(firstRun)}")
    val rows = spark.table(tableName).count()
    assert(rows > 0L, "The first run wrote no rows.")
    val checkpoints = checkpointPaths(root)
    assert(checkpoints.nonEmpty, "The first run created no checkpoint.")

    holdResolution = true
    try {
      val fullRefresh = TestPipelineUpdateContext(
        spark, pipeline, root, fullRefreshTables = AllTables)
      val (runner, runError) = runInThread(fullRefresh.pipelineExecution.runPipeline())
      try {
        assert(resolving.await(60, TimeUnit.SECONDS), "Resolution never reached the flow.")
        fullRefresh.pipelineExecution.requestStop()

        releaseResolution.countDown()
        runner.join(60 * 1000)
        assert(!runner.isAlive, "The run did not return.")
        assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
        assert(runStates(fullRefresh) == Seq(RunState.CANCELED), s"${runStates(fullRefresh)}")
        // The stop was observed before the reset, so no checkpoint was rolled and no table was
        // truncated.
        assert(checkpointPaths(root) == checkpoints, "The stop rolled a checkpoint.")
        assert(spark.table(tableName).count() == rows, "The stop changed the table.")
      } finally {
        releaseResolution.countDown()
        runner.join(60 * 1000)
      }
    } finally {
      holdResolution = false
    }
  }

  test("a stop during a checkpoint reset waits for the tables to be materialized") {
    resetGate()
    releaseGate()
    val input = newStreamingInput()
    def pipeline: DataflowGraph =
      streamingPipeline(input, uniqueTable("held_stream")).toDataflowGraph
    val root = Files.createTempDirectory("held-checkpoints").toFile.getCanonicalPath
    val tableName = fullyQualifiedIdentifier(uniqueTable("held_stream")).quotedString
    spark.conf.set("fs.file.impl", classOf[HoldingLocalFileSystem].getName)
    spark.conf.set("fs.file.impl.disable.cache", "true")
    try {
      // A first run that completes, so that the full refresh has a checkpoint to roll.
      val firstRun = TestPipelineUpdateContext(spark, pipeline, root)
      firstRun.pipelineExecution.runPipeline()
      assert(runStates(firstRun) == Seq(RunState.COMPLETED))
      assert(spark.table(tableName).count() > 0L, "The first run wrote no rows.")

      val checkpointEntered = new CountDownLatch(1)
      val releaseCheckpoint = new CountDownLatch(1)
      PipelineRunStopSuite.holdCheckpointMkdirs = Some((checkpointEntered, releaseCheckpoint))
      val fullRefresh = TestPipelineUpdateContext(
        spark, pipeline, root, fullRefreshTables = AllTables)
      val (runner, runError) = runInThread(fullRefresh.pipelineExecution.runPipeline())
      try {
        assert(
          checkpointEntered.await(60, TimeUnit.SECONDS),
          "The full refresh never reset a checkpoint.")
        fullRefresh.pipelineExecution.requestStop()

        releaseCheckpoint.countDown()
        runner.join(60 * 1000)
        assert(!runner.isAlive, "The run did not return.")
        assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
        assert(runStates(fullRefresh) == Seq(RunState.CANCELED))
        // The run was canceled in setup, so no graph was published. Without the check after
        // materialization, one would be.
        assert(fullRefresh.pipelineExecution.graphExecution.isEmpty, "A graph was published.")
        // The full refresh truncated the table after its reset, so setup finished before the run
        // was canceled.
        assert(spark.table(tableName).count() == 0L, "The table was not materialized.")
        val started = flowStatuses(fullRefresh).filter { status =>
          status == FlowStatus.STARTING || status == FlowStatus.RUNNING
        }
        assert(started.isEmpty, s"A flow started: $started")
      } finally {
        releaseCheckpoint.countDown()
        PipelineRunStopSuite.holdCheckpointMkdirs = None
        runner.join(60 * 1000)
      }
    } finally {
      spark.conf.unset("fs.file.impl")
      spark.conf.unset("fs.file.impl.disable.cache")
      PipelineRunStopSuite.holdCheckpointMkdirs = None
    }
  }

  test("an interrupt during resolution ends the run as CANCELED with no flow events") {
    resetGate()
    // Each held task is confirmed in flight before the interrupt, so the interrupt meets every one.
    val taskCount = 2
    val started = Seq.fill(taskCount)(new CountDownLatch(1))
    val completed = Seq.fill(taskCount)(new CountDownLatch(1))
    val interrupted = new AtomicInteger()
    val releaseResolution = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      (0 until taskCount).foreach { i =>
        registerTable(
          uniqueTable(s"held_table_$i"),
          query = Option(FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
            started(i).countDown()
            try ExecutionTest.awaitRelease(releaseResolution, "The resolution hold")
            catch { case _: InterruptedException => interrupted.incrementAndGet() }
            completed(i).countDown()
            spark.range(1).logicalPlan
          }))
      }
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val (runner, runError) = runInThread(updateContext.pipelineExecution.runPipeline())
    try {
      started.foreach { latch =>
        assert(latch.await(60, TimeUnit.SECONDS), "A resolution task never started.")
      }
      runner.interrupt()
      // The run must not wait for the held tasks, which are released only after this check.
      runner.join(10 * 1000)
      assert(!runner.isAlive, "runPipeline waited for a held resolution task.")
      assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
      assert(runStates(updateContext) == Seq(RunState.CANCELED), s"${runStates(updateContext)}")
      assert(flowStatuses(updateContext).isEmpty, "A flow was recorded.")
    } finally {
      releaseResolution.countDown()
      runner.join(60 * 1000)
    }
    // Each held task ends after its release, and none was interrupted.
    completed.foreach { latch =>
      assert(latch.await(60, TimeUnit.SECONDS), "A held resolution task did not complete.")
    }
    assert(interrupted.get == 0, s"The interrupt reached ${interrupted.get} held resolution tasks.")
  }

  test("an interrupted resolution visits no flow after the interrupt") {
    // A flow's task runs inside its submission on the caller's thread, so the interrupt that the
    // first flow raises is seen by the loop's next check, before a second flow is submitted.
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      (1 to 3).foreach { i =>
        registerMaterializedView(
          uniqueTable(s"visited_$i"),
          query = dfFlowFunc(spark.range(1).toDF()))
      }
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val resolved = initializeGraph(updateContext)
    val flowsVisited = new AtomicInteger()
    val transformer = new DataflowGraphTransformer(resolved)
    try {
      val thrown = intercept[InterruptedException] {
        transformer.transformDownNodes(
          (node, _) => {
            node match {
              case _: ResolvedFlow =>
                flowsVisited.incrementAndGet()
                Thread.currentThread().interrupt()
              case _ =>
            }
            Seq(node)
          },
          disableParallelism = true)
      }
      assert(thrown != null, "The interrupted resolution did not end.")
      assert(
        flowsVisited.get == 1,
        s"The resolution visited ${flowsVisited.get} flows after its caller was interrupted.")
    } finally {
      Thread.interrupted()
      transformer.close()
    }
  }

  test("a dry run stopped during resolution reports CANCELED once resolution ends") {
    resetGate()
    val input = newStreamingInput()
    val resolutionEntered = new CountDownLatch(1)
    val releaseResolution = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        uniqueTable("blocked_stream"),
        query = Option(heldFlowFunc(
          () => {
            resolutionEntered.countDown()
            ExecutionTest.awaitRelease(releaseResolution, "The resolution hold")
            ()
          },
          input)))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val (dryRunner, dryRunError) = runInThread(updateContext.pipelineExecution.dryRunPipeline())
    try {
      assert(resolutionEntered.await(60, TimeUnit.SECONDS), "Resolution never reached the flow.")
      updateContext.pipelineExecution.requestStop()

      releaseResolution.countDown()
      dryRunner.join(60 * 1000)
      assert(!dryRunner.isAlive, "The run did not return.")
      assert(dryRunError.get() == null, s"dryRunPipeline failed: ${dryRunError.get()}")
      assert(runStates(updateContext) == Seq(RunState.CANCELED))
    } finally {
      releaseResolution.countDown()
      releaseGate()
      dryRunner.join(60 * 1000)
    }
  }

  test("an exception the CANCELED callback throws reaches the caller of startPipeline") {
    resetGate()
    val input = newStreamingInput()
    val canceledError = new RuntimeException("The run was canceled.")
    val updateContext = new TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, uniqueTable("blocked_stream")).toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        if (event.details == RunProgress(RunState.CANCELED)) throw canceledError
      }
    }

    updateContext.pipelineExecution.requestStop()
    val thrown = intercept[RuntimeException](updateContext.pipelineExecution.startPipeline())

    assert(thrown eq canceledError)
    assert(runStates(updateContext) == Seq(RunState.CANCELED))
    assert(spark.streams.active.isEmpty, "A stream started.")
  }

  test("a pending interrupt of the caller ends the run as CANCELED at the next stage") {
    resetGate()
    val input = newStreamingInput()
    val resolutions = new AtomicInteger()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        uniqueTable("blocked_stream"),
        query = Option(FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
          resolutions.incrementAndGet()
          input.toDF().filter(blockingUdf(col("value"))).logicalPlan
        }))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)

    Thread.currentThread().interrupt()
    try {
      updateContext.pipelineExecution.runPipeline()
      assert(Thread.currentThread().isInterrupted, "The caller's interrupt was cleared.")
    } finally {
      Thread.interrupted()
    }
    assert(runStates(updateContext) == Seq(RunState.CANCELED))
    // The stage that would resolve the graph never started.
    assert(resolutions.get() == 0, "The graph was resolved after the interrupt.")
    assert(flowStatuses(updateContext).isEmpty, "A flow was recorded.")
    assert(spark.streams.active.isEmpty, "A stream started.")
  }

  test("a checkpoint reset's interrupt-type I/O error, with no caller interrupt, fails the run") {
    resetGate()
    releaseGate()
    val input = newStreamingInput()
    def pipeline: DataflowGraph =
      streamingPipeline(input, uniqueTable("held_stream")).toDataflowGraph
    val root = Files.createTempDirectory("reset-io-interrupt-checkpoints").toFile.getCanonicalPath
    val tableName = fullyQualifiedIdentifier(uniqueTable("held_stream")).quotedString
    spark.conf.set("fs.file.impl", classOf[HoldingLocalFileSystem].getName)
    spark.conf.set("fs.file.impl.disable.cache", "true")
    try {
      // A first run that completes, so that the full refresh has a checkpoint to roll.
      val firstRun = TestPipelineUpdateContext(spark, pipeline, root)
      firstRun.pipelineExecution.runPipeline()
      assert(runStates(firstRun) == Seq(RunState.COMPLETED))
      assert(spark.table(tableName).count() > 0L, "The first run wrote no rows.")

      // The reset's checkpoint directory fails with an I/O error that reports an interrupt, and
      // nothing interrupts the caller, so the error is an ordinary failure, not an interrupt.
      PipelineRunStopSuite.failCheckpointMkdirsWithInterruptedIO = true
      val fullRefresh = TestPipelineUpdateContext(
        spark, pipeline, root, fullRefreshTables = AllTables)
      fullRefresh.pipelineExecution.runPipeline()
      assert(
        runStates(fullRefresh) == Seq(RunState.FAILED),
        s"The reset's I/O error reported ${runStates(fullRefresh)}.")
      assert(!Thread.currentThread().isInterrupted, "The reset's I/O error interrupted the caller.")
      assert(spark.table(tableName).count() > 0L, "The failed reset truncated the table.")
      val started = flowStatuses(fullRefresh).filter { status =>
        status == FlowStatus.STARTING || status == FlowStatus.RUNNING
      }
      assert(started.isEmpty, s"A flow started: $started")
    } finally {
      PipelineRunStopSuite.failCheckpointMkdirsWithInterruptedIO = false
      spark.conf.unset("fs.file.impl")
      spark.conf.unset("fs.file.impl.disable.cache")
    }
  }

  test("an interrupt reaching the caller's checkpoint reset ends the run as CANCELED") {
    // The reset runs on the caller's thread, so each step below is taken on the caller there.
    resetGate()
    releaseGate()
    val input = newStreamingInput()
    def pipeline: DataflowGraph =
      streamingPipeline(input, uniqueTable("held_stream")).toDataflowGraph
    val root =
      Files.createTempDirectory("reset-caller-interrupt-checkpoints").toFile.getCanonicalPath
    spark.conf.set("fs.file.impl", classOf[HoldingLocalFileSystem].getName)
    spark.conf.set("fs.file.impl.disable.cache", "true")
    try {
      // A first run that completes, so that the full refresh has a checkpoint to roll.
      val firstRun = TestPipelineUpdateContext(spark, pipeline, root)
      firstRun.pipelineExecution.runPipeline()
      assert(runStates(firstRun) == Seq(RunState.COMPLETED))

      Seq[(String, () => Unit)](
        // An interrupt-type error other than InterruptedException, thrown with the flag set.
        "a flagged interrupt-type error" -> { () =>
          Thread.currentThread().interrupt()
          throw new ClosedByInterruptException()
        },
        // An InterruptedException that reaches the caller with its flag cleared.
        "an InterruptedException with its flag cleared" -> { () =>
          Thread.interrupted()
          throw new InterruptedException("The caller was interrupted.")
        }
      ).foreach { case (kind, step) =>
        PipelineRunStopSuite.checkpointMkdirsStep = Some(step)
        val fullRefresh =
          TestPipelineUpdateContext(spark, pipeline, root, fullRefreshTables = AllTables)
        try {
          fullRefresh.pipelineExecution.runPipeline()
          assert(
            runStates(fullRefresh) == Seq(RunState.CANCELED),
            s"$kind reported ${runStates(fullRefresh)}.")
          assert(
            PipelineRunStopSuite.checkpointMkdirsStep.isEmpty,
            s"$kind never reached the reset.")
        } finally {
          Thread.interrupted()
          PipelineRunStopSuite.checkpointMkdirsStep = None
        }
      }
    } finally {
      spark.conf.unset("fs.file.impl")
      spark.conf.unset("fs.file.impl.disable.cache")
      PipelineRunStopSuite.checkpointMkdirsStep = None
    }
  }

  test("a caller's interrupt cuts a full refresh's reset short without waiting for it") {
    resetGate()
    releaseGate()
    val input = newStreamingInput()
    def pipeline: DataflowGraph =
      streamingPipeline(input, uniqueTable("held_stream")).toDataflowGraph
    val root = Files.createTempDirectory("cut-short-checkpoints").toFile.getCanonicalPath
    val tableName = fullyQualifiedIdentifier(uniqueTable("held_stream")).quotedString
    spark.conf.set("fs.file.impl", classOf[HoldingLocalFileSystem].getName)
    spark.conf.set("fs.file.impl.disable.cache", "true")
    try {
      // A first run that completes, so that the full refresh has rows to truncate.
      val firstRun = TestPipelineUpdateContext(spark, pipeline, root)
      firstRun.pipelineExecution.runPipeline()
      assert(runStates(firstRun) == Seq(RunState.COMPLETED))
      assert(spark.table(tableName).count() > 0L, "The first run wrote no rows.")

      val checkpointEntered = new CountDownLatch(1)
      val releaseCheckpoint = new CountDownLatch(1)
      PipelineRunStopSuite.holdCheckpointMkdirs = Some((checkpointEntered, releaseCheckpoint))
      val fullRefresh =
        TestPipelineUpdateContext(spark, pipeline, root, fullRefreshTables = AllTables)
      val (runner, runError) = runInThread(fullRefresh.pipelineExecution.runPipeline())
      try {
        assert(
          checkpointEntered.await(60, TimeUnit.SECONDS),
          "The full refresh never reset a checkpoint.")
        // The reset is still held, so the run must end from the interrupt alone.
        runner.interrupt()
        runner.join(60 * 1000)
        assert(!runner.isAlive, "The run waited for the held reset.")
        assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
        assert(runStates(fullRefresh) == Seq(RunState.CANCELED))
        // The reset never reached the truncation, so the first run's rows remain.
        assert(spark.table(tableName).count() > 0L, "The full refresh truncated the table.")
      } finally {
        releaseCheckpoint.countDown()
        PipelineRunStopSuite.holdCheckpointMkdirs = None
        runner.join(60 * 1000)
      }
    } finally {
      spark.conf.unset("fs.file.impl")
      spark.conf.unset("fs.file.impl.disable.cache")
      PipelineRunStopSuite.holdCheckpointMkdirs = None
    }
  }

  test("a stop reaches every running flow when more flows run than the default limit") {
    // Every flow is running when the stop arrives. Each flow's stop is held until the test
    // releases it, so every stop must start while the others are held.
    val flowCount = 17
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      (1 to flowCount).foreach { i =>
        registerMaterializedView(s"blocked_mv_$i", query = dfFlowFunc(spark.range(1).toDF()))
      }
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val stopsEntered = new CountDownLatch(flowCount)
    val releaseStops = new CountDownLatch(1)
    val flows = TrieMap[String, FakeFlow]()
    withSQLConf(SQLConf.PIPELINES_MAX_CONCURRENT_FLOWS.key -> (flowCount + 3).toString) {
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext) {
        override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
          val execution = new FakeFlow(flow.identifier, updateContext, onStop = () => {
            stopsEntered.countDown()
            ExecutionTest.awaitRelease(releaseStops, "The stop hold")
          })
          flows(flow.identifier.table) = execution
          updateContext.flowProgressEventLogger.recordStart(execution)
          execution.executeAsync()
          flowExecutions.put(flow.identifier, execution)
          execution
        }
      }
      try {
        graphExecution.start()
        awaitCondition("The flows did not all run.")((1 to flowCount).forall { i =>
          graphExecution.pipelineState(fullyQualifiedIdentifier(s"blocked_mv_$i")) ==
            StreamState.RUNNING
        })
        graphExecution.stop()
        assert(
          stopsEntered.await(30, TimeUnit.SECONDS),
          s"Only ${flowCount - stopsEntered.getCount} of $flowCount stops started while the " +
          "others were held.")
        releaseStops.countDown()
        awaitReport(graphExecution.awaitCompletion())
        (1 to flowCount).foreach { i =>
          assert(
            progressOf(updateContext, s"blocked_mv_$i") ==
              Seq(FlowStatus.QUEUED, FlowStatus.PLANNING, FlowStatus.STARTING, FlowStatus.STOPPED),
            s"Flow $i recorded ${progressOf(updateContext, s"blocked_mv_$i")}.")
        }
      } finally {
        releaseStops.countDown()
        graphExecution.stop()
      }
    }
  }

  test("a stop after a flow fails while another flow runs reports CANCELED") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(uniqueTable("failed_mv"), query = dfFlowFunc(spark.range(1).toDF()))
      registerMaterializedView(uniqueTable("held_mv"), query = dfFlowFunc(spark.range(1).toDF()))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flows = TrieMap[String, FakeFlow]()
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    withSQLConf(SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "0") {
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext,
        onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
        override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
          val execution = new FakeFlow(flow.identifier, updateContext)
          flows(flow.identifier.table) = execution
          updateContext.flowProgressEventLogger.recordStart(execution)
          execution.executeAsync()
          flowExecutions.put(flow.identifier, execution)
          execution
        }
      }
      graphExecution.start()
      awaitCondition("The flows never started.")(
        flows.contains(uniqueTable("failed_mv")) && flows.contains(uniqueTable("held_mv")))
      flows(uniqueTable("failed_mv")).fail(new RuntimeException("The flow failed."))
      awaitCondition("The failure was never recorded.")(
        progressOf(updateContext, uniqueTable("failed_mv")) ==
          Seq(FlowStatus.QUEUED, FlowStatus.PLANNING, FlowStatus.STARTING, FlowStatus.FAILED))
      stopAndAwait(graphExecution)
    }
    assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
    assert(
      progressOf(updateContext, uniqueTable("failed_mv")) ==
        Seq(FlowStatus.QUEUED, FlowStatus.PLANNING, FlowStatus.STARTING, FlowStatus.FAILED),
      s"The failed flow's events were ${progressOf(updateContext, uniqueTable("failed_mv"))}.")
    assert(
      progressOf(updateContext, uniqueTable("held_mv")) ==
        Seq(FlowStatus.QUEUED, FlowStatus.PLANNING, FlowStatus.STARTING, FlowStatus.STOPPED),
      s"The held flow's events were ${progressOf(updateContext, uniqueTable("held_mv"))}.")
  }

  test("an interrupt of a resolution thread, not the caller, ends the run as FAILED") {
    // Flows are resolved on other threads, so this interrupt is one a resolution thread raised.
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        uniqueTable("resolution_interrupted"),
        query = Option(FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
          throw new InterruptedException("A resolution thread was interrupted.")
        }))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    updateContext.pipelineExecution.runPipeline()
    assert(runStates(updateContext) == Seq(RunState.FAILED), s"${runStates(updateContext)}")
    assert(!Thread.currentThread().isInterrupted, "The caller was interrupted.")
  }

  /** The statuses of one flow, in the order its events were recorded. */
  private def progressOf(
      updateContext: TestPipelineUpdateContext,
      name: String): Seq[FlowStatus] = {
    val flowName = fullyQualifiedIdentifier(name).unquotedString
    updateContext.eventBuffer.getEvents
      .filter(_.origin.flowName.contains(flowName))
      .map(_.details)
      .collect { case FlowProgress(status) => status }
  }

  /** A flow's statuses as of the run's terminal event. */
  private def progressAtTerminal(
      updateContext: TestPipelineUpdateContext,
      name: String): Seq[FlowStatus] = {
    val events = updateContext.eventBuffer.getEventsAtTerminal
    assert(events.isDefined, "The run reported no terminal event.")
    events.get
      .filter(_.origin.flowName.contains(fullyQualifiedIdentifier(name).unquotedString))
      .map(_.details)
      .collect { case FlowProgress(status) => status }
  }

  /** The names of the named flows as the event log records them. */
  private def flowsNamed(names: String*): Seq[String] =
    names.map(name => fullyQualifiedIdentifier(name).unquotedString)

  /** The messages of a flow's SKIPPED events, in order. */
  private def skipMessages(
      updateContext: TestPipelineUpdateContext,
      name: String): Seq[String] = {
    val flowName = fullyQualifiedIdentifier(name).unquotedString
    updateContext.eventBuffer.getEvents
      .filter(_.origin.flowName.contains(flowName))
      .filter(_.details == FlowProgress(FlowStatus.SKIPPED))
      .map(_.message)
  }

  /** The levels of a flow's FAILED events, in order. */
  private def failureLevels(
      updateContext: TestPipelineUpdateContext,
      name: String): Seq[EventLevel] = {
    val flowName = fullyQualifiedIdentifier(name).unquotedString
    updateContext.eventBuffer.getEvents
      .filter { event =>
        event.origin.flowName.contains(flowName) && event.details == FlowProgress(FlowStatus.FAILED)
      }
      .map(_.level)
  }

  /** Whether a flow's FAILED event carries the cause in the chain of its exceptions. */
  test("a retry limit written with surrounding spaces is read as Spark validated it") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        uniqueTable("spaced_mv"),
        query = dfFlowFunc(spark.range(1).toDF()),
        sqlConf = Map(SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> " 1")
      )
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flows = TrieMap[String, FakeFlow]()
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val attempts = new AtomicInteger()
    withSQLConf(
        SQLConf.PIPELINES_WATCHDOG_MIN_RETRY_TIME_IN_SECONDS.key -> "1",
        SQLConf.PIPELINES_WATCHDOG_MAX_RETRY_TIME_IN_SECONDS.key -> "1") {
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext,
        onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
        override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
          // The first attempt fails to start, and the retry reads the retry limit.
          if (attempts.incrementAndGet() == 1) {
            throw new IllegalStateException("The flow failed to start.")
          }
          val execution = new FakeFlow(flow.identifier, updateContext)
          flows(flow.identifier.table) = execution
          updateContext.flowProgressEventLogger.recordStart(execution)
          execution.executeAsync()
          flowExecutions.put(flow.identifier, execution)
          execution
        }
      }
      graphExecution.start()
      awaitCondition("The retry never started.")(flows.contains(uniqueTable("spaced_mv")))
      flows(uniqueTable("spaced_mv")).result.trySuccess(())
      awaitReport(graphExecution.awaitCompletion())
    }
    assert(terminalReasons == Seq(RunCompletion()), s"The run reported $terminalReasons.")
    assert(
      progressOf(updateContext, uniqueTable("spaced_mv")) ==
        Seq(
          FlowStatus.QUEUED, FlowStatus.PLANNING, FlowStatus.FAILED,
          FlowStatus.PLANNING, FlowStatus.STARTING, FlowStatus.COMPLETED),
      s"The flow's events were ${progressOf(updateContext, uniqueTable("spaced_mv"))}.")
  }

  test("an interrupt-type error at a flow's startup fails that attempt, and its retry runs") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        uniqueTable("interrupted_mv"),
        query = dfFlowFunc(spark.range(1).toDF()))
      registerMaterializedView(
        uniqueTable("independent_mv"),
        query = dfFlowFunc(spark.range(1).toDF()))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flows = TrieMap[String, FakeFlow]()
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val attempts = new AtomicInteger()
    withSQLConf(
        SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "2",
        SQLConf.PIPELINES_WATCHDOG_MIN_RETRY_TIME_IN_SECONDS.key -> "1",
        SQLConf.PIPELINES_WATCHDOG_MAX_RETRY_TIME_IN_SECONDS.key -> "1") {
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext,
        onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
        override def planAndStartFlow(flow: ResolvedFlow): FlowExecution = {
          // The first attempt's start is interrupted, and its retry starts.
          if (flow.identifier == fullyQualifiedIdentifier(uniqueTable("interrupted_mv")) &&
              attempts.incrementAndGet() == 1) {
            throw new InterruptedException("The startup was interrupted.")
          }
          val execution = new FakeFlow(flow.identifier, updateContext)
          flows(flow.identifier.table) = execution
          updateContext.flowProgressEventLogger.recordStart(execution)
          execution.executeAsync()
          flowExecutions.put(flow.identifier, execution)
          execution
        }
      }
      graphExecution.start()
      awaitCondition("The flows never started.")(
        flows.contains(uniqueTable("interrupted_mv")) &&
          flows.contains(uniqueTable("independent_mv")))
      flows(uniqueTable("interrupted_mv")).result.trySuccess(())
      flows(uniqueTable("independent_mv")).result.trySuccess(())
      awaitReport(graphExecution.awaitCompletion())
    }
    assert(terminalReasons == Seq(RunCompletion()), s"The run reported $terminalReasons.")
    assert(
      progressOf(updateContext, uniqueTable("interrupted_mv")) ==
        Seq(
          FlowStatus.QUEUED, FlowStatus.PLANNING, FlowStatus.FAILED,
          FlowStatus.PLANNING, FlowStatus.STARTING, FlowStatus.COMPLETED),
      s"The flow's events were ${progressOf(updateContext, uniqueTable("interrupted_mv"))}.")
    assert(
      progressOf(updateContext, uniqueTable("independent_mv")) ==
        Seq(FlowStatus.QUEUED, FlowStatus.PLANNING, FlowStatus.STARTING, FlowStatus.COMPLETED),
      "The independent write did not complete.")
  }

  test("a fatal error at a flow's startup is not retried, and its cause reaches the run") {
    // The graph is resolved before the run. A flow's analysis after that runs at its start, so the
    // error reaches the scheduling thread after the flow's RUNNING event.
    val resolved = new AtomicBoolean(false)
    val attempts = new AtomicInteger()
    // scalastyle:off throwerror
    val fatal = new InternalError("The flow cannot start.")
    // scalastyle:on throwerror
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        uniqueTable("fatal_startup_mv"),
        query = FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
          if (resolved.get()) {
            attempts.incrementAndGet()
            // scalastyle:off throwerror
            throw fatal
            // scalastyle:on throwerror
          }
          spark.range(3).logicalPlan
        })
      // Reads the failed flow, so it is skipped for the upstream failure.
      registerMaterializedView(
        uniqueTable("fatal_startup_reader"),
        query = sqlFlowFunc(spark, s"SELECT * FROM ${uniqueTable("fatal_startup_mv")}"))
      registerMaterializedView(
        uniqueTable("independent_mv"),
        query = dfFlowFunc(spark.range(3).toDF("value")))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val resolvedGraph = initializeGraph(updateContext)
    resolved.set(true)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    withSQLConf(
        SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "2",
        SQLConf.PIPELINES_WATCHDOG_MIN_RETRY_TIME_IN_SECONDS.key -> "1",
        SQLConf.PIPELINES_WATCHDOG_MAX_RETRY_TIME_IN_SECONDS.key -> "1") {
      val graphExecution = new TriggeredGraphExecution(
        resolvedGraph,
        updateContext,
        onCompletion = reason => terminalReasons = terminalReasons :+ reason)
      graphExecution.start()
      awaitReport(graphExecution.awaitCompletion())
    }
    assert(
      terminalReasons.map(_.terminalState) == Seq(RunState.FAILED),
      s"The run reported $terminalReasons.")
    assert(
      terminalReasons.head.cause.contains(fatal),
      s"The run's cause was ${terminalReasons.head.cause}, not the fatal error.")
    assert(attempts.get() == 1, s"The flow was attempted ${attempts.get()} times.")
    val levels = failureLevels(updateContext, uniqueTable("fatal_startup_mv"))
    assert(levels == Seq(EventLevel.ERROR), s"The failed start was logged at $levels.")
    val readerSkips = skipMessages(updateContext, uniqueTable("fatal_startup_reader"))
    assert(
      readerSkips.exists(_.contains("SKIPPED due to upstream failure")),
      s"The reader's SKIPPED messages: $readerSkips")
    assert(
      progressOf(updateContext, uniqueTable("independent_mv")).contains(FlowStatus.COMPLETED),
      "The independent write did not complete.")
  }

  /** Holds the micro-batch at the gate, then fails it while `failTasks` is set. */
  private def gatedFailingUdf = org.apache.spark.sql.functions.udf((_: Long) => {
    PipelineRunStopSuite.entered.countDown()
    ExecutionTest.awaitRelease(PipelineRunStopSuite.gate, "The UDF's gate")
    if (PipelineRunStopSuite.failTasks) throw new IllegalStateException("The task fails.")
    true
  })
}
