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

import java.util.concurrent.{
  ArrayBlockingQueue,
  ConcurrentLinkedQueue,
  CountDownLatch,
  RejectedExecutionException,
  ThreadPoolExecutor,
  TimeUnit,
  TimeoutException
}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.util.Try

import org.scalatest.time.{Seconds, Span}

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.pipelines.common.RunState
import org.apache.spark.sql.pipelines.graph.TriggeredGraphExecution.StreamState
import org.apache.spark.sql.pipelines.logging.{EventLevel, RunProgress}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, TestGraphRegistrationContext}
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
  private def runInThread(body: => Unit): (Thread, AtomicReference[Throwable]) = {
    val error = new AtomicReference[Throwable]()
    val thread = new Thread(() => {
      try body
      catch { case e: Throwable => error.set(e) }
    })
    thread.start()
    (thread, error)
  }

  private def activeQueryFor(flowName: String): Boolean = {
    spark.streams.active.exists(_.name == eventLogName(flowName))
  }

  private def runEvents(updateContext: TestPipelineUpdateContext): Seq[RunState] = {
    updateContext.eventBuffer.getEvents.collect {
      case e if e.details.isInstanceOf[RunProgress] =>
        e.details.asInstanceOf[RunProgress].state
    }
  }

  /** Starts the run, and returns once the flow's blocking UDF has been entered. */
  private def startRunAndWaitForRunning(
      pipelineDef: TestGraphRegistrationContext,
      flowName: String): (TestPipelineUpdateContext, TriggeredGraphExecution) = {
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    updateContext.pipelineExecution.startPipeline()
    val graphExecution = updateContext.pipelineExecution.graphExecution.get
    eventually(timeout(Span(60, Seconds))) {
      assert(
        graphExecution.pipelineState(fullyQualifiedIdentifier(flowName)) == StreamState.RUNNING
      )
    }
    assert(
      PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS),
      "The flow never reached its blocking UDF."
    )
    (updateContext, graphExecution)
  }

  test("stopping a run stops its streaming queries") {
    resetGate()
    val input = newStreamingInput()
    val (_, graphExecution) =
      startRunAndWaitForRunning(streamingPipeline(input, "blocked_stream"), "blocked_stream")
    assert(activeQueryFor("blocked_stream"))

    graphExecution.stop()

    assert(!activeQueryFor("blocked_stream"), "The streaming query of a stopped run is active.")
  }

  test("stopping a run emits exactly one CANCELED run event") {
    resetGate()
    val input = newStreamingInput()
    val (updateContext, graphExecution) =
      startRunAndWaitForRunning(streamingPipeline(input, "blocked_stream"), "blocked_stream")

    graphExecution.stop()

    assert(runEvents(updateContext) == Seq(RunState.CANCELED))
    assertRunProgressEvent(updateContext.eventBuffer, RunState.CANCELED, EventLevel.INFO)
  }

  test("a stop that arrives while a flow is being started does not leave its query running") {
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = streamingPipeline(input, "blocked_stream")
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    val flowStarted = new CountDownLatch(1)
    val stopRequestedWhileStarting = new AtomicBoolean(false)
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = _ => ()) {
      override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
        val started = super.planAndStartFlow(flow)
        flowStarted.countDown()
        // Hold the control thread, with the flow's query started but not yet recorded as running,
        // until a stop has been requested.
        val deadline = System.nanoTime() + 60L * 1000L * 1000L * 1000L
        while (!isStopRequested && System.nanoTime() < deadline) {
          Thread.sleep(10)
        }
        stopRequestedWhileStarting.set(isStopRequested)
        started
      }
    }
    graphExecution.start()
    assert(flowStarted.await(60, TimeUnit.SECONDS), "The flow was never started.")
    val (stopper, stopError) = runInThread(graphExecution.stop())
    stopper.join(60 * 1000)

    assert(!stopper.isAlive, "stop() did not return.")
    assert(stopError.get() == null, s"stop() failed: ${stopError.get()}")
    assert(
      stopRequestedWhileStarting.get(),
      "The stop was not requested while the flow was being started."
    )
    assert(
      !activeQueryFor("blocked_stream"),
      "A query whose flow was being started during stop is still active."
    )
  }

  test("a flow that fails to stop fails the run and is reported to the stop caller") {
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
        throw new IllegalStateException("The flow could not be stopped.")
      }
    }
    graphExecution.start()
    assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS))

    val thrown = intercept[RunTerminationException] {
      graphExecution.stop()
    }

    val expected = FailureStoppingFlow(Seq(fullyQualifiedIdentifier("blocked_stream")))
    assert(thrown.reason == expected, s"The stop caller got ${thrown.reason}.")
    assert(terminalReasons == Seq(expected), s"The terminal event was $terminalReasons.")
  }

  test("a stop whose flow does not stop by the termination timeout fails the run") {
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = streamingPipeline(input, "blocked_stream")
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    // The flow's stop does not return until the test releases this latch.
    val stopHeld = new CountDownLatch(1)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val expected = FailureStoppingFlow(Seq(fullyQualifiedIdentifier("blocked_stream")))
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
      val graphExecution = new TriggeredGraphExecution(
        initializedGraph,
        updateContext,
        onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
        override def stopFlow(pf: FlowExecution): Unit = {
          stopHeld.await(60, TimeUnit.SECONDS)
        }
      }
      try {
        graphExecution.start()
        assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS))

        val thrown = intercept[RunTerminationException] {
          graphExecution.stop()
        }

        // Both are checked while the flow's stop is still held.
        assert(thrown.reason == expected, s"The stop caller got ${thrown.reason}.")
        assert(terminalReasons == Seq(expected), s"The terminal event was $terminalReasons.")
      } finally {
        stopHeld.countDown()
      }
    }
  }

  test("a flow whose startup is stuck does not keep an already running query running") {
    resetGate()
    val firstInput = newStreamingInput()
    val secondInput = newStreamingInput()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "first_stream",
        query = Option(dfFlowFunc(firstInput.toDF().filter(blockingUdf(col("value")))))
      )
      registerTable(
        "second_stream",
        query = Option(dfFlowFunc(secondInput.toDF().filter(blockingUdf(col("value")))))
      )
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    // The first flow to be started runs normally. The second flow's startup stays stuck until the
    // test releases it, with the first flow's query running.
    val startCalls = new AtomicInteger(0)
    val firstStarted = new AtomicReference[TableIdentifier]()
    val secondStuck = new CountDownLatch(1)
    val releaseSecond = new CountDownLatch(1)
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
      val graphExecution = new TriggeredGraphExecution(
        initializedGraph,
        updateContext,
        onCompletion = _ => ()) {
        override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
          if (startCalls.incrementAndGet() == 1) {
            val started = super.planAndStartFlow(flow)
            firstStarted.set(flow.identifier)
            started
          } else {
            secondStuck.countDown()
            releaseSecond.await(60, TimeUnit.SECONDS)
            super.planAndStartFlow(flow)
          }
        }
      }
      try {
        graphExecution.start()
        assert(secondStuck.await(60, TimeUnit.SECONDS), "The second flow was never started.")
        val first = firstStarted.get()
        assert(first != null, "The first flow was never started.")
        eventually(timeout(Span(60, Seconds))) {
          assert(spark.streams.active.exists(_.name == first.unquotedString))
        }

        val (stopper, stopError) = runInThread(graphExecution.stop())
        eventually(timeout(Span(30, Seconds))) {
          assert(
            !spark.streams.active.exists(_.name == first.unquotedString),
            "The query of the running flow is still active while another flow is stuck starting."
          )
        }

        releaseSecond.countDown()
        stopper.join(60 * 1000)
        assert(!stopper.isAlive, "stop() did not return.")
        assert(stopError.get() == null, s"stop() failed: ${stopError.get()}")
      } finally {
        releaseSecond.countDown()
      }
    }
  }

  test("a flow that starts after a stop and fails to stop fails the run for the stop caller") {
    resetGate()
    val firstInput = newStreamingInput()
    val secondInput = newStreamingInput()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "first_stream",
        query = Option(dfFlowFunc(firstInput.toDF().filter(blockingUdf(col("value")))))
      )
      registerTable(
        "second_stream",
        query = Option(dfFlowFunc(secondInput.toDF().filter(blockingUdf(col("value")))))
      )
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    // The control thread starts flows in an order the test does not choose, so the first call
    // starts its flow normally, and the second call's flow starts only after a stop is requested.
    val startCalls = new AtomicInteger(0)
    val lateEntered = new CountDownLatch(1)
    @volatile var firstFlow: Option[TableIdentifier] = None
    @volatile var lateFlow: Option[TableIdentifier] = None
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
      override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
        if (startCalls.incrementAndGet() == 1) {
          val started = super.planAndStartFlow(flow)
          firstFlow = Some(flow.identifier)
          started
        } else {
          lateFlow = Some(flow.identifier)
          lateEntered.countDown()
          val deadline = System.nanoTime() + 60L * 1000L * 1000L * 1000L
          while (!isStopRequested && System.nanoTime() < deadline) {
            Thread.sleep(10)
          }
          super.planAndStartFlow(flow)
        }
      }
      override def stopFlow(pf: FlowExecution): Unit = {
        if (lateFlow.contains(pf.identifier)) {
          throw new IllegalStateException("The late flow could not be stopped.")
        }
        super.stopFlow(pf)
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "5000") {
      graphExecution.start()
      eventually(timeout(Span(60, Seconds))) {
        assert(
          firstFlow.exists(id => spark.streams.active.exists(_.name == id.unquotedString))
        )
      }
      assert(lateEntered.await(60, TimeUnit.SECONDS), "The late flow never entered its startup.")
      val thrown = intercept[RunTerminationException] {
        graphExecution.stop()
      }
      val expected = FailureStoppingFlow(Seq(lateFlow.get))
      assert(thrown.reason == expected, s"The stop caller got ${thrown.reason}.")
      assert(terminalReasons == Seq(expected), s"The terminal event was $terminalReasons.")
      assert(
        !spark.streams.active.exists(_.name == firstFlow.get.unquotedString),
        "The query of the flow that started first is still active after the stop."
      )
    }
  }

  test("a stop whose caller is interrupted does not report the run as canceled") {
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = streamingPipeline(input, "blocked_stream")
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    // The flow's stop does not return until the test releases this latch.
    val stopEntered = new CountDownLatch(1)
    val stopHeld = new CountDownLatch(1)
    val terminalReported = new CountDownLatch(1)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = reason => {
        terminalReasons = terminalReasons :+ reason
        terminalReported.countDown()
      }) {
      override def stopFlow(pf: FlowExecution): Unit = {
        stopEntered.countDown()
        stopHeld.await(60, TimeUnit.SECONDS)
      }
    }
    try {
      graphExecution.start()
      assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS))
      val (stopper, _) = runInThread(graphExecution.stop())
      assert(stopEntered.await(60, TimeUnit.SECONDS), "The flow's stop was never started.")

      stopper.interrupt()
      stopper.join(60 * 1000)
      assert(terminalReported.await(60, TimeUnit.SECONDS), "The run never reported its end.")

      val expected = FailureStoppingFlow(Seq(fullyQualifiedIdentifier("blocked_stream")))
      assert(
        terminalReasons == Seq(expected),
        s"The terminal event after an interrupted stop was $terminalReasons."
      )
    } finally {
      stopHeld.countDown()
    }
  }

  test("a stop waits for capacity in the stop pool rather than rejecting flows") {
    resetGate()
    val names = Seq("first_stream", "second_stream", "third_stream")
    val inputs = names.map(_ => newStreamingInput())
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      names.zip(inputs).foreach { case (name, input) =>
        registerTable(
          name,
          query = Option(dfFlowFunc(input.toDF().filter(blockingUdf(col("value")))))
        )
      }
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    // One worker and one queue slot: the first stop runs, the second is queued, and the third can
    // only be admitted once the first has finished.
    val rejected = new CountDownLatch(1)
    val testPool = new ThreadPoolExecutor(
      1,
      1,
      0L,
      TimeUnit.MILLISECONDS,
      new ArrayBlockingQueue[Runnable](1),
      ThreadUtils.namedThreadFactory("test-stop")
    ) {
      override def execute(command: Runnable): Unit = {
        try {
          super.execute(command)
        } catch {
          case e: RejectedExecutionException =>
            rejected.countDown()
            throw e
        }
      }
    }
    val attempts = new ConcurrentLinkedQueue[String]()
    val firstStopEntered = new CountDownLatch(1)
    val releaseFirstStop = new CountDownLatch(1)
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = _ => ()) {
      override protected def stopExecutor: ThreadPoolExecutor = testPool
      override def stopFlow(pf: FlowExecution): Unit = {
        attempts.add(pf.displayName)
        if (attempts.size == 1) {
          firstStopEntered.countDown()
          releaseFirstStop.await(60, TimeUnit.SECONDS)
        }
        super.stopFlow(pf)
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "30000") {
      try {
        graphExecution.start()
        eventually(timeout(Span(60, Seconds))) {
          assert(names.forall(n => spark.streams.active.exists(_.name == eventLogName(n))))
        }

        val (stopper, stopError) = runInThread(graphExecution.stop())
        assert(firstStopEntered.await(60, TimeUnit.SECONDS), "The first stop never started.")
        // The third stop is rejected while the worker and the queue slot are taken. Wait for that
        // rejection before releasing the worker, so the stop has been admitted only after a wait.
        assert(rejected.await(60, TimeUnit.SECONDS), "The third stop was never rejected.")
        releaseFirstStop.countDown()
        stopper.join(60 * 1000)

        assert(!stopper.isAlive, "stop() did not return.")
        assert(stopError.get() == null, s"stop() failed: ${stopError.get()}")
        assert(
          names.forall(n => attempts.contains(eventLogName(n))),
          s"The flows that were attempted to stop: ${attempts}"
        )
        assert(!names.exists(n => spark.streams.active.exists(_.name == eventLogName(n))))
      } finally {
        releaseFirstStop.countDown()
        testPool.shutdownNow()
      }
    }
  }

  test("a flow that finishes starting after the deadline is stopped and reported as not stopped") {
    resetGate()
    val firstInput = newStreamingInput()
    val lateInput = newStreamingInput()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "first_stream",
        query = Option(dfFlowFunc(firstInput.toDF().filter(blockingUdf(col("value")))))
      )
      registerTable(
        "late_stream",
        query = Option(dfFlowFunc(lateInput.toDF().filter(blockingUdf(col("value")))))
      )
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    // The control thread starts flows in an order the test does not choose. The first call starts
    // its flow normally. The second call's flow has its startup held, and it finishes only after
    // the stop request, so it is the flow that finishes starting during the stop.
    val startCalls = new AtomicInteger(0)
    val lateEntered = new CountDownLatch(1)
    val releaseLate = new CountDownLatch(1)
    @volatile var firstFlow: Option[TableIdentifier] = None
    @volatile var lateFlow: Option[TableIdentifier] = None
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val terminalReported = new CountDownLatch(1)
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = reason => {
        terminalReasons = terminalReasons :+ reason
        terminalReported.countDown()
      }) {
      override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
        if (startCalls.incrementAndGet() == 1) {
          val started = super.planAndStartFlow(flow)
          firstFlow = Some(flow.identifier)
          started
        } else {
          lateFlow = Some(flow.identifier)
          lateEntered.countDown()
          releaseLate.await(60, TimeUnit.SECONDS)
          super.planAndStartFlow(flow)
        }
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
      try {
        graphExecution.start()
        eventually(timeout(Span(60, Seconds))) {
          assert(firstFlow.exists(id => spark.streams.active.exists(_.name == id.unquotedString)))
        }
        assert(lateEntered.await(60, TimeUnit.SECONDS), "The late flow never entered its startup.")

        val (stopper, stopError) = runInThread(graphExecution.stop())
        // The deadline starts with the stop request, so wait for the request before timing startup.
        eventually(timeout(Span(60, Seconds))) {
          assert(graphExecution.isStopRequested)
        }
        Thread.sleep(3500)
        releaseLate.countDown()
        stopper.join(60 * 1000)
        assert(!stopper.isAlive, "stop() did not return.")

        val expected = FailureStoppingFlow(Seq(lateFlow.get))
        val thrown = stopError.get()
        assert(
          thrown.isInstanceOf[RunTerminationException],
          s"stop() should report the late flow, but threw $thrown"
        )
        assert(thrown.asInstanceOf[RunTerminationException].reason == expected)
        assert(terminalReported.await(60, TimeUnit.SECONDS), "The run never reported its end.")
        assert(terminalReasons == Seq(expected), s"The terminal event was $terminalReasons.")
        eventually(timeout(Span(60, Seconds))) {
          assert(!spark.streams.active.exists(_.name == lateFlow.get.unquotedString))
        }
        assert(
          !spark.streams.active.exists(_.name == firstFlow.get.unquotedString),
          "The query of the flow that started first is still active after the stop."
        )
      } finally {
        releaseLate.countDown()
      }
    }
  }

  test("a flow that finishes starting after the caller's budget times the caller out") {
    resetGate()
    val firstInput = newStreamingInput()
    val lateInput = newStreamingInput()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "first_stream",
        query = Option(dfFlowFunc(firstInput.toDF().filter(blockingUdf(col("value")))))
      )
      registerTable(
        "late_stream",
        query = Option(dfFlowFunc(lateInput.toDF().filter(blockingUdf(col("value")))))
      )
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    // The control thread starts flows in an order the test does not choose. The first call starts
    // its flow normally. The second call's flow has its startup held, and it finishes only after
    // the stop request, so it is the flow that finishes starting during the stop.
    val startCalls = new AtomicInteger(0)
    val lateEntered = new CountDownLatch(1)
    val releaseLate = new CountDownLatch(1)
    @volatile var firstFlow: Option[TableIdentifier] = None
    @volatile var lateFlow: Option[TableIdentifier] = None
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val terminalReported = new CountDownLatch(1)
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = reason => {
        terminalReasons = terminalReasons :+ reason
        terminalReported.countDown()
      }) {
      override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
        if (startCalls.incrementAndGet() == 1) {
          val started = super.planAndStartFlow(flow)
          firstFlow = Some(flow.identifier)
          started
        } else {
          lateFlow = Some(flow.identifier)
          lateEntered.countDown()
          releaseLate.await(60, TimeUnit.SECONDS)
          super.planAndStartFlow(flow)
        }
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
      try {
        graphExecution.start()
        eventually(timeout(Span(60, Seconds))) {
          assert(firstFlow.exists(id => spark.streams.active.exists(_.name == id.unquotedString)))
        }
        assert(lateEntered.await(60, TimeUnit.SECONDS), "The late flow never entered its startup.")

        val (stopper, stopError) = runInThread(graphExecution.stop())
        // Startup stays held until the stopper has returned, so the caller's budget is what ends
        // its wait, not the release of startup.
        stopper.join(60 * 1000)
        assert(!stopper.isAlive, "stop() did not return within its budget.")

        val expected = FailureStoppingFlow(Seq(lateFlow.get))
        val thrown = stopError.get()
        assert(
          thrown.isInstanceOf[TimeoutException],
          s"stop() should time out once startup outlasts its budget, but threw $thrown"
        )
        releaseLate.countDown()
        assert(terminalReported.await(60, TimeUnit.SECONDS), "The run never reported its end.")
        assert(terminalReasons == Seq(expected), s"The terminal event was $terminalReasons.")
        eventually(timeout(Span(60, Seconds))) {
          assert(!spark.streams.active.exists(_.name == lateFlow.get.unquotedString))
        }
        assert(
          !spark.streams.active.exists(_.name == firstFlow.get.unquotedString),
          "The query of the flow that started first is still active after the stop."
        )
      } finally {
        releaseLate.countDown()
      }
    }
  }

  test("a late flow's stop waits for pool capacity rather than being dropped") {
    resetGate()
    val firstInput = newStreamingInput()
    val lateInput = newStreamingInput()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "first_stream",
        query = Option(dfFlowFunc(firstInput.toDF().filter(blockingUdf(col("value")))))
      )
      registerTable(
        "late_stream",
        query = Option(dfFlowFunc(lateInput.toDF().filter(blockingUdf(col("value")))))
      )
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    // One worker and one queue slot. The pool is filled just before the late flow's stop is
    // submitted, so that the first submission is rejected.
    val rejected = new CountDownLatch(1)
    val testPool = new ThreadPoolExecutor(
      1,
      1,
      0L,
      TimeUnit.MILLISECONDS,
      new ArrayBlockingQueue[Runnable](1),
      ThreadUtils.namedThreadFactory("test-late-stop")
    ) {
      override def execute(command: Runnable): Unit = {
        try {
          super.execute(command)
        } catch {
          case e: RejectedExecutionException =>
            rejected.countDown()
            throw e
        }
      }
    }
    val startCalls = new AtomicInteger(0)
    val lateEntered = new CountDownLatch(1)
    val releaseLate = new CountDownLatch(1)
    val releaseOccupants = new CountDownLatch(1)
    @volatile var firstFlow: Option[TableIdentifier] = None
    @volatile var lateFlow: Option[TableIdentifier] = None
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val terminalReported = new CountDownLatch(1)
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = reason => {
        terminalReasons = terminalReasons :+ reason
        terminalReported.countDown()
      }) {
      override protected def stopExecutor: ThreadPoolExecutor = testPool
      override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
        if (startCalls.incrementAndGet() == 1) {
          val started = super.planAndStartFlow(flow)
          firstFlow = Some(flow.identifier)
          started
        } else {
          lateFlow = Some(flow.identifier)
          lateEntered.countDown()
          releaseLate.await(60, TimeUnit.SECONDS)
          // Saturate the pool, so that the late flow's stop cannot be admitted at once.
          testPool.execute(() => releaseOccupants.await(60, TimeUnit.SECONDS))
          testPool.execute(() => releaseOccupants.await(60, TimeUnit.SECONDS))
          super.planAndStartFlow(flow)
        }
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
      try {
        graphExecution.start()
        eventually(timeout(Span(60, Seconds))) {
          assert(firstFlow.exists(id => spark.streams.active.exists(_.name == id.unquotedString)))
        }
        assert(lateEntered.await(60, TimeUnit.SECONDS), "The late flow never entered its startup.")

        val (stopper, stopError) = runInThread(graphExecution.stop())
        eventually(timeout(Span(60, Seconds))) {
          assert(graphExecution.isStopRequested)
        }
        // Release the late flow only after the deadline has passed.
        Thread.sleep(3500)
        releaseLate.countDown()
        assert(rejected.await(60, TimeUnit.SECONDS), "The late stop was never rejected.")
        releaseOccupants.countDown()
        stopper.join(60 * 1000)

        val expected = FailureStoppingFlow(Seq(lateFlow.get))
        val thrown = stopError.get()
        assert(
          thrown.isInstanceOf[RunTerminationException] &&
            thrown.asInstanceOf[RunTerminationException].reason == expected,
          s"stop() should report the late flow, but threw $thrown"
        )
        assert(terminalReported.await(60, TimeUnit.SECONDS), "The run never reported its end.")
        assert(terminalReasons == Seq(expected), s"The terminal event was $terminalReasons.")
        eventually(timeout(Span(60, Seconds))) {
          assert(!spark.streams.active.exists(_.name == lateFlow.get.unquotedString))
        }
      } finally {
        releaseLate.countDown()
        releaseOccupants.countDown()
        testPool.shutdownNow()
      }
    }
  }

  test("a stop still queued when the deadline passes is retried rather than lost") {
    resetGate()
    val names = Seq("first_stream", "second_stream")
    val inputs = names.map(_ => newStreamingInput())
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      names.zip(inputs).foreach { case (name, input) =>
        registerTable(
          name,
          query = Option(dfFlowFunc(input.toDF().filter(blockingUdf(col("value")))))
        )
      }
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val resolvedGraph =
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive)
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, updateContext)

    // One worker and one queue slot. The first stop to run is held until the deadline interrupts
    // it, so the second stop waits in the queue, and the deadline cancels it there.
    val testPool = new ThreadPoolExecutor(
      1,
      1,
      0L,
      TimeUnit.MILLISECONDS,
      new ArrayBlockingQueue[Runnable](1),
      ThreadUtils.namedThreadFactory("test-queued-stop")
    )
    val attempts = new ConcurrentLinkedQueue[String]()
    val firstStopEntered = new CountDownLatch(1)
    val holdFirstStop = new CountDownLatch(1)
    val interruptObserved = new CountDownLatch(1)
    val releaseWorker = new CountDownLatch(1)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val terminalReported = new CountDownLatch(1)
    val graphExecution = new TriggeredGraphExecution(
      initializedGraph,
      updateContext,
      onCompletion = reason => {
        terminalReasons = terminalReasons :+ reason
        terminalReported.countDown()
      }) {
      override protected def stopExecutor: ThreadPoolExecutor = testPool
      override def stopFlow(pf: FlowExecution): Unit = {
        attempts.add(pf.displayName)
        if (attempts.size == 1) {
          firstStopEntered.countDown()
          try {
            holdFirstStop.await(60, TimeUnit.SECONDS)
          } catch {
            case e: InterruptedException =>
              // Hold the worker after the interrupt, so the queued stop is still queued while the
              // caller reports both failures.
              interruptObserved.countDown()
              releaseWorker.await(60, TimeUnit.SECONDS)
              throw e
          }
        }
        super.stopFlow(pf)
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
      try {
        graphExecution.start()
        eventually(timeout(Span(60, Seconds))) {
          assert(names.forall(n => spark.streams.active.exists(_.name == eventLogName(n))))
        }

        val (stopper, stopError) = runInThread(graphExecution.stop())
        assert(firstStopEntered.await(60, TimeUnit.SECONDS), "The first stop never started.")
        stopper.join(60 * 1000)
        assert(!stopper.isAlive, "stop() did not return.")

        assert(
          interruptObserved.await(60, TimeUnit.SECONDS),
          "The running stop was not interrupted."
        )
        val firstAttempted = attempts.peek()
        val queuedFlow = names.map(eventLogName(_)).find(_ != firstAttempted).get
        val thrown = stopError.get()
        assert(
          thrown.isInstanceOf[RunTerminationException],
          s"stop() should report the flows it could not stop, but threw $thrown"
        )
        val reason = thrown.asInstanceOf[RunTerminationException].reason
        assert(
          reason.isInstanceOf[FailureStoppingFlow] &&
            reason.asInstanceOf[FailureStoppingFlow].flowIdentifiers.map(_.unquotedString).toSet ==
            names.map(eventLogName(_)).toSet,
          s"The reason was $reason."
        )
        assert(terminalReported.await(60, TimeUnit.SECONDS), "The run never reported its end.")
        assert(terminalReasons == Seq(reason), s"The terminal event was $terminalReasons.")

        releaseWorker.countDown()
        // The queued stop was never run by the deadline, so it is retried, and it stops its query
        // once the running stop has been interrupted and the worker is free.
        eventually(timeout(Span(60, Seconds))) {
          assert(attempts.contains(queuedFlow), s"The queued stop was never attempted: $attempts")
          assert(!spark.streams.active.exists(_.name == queuedFlow))
        }
      } finally {
        holdFirstStop.countDown()
        releaseWorker.countDown()
        testPool.shutdownNow()
      }
    }
  }

  test("stopPipeline returns while a run is executing and the run reports CANCELED") {
    resetGate()
    val input = newStreamingInput()
    val updateContext =
      TestPipelineUpdateContext(
        spark,
        streamingPipeline(input, "blocked_stream").toDataflowGraph,
        storageRoot)
    var runner: Thread = null
    var stopper: Thread = null
    try {
      val (runnerThread, runError) = runInThread(updateContext.pipelineExecution.runPipeline())
      runner = runnerThread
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

      assert(!stopper.isAlive, "stopPipeline blocked until the run finished.")
      assert(stopError.get() == null, s"stopPipeline failed: ${stopError.get()}")
      runner.join(60 * 1000)
      assert(!runner.isAlive, "runPipeline did not return after the stop.")
      assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
      assert(runEvents(updateContext) == Seq(RunState.CANCELED))
    } finally {
      releaseGate()
      if (runner != null) runner.join(60 * 1000)
      if (stopper != null) stopper.join(60 * 1000)
    }
  }
}
