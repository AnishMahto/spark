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

import java.io.{InterruptedIOException, IOException}
import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}
import java.nio.channels.ClosedByInterruptException
import java.nio.file.Files
import java.util.UUID
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeoutException, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.Duration
import scala.jdk.CollectionConverters._
import scala.util.Try

import com.google.common.util.concurrent.Uninterruptibles
import org.apache.hadoop.fs.RawLocalFileSystem
import org.apache.logging.log4j.Level
import org.mockito.Mockito
import org.scalatest.time.{Seconds, Span}

import org.apache.spark.SparkContext
import org.apache.spark.sql.{DataFrame, SQLContext}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.connector.catalog.{Table, TableCapability, TableProvider}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.execution.streaming.{Offset, Source}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions.{col, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.pipelines.common.{FlowStatus, RunState}
import org.apache.spark.sql.pipelines.logging.{EventLevel, FlowProgress, FlowProgressEventLogger,
  PipelineEvent, RunProgress, StreamListener}
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, TestGraphRegistrationContext}
import org.apache.spark.sql.sources.StreamSourceProvider
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryListener, Trigger}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{LongType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.ThreadUtils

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

  /** When set, the next checkpoint directory a run creates interrupts the creating thread. */
  @volatile var interruptCheckpointMkdirs: Boolean = false

  /** When set, every task of the test's stream fails, so its query fails. */
  @volatile var failTasks: Boolean = false

  /** When set, deletes outside checkpoint directories fail, as a table truncation's would. */
  @volatile var failTableDeletes: Boolean = false

  /** When set, creating a checkpoint directory fails with an interrupt-type I/O error. */
  @volatile var failCheckpointMkdirsWithInterruptedIO: Boolean = false

  /** Raises the interrupt once the first checkpoint directory of the reset has been created. */
  def afterMkdirs(path: String): Unit = {
    if (interruptCheckpointMkdirs && path.contains("_checkpoints")) {
      interruptCheckpointMkdirs = false
      Thread.currentThread().interrupt()
    }
  }

  def onMkdirs(path: String): Unit = {
    if (path.contains("_checkpoints")) {
      holdCheckpointMkdirs.foreach { case (checkpointEntered, release) =>
        holdCheckpointMkdirs = None
        checkpointEntered.countDown()
        release.await(60, TimeUnit.SECONDS)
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
    val created = super.mkdirs(f)
    PipelineRunStopSuite.afterMkdirs(f.toString)
    created
  }

  override def delete(f: org.apache.hadoop.fs.Path, recursive: Boolean): Boolean = {
    if (PipelineRunStopSuite.failTableDeletes && !f.toString.contains("_checkpoints")) {
      throw new IOException("The table setup cannot delete its data.")
    }
    super.delete(f, recursive)
  }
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

  /**
   * Returns the query as a proxy that holds its `awaitTermination` until the gate is released, and
   * otherwise delegates every call. The query runs and ends on its own, so a test can hold a
   * stream's attempt after its query has left the registry, which is how a teardown that has not
   * finished looks to the attempt.
   */
  private def queryWithFakes(
      query: StreamingQuery,
      awaitTerminationGate: Option[CountDownLatch] = None): StreamingQuery = {
    val handler = new InvocationHandler {
      override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = {
        if (method.getName == "awaitTermination" && method.getParameterCount == 0) {
          awaitTerminationGate.foreach { gate =>
            assert(gate.await(60, TimeUnit.SECONDS), "The awaitTermination was never released.")
          }
        }
        try method.invoke(query, Option(args).getOrElse(Array.empty[AnyRef]): _*)
        catch { case e: InvocationTargetException => throw e.getCause }
      }
    }
    val queryClass = classOf[StreamingQuery]
    Proxy.newProxyInstance(queryClass.getClassLoader, Array(queryClass), handler)
      .asInstanceOf[StreamingQuery]
  }

  /**
   * Returns the query as a proxy whose `awaitTermination` calls the query's own first, and only
   * then holds the call until the gate is released. `terminated` counts down once the query has
   * terminated, so a test knows the query has ended while its attempt's result is still held.
   */
  private def queryHeldAfterTermination(
      query: StreamingQuery,
      terminated: CountDownLatch,
      gate: CountDownLatch): StreamingQuery = {
    val handler = new InvocationHandler {
      override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = {
        if (method.getName == "awaitTermination" && method.getParameterCount == 0) {
          val outcome: Either[Throwable, AnyRef] =
            try Right(method.invoke(query))
            catch { case e: InvocationTargetException => Left(e.getCause) }
          terminated.countDown()
          assert(gate.await(60, TimeUnit.SECONDS), "The awaitTermination was never released.")
          outcome match {
            case Right(result) => result
            case Left(error) => throw error
          }
        } else {
          try method.invoke(query, Option(args).getOrElse(Array.empty[AnyRef]): _*)
          catch { case e: InvocationTargetException => throw e.getCause }
        }
      }
    }
    val queryClass = classOf[StreamingQuery]
    Proxy.newProxyInstance(queryClass.getClassLoader, Array(queryClass), handler)
      .asInstanceOf[StreamingQuery]
  }

  /**
   * Returns the query as a proxy whose `stop` reports that it was entered and then holds until the
   * gate is released. A held stop keeps its stop-pool thread, so a test can count the stops that
   * have started while they are held.
   */
  private def queryWithHeldStop(
      query: StreamingQuery,
      entered: CountDownLatch,
      gate: CountDownLatch): StreamingQuery = {
    val handler = new InvocationHandler {
      override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = {
        if (method.getName == "stop" && method.getParameterCount == 0) {
          entered.countDown()
          assert(gate.await(60, TimeUnit.SECONDS), "The stop was never released.")
        }
        try method.invoke(query, Option(args).getOrElse(Array.empty[AnyRef]): _*)
        catch { case e: InvocationTargetException => throw e.getCause }
      }
    }
    val queryClass = classOf[StreamingQuery]
    Proxy.newProxyInstance(queryClass.getClassLoader, Array(queryClass), handler)
      .asInstanceOf[StreamingQuery]
  }

  /**
   * A streaming table write for the flow, built as the planner builds it. `wrap` changes the query
   * that the write starts, so a test can change what the query reports.
   */
  private def streamWriteOf(
      updateContext: TestPipelineUpdateContext,
      flowName: String,
      trigger: Trigger,
      wrap: StreamingQuery => StreamingQuery): StreamingTableWrite = {
    val resolved = initializeGraph(updateContext)
    val identifier = fullyQualifiedIdentifier(flowName)
    val checkpoint = Files.createTempDirectory(s"$flowName-checkpoints").resolve("checkpoint")
    new StreamingTableWrite(
      identifier = identifier,
      flow = resolved.resolvedFlow(identifier),
      graph = resolved,
      updateContext = updateContext,
      checkpointPath = checkpoint.toString,
      trigger = trigger,
      destination = resolved.table(identifier),
      sqlConf = Map.empty
    ) {
      override def startStream(): StreamingQuery = wrap(super.startStream())
    }
  }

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

  test("a startup failure while a stop is pending reports CANCELED") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "failing_startup_stream").toDataflowGraph,
      storageRoot)
    val startupEntered = new CountDownLatch(1)
    val releaseStartup = new CountDownLatch(1)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
      override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
        startupEntered.countDown()
        // Held until the stop is waiting for the run, so the stop arrives during the startup.
        releaseStartup.await(60, TimeUnit.SECONDS)
        throw new IllegalStateException("The flow failed to start.")
      }
    }
    withSQLConf(
      SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "0",
      SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "30000") {
      graphExecution.start()
      assert(startupEntered.await(60, TimeUnit.SECONDS), "The flow's startup was never entered.")
      val (stopper, stopError) = runInThread(graphExecution.stop())
      awaitTimedWaiting(stopper)
      releaseStartup.countDown()
      stopper.join(60 * 1000)
      assert(!stopper.isAlive, "The stop did not return.")
      assert(stopError.get() == null, s"stop failed: ${stopError.get()}")
    }
    assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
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

  test("an interrupt of the control thread is not a stop, and the run keeps running") {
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

    // The control thread ignores its interrupt, so the run goes on until it is stopped.
    controlThread.interrupt()
    graphExecution.stop()

    assert(
      terminalReasons == Seq(RunCanceled()),
      s"The run reported $terminalReasons instead of exactly one cancellation."
    )
    assert(!streamsActiveAtReport, "The run reported while its stream was active.")
  }

  test("an interrupt of the control thread during a stop does not cut the flows' stops short") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "slow_stream").toDataflowGraph,
      storageRoot)
    val stopEntered = new CountDownLatch(1)
    val releaseStop = new CountDownLatch(1)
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
      override def stopFlow(pf: FlowExecution): Unit = {
        stopEntered.countDown()
        // Held until the control thread, which waits for this stop, has been interrupted.
        var released = false
        while (!released) {
          try released = releaseStop.await(60, TimeUnit.SECONDS)
          catch { case _: InterruptedException => }
        }
        super.stopFlow(pf)
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "30000") {
      graphExecution.start()
      assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")
      val (stopper, stopError) = runInThread(graphExecution.stop())
      try {
        assert(stopEntered.await(60, TimeUnit.SECONDS), "The flow's stop was never entered.")
        awaitCondition("The control thread never waited for the flow's stop.") {
          controlThread.getState == Thread.State.WAITING
        }
        controlThread.interrupt()
        // Gives a control thread that the interrupt ends the time to report.
        awaitConditionFor(1000)(!controlThread.isAlive)
      } finally {
        releaseStop.countDown()
        stopper.join(60 * 1000)
      }
      assert(stopError.get() == null, s"The stop failed: ${stopError.get()}")
      assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
      assert(!streamsActiveAtReport, "The run reported while its stream was active.")
      assert(spark.streams.active.isEmpty, s"Streams are active: ${spark.streams.active.toSeq}")
    }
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

  test("stopPipeline waits for the terminal callback to run") {
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = streamingPipeline(input, "blocked_stream")
    @volatile var terminalCallbackRan = false
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        // The stop waits while this callback runs, so the callback must not wait for the stop.
        event.details match {
          case RunProgress(state) if state == RunState.CANCELED => terminalCallbackRan = true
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
      assert(terminalCallbackRan, "The terminal callback did not run.")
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

  /**
   * Runs `f` on every thread of the flow pool, and returns the results, which must not be null.
   * Each task holds its thread until every task has started, so each thread takes one.
   */
  private def onEveryPoolThread[T](f: => T): Seq[T] = {
    val tasks = FlowExecution.threadPool.getPoolSize + 8
    val started = new CountDownLatch(tasks)
    val release = new CountDownLatch(1)
    val results = new ConcurrentLinkedQueue[T]()
    (1 to tasks).foreach { _ =>
      FlowExecution.threadPool.execute { () =>
        results.add(f)
        started.countDown()
        release.await(60, TimeUnit.SECONDS)
      }
    }
    assert(started.await(60, TimeUnit.SECONDS), "The pool's threads did not all start.")
    release.countDown()
    results.asScala.toSeq
  }

  test("a batch write does not carry a job tag that another run left on its pool thread") {
    resetGate()
    val tagOfOtherRun = s"other-run-${UUID.randomUUID()}"
    onEveryPoolThread(spark.sparkContext.addJobTag(tagOfOtherRun))
    awaitCondition("The pool's threads did not go idle.")(
      FlowExecution.threadPool.getActiveCount == 0)
    val workers = FlowExecution.threadPool.getPoolSize
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "blocked_mv",
        query = dfFlowFunc(spark.range(3).toDF("value").filter(blockingUdf(col("value"))))
      )
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val (runner, runError) = runInThread(updateContext.pipelineExecution.runPipeline())
    assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The batch job never started.")
    // The write must run on a tagged worker, or the cancel below would not test the leak.
    assert(
      FlowExecution.threadPool.getPoolSize == workers,
      "The write did not run on a tagged pool thread.")
    // The write belongs to this run. The cancel's result lists the jobs it cancelled, once the
    // scheduler has processed the cancel.
    val cancelled = ThreadUtils.awaitResult(
      spark.sparkContext.cancelJobsWithTagWithFuture(tagOfOtherRun, "test"),
      Duration(60, TimeUnit.SECONDS))
    assert(cancelled.isEmpty, s"The other run's cancel reached ${cancelled.size} job(s).")
    releaseGate()
    runner.join(60 * 1000)
    assert(!runner.isAlive, "The run did not return.")
    assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
    assert(runStates(updateContext) == Seq(RunState.COMPLETED), s"${runStates(updateContext)}")
  }

  test("a failed attempt leaves no thread-local state on the thread that ran it") {
    val worker = java.util.concurrent.Executors.newSingleThreadExecutor()
    val ec = ExecutionContext.fromExecutor(worker)
    try {
      // The worker starts before the tag is set, so it does not inherit the tag from this thread.
      ThreadUtils.awaitResult(Future(())(ec), Duration(60, TimeUnit.SECONDS))
      val failedTag = s"failed-run-${UUID.randomUUID()}"
      spark.sparkContext.addJobTag(failedTag)
      val attempt = try {
        FlowExecution.completingFuture[Unit](spark) {
          throw new IllegalStateException("The attempt failed.")
        }(ec)
      } finally {
        spark.sparkContext.removeJobTag(failedTag)
      }
      assert(Try(ThreadUtils.awaitResult(attempt, Duration(60, TimeUnit.SECONDS))).isFailure)
      val tagsAfter = ThreadUtils.awaitResult(
        Future(Option(spark.sparkContext.getLocalProperty(SparkContext.SPARK_JOB_TAGS)))(ec),
        Duration(60, TimeUnit.SECONDS))
      assert(!tagsAfter.exists(_.contains(failedTag)), "The worker kept the failed attempt's tag.")
    } finally {
      worker.shutdownNow()
    }
  }

  test("a termination timeout too large to add to a clock reading does not run out at once") {
    resetGate()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "blocked_mv",
        query = dfFlowFunc(spark.range(3).toDF("value").filter(blockingUdf(col("value"))))
      )
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val largestTimeout = Long.MaxValue.toString
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> largestTimeout) {
      updateContext.pipelineExecution.startPipeline()
      assert(
        PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS),
        "The batch job never started.")
      updateContext.pipelineExecution.stopPipeline()
    }
    assert(runStates(updateContext) == Seq(RunState.CANCELED), s"${runStates(updateContext)}")
  }

  test("a streaming stop with a termination timeout too large for a finite duration succeeds") {
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = streamingPipeline(input, "blocked_stream")
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val largestTimeout = Long.MaxValue.toString
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> largestTimeout) {
      updateContext.pipelineExecution.startPipeline()
      assert(
        PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS),
        "The stream never started.")
      updateContext.pipelineExecution.stopPipeline()
    }
    assert(runStates(updateContext) == Seq(RunState.CANCELED), s"${runStates(updateContext)}")
    val statuses = flowStatuses(updateContext)
    assert(statuses.contains(FlowStatus.STOPPED), s"The flow ended as $statuses.")
    assertFinalEvents(
      progressAtTerminal(updateContext, "blocked_stream"),
      progressOf(updateContext, "blocked_stream"))
    assert(spark.streams.active.isEmpty, s"Streams are still active: ${spark.streams.active.toSeq}")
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
    execution.executeAsync()
    val result = ThreadUtils.awaitResult(execution.getFuture, Duration(60, TimeUnit.SECONDS))

    val tableName = fullyQualifiedIdentifier("unstarted_mv").unquotedString
    val rows = if (spark.catalog.tableExists(tableName)) spark.table(tableName).count() else 0L
    assert(rows == 0L, s"The write ran after a stop that came before it began: $rows rows.")
    assert(result == ExecutionResult.STOPPED, s"The flow that did not write ended as $result.")
  }

  test("a batch write's end is read from the write's own result, before its transform runs") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable("settled")
    }
    val graph = pipelineDef.toDataflowGraph
    val context = TestPipelineUpdateContext(spark, graph, storageRoot)
    val output = graph.output.values.head
    // The transform of the write's result is queued on this context, and runs only when the test
    // runs the queue. So the write has ended while its transform is still waiting.
    val queued = new ConcurrentLinkedQueue[Runnable]()
    val heldContext = ExecutionContext.fromExecutor((task: Runnable) => {
      queued.add(task)
      ()
    })
    val flow = new FlowExecution {
      override def identifier: TableIdentifier = TableIdentifier("settled")
      override def getOrigin: QueryOrigin = QueryOrigin()
      override def isStreaming: Boolean = false
      override implicit val executionContext: ExecutionContext = heldContext
      override def executeInternal(): Future[Unit] = Future.successful(())
      override def destination: Output = output
      override def updateContext: PipelineUpdateContext = context
    }
    flow.executeAsync()
    assert(flow.isCompleted, "The write has ended, but its end waits for the transform.")
    assert(flow.exception.isEmpty, s"The write ended with ${flow.exception}.")
    assert(!flow.getFuture.isCompleted, "The transform ran before the test released it.")
    queued.forEach(_.run())
    assert(
      ThreadUtils.awaitResult(flow.getFuture, Duration(10, TimeUnit.SECONDS)) ==
        ExecutionResult.FINISHED)
  }

  test("a batch write ends as STOPPED if its flow was stopped first, and as FINISHED otherwise") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable("settled")
    }
    val graph = pipelineDef.toDataflowGraph
    val context = TestPipelineUpdateContext(spark, graph, storageRoot)
    val output = graph.output.values.head
    // The write's result is held here, so each order of the stop and the write's end is run without
    // a hook in a write.
    Seq(true, false).foreach { stopFirst =>
      val delivered = Promise[Unit]()
      val flow = new FlowExecution {
        override def identifier: TableIdentifier = TableIdentifier("settled")
        override def getOrigin: QueryOrigin = QueryOrigin()
        override def isStreaming: Boolean = false
        override def executeInternal(): Future[Unit] = delivered.future
        override def destination: Output = output
        override def updateContext: PipelineUpdateContext = context
      }
      flow.executeAsync()
      val timeout = Duration(10, TimeUnit.SECONDS)
      if (stopFirst) {
        flow.stop()
        delivered.success(())
        assert(ThreadUtils.awaitResult(flow.getFuture, timeout) == ExecutionResult.STOPPED)
      } else {
        delivered.success(())
        assert(ThreadUtils.awaitResult(flow.getFuture, timeout) == ExecutionResult.FINISHED)
      }
    }
  }

  test("a stopped streaming query reports STOPPED, and its termination reports nothing more") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = new TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "stopped_stream").toDataflowGraph,
      storageRoot)
    // Listeners run in registration order, so this one runs after the pipeline's listener.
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
      updateContext.pipelineExecution.stopPipeline()
      assert(terminated.await(60, TimeUnit.SECONDS), "The stream's termination never arrived.")

      val statuses = flowStatuses(updateContext)
      assert(statuses.contains(FlowStatus.STOPPED), s"The flow ended as $statuses.")
      assert(!statuses.contains(FlowStatus.COMPLETED), s"The flow reported COMPLETED: $statuses.")
      // The stream's own termination came after the run reported, so it must add no event.
      assertFinalEvents(
        progressAtTerminal(updateContext, "stopped_stream"),
        progressOf(updateContext, "stopped_stream"))
    } finally {
      spark.streams.removeListener(listener)
    }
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
    assert(
      graphExecution.getRunTerminationReason == expected,
      s"The run's termination reason is ${graphExecution.getRunTerminationReason}.")
    // A stop once the run has ended, as when its session is closed later, does not fail.
    graphExecution.stop()
  }

  test("a flow whose query stop outlasts its termination timeout reports FailureStoppingFlow") {
    // The query thread holds in the source's offset read, which ignores interrupts, so the
    // flow's stop waits past its termination timeout.
    resetGate()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "held_stream",
        query = Option(dfFlowFunc(spark.readStream
          .format(classOf[UninterruptibleOffsetSourceProvider].getName)
          .load())))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var heldAtReport: Seq[FlowStatus] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => {
        terminalReasons = terminalReasons :+ reason
        heldAtReport = progressOf(updateContext, "held_stream")
      })
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "1000") {
      try {
        graphExecution.start()
        assert(
          PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS),
          "The stream never started.")
        // The stop is requested and awaited without the run's own stop timeout, which is the
        // same as the flow's and would race with the report.
        graphExecution.requestStop()
        graphExecution.awaitCompletion()
        val expected = FailureStoppingFlow(Seq(fullyQualifiedIdentifier("held_stream")))
        assert(terminalReasons == Seq(expected), s"The run reported $terminalReasons.")
        assert(
          graphExecution.getRunTerminationReason == expected,
          s"The run's termination reason is ${graphExecution.getRunTerminationReason}.")
        // The stop that failed records the flow's FAILED event while the query stop is held.
        val statuses = progressOf(updateContext, "held_stream")
        assert(statuses.contains(FlowStatus.FAILED), s"The held flow's statuses: $statuses.")
        val levels = failureLevels(updateContext, "held_stream")
        assert(levels == Seq(EventLevel.ERROR), s"The held flow's FAILED levels: $levels.")
      } finally {
        releaseGate()
      }
    }
    // The query ends once its held read returns.
    eventually(timeout(Span(60, Seconds))) {
      assert(spark.streams.active.isEmpty, s"Streams are active: ${spark.streams.active.toSeq}")
    }
    assertFinalEvents(heldAtReport, progressOf(updateContext, "held_stream"))
  }

  test("a stream's attempt does not end while its query's awaitTermination has not returned") {
    val input = newStreamingInput()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "ended_stream",
        query = Option(dfFlowFunc(input.toDF().filter(failingWhileSetUdf(col("value"))))))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val awaitReleased = new CountDownLatch(1)
    val execution = streamWriteOf(
      updateContext,
      "ended_stream",
      Trigger.AvailableNow(),
      query => queryWithFakes(query, awaitTerminationGate = Some(awaitReleased)))
    PipelineRunStopSuite.failTasks = true
    try {
      execution.executeAsync()
      // The query fails and leaves the registry, while its awaitTermination is held. The held call
      // stands in for Spark's teardown, and the attempt waits for it to return, since that is the
      // completion signal SDP uses.
      eventually(timeout(Span(60, Seconds))) {
        val query = execution.getStreamingQuery
        assert(query.exception.isDefined, "The query did not fail.")
        assert(spark.streams.get(query.id) == null, "The query is still registered.")
      }
      assert(!execution.isCompleted, "The stream was classified as ended during its teardown.")
    } finally {
      awaitReleased.countDown()
      PipelineRunStopSuite.failTasks = false
    }
    eventually(timeout(Span(60, Seconds))) {
      assert(
        execution.isCompleted,
        "The stream was not classified as ended once its teardown ended.")
    }
    assert(execution.exception.isDefined, "The stream's failure was not recorded.")
  }

  test("a table setup that throws after a pending reset interrupt ends the run as CANCELED") {
    resetGate()
    releaseGate()
    val input = newStreamingInput()
    def pipeline: DataflowGraph = streamingPipeline(input, "held_stream").toDataflowGraph
    val root = Files.createTempDirectory("reset-setup-checkpoints").toFile.getCanonicalPath
    val tableName = fullyQualifiedIdentifier("held_stream").quotedString
    spark.conf.set("fs.file.impl", classOf[HoldingLocalFileSystem].getName)
    spark.conf.set("fs.file.impl.disable.cache", "true")
    try {
      // A first run that completes, so that the full refresh has a table to truncate.
      val firstRun = TestPipelineUpdateContext(spark, pipeline, root)
      firstRun.pipelineExecution.runPipeline()
      assert(runStates(firstRun) == Seq(RunState.COMPLETED))
      assert(spark.table(tableName).count() > 0L, "The first run wrote no rows.")

      // The first checkpoint the reset creates interrupts the run's thread, so the interrupt is
      // pending when the reset returns. The table setup then fails to delete the table's data.
      PipelineRunStopSuite.interruptCheckpointMkdirs = true
      PipelineRunStopSuite.failTableDeletes = true
      val fullRefresh = TestPipelineUpdateContext(
        spark, pipeline, root, fullRefreshTables = AllTables)
      val (runner, runError) = runInThread(fullRefresh.pipelineExecution.runPipeline())
      runner.join(60 * 1000)
      assert(!runner.isAlive, "The full refresh did not return.")
      assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
      assert(runStates(fullRefresh) == Seq(RunState.CANCELED))
      assert(spark.table(tableName).count() > 0L, "The failed table setup truncated the table.")
      val started = flowStatuses(fullRefresh).filter { status =>
        status == FlowStatus.STARTING || status == FlowStatus.RUNNING
      }
      assert(started.isEmpty, s"A flow started: $started")
    } finally {
      PipelineRunStopSuite.interruptCheckpointMkdirs = false
      PipelineRunStopSuite.failTableDeletes = false
      spark.conf.unset("fs.file.impl")
      spark.conf.unset("fs.file.impl.disable.cache")
    }
  }

  test("an interrupted wait for a run's completion returns at once, and keeps the interrupt") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "waited_stream").toDataflowGraph,
      storageRoot)
    val reported = new CountDownLatch(1)
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = _ => reported.countDown())
    graphExecution.start()
    assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")

    // The waiter is interrupted before it waits, so its wait ends at once and keeps the interrupt.
    @volatile var waitError: Throwable = null
    @volatile var waitInterruptKept = false
    val waiter = new Thread(() => {
      Thread.currentThread().interrupt()
      try graphExecution.awaitCompletion()
      catch { case e: Throwable => waitError = e }
      waitInterruptKept = Thread.interrupted()
    })
    waiter.start()
    waiter.join(60 * 1000)
    assert(!waiter.isAlive, "The interrupted wait never returned.")
    assert(reported.getCount == 1, "The run reported while its stream was still held.")
    assert(waitError.isInstanceOf[InterruptedException], s"The wait threw $waitError.")
    assert(waitInterruptKept, "The wait did not keep the waiter's interrupt.")

    releaseGate()
    assert(reported.await(60, TimeUnit.SECONDS), "The run did not report after its stream.")
    graphExecution.awaitCompletion()
  }

  test("an interrupted wait for a failed stop returns at once, and the run reports the failure") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "blocked_stream").toDataflowGraph,
      storageRoot)
    val stopEntered = new CountDownLatch(1)
    val releaseStop = new CountDownLatch(1)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
      override def stopFlow(pf: FlowExecution): Unit = {
        stopEntered.countDown()
        assert(releaseStop.await(60, TimeUnit.SECONDS), "The stop was never released.")
        throw new IllegalStateException("The flow cannot be stopped.")
      }
    }
    graphExecution.start()
    assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")
    val stopper = new Thread(() => {
      try graphExecution.stop()
      catch { case _: RunTerminationException => }
    })
    stopper.start()
    assert(stopEntered.await(60, TimeUnit.SECONDS), "The stop never started.")

    // The waiter is interrupted before it waits. The wait ends at once, and keeps the interrupt,
    // while the run is still stopping. A dedicated thread keeps the interrupt away from this
    // thread, so the joins below are not interrupted.
    @volatile var waitError: Throwable = null
    @volatile var waitInterruptKept = false
    val waiter = new Thread(() => {
      Thread.currentThread().interrupt()
      try graphExecution.awaitStopped()
      catch { case e: Throwable => waitError = e }
      waitInterruptKept = Thread.interrupted()
    })
    waiter.start()
    waiter.join(60 * 1000)
    assert(!waiter.isAlive, "The interrupted wait never returned.")
    assert(stopper.isAlive, "The stop returned before its flow was released.")
    assert(terminalReasons.isEmpty, s"The run reported early: $terminalReasons.")
    assert(waitError.isInstanceOf[InterruptedException], s"The wait threw $waitError.")
    assert(waitInterruptKept, "The wait did not keep the waiter's interrupt.")

    releaseStop.countDown()
    stopper.join(60 * 1000)
    assert(!stopper.isAlive, "The stop never returned.")
    val expected = FailureStoppingFlow(Seq(fullyQualifiedIdentifier("blocked_stream")))
    assert(terminalReasons == Seq(expected), s"The run reported $terminalReasons.")
  }

  test("a flow that finishes while the run is stopped leaves the run canceled") {
    resetGate()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "late_mv",
        query = dfFlowFunc(spark.range(3).toDF("value").filter(blockingUdf(col("value"))))
      )
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var statusesAtReport: Seq[FlowStatus] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => {
        terminalReasons = terminalReasons :+ reason
        statusesAtReport = progressOf(updateContext, "late_mv")
      }) {
      override def stopFlow(pf: FlowExecution): Unit = {
        // The flow finishes on its own after the stop was requested, before its own stop. The
        // scheduling thread decided the flow as stopped before stopping it, so the write's end does
        // not record the flow as completed.
        releaseGate()
        ThreadUtils.awaitResult(pf.getFuture, Duration(60, TimeUnit.SECONDS))
        super.stopFlow(pf)
      }
    }
    graphExecution.start()
    assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The write never started.")
    graphExecution.stop()
    val statuses = flowStatuses(updateContext)
    assert(
      statuses.contains(FlowStatus.STOPPED) && !statuses.contains(FlowStatus.COMPLETED),
      s"The flow whose write ended during its stop reported $statuses.")
    assertFinalEvents(statusesAtReport, progressOf(updateContext, "late_mv"))
    assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
  }

  test("a stop records no event for a flow that is waiting to be retried") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("retried_mv", query = dfFlowFunc(spark.range(3).toDF("id")))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var statusesAtReport: Seq[FlowStatus] = Nil
    // The flow has a retry left, but its back-off outlasts the test.
    withSQLConf(
        SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "1",
        SQLConf.PIPELINES_WATCHDOG_MIN_RETRY_TIME_IN_SECONDS.key -> "3600",
        SQLConf.PIPELINES_WATCHDOG_MAX_RETRY_TIME_IN_SECONDS.key -> "3600") {
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext,
        onCompletion = reason => {
          terminalReasons = terminalReasons :+ reason
          statusesAtReport = progressOf(updateContext, "retried_mv")
        }) {
        override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
          throw new IllegalStateException("The flow failed to start.")
        }
      }
      graphExecution.start()
      // The stop comes once the flow's failure is recorded, so the flow is waiting to be retried.
      awaitCondition("The flow's failure was never recorded.")(
        progressOf(updateContext, "retried_mv").contains(FlowStatus.FAILED))
      graphExecution.stop()
    }
    val statuses = progressOf(updateContext, "retried_mv")
    assert(statuses.contains(FlowStatus.FAILED), s"The flow's events were $statuses.")
    assertFinalEvents(statusesAtReport, statuses)
    assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
  }

  test("a callback that throws on a flow's completion during a stop leaves the run canceled") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("throwing_mv", query = dfFlowFunc(spark.range(3).toDF("value")))
    }
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        if (event.details == FlowProgress(FlowStatus.COMPLETED)) {
          throw new IllegalStateException("The callback failed.")
        }
      }
    }
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    withSQLConf(SQLConf.PIPELINES_STREAM_STATE_POLLING_INTERVAL.key -> "60") {
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext,
        onCompletion = reason => terminalReasons = terminalReasons :+ reason)
      graphExecution.start()
      // The poll interval is long, so the write's completion is recorded by the stop, which throws.
      awaitCondition("The write never ended.")(
        graphExecution.flowExecutions
          .get(fullyQualifiedIdentifier("throwing_mv"))
          .exists(_.isCompleted))
      graphExecution.stop()
    }
    assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
  }

  test("a stop stops a running flow before a callback that throws for an ended flow is recorded") {
    resetGate()
    @volatile var heldStoppedBeforeEndedCallback = Option.empty[Boolean]
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("ended_mv", query = dfFlowFunc(spark.range(3).toDF("value")))
      // One task holds the flow. A blocked task per core would leave the ended flow's job no core
      // to run on, since the test session has two.
      registerMaterializedView(
        "held_mv",
        query = dfFlowFunc(
          spark.range(3).toDF("value").coalesce(1).filter(blockingUdf(col("value"))))
      )
    }
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        if (event.details == FlowProgress(FlowStatus.COMPLETED)) {
          // The wind-down waits for the running flow's stop before it records the ended flow, so
          // the running flow's STOPPED is already recorded here.
          heldStoppedBeforeEndedCallback =
            Some(progressOf(this, "held_mv").contains(FlowStatus.STOPPED))
          throw new IllegalStateException("The callback failed.")
        }
      }
    }
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var heldStatusesAtReport: Seq[FlowStatus] = Nil
    withSQLConf(SQLConf.PIPELINES_STREAM_STATE_POLLING_INTERVAL.key -> "60") {
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext,
        onCompletion = reason => {
          terminalReasons = terminalReasons :+ reason
          heldStatusesAtReport = progressOf(updateContext, "held_mv")
        })
      graphExecution.start()
      assert(
        PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS),
        "The held write never started.")
      // The poll interval is long, so the stop, not the poll, records the write that ended.
      awaitCondition("The write never ended.")(
        graphExecution.flowExecutions
          .get(fullyQualifiedIdentifier("ended_mv"))
          .exists(_.isCompleted))
      graphExecution.stop()
    }
    assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
    assert(
      heldStatusesAtReport.contains(FlowStatus.STOPPED),
      "The running flow was not stopped before the run reported.")
    assert(
      heldStoppedBeforeEndedCallback.contains(true),
      s"The running flow had not reported STOPPED when the ended flow's callback ran: " +
        s"$heldStoppedBeforeEndedCallback.")
    val heldStatuses = progressOf(updateContext, "held_mv")
    assert(
      heldStatuses.contains(FlowStatus.STOPPED) && !heldStatuses.contains(FlowStatus.COMPLETED),
      s"The running flow's events were $heldStatuses.")
    assertFinalEvents(heldStatusesAtReport, heldStatuses)
  }

  test("a fatal error from a streaming query's stop reaches the stop's caller") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "stopped_query_mv",
        query = dfFlowFunc(spark.range(3).toDF("value")))
    }
    val graph = pipelineDef.toDataflowGraph
    val context = TestPipelineUpdateContext(spark, graph, storageRoot)
    // A real query's stop cannot be made to fail, so the query is a mock of the stop's failure.
    val query = Mockito.mock(classOf[StreamingQuery])
    Mockito.doThrow(new InternalError("The query cannot be stopped.")).when(query).stop()
    val flow = new StreamingFlowExecution {
      override def identifier: TableIdentifier = fullyQualifiedIdentifier("stopped_query_mv")
      override def getOrigin: QueryOrigin = QueryOrigin()
      override def updateContext: PipelineUpdateContext = context
      override def destination: Output = graph.output.values.head
      override def flow: ResolvedFlow = graph.resolvedFlow(identifier)
      override def checkpointPath: String = ""
      override def trigger: Trigger = Trigger.AvailableNow()
      override def sqlConf: Map[String, String] = Map.empty
      override def startStream(): StreamingQuery = query
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
      flow.executeInternal()
      val stopError = intercept[InternalError] {
        flow.stop()
      }
      assert(
        stopError.getMessage == "The query cannot be stopped.",
        s"The stop reported ${stopError.getMessage}.")
    }
  }

  test("a stop error is kept when the FAILED event of its flow also fails") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("unstoppable_mv", query = dfFlowFunc(spark.range(3).toDF("value")))
    }
    val graph = pipelineDef.toDataflowGraph
    val context = new TestPipelineUpdateContext(spark, graph, storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        if (event.details == FlowProgress(FlowStatus.FAILED)) {
          throw new IllegalStateException("The FAILED event failed.")
        }
      }
    }
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(context),
      context,
      onCompletion = _ => ())
    val unstoppable = new FlowExecution {
      override def identifier: TableIdentifier = fullyQualifiedIdentifier("unstoppable_mv")
      override def getOrigin: QueryOrigin = QueryOrigin()
      override def isStreaming: Boolean = false
      override def executeInternal(): Future[Unit] = Future.successful(())
      override def destination: Output = graph.output.values.head
      override def updateContext: PipelineUpdateContext = context
      // scalastyle:off throwerror
      override def stop(): Unit = throw new InternalError("The flow cannot be stopped.")
      // scalastyle:on throwerror
    }
    // The stop is called directly, since the run reaches a flow's stop only through its stop pool.
    val stopError = intercept[InternalError] {
      graphExecution.stopFlow(unstoppable)
    }
    assert(
      stopError.getSuppressed.exists(_.isInstanceOf[IllegalStateException]),
      "The FAILED event's error was not attached to the stop's error: " +
        stopError.getSuppressed.toSeq)
  }

  test("a dependent of two failing flows is skipped once") {
    // Each parent's UDF fails when the parent runs, so both parents end as failures.
    val failingUdf = udf { (value: Long) =>
      if (value >= 0) throw new RuntimeException("The upstream failed.")
      value
    }
    val failedA = fullyQualifiedIdentifier("failed_a").quotedString
    val failedB = fullyQualifiedIdentifier("failed_b").quotedString
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "failed_a",
        query = dfFlowFunc(
          spark.range(3).toDF("value").select(failingUdf(col("value")).as("value"))))
      registerMaterializedView(
        "failed_b",
        query = dfFlowFunc(
          spark.range(3).toDF("value").select(failingUdf(col("value")).as("value"))))
      registerMaterializedView(
        "dependent_mv",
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
    assert(progressOf(updateContext, "failed_a").contains(FlowStatus.FAILED))
    assert(progressOf(updateContext, "failed_b").contains(FlowStatus.FAILED))
    for (name <- Seq("failed_a", "failed_b", "dependent_mv")) {
      assertFinalEvents(progressAtTerminal(updateContext, name), progressOf(updateContext, name))
    }
  }

  test("a stop skips a queued dependent of an ended failure with the stop's reason") {
    // The UDF fails when the flow runs, so the flow starts and then ends as a failure.
    val failingUdf = udf { (value: Long) =>
      if (value >= 0) throw new RuntimeException("The upstream failed.")
      value
    }
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "failed_mv",
        query = dfFlowFunc(spark.range(3).toDF("value").select(failingUdf(col("value")))))
      registerMaterializedView("queued_mv", query = readFlowFunc("failed_mv"))
    }
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var failedAtReport: Seq[FlowStatus] = Nil
    @volatile var queuedAtReport: Seq[FlowStatus] = Nil
    // The poll interval is long, so the stop, not the poll, records the failure that ended. With no
    // retries the failure is not waiting for one, so the queued dependent is not held back by it.
    withSQLConf(
      SQLConf.PIPELINES_STREAM_STATE_POLLING_INTERVAL.key -> "60",
      SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "0") {
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext,
        onCompletion = reason => {
          terminalReasons = terminalReasons :+ reason
          failedAtReport = progressOf(updateContext, "failed_mv")
          queuedAtReport = progressOf(updateContext, "queued_mv")
        })
      graphExecution.start()
      awaitCondition("The failed write never ended.")(
        graphExecution.flowExecutions
          .get(fullyQualifiedIdentifier("failed_mv"))
          .exists(_.isCompleted))
      graphExecution.stop()
    }
    assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
    val failedStatuses = progressOf(updateContext, "failed_mv")
    assert(
      failedStatuses.contains(FlowStatus.FAILED),
      s"The failed flow's events were $failedStatuses.")
    assertFinalEvents(failedAtReport, failedStatuses)
    assertFinalEvents(queuedAtReport, progressOf(updateContext, "queued_mv"))
    val skipMessages = updateContext.eventBuffer.getEvents
      .filter(_.details == FlowProgress(FlowStatus.SKIPPED))
      .map(_.message)
    assert(
      skipMessages.headOption.exists(_.endsWith("SKIPPED because the run was stopped.")),
      s"The skip events were $skipMessages.")
  }

  test("a batch write stopped while it runs records RUNNING before its STOPPED event") {
    resetGate()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "running_mv",
        query = dfFlowFunc(spark.range(3).toDF("value").filter(blockingUdf(col("value"))))
      )
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    updateContext.pipelineExecution.startPipeline()
    assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The batch job never started.")

    updateContext.pipelineExecution.stopPipeline()

    val statuses = progressOf(updateContext, "running_mv")
    assert(
      statuses.dropWhile(_ != FlowStatus.RUNNING) == Seq(FlowStatus.RUNNING, FlowStatus.STOPPED),
      s"The flow's events were $statuses.")
  }

  test("a stop whose flow fails with an error that is not fatal reports FailureStoppingFlow") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "linkage_stream").toDataflowGraph,
      storageRoot)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
      override def stopFlow(pf: FlowExecution): Unit = {
        // Utils.isFatalError does not treat a LinkageError as fatal, so the stop reports the
        // flow as failed, as it does for any other error.
        // scalastyle:off throwerror
        throw new LinkageError("The flow cannot be stopped.")
        // scalastyle:on throwerror
      }
    }
    graphExecution.start()
    assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")

    val thrown = intercept[RunTerminationException](graphExecution.stop())

    val expected = FailureStoppingFlow(Seq(fullyQualifiedIdentifier("linkage_stream")))
    assert(thrown.reason == expected, s"The stop threw ${thrown.reason}.")
    assert(terminalReasons == Seq(expected), s"The run reported $terminalReasons.")
  }

  test("a flow whose STOPPED event callback fails with a LinkageError is still stopped") {
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "linkage_callback_stream",
        query = Option(dfFlowFunc(input.toDF().filter(blockingUdf(col("value")))))
      )
      registerMaterializedView(
        "linkage_callback_mv",
        query = readFlowFunc("linkage_callback_stream"))
    }
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        if (event.details == FlowProgress(FlowStatus.STOPPED)) {
          // scalastyle:off throwerror
          throw new LinkageError("The STOPPED event failed.")
          // scalastyle:on throwerror
        }
      }
    }
    updateContext.pipelineExecution.startPipeline()
    assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")

    updateContext.pipelineExecution.stopPipeline()

    // The queued downstream flow is skipped only if the stop goes on past the stream's failing
    // STOPPED event.
    assert(
      progressOf(updateContext, "linkage_callback_stream").contains(FlowStatus.STOPPED),
      "The stream was not stopped.")
    assert(
      progressOf(updateContext, "linkage_callback_mv").contains(FlowStatus.SKIPPED),
      "The stop did not skip the queued flow.")
    val states = runStates(updateContext)
    assert(states == Seq(RunState.CANCELED), s"The run reported $states.")
    for (name <- Seq("linkage_callback_stream", "linkage_callback_mv")) {
      assertFinalEvents(progressAtTerminal(updateContext, name), progressOf(updateContext, name))
    }
    assert(spark.streams.active.isEmpty, s"Streams are active: ${spark.streams.active.toSeq}")
  }

  test("a fatal error in a flow's stop waits for every stop and reports FailureStoppingFlow") {
    resetGate()
    val fatalInput = newStreamingInput()
    val heldInput = newStreamingInput()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "fatal_stream",
        query = Option(dfFlowFunc(fatalInput.toDF().filter(blockingUdf(col("value")))))
      )
      registerTable(
        "held_stream",
        query = Option(dfFlowFunc(heldInput.toDF().filter(blockingUdf(col("value")))))
      )
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    @volatile var heldStopped = false
    @volatile var heldStoppedAtReport = Option.empty[Boolean]
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    // The held stop starts first and is released only as the fatal stop fails. A report that does
    // not wait for the held stop usually sees it unfinished.
    val heldStopStarted = new CountDownLatch(1)
    val fatalStopFailed = new CountDownLatch(1)
    val heldStopReleased = new CountDownLatch(1)
    new Thread(() => {
      fatalStopFailed.await(60, TimeUnit.SECONDS)
      heldStopReleased.countDown()
    }).start()
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => {
        terminalReasons = terminalReasons :+ reason
        heldStoppedAtReport = Some(heldStopped)
      }) {
      override def stopFlow(pf: FlowExecution): Unit = {
        if (pf.identifier == fullyQualifiedIdentifier("fatal_stream")) {
          assert(heldStopStarted.await(60, TimeUnit.SECONDS), "The held stop never started.")
          fatalStopFailed.countDown()
          // scalastyle:off throwerror
          throw new InternalError("The flow cannot be stopped.")
          // scalastyle:on throwerror
        }
        heldStopStarted.countDown()
        assert(heldStopReleased.await(60, TimeUnit.SECONDS), "The held stop was never released.")
        super.stopFlow(pf)
        heldStopped = true
      }
    }
    graphExecution.start()
    awaitCondition("The streams never started.") {
      progressOf(updateContext, "fatal_stream").contains(FlowStatus.RUNNING) &&
        progressOf(updateContext, "held_stream").contains(FlowStatus.RUNNING)
    }

    val thrown = intercept[RunTerminationException](graphExecution.stop())

    val expected = FailureStoppingFlow(Seq(fullyQualifiedIdentifier("fatal_stream")))
    assert(thrown.reason == expected, s"The stop threw ${thrown.reason}.")
    assert(terminalReasons == Seq(expected), s"The run reported $terminalReasons.")
    assert(
      heldStoppedAtReport.contains(true),
      s"The run reported before the held flow stopped: $heldStoppedAtReport.")
  }

  test("a stop that times out leaves the flows and the report to the control thread") {
    // The control thread hangs in the second stream's startup, past the stop's timeout.
    resetGate()
    val input = newStreamingInput()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      Seq("first_stream", "second_stream").foreach { name =>
        registerTable(
          name,
          query = Option(dfFlowFunc(input.toDF().filter(blockingUdf(col("value")))))
        )
      }
    }
    val updateContext =
      TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val startupEntered = new CountDownLatch(1)
    val releaseStartup = new CountDownLatch(1)
    val startups = new AtomicInteger()
    @volatile var heldFlowName: String = null
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var heldStatusesAtReport: Seq[FlowStatus] = Nil
    def flowStatuses: Seq[FlowStatus] = updateContext.eventBuffer.getEvents
      .filter(_.origin.flowName.contains(heldFlowName))
      .map(_.details)
      .collect { case FlowProgress(status) => status }
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => {
        terminalReasons = terminalReasons :+ reason
        heldStatusesAtReport = flowStatuses
      }) {
      override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
        if (startups.incrementAndGet() == 2) {
          heldFlowName = flow.displayName
          startupEntered.countDown()
          releaseStartup.await(60, TimeUnit.SECONDS)
        }
        super.planAndStartFlow(flow)
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "2000") {
      graphExecution.start()
      val (waiter, _) = runInThread(graphExecution.awaitCompletion())
      try {
        assert(startupEntered.await(60, TimeUnit.SECONDS), "The second startup was never entered.")
        assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "No stream ran.")
        intercept[TimeoutException](graphExecution.stop())
        assert(terminalReasons.isEmpty, s"The stop reported $terminalReasons.")
        assert(spark.streams.active.size == 1, "The stop stopped the running stream.")
        assert(!flowStatuses.contains(FlowStatus.SKIPPED), "The stop skipped the held flow.")
      } finally {
        releaseStartup.countDown()
        waiter.join(60 * 1000)
      }
      assert(!waiter.isAlive, "The control thread did not exit once released.")
      assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
      assert(
        flowStatuses.contains(FlowStatus.STOPPED) && !flowStatuses.contains(FlowStatus.SKIPPED),
        s"The flow whose startup was held had $flowStatuses.")
      assertFinalEvents(heldStatusesAtReport, flowStatuses)
      assert(spark.streams.active.isEmpty, s"Streams are active: ${spark.streams.active.toSeq}")
    }
  }

  test("a flow whose STOPPED event callback is interrupted is still stopped") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = new TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "interrupted_stream").toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        if (event.details == FlowProgress(FlowStatus.STOPPED)) {
          throw new InterruptedException("The STOPPED event was interrupted.")
        }
      }
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "30000") {
      updateContext.pipelineExecution.startPipeline()
      assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")
      // The stop succeeds: the flow has stopped, and only its STOPPED callback failed.
      updateContext.pipelineExecution.stopPipeline()

      assert(flowStatuses(updateContext).contains(FlowStatus.STOPPED), "The flow was not stopped.")
      val states = runStates(updateContext)
      assert(states == Seq(RunState.CANCELED), s"The run reported $states.")
      assertFinalEvents(
        progressAtTerminal(updateContext, "interrupted_stream"),
        progressOf(updateContext, "interrupted_stream"))
      assert(spark.streams.active.isEmpty, s"Streams are active: ${spark.streams.active.toSeq}")
    }
  }

  test("a skip event that fails during a stop does not change the run's outcome") {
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
          // The stop skips the queued downstream flow.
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
        skipMessages.headOption.exists(_.endsWith("SKIPPED because the run was stopped.")),
        s"The stop's skip events were $skipMessages.")
      assertFinalEvents(
        progressAtTerminal(updateContext, s"${kind}_mv"),
        progressOf(updateContext, s"${kind}_mv"))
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
      // The run has published its graph, so the stop waits on that graph.
      val (stopThread, stopError) = runInThread {
        assert(updateContext.pipelineExecution.graphExecution.nonEmpty)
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
      assertFinalEvents(
        progressAtTerminal(updateContext, "blocked_stream"),
        progressOf(updateContext, "blocked_stream"))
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
      assert(!streamsActiveAtReturn, "runPipeline returned while the stream was active.")
      assert(callerInterruptKept, "runPipeline cleared the interrupt of its caller.")
    } finally {
      releaseGate()
      runner.join(60 * 1000)
    }
  }

  /**
   * A flow whose plan is built during graph resolution, and holds that resolution task until the
   * test releases it. Returns the flow definition and the latch the held task counts down on entry.
   */
  private def heldResolutionPipeline(
      input: MemoryStream[Long],
      entered: CountDownLatch,
      release: CountDownLatch): TestGraphRegistrationContext = {
    new TestGraphRegistrationContext(spark) {
      registerTable(
        "held_table",
        query = Option(heldFlowFunc(
          () => {
            entered.countDown()
            release.await(60, TimeUnit.SECONDS)
            ()
          },
          input)))
    }
  }

  test("an interrupt waits for a resolution task in flight, then the run reports CANCELED") {
    val input = newStreamingInput()
    val resolutionEntered = new CountDownLatch(1)
    val releaseResolution = new CountDownLatch(1)
    val pipelineDef = heldResolutionPipeline(input, resolutionEntered, releaseResolution)
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    @volatile var callerInterruptKept = false
    val (runner, runError) = runInThread {
      try updateContext.pipelineExecution.runPipeline()
      finally callerInterruptKept = Thread.currentThread().isInterrupted
    }
    try {
      assert(resolutionEntered.await(60, TimeUnit.SECONDS), "Resolution never reached the flow.")
      runner.interrupt()
      // The run must not report while the held resolution task is still running.
      runner.join(1000)
      assert(runner.isAlive, "runPipeline returned while a resolution task was still held.")
      assert(runStates(updateContext).isEmpty, "The run reported before resolution finished.")

      releaseResolution.countDown()
      runner.join(60 * 1000)
      assert(!runner.isAlive, "runPipeline did not return after resolution finished.")
      assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
      val states = runStates(updateContext)
      assert(states == Seq(RunState.CANCELED), s"The run reported $states.")
      assert(flowStatuses(updateContext).isEmpty, "A flow was recorded.")
      assert(callerInterruptKept, "runPipeline cleared the interrupt of its caller.")
    } finally {
      releaseResolution.countDown()
      runner.join(60 * 1000)
    }
  }

  test("an interrupt whose resolution outlives the timeout cancels the run with a warning") {
    val logAppender = new LogAppender("resolution timeout")
    withLogAppender(logAppender) {
      withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "1000") {
        val input = newStreamingInput()
        val resolutionEntered = new CountDownLatch(1)
        val releaseResolution = new CountDownLatch(1)
        val pipelineDef = heldResolutionPipeline(input, resolutionEntered, releaseResolution)
        val updateContext =
          TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
        @volatile var callerInterruptKept = false
        val (runner, runError) = runInThread {
          try updateContext.pipelineExecution.runPipeline()
          finally callerInterruptKept = Thread.currentThread().isInterrupted
        }
        try {
          assert(
            resolutionEntered.await(60, TimeUnit.SECONDS),
            "Resolution never reached the flow.")
          runner.interrupt()
          runner.join(60 * 1000)
          assert(!runner.isAlive, "runPipeline did not return once its timeout ran out.")
          assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
          val states = runStates(updateContext)
          assert(states == Seq(RunState.CANCELED), s"The run reported $states.")
          val warned = logAppender.loggingEvents.exists { e =>
            e.getLevel == Level.WARN && e.getMessage.getFormattedMessage.contains("resolution task")
          }
          assert(warned, "The run did not log a warning about the resolution tasks still running.")
          assert(callerInterruptKept, "runPipeline cleared the interrupt of its caller.")
        } finally {
          releaseResolution.countDown()
          runner.join(60 * 1000)
        }
      }
    }
  }

  test("a second runPipeline call on the same execution fails at once and reports nothing") {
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

    // A run is single use, so a second run fails before it touches the graph or reports.
    intercept[IllegalStateException](updateContext.pipelineExecution.runPipeline())

    val states = runStates(updateContext)
    assert(states == Seq(RunState.CANCELED), s"The runs reported $states.")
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
      streamingPipeline(input, "blocked_stream").toDataflowGraph,
      storageRoot)

    updateContext.pipelineExecution.stopPipeline()
    updateContext.pipelineExecution.runPipeline()

    assert(runStates(updateContext) == Seq(RunState.CANCELED))
    assert(flowStatuses(updateContext).isEmpty, "A flow was recorded.")
    assert(spark.streams.active.isEmpty, "A stream started.")
    assert(PipelineRunStopSuite.entered.getCount == 1L, "A flow's UDF ran.")
  }

  test("a stop during setup waits for setup to reach a safe point, then ends the run as CANCELED") {
    resetGate()
    val input = newStreamingInput()
    val setupEntered = new CountDownLatch(1)
    val releaseSetup = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "blocked_stream",
        query = Option(heldFlowFunc(
          () => {
            setupEntered.countDown()
            releaseSetup.await(60, TimeUnit.SECONDS)
            ()
          },
          input)))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val (runner, runError) = runInThread(updateContext.pipelineExecution.runPipeline())
    try {
      assert(setupEntered.await(60, TimeUnit.SECONDS), "Setup never reached the flow.")
      val (stopper, stopError) = runInThread(updateContext.pipelineExecution.stopPipeline())
      awaitTimedWaiting(stopper)

      releaseSetup.countDown()
      stopper.join(60 * 1000)
      runner.join(60 * 1000)
      assert(!stopper.isAlive && !runner.isAlive, "The stop or the run did not return.")
      assert(stopError.get() == null, s"stopPipeline failed: ${stopError.get()}")
      assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
      assert(runStates(updateContext) == Seq(RunState.CANCELED))
      assert(flowStatuses(updateContext).isEmpty, "A flow was recorded.")
      assert(spark.streams.active.isEmpty, "A stream started.")
      assert(PipelineRunStopSuite.entered.getCount == 1L, "A flow's UDF ran.")
    } finally {
      releaseSetup.countDown()
      releaseGate()
      runner.join(60 * 1000)
    }
  }

  test("a stop after the graph is published waits for the run, which starts no flow") {
    resetGate()
    val input = newStreamingInput()
    val startEntered = new CountDownLatch(1)
    val releaseStart = new CountDownLatch(1)
    val updateContext = new TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "blocked_stream").toDataflowGraph,
      storageRoot) {
      override lazy val flowProgressEventLogger: FlowProgressEventLogger =
        new FlowProgressEventLogger(eventCallback = eventCallback) {
          // Held once, in start(), after the graph is published and before its control thread runs.
          override def recordQueued(flow: ResolvedFlow): Unit = {
            if (startEntered.getCount > 0) {
              startEntered.countDown()
              releaseStart.await(60, TimeUnit.SECONDS)
            }
            super.recordQueued(flow)
          }
        }
    }
    val (runner, runError) = runInThread(updateContext.pipelineExecution.runPipeline())
    try {
      assert(startEntered.await(60, TimeUnit.SECONDS), "The run never reached start().")
      val (stopper, stopError) = runInThread(updateContext.pipelineExecution.stopPipeline())
      awaitTimedWaiting(stopper)

      releaseStart.countDown()
      stopper.join(60 * 1000)
      runner.join(60 * 1000)
      assert(!stopper.isAlive && !runner.isAlive, "The stop or the run did not return.")
      assert(stopError.get() == null, s"stopPipeline failed: ${stopError.get()}")
      assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
      assert(runStates(updateContext) == Seq(RunState.CANCELED))
      val started = flowStatuses(updateContext).filter { status =>
        status == FlowStatus.STARTING || status == FlowStatus.RUNNING
      }
      assert(started.isEmpty, s"A flow started: $started")
      assert(spark.streams.active.isEmpty, "A stream started.")
      assert(PipelineRunStopSuite.entered.getCount == 1L, "A flow's UDF ran.")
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
        registerMaterializedView("from_range", query = dfFlowFunc(spark.range(3).toDF()))
      }.toDataflowGraph,
      storageRoot)
    updateContext.pipelineExecution.runPipeline()

    updateContext.pipelineExecution.stopPipeline()

    assert(runStates(updateContext) == Seq(RunState.COMPLETED))
  }

  test("a session close's stops reach a run in setup and a running run, and wait for both") {
    // Same sequence as SessionHolder.removeAllPipelineExecutions: every run is asked to stop before
    // any stop waits. The session holder itself is not exercised here.
    resetGate()
    val input = newStreamingInput()
    val setupEntered = new CountDownLatch(1)
    val releaseSetup = new CountDownLatch(1)
    val setupPipeline = new TestGraphRegistrationContext(spark) {
      registerTable(
        "setup_stream",
        query = Option(heldFlowFunc(
          () => {
            setupEntered.countDown()
            releaseSetup.await(60, TimeUnit.SECONDS)
            ()
          },
          input)))
    }
    val setupContext = TestPipelineUpdateContext(spark, setupPipeline.toDataflowGraph, storageRoot)
    val runningContext = TestPipelineUpdateContext(
      spark,
      streamingPipeline(newStreamingInput(), "running_stream").toDataflowGraph,
      storageRoot)
    val (setupRunner, setupRunError) = runInThread(setupContext.pipelineExecution.runPipeline())
    val (runningRunner, runningRunError) =
      runInThread(runningContext.pipelineExecution.runPipeline())
    try {
      assert(setupEntered.await(60, TimeUnit.SECONDS), "Setup never reached the flow.")
      assert(PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS), "The stream never started.")

      val executions = Seq(setupContext.pipelineExecution, runningContext.pipelineExecution)
      executions.foreach(_.requestStop())
      val (closer, closeError) = runInThread(executions.foreach(_.stopPipeline()))
      awaitConditionFor(2000)(!closer.isAlive)
      assert(closer.isAlive, "The close returned while the run in setup was still held.")

      releaseSetup.countDown()
      closer.join(60 * 1000)
      setupRunner.join(60 * 1000)
      runningRunner.join(60 * 1000)
      assert(!closer.isAlive, "The close did not return.")
      assert(closeError.get() == null, s"The close failed: ${closeError.get()}")
      assert(setupRunError.get() == null && runningRunError.get() == null)
      assert(runStates(setupContext) == Seq(RunState.CANCELED))
      assert(runStates(runningContext) == Seq(RunState.CANCELED))
      assert(flowStatuses(setupContext).isEmpty, "The run in setup recorded a flow.")
      assert(spark.streams.active.isEmpty, "A stream is still active.")
    } finally {
      releaseSetup.countDown()
      releaseGate()
      setupRunner.join(60 * 1000)
      runningRunner.join(60 * 1000)
    }
  }

  private def streamListenerCount: Int = {
    spark.streams.listListeners().count(_.isInstanceOf[StreamListener])
  }

  /** A logger whose queueing fails, so a run's graph is published and then its start fails. */
  private def failingQueueLogger(callback: PipelineEvent => Unit): FlowProgressEventLogger = {
    new FlowProgressEventLogger(eventCallback = callback) {
      override def recordQueued(flow: ResolvedFlow): Unit = {
        throw new IllegalStateException("The event logger failed.")
      }
    }
  }

  test("a stop after a failed startPipeline returns, since the failure has been reported") {
    resetGate()
    val input = newStreamingInput()
    val listenersBefore = streamListenerCount
    val updateContext = new TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "blocked_stream").toDataflowGraph,
      storageRoot) {
      override lazy val flowProgressEventLogger: FlowProgressEventLogger =
        failingQueueLogger(eventCallback)
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "5000") {
      intercept[IllegalStateException](updateContext.pipelineExecution.startPipeline())
      val (stopper, stopError) = runInThread(updateContext.pipelineExecution.stopPipeline())
      stopper.join(30 * 1000)
      assert(!stopper.isAlive, "stopPipeline did not return.")
      assert(stopError.get() == null, s"stopPipeline failed: ${stopError.get()}")
      assert(runStates(updateContext) == Seq(RunState.FAILED))
      assert(streamListenerCount == listenersBefore, "The failed start left a listener registered.")
    }
  }

  test("a setup failure after a stop is requested reports CANCELED") {
    resetGate()
    val setupEntered = new CountDownLatch(1)
    val releaseSetup = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "failing_stream",
        query = Option(FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
          setupEntered.countDown()
          releaseSetup.await(60, TimeUnit.SECONDS)
          throw new IllegalStateException("The flow failed to analyze.")
        }))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val (runner, runError) = runInThread(updateContext.pipelineExecution.runPipeline())
    try {
      assert(setupEntered.await(60, TimeUnit.SECONDS), "Setup never reached the flow.")
      val (stopper, stopError) = runInThread(updateContext.pipelineExecution.stopPipeline())
      awaitTimedWaiting(stopper)

      releaseSetup.countDown()
      stopper.join(60 * 1000)
      runner.join(60 * 1000)
      assert(!stopper.isAlive && !runner.isAlive, "The stop or the run did not return.")
      assert(stopError.get() == null, s"stopPipeline failed: ${stopError.get()}")
      assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
      assert(runStates(updateContext) == Seq(RunState.CANCELED), s"${runStates(updateContext)}")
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
          "resolution_held_stream",
          query = Option(FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
            if (holdResolution) {
              resolving.countDown()
              releaseResolution.await(60, TimeUnit.SECONDS)
            }
            input.toDF().logicalPlan
          })
        )
      }
      context.toDataflowGraph
    }
    val root = Files.createTempDirectory("resolution-stop-checkpoints").toFile.getCanonicalPath
    val tableName = fullyQualifiedIdentifier("resolution_held_stream").quotedString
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
        val (stopper, stopError) = runInThread(fullRefresh.pipelineExecution.stopPipeline())
        awaitTimedWaiting(stopper)

        releaseResolution.countDown()
        stopper.join(60 * 1000)
        runner.join(60 * 1000)
        assert(!stopper.isAlive && !runner.isAlive, "The stop or the run did not return.")
        assert(stopError.get() == null, s"stopPipeline failed: ${stopError.get()}")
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
    def pipeline: DataflowGraph = streamingPipeline(input, "held_stream").toDataflowGraph
    val root = Files.createTempDirectory("held-checkpoints").toFile.getCanonicalPath
    val tableName = fullyQualifiedIdentifier("held_stream").quotedString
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
        val (stopper, stopError) = runInThread(fullRefresh.pipelineExecution.stopPipeline())
        awaitTimedWaiting(stopper)

        releaseCheckpoint.countDown()
        stopper.join(60 * 1000)
        runner.join(60 * 1000)
        assert(!stopper.isAlive && !runner.isAlive, "The stop or the run did not return.")
        assert(stopError.get() == null, s"stopPipeline failed: ${stopError.get()}")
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

  test("an interrupt pending when a checkpoint reset returns does not cut the table setup short") {
    resetGate()
    releaseGate()
    val input = newStreamingInput()
    def pipeline: DataflowGraph = streamingPipeline(input, "held_stream").toDataflowGraph
    val root = Files.createTempDirectory("reset-interrupt-checkpoints").toFile.getCanonicalPath
    val tableName = fullyQualifiedIdentifier("held_stream").quotedString
    spark.conf.set("fs.file.impl", classOf[HoldingLocalFileSystem].getName)
    spark.conf.set("fs.file.impl.disable.cache", "true")
    try {
      // A first run that completes, so that the full refresh has a checkpoint to roll.
      val firstRun = TestPipelineUpdateContext(spark, pipeline, root)
      firstRun.pipelineExecution.runPipeline()
      assert(runStates(firstRun) == Seq(RunState.COMPLETED))
      assert(spark.table(tableName).count() > 0L, "The first run wrote no rows.")

      // The first checkpoint the reset creates interrupts the run's thread, so the interrupt is
      // pending when the reset returns.
      PipelineRunStopSuite.interruptCheckpointMkdirs = true
      val fullRefresh = TestPipelineUpdateContext(
        spark, pipeline, root, fullRefreshTables = AllTables)
      val (runner, runError) = runInThread(fullRefresh.pipelineExecution.runPipeline())
      runner.join(60 * 1000)
      assert(!runner.isAlive, "The full refresh did not return.")
      assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
      assert(runStates(fullRefresh) == Seq(RunState.CANCELED))
      // The full refresh truncated the table in its setup. The pending interrupt did not cut it
      // short, and the run was canceled at the next stop check.
      assert(spark.table(tableName).count() == 0L, "The table setup was cut short.")
      val started = flowStatuses(fullRefresh).filter { status =>
        status == FlowStatus.STARTING || status == FlowStatus.RUNNING
      }
      assert(started.isEmpty, s"A flow started: $started")
    } finally {
      PipelineRunStopSuite.interruptCheckpointMkdirs = false
      spark.conf.unset("fs.file.impl")
      spark.conf.unset("fs.file.impl.disable.cache")
    }
  }

  test("a dry run stopped before it starts reports CANCELED without resolving the graph") {
    resetGate()
    val input = newStreamingInput()
    val resolutions = new AtomicInteger()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "blocked_stream",
        query = Option(FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
          resolutions.incrementAndGet()
          input.toDF().filter(blockingUdf(col("value"))).logicalPlan
        }))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)

    updateContext.pipelineExecution.stopPipeline()
    updateContext.pipelineExecution.dryRunPipeline()

    assert(runStates(updateContext) == Seq(RunState.CANCELED))
    assert(resolutions.get() == 0, "The graph was resolved after the stop.")
  }

  test("a dry run stopped during resolution reports CANCELED once resolution ends") {
    resetGate()
    val input = newStreamingInput()
    val resolutionEntered = new CountDownLatch(1)
    val releaseResolution = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "blocked_stream",
        query = Option(heldFlowFunc(
          () => {
            resolutionEntered.countDown()
            releaseResolution.await(60, TimeUnit.SECONDS)
            ()
          },
          input)))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val (dryRunner, dryRunError) = runInThread(updateContext.pipelineExecution.dryRunPipeline())
    try {
      assert(resolutionEntered.await(60, TimeUnit.SECONDS), "Resolution never reached the flow.")
      val (stopper, stopError) = runInThread(updateContext.pipelineExecution.stopPipeline())
      awaitTimedWaiting(stopper)

      releaseResolution.countDown()
      stopper.join(60 * 1000)
      dryRunner.join(60 * 1000)
      assert(!stopper.isAlive && !dryRunner.isAlive, "The stop or the dry run did not return.")
      assert(stopError.get() == null, s"stopPipeline failed: ${stopError.get()}")
      assert(dryRunError.get() == null, s"dryRunPipeline failed: ${dryRunError.get()}")
      assert(runStates(updateContext) == Seq(RunState.CANCELED))
    } finally {
      releaseResolution.countDown()
      releaseGate()
      dryRunner.join(60 * 1000)
    }
  }

  test("a dry run that is not stopped reports completion") {
    val updateContext = TestPipelineUpdateContext(
      spark,
      new TestGraphRegistrationContext(spark) {
        registerMaterializedView("from_range", query = dfFlowFunc(spark.range(3).toDF()))
      }.toDataflowGraph,
      storageRoot)

    updateContext.pipelineExecution.dryRunPipeline()

    assert(runStates(updateContext) == Seq(RunState.COMPLETED))
  }

  test("an exception the CANCELED callback throws reaches the caller of startPipeline") {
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

    updateContext.pipelineExecution.requestStop()
    val thrown = intercept[RuntimeException](updateContext.pipelineExecution.startPipeline())

    assert(thrown eq canceledError)
    assert(runStates(updateContext) == Seq(RunState.CANCELED))
    assert(spark.streams.active.isEmpty, "A stream started.")
  }

  test("a run canceled in setup keeps its caller's interrupt status") {
    resetGate()
    val input = newStreamingInput()
    val updateContext = TestPipelineUpdateContext(
      spark,
      streamingPipeline(input, "blocked_stream").toDataflowGraph,
      storageRoot)
    updateContext.pipelineExecution.requestStop()

    Thread.currentThread().interrupt()
    try {
      updateContext.pipelineExecution.runPipeline()
      assert(Thread.currentThread().isInterrupted, "The caller's interrupt was cleared.")
    } finally {
      Thread.interrupted()
    }
    assert(runStates(updateContext) == Seq(RunState.CANCELED))
  }

  test("a stop that times out in setup throws, and the run ends once setup reaches the stop") {
    resetGate()
    val input = newStreamingInput()
    val setupEntered = new CountDownLatch(1)
    val releaseSetup = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "held_stream",
        query = Option(heldFlowFunc(
          () => {
            setupEntered.countDown()
            releaseSetup.await(60, TimeUnit.SECONDS)
            ()
          },
          input)))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "1000") {
      val (runner, runError) = runInThread(updateContext.pipelineExecution.runPipeline())
      try {
        assert(setupEntered.await(60, TimeUnit.SECONDS), "Setup never reached the flow.")
        intercept[TimeoutException](updateContext.pipelineExecution.stopPipeline())
        assert(runStates(updateContext).isEmpty, "The run reported while setup was held.")

        releaseSetup.countDown()
        runner.join(60 * 1000)
        assert(!runner.isAlive, "The run did not return after setup was released.")
        assert(runError.get() == null, s"runPipeline failed: ${runError.get()}")
        assert(runStates(updateContext) == Seq(RunState.CANCELED))
        assert(flowStatuses(updateContext).isEmpty, "A flow was recorded.")
        assert(PipelineRunStopSuite.entered.getCount == 1L, "A flow's UDF ran.")
      } finally {
        releaseSetup.countDown()
        releaseGate()
        runner.join(60 * 1000)
      }
    }
  }

  test("a pending interrupt of the caller ends the run as CANCELED at the next stage") {
    resetGate()
    val input = newStreamingInput()
    val resolutions = new AtomicInteger()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "blocked_stream",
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

  test("an interrupt of the caller that lands as a run starts ends the run as CANCELED") {
    // The interrupt lands when the flow is queued, after the run's graph is published and before
    // its control thread starts. The run ends as a stop before any flow starts.
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("queued_mv", query = dfFlowFunc(spark.range(3).toDF("value")))
    }
    val interruptOnQueued = new AtomicBoolean(true)
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override def flowProgressEventLogger: FlowProgressEventLogger = {
        new FlowProgressEventLogger(eventCallback = { event =>
          val queued = event.details == FlowProgress(FlowStatus.QUEUED)
          if (queued && interruptOnQueued.getAndSet(false)) Thread.currentThread().interrupt()
          eventCallback(event)
        })
      }
    }
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason)
    // The start runs on its own thread, so the interrupt is the starter's alone.
    val (starter, starterError) = runInThread(graphExecution.start())
    starter.join(60 * 1000)
    assert(!starter.isAlive, "The start did not return.")
    assert(starterError.get == null, s"The start threw ${starterError.get}.")
    assert(!interruptOnQueued.get, "The flow was never queued, so the interrupt was not raised.")
    graphExecution.awaitCompletion()
    val expected = RunCanceled()
    assert(terminalReasons == Seq(expected), s"The run reported $terminalReasons.")
    assert(
      graphExecution.getRunTerminationReason == expected,
      s"The run's termination reason is ${graphExecution.getRunTerminationReason}.")
    val statuses = progressOf(updateContext, "queued_mv")
    assert(!statuses.contains(FlowStatus.STARTING), s"The flow started: $statuses.")
  }

  test("a checkpoint reset's interrupt-type I/O error, with no caller interrupt, fails the run") {
    resetGate()
    releaseGate()
    val input = newStreamingInput()
    def pipeline: DataflowGraph = streamingPipeline(input, "held_stream").toDataflowGraph
    val root = Files.createTempDirectory("reset-io-interrupt-checkpoints").toFile.getCanonicalPath
    val tableName = fullyQualifiedIdentifier("held_stream").quotedString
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

  test("a setup step the caller's interrupt cuts short ends the run as CANCELED") {
    // Flows are resolved on other threads, so the step interrupts the caller, as an interrupt of
    // the caller during setup does.
    val caller = Thread.currentThread()
    Seq[(String, () => Throwable, RunState)](
      ("an interrupted step", () => new ClosedByInterruptException(), RunState.CANCELED),
      ("a failed step", () => new IllegalStateException("The flow failed."), RunState.FAILED)
    ).foreach { case (kind, failure, expected) =>
      resetGate()
      val pipelineDef = new TestGraphRegistrationContext(spark) {
        registerTable(
          "failing_stream",
          query = Option(FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
            if (expected == RunState.CANCELED) caller.interrupt()
            throw failure()
          }))
      }
      val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
      try {
        updateContext.pipelineExecution.runPipeline()
        assert(
          runStates(updateContext) == Seq(expected),
          s"$kind reported ${runStates(updateContext)}.")
        assert(Thread.currentThread().isInterrupted == (expected == RunState.CANCELED),
          s"$kind left the caller's interrupt status wrong.")
      } finally {
        Thread.interrupted()
      }
      assert(!flowStatuses(updateContext).contains(FlowStatus.STARTING), s"$kind started a flow.")
    }
  }

  test("a LinkageError from a batch write's asynchronous body ends the run as FAILED") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "linkage_write_mv",
        query = dfFlowFunc(spark.range(1).toDF()),
        format = Option(classOf[LinkageErrorTableProvider].getName))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    @volatile var terminal: Option[RunTerminationReason] = None
    val reported = new CountDownLatch(1)
    withSQLConf(SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "0") {
      val graph = initializeGraph(updateContext)
      // Creating the table has succeeded, so only the write's load of the table fails.
      // scalastyle:off throwerror
      LinkageErrorTableProvider.loadError =
        Some(new LinkageError("The table provider cannot open a table."))
      // scalastyle:on throwerror
      val graphExecution = new TriggeredGraphExecution(
        graph,
        updateContext,
        onCompletion = reason => {
          terminal = Some(reason)
          reported.countDown()
        })
      try {
        graphExecution.start()
        // The write's future completes with the error, so the run reports without any stop.
        assert(
          reported.await(60, TimeUnit.SECONDS),
          "The run did not report after its write threw.")
        assert(terminal.exists(_.terminalState == RunState.FAILED), s"The run reported $terminal.")
      } finally {
        graphExecution.stop()
        LinkageErrorTableProvider.loadError = None
      }
    }
  }

  test("a fatal error from a batch write fails its flow, and other flows keep running") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "fatal_write_mv",
        query = dfFlowFunc(spark.range(1).toDF()),
        format = Option(classOf[LinkageErrorTableProvider].getName))
      // Reads the failed write, so it is skipped for the upstream failure.
      registerMaterializedView(
        "fatal_read_mv",
        query = sqlFlowFunc(spark, "SELECT * FROM fatal_write_mv"))
      // Held until the write's FAILED event, then completes.
      registerMaterializedView(
        "gate_mv",
        query = dfFlowFunc(spark.range(3).toDF("value").filter(blockingUdf(col("value")))))
      // Reads the gate, so it can start only after the write's FAILED event, and only if the run
      // keeps scheduling after the fatal error.
      registerMaterializedView(
        "after_gate_mv",
        query = sqlFlowFunc(spark, "SELECT * FROM gate_mv"))
    }
    resetGate()
    // scalastyle:off throwerror
    val fatal = new InternalError("The table provider cannot open a table.")
    // scalastyle:on throwerror
    val writeName = fullyQualifiedIdentifier("fatal_write_mv").unquotedString
    val writeFailed = new CountDownLatch(1)
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        if (event.details == FlowProgress(FlowStatus.FAILED) &&
          event.origin.flowName.contains(writeName)) {
          writeFailed.countDown()
        }
      }
    }
    @volatile var terminal: Option[RunTerminationReason] = None
    @volatile var writeAtReport: Seq[FlowStatus] = Nil
    @volatile var readerAtReport: Seq[FlowStatus] = Nil
    val reported = new CountDownLatch(1)
    val graph = initializeGraph(updateContext)
    // Creating the table has succeeded, so only the write's load of the table fails. The default
    // retry count is kept: a fatal error must not be retried.
    // scalastyle:off throwerror
    LinkageErrorTableProvider.loadError = Some(fatal)
    // scalastyle:on throwerror
    val graphExecution = new TriggeredGraphExecution(
      graph,
      updateContext,
      onCompletion = reason => {
        terminal = Some(reason)
        writeAtReport = progressOf(updateContext, "fatal_write_mv")
        readerAtReport = progressOf(updateContext, "after_gate_mv")
        reported.countDown()
      })
    try {
      graphExecution.start()
      assert(writeFailed.await(60, TimeUnit.SECONDS), "The write's FAILED event did not arrive.")
      // The reader starts only if the run keeps scheduling after the fatal error, so its
      // completion shows that. A rethrow would stop the run before the reader starts.
      releaseGate()
      assert(
        reported.await(60, TimeUnit.SECONDS),
        "The run did not report after its write threw a fatal error.")
      val reader = progressOf(updateContext, "after_gate_mv")
      assert(reader.contains(FlowStatus.COMPLETED), s"The flow that reads the gate: $reader.")
      assert(terminal.exists(_.terminalState == RunState.FAILED), s"The run reported $terminal.")
      // The run ends with the fatal write's failure as its reason, and the fatal error as its
      // cause.
      assert(
        terminal.exists {
          case QueryExecutionFailure(flowName, _, _) => flowName.endsWith("fatal_write_mv")
          case _ => false
        },
        s"The run's reason was $terminal, not the fatal write's failure.")
      assert(
        terminal.flatMap(_.cause).contains(fatal),
        s"The run's cause was ${terminal.flatMap(_.cause)}, not the fatal error.")
      // The write's FAILED event is at ERROR, and its reader is skipped for the upstream failure.
      val writeLevels = failureLevels(updateContext, "fatal_write_mv")
      assert(writeLevels == Seq(EventLevel.ERROR), s"The write's FAILED levels: $writeLevels")
      val readerSkips = skipMessages(updateContext, "fatal_read_mv")
      assert(
        readerSkips.exists(_.contains("SKIPPED due to upstream failure")),
        s"The reader's SKIPPED messages: $readerSkips")
      assert(
        progressOf(updateContext, "fatal_write_mv").count(_ == FlowStatus.RUNNING) == 1,
        "The write was retried after a fatal error.")
      assertFinalEvents(writeAtReport, progressOf(updateContext, "fatal_write_mv"))
      assertFinalEvents(readerAtReport, progressOf(updateContext, "after_gate_mv"))
    } finally {
      releaseGate()
      graphExecution.stop()
      LinkageErrorTableProvider.loadError = None
    }
  }

  test("a fatal error on a stream's query thread ends the flow without a retry") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "fatal_stream",
        query = Option(dfFlowFunc(spark.readStream
          .format(classOf[FatalOffsetSourceProvider].getName)
          .load())))
      // Reads the failed stream, so it is skipped for the upstream failure.
      registerMaterializedView(
        "fatal_stream_reader",
        query = sqlFlowFunc(spark, "SELECT * FROM fatal_stream"))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    @volatile var terminal: Option[RunTerminationReason] = None
    val reported = new CountDownLatch(1)
    val graph = initializeGraph(updateContext)
    // Retries are enabled, so the test fails if the fatal error is retried. The query thread
    // raises the error on the driver, as its offset read does.
    // scalastyle:off throwerror
    val fatal = new InternalError("The source cannot read its offset.")
    FatalOffsetSourceProvider.offsetError = Some(fatal)
    // scalastyle:on throwerror
    val graphExecution = new TriggeredGraphExecution(
      graph,
      updateContext,
      onCompletion = reason => {
        terminal = Some(reason)
        reported.countDown()
      })
    withSQLConf(
        SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "2",
        SQLConf.PIPELINES_WATCHDOG_MIN_RETRY_TIME_IN_SECONDS.key -> "1",
        SQLConf.PIPELINES_WATCHDOG_MAX_RETRY_TIME_IN_SECONDS.key -> "1") {
      try {
        graphExecution.start()
        assert(
          reported.await(60, TimeUnit.SECONDS),
          "The run did not report after its stream's query thread raised a fatal error.")
        assert(terminal.exists(_.terminalState == RunState.FAILED), s"The run reported $terminal.")
        assert(
          terminal.flatMap(_.cause).contains(fatal),
          s"The run's cause was ${terminal.flatMap(_.cause)}, not the fatal error.")
        val levels = failureLevels(updateContext, "fatal_stream")
        assert(levels == Seq(EventLevel.ERROR), s"The stream's FAILED levels: $levels")
        val statuses = progressOf(updateContext, "fatal_stream")
        assert(
          statuses.count(_ == FlowStatus.STARTING) == 1,
          s"The stream was started again after a fatal error: $statuses.")
        val readerSkips = skipMessages(updateContext, "fatal_stream_reader")
        assert(
          readerSkips.exists(_.contains("SKIPPED due to upstream failure")),
          s"The reader's SKIPPED messages: $readerSkips")
      } finally {
        graphExecution.stop()
        FatalOffsetSourceProvider.offsetError = None
      }
    }
  }

  test("a stop reaches every running flow when more flows run than the default limit") {
    // Each flow's stream holds in its UDF until the gate opens, so every flow is still running when
    // the stop starts. Each stream's stop is held inside its query, so a stop that has started
    // keeps its stop-pool thread until the test releases it. Every flow's stop must start while
    // they are held.
    resetGate()
    val flowCount = 17
    val input = newStreamingInput()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      (1 to flowCount).foreach { i =>
        registerTable(
          s"blocked_stream_$i",
          query = Option(dfFlowFunc(input.toDF().filter(blockingUdf(col("value"))))))
      }
    }
    // Production records every event through one event logger, so the test uses one too.
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      private lazy val sharedLogger = new FlowProgressEventLogger(eventCallback = eventCallback)
      override def flowProgressEventLogger: FlowProgressEventLogger = sharedLogger
    }
    val stopsEntered = new CountDownLatch(flowCount)
    val releaseStops = new CountDownLatch(1)
    withSQLConf(SQLConf.PIPELINES_MAX_CONCURRENT_FLOWS.key -> (flowCount + 3).toString) {
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext,
        onCompletion = _ => ()) {
        override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
          val execution = streamWriteOf(
            updateContext,
            flow.identifier.table,
            Trigger.AvailableNow(),
            query => queryWithHeldStop(query, stopsEntered, releaseStops))
          updateContext.flowProgressEventLogger.recordStart(execution)
          flowExecutions.put(flow.identifier, execution)
          execution.executeAsync()
          Option(execution)
        }
      }
      try {
        graphExecution.start()
        awaitCondition("The flows did not all start.")(
          (1 to flowCount).forall(i =>
            progressOf(updateContext, s"blocked_stream_$i").contains(FlowStatus.RUNNING)))
        val stopper = new Thread(() => graphExecution.stop())
        stopper.start()
        assert(
          stopsEntered.await(30, TimeUnit.SECONDS),
          s"Only ${flowCount - stopsEntered.getCount} of $flowCount stops started while the " +
          "others were held.")
        releaseStops.countDown()
        stopper.join(60 * 1000)
        assert(!stopper.isAlive, "The stop did not return after its stops were released.")
        (1 to flowCount).foreach { i =>
          val statuses = progressOf(updateContext, s"blocked_stream_$i")
          assert(statuses.last == FlowStatus.STOPPED, s"Flow $i recorded $statuses.")
        }
      } finally {
        releaseStops.countDown()
        releaseGate()
        graphExecution.stop()
      }
    }
  }

  test("a LinkageError from a terminal callback on the graph thread reaches runPipeline's caller") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("linkage_terminal_mv", query = dfFlowFunc(spark.range(1).toDF()))
    }
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        // A completed run reports from the graph's thread, and the caller must still get the error.
        if (event.details == RunProgress(RunState.COMPLETED)) {
          // scalastyle:off throwerror
          throw new LinkageError("The terminal callback failed.")
          // scalastyle:on throwerror
        }
      }
    }
    val thrown = intercept[LinkageError](updateContext.pipelineExecution.runPipeline())
    assert(thrown.getMessage == "The terminal callback failed.", s"The caller got $thrown.")
  }

  test("a failure without a stop says that the queued flows were skipped because the run failed") {
    val failingUdf = udf { (value: Long) =>
      if (value >= 0) throw new RuntimeException("The flow failed.")
      value
    }
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      // Both flows fail, so the test does not depend on which one starts first. One flow runs at a
      // time, so the first failure leaves the other queued.
      registerMaterializedView(
        "a_failing_mv",
        query = dfFlowFunc(spark.range(3).toDF("value").select(failingUdf(col("value")))))
      registerMaterializedView(
        "b_failing_mv",
        query = dfFlowFunc(spark.range(3).toDF("value").select(failingUdf(col("value")))))
    }
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        // The callback fails while the scheduling thread records the failure. No stop is requested.
        if (event.details == FlowProgress(FlowStatus.FAILED)) {
          throw new RuntimeException("The callback failed.")
        }
      }
    }
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var flowsAtReport: Map[String, Seq[FlowStatus]] = Map.empty
    withSQLConf(
      SQLConf.PIPELINES_MAX_CONCURRENT_FLOWS.key -> "1",
      SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "0") {
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext,
        onCompletion = reason => {
          terminalReasons = terminalReasons :+ reason
          flowsAtReport = Map(
            "a_failing_mv" -> progressOf(updateContext, "a_failing_mv"),
            "b_failing_mv" -> progressOf(updateContext, "b_failing_mv"))
        })
      graphExecution.start()
      graphExecution.awaitCompletion()
    }
    assert(terminalReasons == Seq(UnexpectedRunFailure()), s"The run reported $terminalReasons.")
    val skipMessages = updateContext.eventBuffer.getEvents
      .filter(_.details == FlowProgress(FlowStatus.SKIPPED))
      .map(_.message)
    for (name <- Seq("a_failing_mv", "b_failing_mv")) {
      assertFinalEvents(flowsAtReport(name), progressOf(updateContext, name))
    }
    assert(
      skipMessages.headOption.exists(_.endsWith("SKIPPED because the run failed.")),
      s"The skip events were $skipMessages.")
  }

  test("a stop after a flow fails while another flow runs reports CANCELED") {
    resetGate()
    val failureRecorded = new CountDownLatch(1)
    val failingUdf = udf { (value: Long) =>
      if (value >= 0) throw new RuntimeException("The flow failed.")
      value
    }
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "failed_mv",
        query = dfFlowFunc(spark.range(3).toDF("value").select(failingUdf(col("value")))))
      // One task holds the flow, so the flow is still running when the stop arrives.
      registerMaterializedView(
        "held_mv",
        query = dfFlowFunc(
          spark.range(3).toDF("value").coalesce(1).filter(blockingUdf(col("value"))))
      )
    }
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        if (event.details == FlowProgress(FlowStatus.FAILED)) failureRecorded.countDown()
      }
    }
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var failedAtReport: Seq[FlowStatus] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => {
        terminalReasons = terminalReasons :+ reason
        failedAtReport = progressOf(updateContext, "failed_mv")
      })
    try {
      withSQLConf(SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "0") {
        graphExecution.start()
        assert(
          failureRecorded.await(60, TimeUnit.SECONDS),
          "The flow's failure was never recorded.")
        assert(
          PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS),
          "The held flow never started.")
        graphExecution.stop()
      }
    } finally {
      releaseGate()
    }
    assert(
      terminalReasons == Seq(RunCanceled()),
      s"The run reported $terminalReasons, not CANCELED, whatever its flows did.")
    assert(progressOf(updateContext, "failed_mv").contains(FlowStatus.FAILED))
    assertFinalEvents(failedAtReport, progressOf(updateContext, "failed_mv"))
  }

  test("a fatal error escaping the scheduling thread after a failure and a stop is CANCELED") {
    resetGate()
    val failureRecorded = new CountDownLatch(1)
    val completionEntered = new CountDownLatch(1)
    val releaseCompletion = new CountDownLatch(1)
    val failingUdf = udf { (value: Long) =>
      if (value >= 0) throw new RuntimeException("The flow failed.")
      value
    }
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "failed_mv",
        query = dfFlowFunc(spark.range(3).toDF("value").select(failingUdf(col("value")))))
      registerMaterializedView(
        "held_mv",
        query = dfFlowFunc(
          spark.range(3).toDF("value").coalesce(1).filter(blockingUdf(col("value"))))
      )
    }
    val updateContext = new TestPipelineUpdateContext(
      spark,
      pipelineDef.toDataflowGraph,
      storageRoot) {
      override val eventCallback: PipelineEvent => Unit = { event =>
        eventBuffer.addEvent(event)
        if (event.details == FlowProgress(FlowStatus.FAILED)) failureRecorded.countDown()
        // Only the held flow completes. Its callback runs on the scheduling thread, and waits for
        // a stop before it throws a fatal error, which the scheduling thread does not catch.
        if (event.details == FlowProgress(FlowStatus.COMPLETED)) {
          completionEntered.countDown()
          releaseCompletion.await(60, TimeUnit.SECONDS)
          // The fatal error is the case under test, which scalastyle does not allow to be thrown.
          // scalastyle:off throwerror
          throw new InternalError("The callback failed.")
          // scalastyle:on throwerror
        }
      }
    }
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val graphExecution = new TriggeredGraphExecution(
      initializeGraph(updateContext),
      updateContext,
      onCompletion = reason => terminalReasons = terminalReasons :+ reason)
    try {
      withSQLConf(SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "0") {
        graphExecution.start()
        assert(
          failureRecorded.await(60, TimeUnit.SECONDS),
          "The flow's failure was never recorded.")
        assert(
          PipelineRunStopSuite.entered.await(60, TimeUnit.SECONDS),
          "The held flow never started.")
        releaseGate()
        assert(completionEntered.await(60, TimeUnit.SECONDS), "The held flow never completed.")
        val (stopper, stopError) = runInThread(graphExecution.stop())
        awaitTimedWaiting(stopper)
        releaseCompletion.countDown()
        stopper.join(60 * 1000)
        assert(!stopper.isAlive, "The stop did not return.")
        assert(stopError.get() == null, s"stop failed: ${stopError.get()}")
      }
    } finally {
      releaseGate()
      releaseCompletion.countDown()
    }
    assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
  }

  test("an interrupt wrapped in a resolution thread's error ends the run as FAILED") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "wrapped_interrupt",
        query = Option(FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
          // The resolution task's LinkageError reaches setup, which reports FAILED. The interrupt
          // it wraps is not the caller's, so the caller keeps its status.
          // scalastyle:off throwerror
          throw new LinkageError(
            "A resolution thread failed.",
            new InterruptedException("A resolution thread was interrupted."))
          // scalastyle:on throwerror
        }))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    updateContext.pipelineExecution.runPipeline()
    assert(runStates(updateContext) == Seq(RunState.FAILED), s"${runStates(updateContext)}")
    assert(!Thread.currentThread().isInterrupted, "The caller was interrupted.")
  }

  test("an interrupt of a resolution thread, not the caller, ends the run as FAILED") {
    // Flows are resolved on other threads, so this interrupt is one a resolution thread raised.
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "resolution_interrupted",
        query = Option(FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
          throw new InterruptedException("A resolution thread was interrupted.")
        }))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    updateContext.pipelineExecution.runPipeline()
    assert(runStates(updateContext) == Seq(RunState.FAILED), s"${runStates(updateContext)}")
    assert(!Thread.currentThread().isInterrupted, "The caller was interrupted.")
  }

  test("a dry run whose resolution is interrupted reports CANCELED") {
    val caller = Thread.currentThread()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "from_range",
        query = FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
          // Resolution runs on other threads, so the caller is interrupted, not the one resolving.
          caller.interrupt()
          spark.range(3).logicalPlan
        })
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    try {
      updateContext.pipelineExecution.dryRunPipeline()
      assert(runStates(updateContext) == Seq(RunState.CANCELED), s"${runStates(updateContext)}")
    } finally {
      Thread.interrupted()
    }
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

  /**
   * Checks a flow's final events. An attempt starts at QUEUED, or at a PLANNING or STARTING that
   * follows a final event. Each attempt has at most one final event, which is its last event, and
   * every attempt but the last has one. Nothing is recorded for the flow after the run reported.
   */
  private def assertFinalEvents(
      statusesAtReport: Seq[FlowStatus],
      statusesAfter: Seq[FlowStatus]): Unit = {
    val finals: Set[FlowStatus] =
      Set(FlowStatus.COMPLETED, FlowStatus.FAILED, FlowStatus.STOPPED, FlowStatus.SKIPPED)
    val starts: Set[FlowStatus] = Set(FlowStatus.PLANNING, FlowStatus.STARTING)
    val started: Set[FlowStatus] =
      Set(FlowStatus.PLANNING, FlowStatus.STARTING, FlowStatus.RUNNING)
    val attempts = statusesAtReport.foldLeft(Vector.empty[Vector[FlowStatus]]) {
      case (done, status) if done.isEmpty => Vector(Vector(status))
      case (done, status) if finals(done.last.last) && starts(status) => done :+ Vector(status)
      case (done, status) => done.init :+ (done.last :+ status)
    }
    val wellFormed = attempts.zipWithIndex.forall { case (attempt, index) =>
      val finalCount = attempt.count(finals)
      // Only the last attempt may lack a final event, and only if it never started.
      val mayLackFinal = index == attempts.size - 1 && !attempt.exists(started)
      finalCount <= 1 && (finalCount == 0 || finals(attempt.last)) &&
        (finalCount == 1 || mayLackFinal)
    }
    assert(wellFormed, s"The flow's events at the report were $statusesAtReport.")
    assert(
      statusesAfter == statusesAtReport,
      s"A flow event arrived after the run reported: $statusesAfter.")
  }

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

  test("a stream that ends before its run is stopped reports its own completion") {
    val input = newStreamingInput()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable("ended_stream", query = Option(dfFlowFunc(input.toDF())))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var statusesAtReport: Seq[FlowStatus] = Nil
    withSQLConf(SQLConf.PIPELINES_STREAM_STATE_POLLING_INTERVAL.key -> "60") {
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext,
        onCompletion = reason => {
          terminalReasons = terminalReasons :+ reason
          statusesAtReport = progressOf(updateContext, "ended_stream")
        })
      graphExecution.start()
      // The poll interval is long, so the scheduling thread does not poll the stream's end.
      awaitCondition("The stream never ended.")(
        graphExecution.flowExecutions
          .get(fullyQualifiedIdentifier("ended_stream"))
          .exists(_.isCompleted))
      graphExecution.stop()
    }
    assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
    val statuses = progressOf(updateContext, "ended_stream")
    assert(
      statuses.contains(FlowStatus.COMPLETED) && !statuses.contains(FlowStatus.STOPPED),
      s"The stream that ended before the stop reported $statuses.")
    assertFinalEvents(statusesAtReport, statuses)
  }

  test("a batch write that ends before its run is stopped reports its completion before the run") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("ended_mv", query = dfFlowFunc(spark.range(3).toDF("value")))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var statusesAtReport: Seq[FlowStatus] = Nil
    withSQLConf(SQLConf.PIPELINES_STREAM_STATE_POLLING_INTERVAL.key -> "60") {
      val graphExecution = new TriggeredGraphExecution(
        initializeGraph(updateContext),
        updateContext,
        onCompletion = reason => {
          terminalReasons = terminalReasons :+ reason
          statusesAtReport = progressOf(updateContext, "ended_mv")
        })
      graphExecution.start()
      awaitCondition("The write never ended.")(
        graphExecution.flowExecutions
          .get(fullyQualifiedIdentifier("ended_mv"))
          .exists(_.isCompleted))
      graphExecution.stop()
    }
    assert(terminalReasons == Seq(RunCanceled()), s"The run reported $terminalReasons.")
    assert(
      statusesAtReport.contains(FlowStatus.COMPLETED),
      "The write's completion was not recorded before the run reported.")
    val statuses = progressOf(updateContext, "ended_mv")
    assert(
      statuses.contains(FlowStatus.COMPLETED) && !statuses.contains(FlowStatus.STOPPED),
      s"The write's events were $statuses.")
    assertFinalEvents(statusesAtReport, statuses)
  }

  test("a retry limit written with surrounding spaces is read as Spark validated it") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "spaced_mv",
        query = dfFlowFunc(spark.range(3).toDF("value")),
        sqlConf = Map(SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> " 1")
      )
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val resolvedGraph = initializeGraph(updateContext)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var statusesAtReport: Seq[FlowStatus] = Nil
    val attempts = new AtomicInteger()
    withSQLConf(
        SQLConf.PIPELINES_WATCHDOG_MIN_RETRY_TIME_IN_SECONDS.key -> "1",
        SQLConf.PIPELINES_WATCHDOG_MAX_RETRY_TIME_IN_SECONDS.key -> "1") {
      val graphExecution = new TriggeredGraphExecution(
        resolvedGraph,
        updateContext,
        onCompletion = reason => {
          terminalReasons = terminalReasons :+ reason
          statusesAtReport = progressOf(updateContext, "spaced_mv")
        }) {
        override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
          // The first attempt fails to start, and its failure reads the retry limit.
          if (attempts.incrementAndGet() == 1) {
            throw new IllegalStateException("The flow failed to start.")
          }
          super.planAndStartFlow(flow)
        }
      }
      graphExecution.start()
      graphExecution.awaitCompletion()
    }
    assert(terminalReasons == Seq(RunCompletion()), s"The run reported $terminalReasons.")
    val statuses = progressOf(updateContext, "spaced_mv")
    assert(
      statuses.contains(FlowStatus.FAILED) && statuses.contains(FlowStatus.COMPLETED),
      s"The flow's events were $statuses.")
    assertFinalEvents(statusesAtReport, statuses)
  }

  test("an interrupt-type error at a flow's startup fails that attempt, and its retry runs") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("interrupted_mv", query = dfFlowFunc(spark.range(3).toDF("value")))
      registerMaterializedView("independent_mv", query = dfFlowFunc(spark.range(3).toDF("value")))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val resolvedGraph = initializeGraph(updateContext)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var interruptedAtReport: Seq[FlowStatus] = Nil
    @volatile var independentAtReport: Seq[FlowStatus] = Nil
    val attempts = new AtomicInteger()
    withSQLConf(
        SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "2",
        SQLConf.PIPELINES_WATCHDOG_MIN_RETRY_TIME_IN_SECONDS.key -> "1",
        SQLConf.PIPELINES_WATCHDOG_MAX_RETRY_TIME_IN_SECONDS.key -> "1") {
      val graphExecution = new TriggeredGraphExecution(
        resolvedGraph,
        updateContext,
        onCompletion = reason => {
          terminalReasons = terminalReasons :+ reason
          interruptedAtReport = progressOf(updateContext, "interrupted_mv")
          independentAtReport = progressOf(updateContext, "independent_mv")
        }) {
        override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
          // The first attempt's start throws on the scheduling thread, and the retry starts.
          if (flow.identifier == fullyQualifiedIdentifier("interrupted_mv") &&
              attempts.incrementAndGet() == 1) {
            throw new InterruptedException("The startup was interrupted.")
          }
          super.planAndStartFlow(flow)
        }
      }
      graphExecution.start()
      graphExecution.awaitCompletion()
    }
    assert(terminalReasons == Seq(RunCompletion()), s"The run reported $terminalReasons.")
    val statuses = progressOf(updateContext, "interrupted_mv")
    assert(
      statuses.contains(FlowStatus.FAILED) && statuses.contains(FlowStatus.COMPLETED),
      s"The flow's events were $statuses.")
    assertFinalEvents(interruptedAtReport, statuses)
    // A failed start is logged at ERROR, even when a retry follows.
    val levels = failureLevels(updateContext, "interrupted_mv")
    assert(levels == Seq(EventLevel.ERROR), s"The failed start was logged at $levels.")
    assert(
      progressOf(updateContext, "independent_mv").contains(FlowStatus.COMPLETED),
      "The independent write did not complete.")
    assertFinalEvents(independentAtReport, progressOf(updateContext, "independent_mv"))
  }

  test("a fatal error at a flow's startup is not retried, and its cause reaches the run") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView("fatal_startup_mv", query = dfFlowFunc(spark.range(3).toDF("value")))
      // Reads the failed flow, so it is skipped for the upstream failure.
      registerMaterializedView(
        "fatal_startup_reader",
        query = sqlFlowFunc(spark, "SELECT * FROM fatal_startup_mv"))
      registerMaterializedView("independent_mv", query = dfFlowFunc(spark.range(3).toDF("value")))
    }
    // scalastyle:off throwerror
    val fatal = new InternalError("The flow cannot start.")
    // scalastyle:on throwerror
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val resolvedGraph = initializeGraph(updateContext)
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    val attempts = new AtomicInteger()
    withSQLConf(
        SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "2",
        SQLConf.PIPELINES_WATCHDOG_MIN_RETRY_TIME_IN_SECONDS.key -> "1",
        SQLConf.PIPELINES_WATCHDOG_MAX_RETRY_TIME_IN_SECONDS.key -> "1") {
      val graphExecution = new TriggeredGraphExecution(
        resolvedGraph,
        updateContext,
        onCompletion = reason => terminalReasons = terminalReasons :+ reason) {
        override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
          if (flow.identifier == fullyQualifiedIdentifier("fatal_startup_mv")) {
            attempts.incrementAndGet()
            // scalastyle:off throwerror
            throw fatal
            // scalastyle:on throwerror
          }
          super.planAndStartFlow(flow)
        }
      }
      graphExecution.start()
      graphExecution.awaitCompletion()
    }
    assert(
      terminalReasons.map(_.terminalState) == Seq(RunState.FAILED),
      s"The run reported $terminalReasons.")
    assert(
      terminalReasons.head.cause.contains(fatal),
      s"The run's cause was ${terminalReasons.head.cause}, not the fatal error.")
    assert(attempts.get() == 1, s"The flow was attempted ${attempts.get()} times.")
    val levels = failureLevels(updateContext, "fatal_startup_mv")
    assert(levels == Seq(EventLevel.ERROR), s"The failed start was logged at $levels.")
    val readerSkips = skipMessages(updateContext, "fatal_startup_reader")
    assert(
      readerSkips.exists(_.contains("SKIPPED due to upstream failure")),
      s"The reader's SKIPPED messages: $readerSkips")
    assert(
      progressOf(updateContext, "independent_mv").contains(FlowStatus.COMPLETED),
      "The independent write did not complete.")
  }

  /** Fails the micro-batch's tasks while `PipelineRunStopSuite.failTasks` is set. */
  private def failingWhileSetUdf = org.apache.spark.sql.functions.udf((_: Long) => {
    if (PipelineRunStopSuite.failTasks) throw new IllegalStateException("The task fails.")
    true
  })

  test("a streaming retry records RUNNING for the attempt whose query starts") {
    val input = newStreamingInput()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        "retried_stream",
        query = Option(dfFlowFunc(input.toDF().filter(failingWhileSetUdf(col("value"))))))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val startups = new AtomicInteger()
    @volatile var terminalReasons: Seq[RunTerminationReason] = Nil
    @volatile var statusesAtTerminal: Seq[FlowStatus] = Nil
    PipelineRunStopSuite.failTasks = true
    try {
      withSQLConf(
          SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "2",
          SQLConf.PIPELINES_WATCHDOG_MIN_RETRY_TIME_IN_SECONDS.key -> "1",
          SQLConf.PIPELINES_WATCHDOG_MAX_RETRY_TIME_IN_SECONDS.key -> "1") {
        val graphExecution = new TriggeredGraphExecution(
          initializeGraph(updateContext),
          updateContext,
          onCompletion = reason => {
            terminalReasons = terminalReasons :+ reason
            statusesAtTerminal = progressOf(updateContext, "retried_stream")
          }) {
          override def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
            // The first attempt's query fails. The retry's query runs, so its tasks succeed.
            if (startups.incrementAndGet() == 2) PipelineRunStopSuite.failTasks = false
            super.planAndStartFlow(flow)
          }
        }
        graphExecution.start()
        graphExecution.awaitCompletion()
      }
    } finally {
      PipelineRunStopSuite.failTasks = false
    }
    assert(terminalReasons == Seq(RunCompletion()), s"The run reported $terminalReasons.")
    // The events are taken in the terminal callback, and their order is checked in full. A retry's
    // RUNNING that arrives after its COMPLETED, or after the run reports, fails the check.
    val expected = Seq(
      FlowStatus.QUEUED,
      FlowStatus.STARTING,
      FlowStatus.RUNNING,
      FlowStatus.FAILED,
      FlowStatus.STARTING,
      FlowStatus.RUNNING,
      FlowStatus.COMPLETED)
    assert(
      statusesAtTerminal == expected,
      s"The flow's events at the run's end were $statusesAtTerminal.")
    assert(
      progressOf(updateContext, "retried_stream") == expected,
      "A flow event arrived after the run reported.")
  }
}

/**
 * A table provider whose table loads throw the error in `loadError` once it is set. It accepts a
 * schema, so that creating the table succeeds before the error is set.
 */
class LinkageErrorTableProvider extends TableProvider {
  // scalastyle:off throwerror
  override def inferSchema(options: CaseInsensitiveStringMap): StructType =
    throw new LinkageError("The table provider cannot infer a schema.")

  override def supportsExternalMetadata(): Boolean = true

  override def getTable(
      schema: StructType,
      partitioning: Array[Transform],
      properties: java.util.Map[String, String]): Table = {
    LinkageErrorTableProvider.loadError.foreach(error => throw error)
    new LinkageErrorTable(schema)
  }
  // scalastyle:on throwerror
}

object LinkageErrorTableProvider {
  /** The error that a table load throws once it is set. */
  @volatile var loadError: Option[Throwable] = None
}

/** A table that reports the schema it was created with. */
private class LinkageErrorTable(tableSchema: StructType) extends Table {
  override def name(): String = "linkage_error_table"
  override def schema(): StructType = tableSchema
  override def capabilities(): java.util.Set[TableCapability] = java.util.Set.of()
}

// scalastyle:off throwerror
/**
 * A V1 stream source whose offset read, which runs on the query thread, throws the error that
 * `FatalOffsetSourceProvider.offsetError` holds.
 */
class FatalOffsetSourceProvider extends StreamSourceProvider {
  override def sourceSchema(
      sqlContext: SQLContext,
      schema: Option[StructType],
      providerName: String,
      parameters: Map[String, String]): (String, StructType) =
    (providerName, FatalOffsetSourceProvider.schema)

  override def createSource(
      sqlContext: SQLContext,
      metadataPath: String,
      schema: Option[StructType],
      providerName: String,
      parameters: Map[String, String]): Source = new FatalOffsetSource
}

private class FatalOffsetSource extends Source {
  override def schema: StructType = FatalOffsetSourceProvider.schema

  override def getOffset: Option[Offset] = {
    FatalOffsetSourceProvider.offsetError.foreach(error => throw error)
    None
  }

  override def stop(): Unit = {}

  override def getBatch(start: Option[Offset], end: Offset): DataFrame =
    throw new UnsupportedOperationException("Every offset read fails, so no batch is read.")

  override def deserializeOffset(
      json: String): org.apache.spark.sql.connector.read.streaming.Offset =
    throw new UnsupportedOperationException("Every offset read fails, so no offset is read back.")
}

object FatalOffsetSourceProvider {
  /** The error that every offset read throws once it is set. */
  @volatile var offsetError: Option[Throwable] = None


  val schema: StructType = StructType(Seq(StructField("value", LongType)))
}
// scalastyle:on throwerror

/**
 * A V1 stream source whose offset read, which runs on the query thread, reports that it has
 * started, then holds until the gate is released. The hold ignores interrupts, as a stop's
 * interrupt does not end it.
 */
class UninterruptibleOffsetSourceProvider extends StreamSourceProvider {
  override def sourceSchema(
      sqlContext: SQLContext,
      schema: Option[StructType],
      providerName: String,
      parameters: Map[String, String]): (String, StructType) =
    (providerName, FatalOffsetSourceProvider.schema)

  override def createSource(
      sqlContext: SQLContext,
      metadataPath: String,
      schema: Option[StructType],
      providerName: String,
      parameters: Map[String, String]): Source = new UninterruptibleOffsetSource
}

private class UninterruptibleOffsetSource extends Source {
  override def schema: StructType = FatalOffsetSourceProvider.schema

  override def getOffset: Option[Offset] = {
    PipelineRunStopSuite.entered.countDown()
    Uninterruptibles.awaitUninterruptibly(PipelineRunStopSuite.gate, 2, TimeUnit.MINUTES)
    None
  }

  override def stop(): Unit = {}

  override def getBatch(start: Option[Offset], end: Offset): DataFrame =
    throw new UnsupportedOperationException("The offset read returns no offset to read.")

  override def deserializeOffset(
      json: String): org.apache.spark.sql.connector.read.streaming.Offset =
    throw new UnsupportedOperationException("No offset is read back.")
}
