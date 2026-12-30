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

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}
import java.util.concurrent.{ConcurrentHashMap, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import scala.concurrent.{ExecutionContext, Future, Promise, TimeoutException}
import scala.concurrent.duration.Duration
import scala.util.Try

import com.google.common.util.concurrent.Uninterruptibles
import org.apache.hadoop.mapreduce.JobContext
import org.scalatest.time.{Seconds, Span}

import org.apache.spark.{JobArtifactSet, JobArtifactState}
import org.apache.spark.internal.config
import org.apache.spark.internal.io.FileCommitProtocol
import org.apache.spark.sql.{DataFrame, SQLContext}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.connector.catalog.{Table, TableCapability, TableProvider}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.execution.datasources.SQLHadoopMapReduceCommitProtocol
import org.apache.spark.sql.execution.streaming.{Offset, Source}
import org.apache.spark.sql.functions.{col, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, TestGraphRegistrationContext}
import org.apache.spark.sql.sources.StreamSourceProvider
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{LongType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.{SparkFatalException, ThreadUtils, Utils}

/**
 * Unit tests for `FlowExecution.completingFuture`, the wrapper that runs a flow's body and a
 * stream's stop. Each test submits to a single-thread executor and runs no pipeline, so one worker
 * serves every submission in the test.
 */
class FlowExecutionSuite extends ExecutionTest with SharedSparkSession {

  private val awaitTimeout = Duration(30, TimeUnit.SECONDS)
  private val propertyKey = "spark.pipelines.test.flowExecution"

  /** The job tags, local property and artifact state that a body reads on its thread. */
  private type ObservedState = (Set[String], String, Option[JobArtifactState])

  private case class Submitter(tag: String, property: String, artifactUuid: String) {
    def expectedState: ObservedState =
      (Set(tag), property, Some(JobArtifactState(artifactUuid, None)))
  }

  private val first = Submitter("first-tag", "first", "first-artifacts")
  private val second = Submitter("second-tag", "second", "second-artifacts")

  private def observedState(): ObservedState = (
    spark.sparkContext.getJobTags(),
    spark.sparkContext.getLocalProperty(propertyKey),
    JobArtifactSet.getCurrentJobArtifactState)

  /**
   * Submits `body` through `completingFuture` as `submitter`. The submitting thread's state is
   * cleared again after submission, since the captured copy is what the body runs with.
   */
  private def submitAs[T](submitter: Submitter, ec: ExecutionContext)(body: => T): Future[T] = {
    spark.sparkContext.addJobTag(submitter.tag)
    spark.sparkContext.setLocalProperty(propertyKey, submitter.property)
    try {
      JobArtifactSet.withActiveJobArtifactState(JobArtifactState(submitter.artifactUuid, None)) {
        FlowExecution.completingFuture(spark)(body)(ec)
      }
    } finally {
      spark.sparkContext.removeJobTag(submitter.tag)
      spark.sparkContext.setLocalProperty(propertyKey, null)
    }
  }

  private def withWorker[T](test: ExecutionContext => T): T = {
    val executor = ThreadUtils.newDaemonSingleThreadExecutor("flow-execution-suite")
    try test(ExecutionContext.fromExecutorService(executor)) finally executor.shutdown()
  }

  private def awaitValue[T](future: Future[T]): T = ThreadUtils.awaitResult(future, awaitTimeout)

  /** Returns the error that `future` failed with. If it succeeded, the wait throws instead. */
  private def failureOf[T](future: Future[T]): Throwable =
    ThreadUtils.awaitResult(future.failed, awaitTimeout)

  test("a body on a reused worker sees its submitter's tags, property and artifact state") {
    withWorker { ec =>
      // The first submitter uses the worker, so the second body must not see the first's state.
      awaitValue(submitAs(first, ec)(observedState()))
      val seen = awaitValue(submitAs(second, ec)(observedState()))
      assert(seen == second.expectedState)
    }
  }

  test("a fatal error in the body completes the future with a SparkFatalException wrapping it") {
    withWorker { ec =>
      val error = new OutOfMemoryError("simulated")
      failureOf(FlowExecution.completingFuture(spark)(throw error)(ec)) match {
        case wrapped: SparkFatalException => assert(wrapped.throwable eq error)
        case other => fail(s"expected a SparkFatalException, but the future failed with $other")
      }
    }
  }

  test("a non-fatal error in the body completes the future with that same error") {
    withWorker { ec =>
      val error = new IllegalStateException("simulated")
      assert(failureOf(FlowExecution.completingFuture(spark)(throw error)(ec)) eq error)
    }
  }

  /** A write to the table "settled", and its context, for tests that drive a write's future. */
  private def settledWrite(): (TestPipelineUpdateContext, Output) = {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable("settled")
    }
    val graph = pipelineDef.toDataflowGraph
    (TestPipelineUpdateContext(spark, graph, storageRoot), graph.output.values.head)
  }

  /**
   * A stream that sets the reject flag after its query starts. The restore of the core conf it set
   * before starting then fails, after the query has started.
   */
  private class RestoreBreakingStream(context: TestPipelineUpdateContext, output: Output)
      extends StreamingFlowExecution {
    override val identifier: TableIdentifier = TableIdentifier("restore_stream")
    override def getOrigin: QueryOrigin = QueryOrigin()
    override def updateContext: PipelineUpdateContext = context
    override def destination: Output = output
    override def flow: ResolvedFlow =
      throw new UnsupportedOperationException("The restore test does not plan its flow.")
    override val checkpointPath: String = Utils.createTempDir().getAbsolutePath
    override def trigger: Trigger = Trigger.ProcessingTime("1 second")
    override protected val sqlConf: Map[String, String] = Map(config.CPUS_PER_TASK.key -> "2")
    override implicit def executionContext: ExecutionContext = ExecutionContext.global

    override protected def startStream(): StreamingQuery = {
      val query = spark.readStream
        .format("rate")
        .load()
        .writeStream
        .format("memory")
        .queryName("restore_stream")
        .option("checkpointLocation", checkpointPath)
        .start()
      spark.conf.set(SQLConf.SET_COMMAND_REJECTS_SPARK_CORE_CONFS.key, "true")
      query
    }
  }

  test("a stream whose conf restore fails after its query starts still registers and stops it") {
    val (context, output) = settledWrite()
    val rejectFlag = SQLConf.SET_COMMAND_REJECTS_SPARK_CORE_CONFS.key
    val coreKey = config.CPUS_PER_TASK.key
    val coreBefore = spark.conf.getOption(coreKey)
    spark.conf.set(rejectFlag, "false")
    val flow = new RestoreBreakingStream(context, output)
    try {
      flow.executeAsync()
      assert(spark.conf.getOption(coreKey).contains("2"), "The restore did not fail.")
      val query = flow.getStreamingQuery
      assert(query.isActive, "The query did not start.")
      flow.stop()
      assert(!query.isActive, "stop() left the query running.")
    } finally {
      spark.conf.set(rejectFlag, "false")
      coreBefore match {
        case Some(value) => spark.conf.set(coreKey, value)
        case None => spark.conf.unset(coreKey)
      }
    }
  }

  test("a batch write ends as STOPPED if its flow was stopped first, and as FINISHED otherwise") {
    val (context, output) = settledWrite()
    // The write's result is held here, so each order of the stop and the write's end is run without
    // a hook in a write.
    Seq(true, false).foreach { stopFirst =>
      val delivered = Promise[Unit]()
      val flow = new FlowExecution {
        override implicit def executionContext: ExecutionContext = ExecutionContext.global
        override def identifier: TableIdentifier = TableIdentifier("settled")
        override def getOrigin: QueryOrigin = QueryOrigin()
        override def isStreaming: Boolean = false
        override def executeInternal(): Future[Unit] = delivered.future
        override def destination: Output = output
        override def updateContext: PipelineUpdateContext = context
      }
      flow.executeAsync()
      val timeout = Duration(10, TimeUnit.SECONDS)
      if (stopFirst) flow.stop()
      // The write is still held, so the flow has not ended, whichever order the stop came in.
      assert(
        !flow.getFuture.isCompleted,
        s"The flow ended while its write was held, with stopFirst = $stopFirst.")
      delivered.success(())
      val expected = if (stopFirst) ExecutionResult.STOPPED else ExecutionResult.FINISHED
      assert(ThreadUtils.awaitResult(flow.getFuture, timeout) == expected)
    }
  }

  test("a batch write's attempt does not end while the write is held before it returns") {
    resetGate()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        uniqueTable("held_before_return_mv"),
        query = dfFlowFunc(spark.range(3).toDF("value").filter(gatedUdf(col("value")))))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flow = batchWrite(
      updateContext,
      initializeGraph(updateContext),
      uniqueTable("held_before_return_mv"))
    try {
      flow.executeAsync()
      assert(
        FlowExecutionSuite.entered.await(60, TimeUnit.SECONDS),
        "The write's job never started.")
      assert(!flow.isCompleted, "The attempt ended while its write was held.")
      FlowExecutionSuite.gate.countDown()
      assert(
        ThreadUtils.awaitResult(flow.getFuture, awaitTimeout) == ExecutionResult.FINISHED,
        "The write did not finish once it was released.")
      assert(flow.isCompleted, "The attempt did not end after the write returned.")
    } finally {
      FlowExecutionSuite.gate.countDown()
    }
  }

  test("a batch write's attempt does not end while its commit is held") {
    val committed = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        uniqueTable("held_commit_mv"),
        query = dfFlowFunc(spark.range(3).toDF("value")))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flow = batchWrite(
      updateContext,
      initializeGraph(updateContext),
      uniqueTable("held_commit_mv"))
    // The commit runs after the write's job has ended, so the hold is the only thing left open.
    ScriptedCommitProtocol.onCommitJob = () => {
      committed.countDown()
      ExecutionTest.awaitRelease(release, "The commit's hold")
    }
    withSQLConf(
        SQLConf.FILE_COMMIT_PROTOCOL_CLASS.key -> classOf[ScriptedCommitProtocol].getName) {
      try {
        flow.executeAsync()
        assert(committed.await(60, TimeUnit.SECONDS), "The write never reached its commit.")
        assert(!flow.isCompleted, "The attempt ended while its commit was held.")
      } finally {
        release.countDown()
      }
      assert(
        ThreadUtils.awaitResult(flow.getFuture, awaitTimeout) == ExecutionResult.FINISHED,
        "The write did not finish once its commit returned.")
    }
  }

  private val tableSuffix = java.util.UUID.randomUUID().toString.replace("-", "")

  private def uniqueTable(name: String): String = s"${name}_$tableSuffix"

  /**
   * Counts the UDF into `entered`, then holds it at the gate until the test releases it. The UDF
   * takes the latches of the case that built it, since a task of an earlier case can start later.
   */
  private def gatedUdf = {
    val builtFor = FlowExecutionSuite.caseNumber
    udf((_: Long) => {
      val (entered, gate) = FlowExecutionSuite.latchesByCase.get(builtFor)
      entered.countDown()
      ExecutionTest.awaitRelease(gate, "The UDF's gate")
      true
    })
  }

  private def failTask(): Boolean = throw new IllegalStateException("The task fails.")

  /** Fails the micro-batch's task, so the stream's query fails. */
  private def failingUdf = udf((_: Long) => failTask())

  private def resetGate(): Unit = {
    FlowExecutionSuite.gate = new CountDownLatch(1)
    FlowExecutionSuite.entered = new CountDownLatch(1)
    FlowExecutionSuite.caseNumber += 1
    FlowExecutionSuite.latchesByCase.put(
      FlowExecutionSuite.caseNumber,
      (FlowExecutionSuite.entered, FlowExecutionSuite.gate))
  }

  override def afterEach(): Unit = {
    FlowExecutionSuite.gate.countDown()
    spark.streams.active.foreach(q => Try(q.stop()))
    ScriptedSourceProvider.offsetRead = () => None
    ScriptedTableProvider.onLoad = () => ()
    ScriptedCommitProtocol.onAbortJob = () => ()
    ScriptedCommitProtocol.onCommitJob = () => ()
    super.afterEach()
  }

  /** Resolves and materializes the graph as a run does, so that its flows can be planned. */
  private def initializeGraph(updateContext: TestPipelineUpdateContext): DataflowGraph = {
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    DatasetManager.materializeDatasets(
      updateContext.unresolvedGraph.resolve(caseSensitive).validate(caseSensitive),
      updateContext)
  }

  /** A streaming table write, built as the planner builds it, with `wrap` applied to its query. */
  private def streamWrite(
      updateContext: TestPipelineUpdateContext,
      graph: DataflowGraph,
      name: String,
      wrap: StreamingQuery => StreamingQuery = identity): StreamingTableWrite = {
    val identifier = fullyQualifiedIdentifier(name)
    new StreamingTableWrite(
      identifier = identifier,
      flow = graph.resolvedFlow(identifier),
      graph = graph,
      updateContext = updateContext,
      checkpointPath = Utils.createTempDir().getAbsolutePath,
      trigger = Trigger.ProcessingTime("1 second"),
      destination = graph.table(identifier),
      sqlConf = Map.empty
    )(ExecutionContext.global) {
      override def startStream(): StreamingQuery = wrap(super.startStream())
    }
  }

  /** A batch write, planned as a run plans it. */
  private def batchWrite(
      updateContext: TestPipelineUpdateContext,
      graph: DataflowGraph,
      name: String): FlowExecution = {
    new FlowPlanner(graph, updateContext, _ => Trigger.AvailableNow())(ExecutionContext.global)
      .plan(graph.resolvedFlow(fullyQualifiedIdentifier(name)))
  }

  /**
   * Returns the query as a proxy that holds its `awaitTermination` until `gate` is released, and
   * otherwise delegates every call. The query runs and ends on its own, so the held call keeps the
   * attempt open after the query has left the registry.
   */
  private def holdingAwaitTermination(
      query: StreamingQuery,
      gate: CountDownLatch): StreamingQuery = {
    val handler = new InvocationHandler {
      override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = {
        if (method.getName == "awaitTermination" && method.getParameterCount == 0) {
          assert(gate.await(60, TimeUnit.SECONDS), "The awaitTermination was never released.")
        }
        try method.invoke(query, Option(args).getOrElse(Array.empty[AnyRef]): _*)
        catch { case e: InvocationTargetException => throw e.getCause }
      }
    }
    val queryClass = classOf[StreamingQuery]
    Proxy.newProxyInstance(queryClass.getClassLoader, Array(queryClass), handler)
      .asInstanceOf[StreamingQuery]
  }

  test("a stream's stop stops its query, with the largest termination timeout") {
    resetGate()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        uniqueTable("held_stream"),
        query = Option(dfFlowFunc(
          spark.readStream.format("rate").load().filter(gatedUdf(col("value"))))))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val graph = initializeGraph(updateContext)
    val flow = streamWrite(updateContext, graph, uniqueTable("held_stream"))
    withSQLConf(
        SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> Long.MaxValue.toString) {
      flow.executeAsync()
      assert(
        FlowExecutionSuite.entered.await(60, TimeUnit.SECONDS),
        "The stream never reached its gate.")
      val query = flow.getStreamingQuery
      flow.stop()
      assert(!query.isActive, "The stop left the stream's query running.")
    }
  }

  test("a batch stop cancels the write's running job") {
    resetGate()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        uniqueTable("held_mv"),
        query = dfFlowFunc(spark.range(3).toDF("value").filter(gatedUdf(col("value")))))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val flow = batchWrite(updateContext, initializeGraph(updateContext), uniqueTable("held_mv"))
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "10000") {
      flow.executeAsync()
      assert(
        FlowExecutionSuite.entered.await(60, TimeUnit.SECONDS),
        "The write's job never started.")
      flow.stop()
      // The gate is still held, so only the stop's cancel can have ended the write.
      assert(flow.isCompleted, "The stop left the write's job running.")
    }
  }

  test("a batch write's stop, with the largest timeout, returns only after the write ends") {
    resetGate()
    val aborted = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        uniqueTable("cancelled_mv"),
        query = dfFlowFunc(spark.range(3).toDF("value").filter(gatedUdf(col("value")))))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val graph = initializeGraph(updateContext)
    val flow = batchWrite(updateContext, graph, uniqueTable("cancelled_mv"))
    // The write aborts its job once the stop cancels it. The abort holds the write open until the
    // test releases it, so the write is still running after its job has ended.
    ScriptedCommitProtocol.onAbortJob = () => {
      aborted.countDown()
      ExecutionTest.awaitRelease(release, "The abort hold")
    }
    withSQLConf(
        SQLConf.FILE_COMMIT_PROTOCOL_CLASS.key -> classOf[ScriptedCommitProtocol].getName,
        SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> Long.MaxValue.toString) {
      flow.executeAsync()
      assert(
        FlowExecutionSuite.entered.await(60, TimeUnit.SECONDS),
        "The write's job never started.")
      // Whether the write had ended is recorded on the stopper's thread, as stop returns.
      val endedAtStopReturn = new AtomicBoolean(false)
      val (stopper, stopError) = runInThread {
        flow.stop()
        endedAtStopReturn.set(flow.isCompleted)
      }
      try {
        assert(aborted.await(60, TimeUnit.SECONDS), "The write never aborted its cancelled job.")
        assert(!flow.isCompleted, "The write ended while its abort was held.")
      } finally {
        release.countDown()
      }
      stopper.join(60 * 1000)
      assert(!stopper.isAlive, "The stop did not return once the write was released.")
      assert(stopError.get() == null, s"The stop failed: ${stopError.get()}")
      assert(endedAtStopReturn.get(), "The stop returned before the write ended.")
    }
  }

  test("a batch write stopped before it begins never writes") {
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        uniqueTable("unstarted_mv"),
        query = dfFlowFunc(spark.range(3).toDF("value")))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val graph = initializeGraph(updateContext)
    val commits = new AtomicInteger()
    ScriptedCommitProtocol.onCommitJob = () => commits.incrementAndGet()
    val flow = batchWrite(updateContext, graph, uniqueTable("unstarted_mv"))
    flow.stop()
    // The write commits on its own thread, so the commit protocol is set until the write has ended.
    val result = withSQLConf(
        SQLConf.FILE_COMMIT_PROTOCOL_CLASS.key -> classOf[ScriptedCommitProtocol].getName) {
      flow.executeAsync()
      ThreadUtils.awaitResult(flow.getFuture, awaitTimeout)
    }
    val tableName = fullyQualifiedIdentifier(uniqueTable("unstarted_mv")).unquotedString
    val rows = spark.table(tableName).count()
    assert(
      commits.get == 0,
      s"The write committed ${commits.get} times after a stop that came before it began.")
    assert(rows == 0L, s"The write wrote $rows rows after a stop that came before it began.")
    assert(
      result == ExecutionResult.STOPPED,
      "The flow that was stopped before its write began did not end as STOPPED.")
  }

  test("a stream whose query stop outlasts the termination timeout fails the stop") {
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        uniqueTable("held_stream"),
        query = Option(dfFlowFunc(spark.readStream
          .format(classOf[ScriptedSourceProvider].getName)
          .load())))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val graph = initializeGraph(updateContext)
    val flow = streamWrite(updateContext, graph, uniqueTable("held_stream"))
    // The offset read ignores interrupts, so the query outlasts the stop's timeout.
    ScriptedSourceProvider.offsetRead = () => {
      entered.countDown()
      Uninterruptibles.awaitUninterruptibly(release, 2, TimeUnit.MINUTES)
      None
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "1000") {
      try {
        flow.executeAsync()
        assert(entered.await(60, TimeUnit.SECONDS), "The stream never began its offset read.")
        intercept[TimeoutException] { flow.stop() }
      } finally {
        release.countDown()
      }
    }
  }

  test("a batch write whose stop outlasts the termination timeout fails the stop") {
    val loaded = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        uniqueTable("held_load_mv"),
        query = dfFlowFunc(spark.range(1).toDF()),
        format = Option(classOf[ScriptedTableProvider].getName))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val graph = initializeGraph(updateContext)
    val flow = batchWrite(updateContext, graph, uniqueTable("held_load_mv"))
    ScriptedTableProvider.onLoad = () => {
      loaded.countDown()
      ExecutionTest.awaitRelease(release, "The table's load hold")
    }
    withSQLConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key -> "1000") {
      try {
        flow.executeAsync()
        assert(loaded.await(60, TimeUnit.SECONDS), "The write never loaded its table.")
        // The held load keeps the write running past the stop's timeout.
        intercept[TimeoutException] { flow.stop() }
      } finally {
        release.countDown()
        // The write runs on after its hold, so the test waits for it to end.
        ThreadUtils.awaitReady(flow.getFuture, awaitTimeout)
      }
    }
  }

  test("a fatal error on a stream's query thread reaches the attempt as its exception") {
    // scalastyle:off throwerror
    val fatal = new InternalError("The source cannot read its offset.")
    // scalastyle:on throwerror
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        uniqueTable("fatal_stream"),
        query = Option(dfFlowFunc(spark.readStream
          .format(classOf[ScriptedSourceProvider].getName)
          .load())))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val graph = initializeGraph(updateContext)
    val flow = streamWrite(updateContext, graph, uniqueTable("fatal_stream"))
    // The query thread raises the error on the driver, as its offset read does.
    ScriptedSourceProvider.offsetRead = () => throw fatal
    flow.executeAsync()
    eventually(timeout(Span(60, Seconds))) {
      assert(flow.isCompleted, "The stream's attempt did not end.")
    }
    assert(flow.exception.contains(fatal), s"The attempt's exception was ${flow.exception}.")
  }

  test("a stream's attempt does not end while its query's awaitTermination has not returned") {
    val awaitReleased = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerTable(
        uniqueTable("ended_stream"),
        query = Option(dfFlowFunc(spark.readStream.format("rate").load()
          .filter(failingUdf(col("value"))))))
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val execution = streamWrite(
      updateContext,
      initializeGraph(updateContext),
      uniqueTable("ended_stream"),
      wrap = holdingAwaitTermination(_, awaitReleased))
    try {
      execution.executeAsync()
      // The query fails and leaves the registry, while its awaitTermination is held. The held call
      // stands in for Spark's teardown. The attempt completes when that call returns.
      eventually(timeout(Span(60, Seconds))) {
        val query = execution.getStreamingQuery
        assert(query.exception.isDefined, "The query did not fail.")
        assert(spark.streams.get(query.id) == null, "The query is still registered.")
      }
      assert(!execution.isCompleted, "The stream was classified as ended during its teardown.")
    } finally {
      awaitReleased.countDown()
    }
    eventually(timeout(Span(60, Seconds))) {
      assert(
        execution.isCompleted,
        "The stream was not classified as ended once its teardown ended.")
    }
    assert(execution.exception.isDefined, "The stream's failure was not recorded.")
  }
}

object FlowExecutionSuite {
  /** Counted down by a held UDF or source as it reaches its hold, so a test knows it is running. */
  @volatile var entered: CountDownLatch = new CountDownLatch(1)

  /** Holds the UDF and the source until the test releases it. */
  @volatile var gate: CountDownLatch = new CountDownLatch(1)

  /** The latches of each case, by case number; a `gatedUdf` takes the latches of its case. */
  val latchesByCase = new ConcurrentHashMap[Int, (CountDownLatch, CountDownLatch)]()
  latchesByCase.put(0, (entered, gate))

  /** The number of the case that is running; each `resetGate` starts a new one. */
  @volatile var caseNumber: Int = 0
}

/**
 * A stream source whose offset read, on the query thread, runs the function that the test sets in
 * `ScriptedSourceProvider.offsetRead`.
 */
class ScriptedSourceProvider extends StreamSourceProvider {
  override def sourceSchema(
      sqlContext: SQLContext,
      schema: Option[StructType],
      providerName: String,
      parameters: Map[String, String]): (String, StructType) =
    (providerName, ScriptedSourceProvider.schema)

  override def createSource(
      sqlContext: SQLContext,
      metadataPath: String,
      schema: Option[StructType],
      providerName: String,
      parameters: Map[String, String]): Source = new Source {
    override def schema: StructType = ScriptedSourceProvider.schema
    override def getOffset: Option[Offset] = ScriptedSourceProvider.offsetRead()
    override def stop(): Unit = {}
    override def getBatch(start: Option[Offset], end: Offset): DataFrame =
      throw new UnsupportedOperationException("The offset read returns no offset to read.")
    override def deserializeOffset(
        json: String): org.apache.spark.sql.connector.read.streaming.Offset =
      throw new UnsupportedOperationException("No offset is read back.")
  }
}

object ScriptedSourceProvider {
  /** The offset read. A test sets it, and by default it returns no offset. */
  @volatile var offsetRead: () => Option[Offset] = () => None

  val schema: StructType = StructType(Seq(StructField("value", LongType)))
}

/**
 * A table provider whose table load runs the function that the test sets in
 * `ScriptedTableProvider.onLoad`. A hold there keeps a batch write running past a job cancel.
 */
class ScriptedTableProvider extends TableProvider {
  override def inferSchema(options: CaseInsensitiveStringMap): StructType =
    throw new UnsupportedOperationException("The table's schema comes from its flow.")

  override def supportsExternalMetadata(): Boolean = true

  override def getTable(
      schema: StructType,
      partitioning: Array[Transform],
      properties: java.util.Map[String, String]): Table = {
    ScriptedTableProvider.onLoad()
    val tableSchema = schema
    new Table {
      override def name(): String = "scripted_table"
      override def schema(): StructType = tableSchema
      override def capabilities(): java.util.Set[TableCapability] = java.util.Set.of()
    }
  }
}

object ScriptedTableProvider {
  /** The function that each table load runs. A test sets it, and by default it does nothing. */
  @volatile var onLoad: () => Unit = () => ()
}

/**
 * A file commit protocol whose abort runs the function that the test sets in
 * `ScriptedCommitProtocol.onAbortJob`, on the write's thread, before the write returns.
 */
class ScriptedCommitProtocol(jobId: String, path: String, dynamicPartitionOverwrite: Boolean)
    extends SQLHadoopMapReduceCommitProtocol(jobId, path, dynamicPartitionOverwrite) {
  override def abortJob(jobContext: JobContext): Unit = {
    super.abortJob(jobContext)
    ScriptedCommitProtocol.onAbortJob()
  }

  override def commitJob(
      jobContext: JobContext,
      taskCommits: Seq[FileCommitProtocol.TaskCommitMessage]): Unit = {
    super.commitJob(jobContext, taskCommits)
    ScriptedCommitProtocol.onCommitJob()
  }
}

object ScriptedCommitProtocol {
  /** The function that each aborted job runs. A test sets it, and by default it does nothing. */
  @volatile var onAbortJob: () => Unit = () => ()

  /** The function that each committed job runs once its commit has run. By default, nothing. */
  @volatile var onCommitJob: () => Unit = () => ()
}
