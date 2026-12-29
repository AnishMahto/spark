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

import java.util.concurrent.{ConcurrentLinkedQueue, TimeUnit}

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.Duration

import org.apache.spark.{JobArtifactSet, JobArtifactState}
import org.apache.spark.internal.config
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, TestGraphRegistrationContext}
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.test.SharedSparkSession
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

  test("a batch write's end is read from the write's own result, before its transform runs") {
    val (context, output) = settledWrite()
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
    queued.forEach(_.run())
    assert(
      ThreadUtils.awaitResult(flow.getFuture, Duration(10, TimeUnit.SECONDS)) ==
        ExecutionResult.FINISHED)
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
}
