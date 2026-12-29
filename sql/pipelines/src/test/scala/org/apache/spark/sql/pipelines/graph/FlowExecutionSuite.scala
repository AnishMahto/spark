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

import java.util.concurrent.TimeUnit

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.Duration

import org.apache.spark.{JobArtifactSet, JobArtifactState, SparkFunSuite}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.util.{SparkFatalException, ThreadUtils}

/**
 * Unit tests for `FlowExecution.completingFuture`, the wrapper that runs a flow's body and a
 * stream's stop. Each test submits to a single-thread executor and runs no pipeline, so one worker
 * serves every submission in the test.
 */
class FlowExecutionSuite extends SparkFunSuite with SharedSparkSession {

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

  test("the worker's own state is the same after a body as before it") {
    withWorker { ec =>
      awaitValue(Future {
        spark.sparkContext.clearJobTags()
        spark.sparkContext.setLocalProperty(propertyKey, "worker")
      }(ec))
      val before = awaitValue(Future(observedState())(ec))
      val bodySaw = awaitValue(submitAs(second, ec)(observedState()))
      val after = awaitValue(Future(observedState())(ec))
      assert(bodySaw == second.expectedState)
      assert(before == (Set.empty[String], "worker", None))
      assert(after == before)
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
}
