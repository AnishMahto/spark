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
import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.sql.pipelines.common.RunState
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, TestGraphRegistrationContext}
import org.apache.spark.sql.test.SharedSparkSession

class PipelineExecutionSuite extends ExecutionTest with SharedSparkSession {

  test("every entry point of a used pipeline execution throws and records no run event") {
    val entries: Seq[(String, PipelineExecution => Unit)] = Seq(
      "startPipeline" -> (_.startPipeline()),
      "runPipeline" -> (_.runPipeline()),
      "dryRunPipeline" -> (_.dryRunPipeline()))
    entries.foreach { case (entry, call) =>
      val pipelineDef = new TestGraphRegistrationContext(spark) {
        registerMaterializedView("used_mv", query = dfFlowFunc(spark.range(1).toDF()))
      }
      val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
      updateContext.pipelineExecution.runPipeline()

      val runsBefore = runStates(updateContext)
      val error = intercept[IllegalStateException] {
        call(updateContext.pipelineExecution)
      }
      assert(
        error.getMessage == "A pipeline execution runs at most once.",
        s"$entry threw: ${error.getMessage}")
      assert(runStates(updateContext) == runsBefore, s"$entry recorded a run event.")
    }
  }

  test("a dry run whose resolution fails after a stop reports CANCELED and does not throw") {
    val resolutionEntered = new CountDownLatch(1)
    val releaseResolution = new CountDownLatch(1)
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "unresolvable_mv",
        query = FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
          resolutionEntered.countDown()
          ExecutionTest.awaitRelease(releaseResolution, "The resolution hold")
          spark.table("missing_table").logicalPlan
        })
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)
    val (dryRunner, dryRunError) = runInThread(updateContext.pipelineExecution.dryRunPipeline())
    try {
      assert(resolutionEntered.await(60, TimeUnit.SECONDS), "Resolution never reached the flow.")
      updateContext.pipelineExecution.requestStop()
    } finally {
      releaseResolution.countDown()
      dryRunner.join(60 * 1000)
    }
    assert(!dryRunner.isAlive, "The dry run did not return.")
    assert(dryRunError.get() == null, s"dryRunPipeline threw: ${dryRunError.get()}")
    assert(runStates(updateContext) == Seq(RunState.CANCELED), s"${runStates(updateContext)}")
  }

  test("a dry run stopped before it starts resolves no flow") {
    val resolutions = new AtomicInteger()
    val pipelineDef = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "unstarted_mv",
        query = FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
          resolutions.incrementAndGet()
          spark.range(1).logicalPlan
        })
    }
    val updateContext = TestPipelineUpdateContext(spark, pipelineDef.toDataflowGraph, storageRoot)

    updateContext.pipelineExecution.requestStop()
    updateContext.pipelineExecution.dryRunPipeline()

    assert(runStates(updateContext) == Seq(RunState.CANCELED), s"${runStates(updateContext)}")
    assert(resolutions.get() == 0, "The graph was resolved after the stop.")
  }
}
