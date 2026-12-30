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

package org.apache.spark.sql.connect.pipelines

import java.util.concurrent.{ConcurrentHashMap, CountDownLatch}

import scala.collection.mutable.ArrayBuffer

import org.apache.hadoop.mapreduce.JobContext

import org.apache.spark.SparkConf
import org.apache.spark.connect.{proto => sc}
import org.apache.spark.connect.proto.{PipelineCommand, PipelineEvent}
import org.apache.spark.sql.connect.{SparkConnectServerTest, SparkConnectTestUtils}
import org.apache.spark.sql.connect.planner.SparkConnectPlanner
import org.apache.spark.sql.connect.service.{SessionHolder, SessionKey, SparkConnectService}
import org.apache.spark.sql.execution.datasources.SQLHadoopMapReduceCommitProtocol
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, PipelineTest, StorageRootMixin}

object SparkDeclarativePipelinesServerTest {
  /** Counted down by the held row's UDF when the row reaches the gate. */
  @volatile var heldEntered: CountDownLatch = new CountDownLatch(1)

  /** Holds the held row until a test releases it, so a run stays executing without a sleep. */
  @volatile var heldGate: CountDownLatch = new CountDownLatch(1)

  /**
   * The latches of each registration of the held row, by registration number. A held row of an
   * earlier test can start after a later test registers its own, so each row takes its own.
   */
  val heldLatchesByRegistration = new ConcurrentHashMap[Int, (CountDownLatch, CountDownLatch)]()

  /** The number of the latest registration of the held row. */
  @volatile var heldRegistration: Int = 0
}

/**
 * A commit protocol whose job abort waits for the test's release. A canceled batch write aborts its
 * job on its own thread, so the write, and the run's stop that waits for the write, stay held.
 */
class HeldAbortCommitProtocol(jobId: String, path: String, dynamicPartitionOverwrite: Boolean)
    extends SQLHadoopMapReduceCommitProtocol(jobId, path, dynamicPartitionOverwrite) {
  override def abortJob(jobContext: JobContext): Unit = {
    HeldAbortCommitProtocol.entered.countDown()
    HeldAbortCommitProtocol.gate.await()
    super.abortJob(jobContext)
  }
}

object HeldAbortCommitProtocol {
  /** Counted down when a job's abort reaches the hold. */
  @volatile var entered: CountDownLatch = new CountDownLatch(1)

  /** Holds the abort until a test releases it, after the close it is checking has returned. */
  @volatile var gate: CountDownLatch = new CountDownLatch(1)
}

class SparkDeclarativePipelinesServerTest extends SparkConnectServerTest with StorageRootMixin {

  override def sparkConf: SparkConf = {
    super.sparkConf
      .set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key, "false")
      .set(SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key, "false")
  }

  override def afterEach(): Unit = {
    SparkConnectService.sessionManager
      .getIsolatedSessionIfPresent(SessionKey(defaultUserId, defaultSessionId))
      .foreach(s => {
        s.removeAllPipelineExecutions()
        s.dataflowGraphRegistry.dropAllDataflowGraphs()
      })
    PipelineTest.cleanupMetastore(spark)
    super.afterEach()
  }

  // Helper method to get the session holder
  protected def getDefaultSessionHolder: SessionHolder = {
    SparkConnectService.sessionManager
      .getIsolatedSession(SessionKey(defaultUserId, defaultSessionId), None)
  }

  /**
   * Registers, on the default session, a UDF that holds each row at the gate, and resets the gate.
   * Returns the UDF's SQL name. The UDF runs in this JVM, so the test controls it directly.
   */
  protected def registerHeldRowUdf(): String = {
    SparkDeclarativePipelinesServerTest.heldRegistration += 1
    val registration = SparkDeclarativePipelinesServerTest.heldRegistration
    SparkDeclarativePipelinesServerTest.heldEntered = new CountDownLatch(1)
    SparkDeclarativePipelinesServerTest.heldGate = new CountDownLatch(1)
    SparkDeclarativePipelinesServerTest.heldLatchesByRegistration.put(
      registration,
      (SparkDeclarativePipelinesServerTest.heldEntered,
        SparkDeclarativePipelinesServerTest.heldGate))
    getDefaultSessionHolder.session.udf.register("held_row", (value: Long) => {
      val (entered, gate) =
        SparkDeclarativePipelinesServerTest.heldLatchesByRegistration.get(registration)
      entered.countDown()
      ExecutionTest.awaitRelease(gate, "The held row's gate")
      value
    })
    "held_row"
  }

  def buildPlanFromPipelineCommand(command: sc.PipelineCommand): sc.Plan = {
    sc.Plan
      .newBuilder()
      .setCommand(sc.Command.newBuilder().setPipelineCommand(command).build())
      .build()
  }

  def buildCreateDataflowGraphPlan(
      createDataflowGraph: sc.PipelineCommand.CreateDataflowGraph): sc.Plan = {
    buildPlanFromPipelineCommand(
      sc.PipelineCommand
        .newBuilder()
        .setCreateDataflowGraph(createDataflowGraph)
        .build())
  }

  def createDataflowGraph(implicit
      stub: sc.SparkConnectServiceGrpc.SparkConnectServiceBlockingStub): String = {
    sendPlan(
      buildCreateDataflowGraphPlan(
        sc.PipelineCommand.CreateDataflowGraph
          .newBuilder()
          // Currently, the default catalog cannot be changed because the in-memory catalog doesn't
          // support streaming.
          .setDefaultCatalog("spark_catalog")
          .setDefaultDatabase("default")
          .build()))(
      stub).getPipelineCommandResult.getCreateDataflowGraphResult.getDataflowGraphId
  }

  def buildStartRunPlan(startRun: sc.PipelineCommand.StartRun): sc.Plan = {
    buildPlanFromPipelineCommand(
      sc.PipelineCommand
        .newBuilder()
        .setStartRun(startRun)
        .build())
  }

  def sendPlan(plan: sc.Plan)(implicit
      stub: sc.SparkConnectServiceGrpc.SparkConnectServiceBlockingStub)
      : sc.ExecutePlanResponse = {
    val iter = stub.executePlan(buildExecutePlanRequest(plan))
    if (iter.hasNext) {
      iter.next()
    } else {
      throw new IllegalStateException(s"Invalid response: $iter")
    }
  }

  def registerPipelineOutputs(testPipelineDefinition: TestPipelineDefinition)(implicit
      stub: sc.SparkConnectServiceGrpc.SparkConnectServiceBlockingStub): Unit = {
    (testPipelineDefinition.viewDefs ++ testPipelineDefinition.tableDefs).foreach { tv =>
      sendPlan(
        buildPlanFromPipelineCommand(
          sc.PipelineCommand
            .newBuilder()
            .setDefineOutput(tv)
            .build()))
    }

    testPipelineDefinition.flowDefs.foreach { flow =>
      sendPlan(
        buildPlanFromPipelineCommand(
          sc.PipelineCommand
            .newBuilder()
            .setDefineFlow(flow)
            .build()))
    }
  }

  def registerGraphElementsFromSql(
      graphId: String,
      sql: String,
      sqlFileName: String = "table.sql")(implicit
      stub: sc.SparkConnectServiceGrpc.SparkConnectServiceBlockingStub): Unit = {
    sendPlan(
      buildPlanFromPipelineCommand(
        sc.PipelineCommand
          .newBuilder()
          .setDefineSqlGraphElements(
            sc.PipelineCommand.DefineSqlGraphElements
              .newBuilder()
              .setDataflowGraphId(graphId)
              .setSqlFilePath(sqlFileName)
              .setSqlText(sql))
          .build()))
  }

  def createPlanner(): SparkConnectPlanner =
    new SparkConnectPlanner(SparkConnectTestUtils.createDummySessionHolder(spark))

  def startPipelineAndWaitForCompletion(graphId: String): ArrayBuffer[PipelineEvent] = {
    val defaultStartRunCommand =
      PipelineCommand.StartRun
        .newBuilder()
        .setDataflowGraphId(graphId)
        .setStorage(storageRoot)
        .build()
    startPipelineAndWaitForCompletion(defaultStartRunCommand)
  }

  def startPipelineAndWaitForCompletion(
      startRunCommand: PipelineCommand.StartRun): ArrayBuffer[PipelineEvent] = {
    withClient { client =>
      val capturedEvents = new ArrayBuffer[PipelineEvent]()
      val startRunRequest = buildStartRunPlan(startRunCommand)
      val responseIterator = client.execute(startRunRequest)
      // The response iterator will be closed when the pipeline is completed.
      while (responseIterator.hasNext) {
        val response = responseIterator.next()
        if (response.hasPipelineEventResult) {
          capturedEvents.append(response.getPipelineEventResult.getEvent)
        }
      }
      return capturedEvents
    }
    ArrayBuffer.empty[PipelineEvent]
  }
}
