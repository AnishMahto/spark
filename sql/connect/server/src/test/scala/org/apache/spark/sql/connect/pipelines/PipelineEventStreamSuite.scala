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

import java.util.UUID
import java.util.concurrent.TimeUnit

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.connect.proto
import org.apache.spark.connect.proto.PipelineEvent
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.connect.client.SparkConnectClient

class PipelineEventStreamSuite extends SparkDeclarativePipelinesServerTest {
  test("expected events are streamed back to the client") {
    withRawBlockingStub { implicit stub =>
      val graphId = createDataflowGraph
      val pipeline = new TestPipelineDefinition(graphId) {
        createTable(
          name = "a",
          outputType = proto.OutputType.MATERIALIZED_VIEW,
          sql = Some("SELECT * FROM RANGE(5)"))
        createTable(
          name = "b",
          outputType = proto.OutputType.TABLE,
          sql = Some("SELECT * FROM STREAM a"))
      }
      registerPipelineOutputs(pipeline)

      val capturedEvents = new ArrayBuffer[PipelineEvent]()
      withClient { client =>
        val startRunRequest = buildStartRunPlan(
          proto.PipelineCommand.StartRun
            .newBuilder()
            .setDataflowGraphId(graphId)
            .setStorage(storageRoot)
            .build())
        val responseIterator = client.execute(startRunRequest)
        while (responseIterator.hasNext) {
          val response = responseIterator.next()
          if (response.hasPipelineEventResult) {
            capturedEvents.append(response.getPipelineEventResult.getEvent)
          }
        }
        val expectedEventMessages = Set(
          "Flow spark_catalog.default.a is QUEUED",
          "Flow spark_catalog.default.b is QUEUED",
          "Flow spark_catalog.default.a is PLANNING",
          "Flow spark_catalog.default.a is STARTING",
          "Flow spark_catalog.default.a is RUNNING",
          "Flow spark_catalog.default.a has COMPLETED",
          "Flow spark_catalog.default.b is STARTING",
          "Flow spark_catalog.default.b is RUNNING",
          "Flow spark_catalog.default.b has COMPLETED",
          "Run is COMPLETED")
        expectedEventMessages.foreach { eventMessage =>
          assert(
            capturedEvents.exists(e => e.getMessage.contains(eventMessage)),
            s"Did not receive expected event: $eventMessage")
        }
      }
    }
  }

  test("a stopped run ends the client's StartRun with the cancellation error") {
    Seq[(String, SparkConnectClient => Unit)](
      // Removes the session's pipeline executions. The run stops, and the session stays open.
      "stop" -> (_ => getDefaultSessionHolder.removeAllPipelineExecutions()),
      "interrupt" -> (client => client.interruptAll())
    ).foreach { case (kind, stopRun) =>
      // The tables live in the shared warehouse, which outlives a run that was killed before its
      // test dropped them. Each kind names its tables uniquely, so a leftover table cannot fail a
      // later kind or run.
      val suffix = UUID.randomUUID().toString.replace("-", "")
      val tableA = s"a_$suffix"
      val tableB = s"b_$suffix"
      withRawBlockingStub { implicit stub =>
        val graphId = createDataflowGraph
        val heldRow = registerHeldRowUdf()
        val pipeline = new TestPipelineDefinition(graphId) {
          createTable(
            name = tableA,
            outputType = proto.OutputType.MATERIALIZED_VIEW,
            sql = Some("SELECT * FROM RANGE(1)"))
          // The stream's only row waits at the gate, so the run is still executing when it is
          // stopped. The stop of the stream interrupts the wait.
          createTable(
            name = tableB,
            outputType = proto.OutputType.TABLE,
            sql = Some(s"SELECT id, $heldRow(id) AS held FROM STREAM $tableA"))
        }
        registerPipelineOutputs(pipeline)

        withClient { client =>
          val startRunRequest = buildStartRunPlan(
            proto.PipelineCommand.StartRun
              .newBuilder()
              .setDataflowGraphId(graphId)
              .setStorage(storageRoot)
              .build())
          val error = intercept[Exception] {
            val responseIterator = client.execute(startRunRequest)
            while (responseIterator.hasNext) {
              val response = responseIterator.next()
              if (response.hasPipelineEventResult) {
                val event = response.getPipelineEventResult.getEvent
                if (event.getMessage.contains(s"Flow spark_catalog.default.$tableB is RUNNING")) {
                  assert(
                    SparkDeclarativePipelinesServerTest.heldEntered.await(60, TimeUnit.SECONDS),
                    "The held row never reached the gate.")
                  stopRun(client)
                }
              }
            }
          }
          SparkDeclarativePipelinesServerTest.heldGate.countDown()
          // An interrupted caller can end the stream before its queued events drain, so the client
          // need not receive the flow events after a stop. The cancellation is what it must see.
          assert(
            Option(error.getMessage).exists(_.contains("OPERATION_CANCELED")),
            s"After a $kind, the client got: $error")
        }
      }
    }
  }

  test("flow resolution failure") {
    val dryOptions = Seq(true, false)

    dryOptions.foreach { dry =>
      withRawBlockingStub { implicit stub =>
        val graphId = createDataflowGraph
        val pipeline = new TestPipelineDefinition(graphId) {
          createTable(
            name = "a",
            outputType = proto.OutputType.MATERIALIZED_VIEW,
            sql = Some("SELECT * FROM unknown_table"))
          createTable(
            name = "b",
            outputType = proto.OutputType.TABLE,
            sql = Some("SELECT * FROM STREAM a"))
        }
        registerPipelineOutputs(pipeline)

        val capturedEvents = new ArrayBuffer[PipelineEvent]()
        withClient { client =>
          val startRunRequest = buildStartRunPlan(
            proto.PipelineCommand.StartRun
              .newBuilder()
              .setDataflowGraphId(graphId)
              .setStorage(storageRoot)
              .setDry(dry)
              .build())
          val ex = intercept[AnalysisException] {
            val responseIterator = client.execute(startRunRequest)
            while (responseIterator.hasNext) {
              val response = responseIterator.next()
              if (response.hasPipelineEventResult) {
                capturedEvents.append(response.getPipelineEventResult.getEvent)
              }
            }
          }
          // (?s) enables wildcard matching on newline characters
          val runFailureErrorMsg = "(?s).*Failed to resolve flows in the pipeline.*".r
          assert(runFailureErrorMsg.matches(ex.getMessage))
          val expectedLogPatterns = Set(
            "(?s).*Failed to resolve flow.*Failed to read dataset 'spark_catalog.default.a'.*".r,
            "(?s).*Failed to resolve flow.*[TABLE_OR_VIEW_NOT_FOUND].*".r)
          expectedLogPatterns.foreach { logPattern =>
            assert(
              capturedEvents.exists(e => logPattern.matches(e.getMessage)),
              s"Did not receive expected event matching pattern: $logPattern")
          }
          // Ensure that the error causing the run failure is not surfaced to the user twice
          assert(capturedEvents.forall(e => !runFailureErrorMsg.matches(e.getMessage)))
        }
      }
    }
  }

  test("successful dry run") {
    withRawBlockingStub { implicit stub =>
      val graphId = createDataflowGraph
      val pipeline = new TestPipelineDefinition(graphId) {
        createTable(
          name = "a",
          outputType = proto.OutputType.MATERIALIZED_VIEW,
          sql = Some("SELECT * FROM RANGE(5)"))
        createTable(
          name = "b",
          outputType = proto.OutputType.TABLE,
          sql = Some("SELECT * FROM STREAM a"))
      }
      registerPipelineOutputs(pipeline)

      val capturedEvents = new ArrayBuffer[PipelineEvent]()
      withClient { client =>
        val startRunRequest = buildStartRunPlan(
          proto.PipelineCommand.StartRun
            .newBuilder()
            .setDataflowGraphId(graphId)
            .setStorage(storageRoot)
            .setDry(true)
            .build())
        val responseIterator = client.execute(startRunRequest)
        while (responseIterator.hasNext) {
          val response = responseIterator.next()
          if (response.hasPipelineEventResult) {
            capturedEvents.append(response.getPipelineEventResult.getEvent)
          }
        }
        val expectedEventMessages = Set("Run is COMPLETED")
        expectedEventMessages.foreach { eventMessage =>
          assert(
            capturedEvents.exists(e => e.getMessage.contains(eventMessage)),
            s"Did not receive expected event: $eventMessage")
        }
      }

      // No flows should be started in dry run mode
      capturedEvents.foreach { event =>
        assert(!event.getMessage.contains("is QUEUED"))
      }
    }
  }
}
