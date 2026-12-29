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
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.connect.proto
import org.apache.spark.connect.proto.PipelineEvent
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.connect.client.SparkConnectClient
import org.apache.spark.sql.internal.SQLConf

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
    // The tables live in the shared warehouse, which outlives a run that was killed before
    // its test dropped them. Each run names its tables uniquely, so a leftover table
    // cannot fail a later run.
    val suffix = UUID.randomUUID().toString.replace("-", "")
    val tableA = s"a_$suffix"
    val tableB = s"b_$suffix"
    Seq[(String, SparkConnectClient => Unit)](
      // Stops the run as closing the client's session does.
      "stop" -> (_ => getDefaultSessionHolder.removeAllPipelineExecutions()),
      "interrupt" -> (client => client.interruptAll())
    ).foreach { case (kind, stopRun) =>
      withRawBlockingStub { implicit stub =>
        val graphId = createDataflowGraph
        val pipeline = new TestPipelineDefinition(graphId) {
          createTable(
            name = tableA,
            outputType = proto.OutputType.MATERIALIZED_VIEW,
            sql = Some("SELECT * FROM RANGE(1)"))
          // The stream's only row sleeps, so the run is still executing when it is stopped. The
          // stop of the stream interrupts the sleep.
          createTable(
            name = tableB,
            outputType = proto.OutputType.TABLE,
            sql = Some(
              s"SELECT id, reflect('java.lang.Thread', 'sleep', 120000L) AS slept " +
                s"FROM STREAM $tableA"))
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
          val error = intercept[Exception] {
            val responseIterator = client.execute(startRunRequest)
            while (responseIterator.hasNext) {
              val response = responseIterator.next()
              if (response.hasPipelineEventResult) {
                val event = response.getPipelineEventResult.getEvent
                capturedEvents.append(event)
                if (event.getMessage.contains(s"Flow spark_catalog.default.$tableB is RUNNING")) {
                  stopRun(client)
                }
              }
            }
          }
          assert(
            Option(error.getMessage).exists(_.contains("OPERATION_CANCELED")),
            s"After a $kind, the client got: $error")
          val messages = capturedEvents.map(_.getMessage)
          assert(
            messages.exists(_.contains(s"spark_catalog.default.$tableB' has STOPPED")),
            s"After a $kind, the client got no STOPPED event for the stream: $messages")
        }
      }
    }
  }

  test("a stopped run whose flow fails to stop ends the client's StartRun with the failure") {
    // The tables live in the shared warehouse, which outlives a run that was killed before
    // its test dropped them. Each run names its tables uniquely, so a leftover table
    // cannot fail a later run.
    val suffix = UUID.randomUUID().toString.replace("-", "")
    val tableA = s"a_$suffix"
    val tableB = s"b_$suffix"
    Seq[(String, SparkConnectClient => Unit, String)](
      // Removing the pipeline executions stops the run, and the run's failure is the request's
      // error.
      ("pipeline removal", _ => getDefaultSessionHolder.removeAllPipelineExecutions(),
        "PIPELINE_RUN_FAILED"),
      // An interrupted request ends with the cancellation error, whatever the run's error was.
      ("interrupt", client => client.interruptAll(), "OPERATION_CANCELED")
    ).foreach { case (kind, stopRun, expectedError) =>
      withRawBlockingStub { implicit stub =>
        val graphId = createDataflowGraph
        val pipeline = new TestPipelineDefinition(graphId) {
          createTable(
            name = tableA,
            outputType = proto.OutputType.MATERIALIZED_VIEW,
            sql = Some("SELECT * FROM RANGE(1)"))
          createTable(
            name = tableB,
            outputType = proto.OutputType.TABLE,
            sql = Some(
              s"SELECT id, reflect('java.lang.Thread', 'sleep', 120000L) AS slept " +
                s"FROM STREAM $tableA"))
        }
        registerPipelineOutputs(pipeline)
        val session = getDefaultSessionHolder.session
        session.conf.set(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key, "2000")
        // A stopping query thread takes this lock before it exits. Holding it keeps the stream's
        // stop from finishing within the timeout, so the stream fails to stop.
        val terminationLock = {
          val field = session.streams.getClass.getDeclaredFields
            .find(_.getName.endsWith("awaitTerminationLock")).get
          field.setAccessible(true)
          field.get(session.streams)
        }
        val lockHeld = new CountDownLatch(1)
        val releaseLock = new CountDownLatch(1)
        val lockHolder = new Thread(() => terminationLock.synchronized {
          lockHeld.countDown()
          releaseLock.await()
        })
        lockHolder.start()
        assert(lockHeld.await(60, TimeUnit.SECONDS), "The lock was never taken.")
        try {
          val capturedEvents = new ArrayBuffer[PipelineEvent]()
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
                  capturedEvents.append(event)
                  if (event.getMessage.contains(s"Flow spark_catalog.default.$tableB is RUNNING")) {
                    stopRun(client)
                  }
                }
              }
            }
            val message = Option(error.getMessage).getOrElse("")
            assert(message.contains(expectedError), s"After a $kind, the client got: $error")
            if (kind == "pipeline removal") {
              assert(message.contains(s"`default`.`$tableB`"), s"The client got: $error")
            }
            val messages = capturedEvents.map(_.getMessage)
            assert(
              messages.exists(_.contains(s"'spark_catalog.default.$tableB' has failed to stop")),
              s"After a $kind, the client got no event that the stream failed to stop: $messages")
          }
        } finally {
          releaseLock.countDown()
          lockHolder.join(60 * 1000)
          session.conf.unset(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK.key)
          eventuallyWithTimeout(assert(session.streams.active.isEmpty))
        }
      }
    }
  }

  test("releasing the client's session stops its run's stream without waiting for it") {
    // The tables live in the shared warehouse, which outlives a run that was killed before
    // its test dropped them. Each run names its tables uniquely, so a leftover table
    // cannot fail a later run.
    val suffix = UUID.randomUUID().toString.replace("-", "")
    val tableA = s"a_$suffix"
    val tableB = s"b_$suffix"
    withRawBlockingStub { implicit stub =>
      val graphId = createDataflowGraph
      val pipeline = new TestPipelineDefinition(graphId) {
        createTable(
          name = tableA,
          outputType = proto.OutputType.MATERIALIZED_VIEW,
          sql = Some("SELECT * FROM RANGE(1)"))
        createTable(
          name = tableB,
          outputType = proto.OutputType.TABLE,
          sql = Some(
            s"SELECT id, reflect('java.lang.Thread', 'sleep', 120000L) AS slept " +
              s"FROM STREAM $tableA"))
      }
      registerPipelineOutputs(pipeline)
      val session = getDefaultSessionHolder.session
      @volatile var releaseMillis = Long.MaxValue
      withClient { client =>
        val startRunRequest = buildStartRunPlan(
          proto.PipelineCommand.StartRun
            .newBuilder()
            .setDataflowGraphId(graphId)
            .setStorage(storageRoot)
            .build())
        // Releasing the session ends the request, so the client is promised no particular error.
        intercept[Exception] {
          val responseIterator = client.execute(startRunRequest)
          while (responseIterator.hasNext) {
            val response = responseIterator.next()
            if (response.hasPipelineEventResult &&
                response.getPipelineEventResult.getEvent.getMessage
                  .contains(s"Flow spark_catalog.default.$tableB is RUNNING")) {
              val start = System.nanoTime()
              client.releaseSession()
              releaseMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)
            }
          }
        }
      }
      // The release does not wait for the run to stop its stream, so the stream may still be
      // stopping when the release returns.
      eventuallyWithTimeout {
        assert(
          session.streams.active.isEmpty,
          s"Streams are still active: ${session.streams.active.toSeq}")
      }
      // The stream's row sleeps for two minutes, so a release that waits for the run to finish on
      // its own takes that long.
      assert(releaseMillis < 60 * 1000, s"The release took $releaseMillis ms.")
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
