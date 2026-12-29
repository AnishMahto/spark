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

package org.apache.spark.sql.pipelines.utils

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

import org.scalatest.Assertions.fail

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.pipelines.common.{FlowStatus, RunState}
import org.apache.spark.sql.pipelines.graph.{
  AllFlows,
  AllTables,
  DataflowGraph,
  FlowFilter,
  NoTables,
  PipelineUpdateContext,
  TableFilter
}
import org.apache.spark.sql.pipelines.logging.{
  EventLevel,
  FlowProgress,
  FlowProgressEventLogger,
  PipelineEvent,
  RunProgress
}

object ExecutionTest {
  /**
   * Waits for the test to release a hold, and fails the work if the hold expires first. A hold that
   * returned on expiry would let the work it holds finish as though nothing had held it.
   */
  def awaitRelease(gate: CountDownLatch, hold: String): Unit = {
    if (!gate.await(2, TimeUnit.MINUTES)) {
      throw new IllegalStateException(s"$hold expired before the test released it.")
    }
  }
}

trait ExecutionTest
    extends PipelineTest
    with TestPipelineUpdateContextMixin
    with EventVerificationTestHelpers

trait TestPipelineUpdateContextMixin {

  /** The statuses that end a flow's attempt. */
  protected val finalStatuses: Set[FlowStatus] =
    Set(FlowStatus.COMPLETED, FlowStatus.FAILED, FlowStatus.STOPPED, FlowStatus.SKIPPED)

  /**
   * Checks the events a run recorded. The run records one terminal event, and no flow event
   * follows it. Each attempt of a named flow ends with exactly one final event, which is its last.
   * A test that drives the scheduler alone records no run event, so it passes
   * expectRunEvent = false.
   */
  protected def assertTerminalEvents(
      events: Seq[PipelineEvent],
      flowNames: Seq[String] = Seq.empty,
      expectRunEvent: Boolean = true): Unit = {
    val terminals: Set[RunState] = Set(RunState.COMPLETED, RunState.FAILED, RunState.CANCELED)
    val terminalIndexes = events.indices.filter(i => events(i).details match {
      case RunProgress(state) => terminals(state)
      case _ => false
    })
    if (expectRunEvent) {
      assert(
        terminalIndexes.size == 1,
        s"The run recorded ${terminalIndexes.size} terminal events.")
    } else {
      assert(terminalIndexes.isEmpty, s"The run recorded ${terminalIndexes.size} terminal events.")
    }
    val flowEventIndexes = events.indices.filter(i => events(i).details match {
      case FlowProgress(_) => true
      case _ => false
    })
    terminalIndexes.headOption.foreach { terminal =>
      assert(
        flowEventIndexes.forall(_ < terminal),
        "A flow event came after the run's terminal event.")
    }
    flowNames.foreach { name =>
      val statuses = events.collect {
        case PipelineEvent(_, _, origin, _, _, FlowProgress(status), _)
            if origin.flowName.contains(name) => status
      }
      assert(attemptsEndFinal(statuses), s"The flow $name's events were $statuses.")
    }
  }

  /**
   * Whether every attempt in the statuses ends with exactly one final status, which is its last.
   * An attempt starts at QUEUED, or at a PLANNING or STARTING that follows a final status.
   */
  protected def attemptsEndFinal(statuses: Seq[FlowStatus]): Boolean = {
    val starts: Set[FlowStatus] = Set(FlowStatus.PLANNING, FlowStatus.STARTING)
    val attempts = statuses.foldLeft(Vector.empty[Vector[FlowStatus]]) {
      case (done, status) if done.isEmpty => Vector(Vector(status))
      case (done, status) if finalStatuses(done.last.last) && starts(status) =>
        done :+ Vector(status)
      case (done, status) => done.init :+ (done.last :+ status)
    }
    attempts.nonEmpty && attempts.forall { attempt =>
      attempt.count(finalStatuses) == 1 && finalStatuses(attempt.last)
    }
  }

  /**
   * Waits for a run's report, and fails the test if the report does not come within a minute. A
   * report that never comes would otherwise hang the suite.
   */
  protected def awaitReport(wait: => Unit): Unit = {
    val failure = new AtomicReference[Throwable]()
    val waiter = new Thread(() => {
      try wait
      catch { case e: Throwable => failure.set(e) }
    }, "await-report")
    waiter.setDaemon(true)
    waiter.start()
    waiter.join(TimeUnit.MINUTES.toMillis(1))
    if (waiter.isAlive) fail("The run did not report within a minute.")
    Option(failure.get()).foreach(throw _)
  }

  /**
   * A test implementation of the PipelineUpdateContext trait.
   * @param spark The Spark session to use.
   * @param unresolvedGraph The unresolved dataflow graph.
   * @param fullRefreshTables Set of tables to be fully refreshed.
   * @param refreshTables  Set of tables to be refreshed.
   * @param resetCheckpointFlows Set of flows to be reset.
   * @param failOnErrorEvent Whether to fail test when receiving event with error.
   */
  case class TestPipelineUpdateContext(
      spark: SparkSession,
      unresolvedGraph: DataflowGraph,
      storageRoot: String,
      fullRefreshTables: TableFilter = NoTables,
      refreshTables: TableFilter = AllTables,
      resetCheckpointFlows: FlowFilter = AllFlows,
      failOnErrorEvent: Boolean = false
  ) extends PipelineUpdateContext {
    val eventBuffer = new PipelineRunEventBuffer()

    override val eventCallback: PipelineEvent => Unit = { event =>
      eventBuffer.addEvent(event)
      // For debugging purposes, print the event to the console.
      // Most tests expects pipeline to succeed, this makes it easier to see
      // the error when it happens.
      if (event.error.nonEmpty) {
        // scalastyle:off println
        println("\n=== Received Pipeline Event with Error ===")
        println(event.messageWithError)
        println("=================================")
        // scalastyle:on println
        if (failOnErrorEvent) {
          fail(s"Pipeline event with error received: ${event.messageWithError}")
        }
      }
    }

    override def flowProgressEventLogger: FlowProgressEventLogger = {
      new FlowProgressEventLogger(eventCallback = eventCallback)
    }
  }

  /** The run states the update context reported, in event order. */
  protected def runStates(updateContext: TestPipelineUpdateContext): Seq[RunState] = {
    updateContext.eventBuffer.getEvents.map(_.details).collect { case RunProgress(state) => state }
  }

  /** Runs `body` on a new thread. Returns the thread and the exception `body` threw, if any. */
  protected def runInThread(body: => Unit): (Thread, AtomicReference[Throwable]) = {
    val error = new AtomicReference[Throwable]()
    val thread = new Thread(() => {
      try body
      catch { case e: Throwable => error.set(e) }
    })
    thread.start()
    (thread, error)
  }
}

trait EventVerificationTestHelpers {

  /**
   * Asserts that there is a FlowProgress event in the event log with the specified flow name
   * and status and matching the specified error condition.
   *
   * @param identifier Flow identifier to look for events for
   * @param expectedFlowStatus Expected FlowStatus
   * @param expectedEventLevel Expected EventLevel of the event.
   * @param errorChecker Condition that the event's exception, if any, must pass in order for this
   *                     function to return true.
   * @param msgChecker Condition that the event's msg must pass in order for the function to return
   *                   true.
   * @param cond Predicate to filter the flow progress events by. Useful for more complex event
   *             verification.
   */
  protected def assertFlowProgressEvent(
      eventBuffer: PipelineRunEventBuffer,
      identifier: TableIdentifier,
      expectedFlowStatus: FlowStatus,
      expectedEventLevel: EventLevel,
      errorChecker: Throwable => Boolean = _ => true,
      msgChecker: String => Boolean = _ => true,
      cond: PipelineEvent => Boolean = _ => true,
      expectedNumOfEvents: Option[Int] = None
  ): Unit = {
    // Get all events for the flow. This list is logged if the assertion
    // fails to help with debugging. Only minimal filtering is done here
    // so we have a complete list of events to look at for debugging.
    val flowEvents = eventBuffer.getEvents.filter(_.details.isInstanceOf[FlowProgress]).filter {
      event =>
        event.origin.flowName == Option(identifier.unquotedString)
    }

    var matchingEvents = flowEvents.filter(e => msgChecker(e.message))
    matchingEvents = matchingEvents
      .filter {
        _.details.isInstanceOf[FlowProgress]
      }
      .filter {
        cond
      }
      .filter { e =>
        e.details.asInstanceOf[FlowProgress].status == expectedFlowStatus &&
        (e.error.isEmpty || errorChecker(e.error.get))
      }

    assert(
      matchingEvents.nonEmpty,
      s"Could not find a matching event for $identifier. Logs for $identifier are $flowEvents"
    )
    assert(
      expectedNumOfEvents.forall(_ == matchingEvents.size),
      s"Found ${matchingEvents.size} events for $identifier but expected " +
      s"$expectedNumOfEvents events. Logs for $identifier are $flowEvents"
    )
  }

  /**
   * Asserts emitted flow progress event logs for a given flow have the expected sequence of
   * event levels and flow statuses in the expected order.
   *
   * @param eventBuffer The event buffer containing the events.
   * @param identifier The identifier of the flow to check.
   * @param expectedFlowProgressStatus A sequence of tuples containing the expected event level
   *                                   and flow status in the expected order.
   */
  protected def assertFlowProgressStatusInOrder(
      eventBuffer: PipelineRunEventBuffer,
      identifier: TableIdentifier,
      expectedFlowProgressStatus: Seq[(EventLevel, FlowStatus)]
  ): Unit = {
    // Get all events for the flow. This list is logged if the assertion
    // fails to help with debugging. Only minimal filtering is done here
    // so we have a complete list of events to look at for debugging.
    val actualFlowProgressStatus = eventBuffer.getEvents
      .filter(_.details.isInstanceOf[FlowProgress])
      .filter { event =>
        event.origin.flowName == Option(identifier.unquotedString)
      }
      .map { event =>
        val flowProgress = event.details.asInstanceOf[FlowProgress]
        (event.level, flowProgress.status)
      }

    assert(
      actualFlowProgressStatus == expectedFlowProgressStatus,
      s"Expected flow progress status for $identifier to be " +
      s"$expectedFlowProgressStatus but got $actualFlowProgressStatus. " +
      s"Logs for $identifier are " +
      s"${eventBuffer.getEvents.filter(_.origin.flowName == Option(identifier.unquotedString))}. " +
      s"All events in the buffer are ${eventBuffer.getEvents.mkString("\n")}"
    )
  }

  /**
   * Asserts that there is no `FlowProgress` event
   * in the event log with the specified flow name and status and metrics checkers.
   */
  protected def assertNoFlowProgressEvent(
      eventBuffer: PipelineRunEventBuffer,
      identifier: TableIdentifier,
      flowStatus: FlowStatus
  ): Unit = {
    val flowEvents = eventBuffer.getEvents
      .filter(_.details.isInstanceOf[FlowProgress])
      .filter(_.origin.flowName == Option(identifier.unquotedString))
    assert(
      !flowEvents.filter(_.details.isInstanceOf[FlowProgress]).exists { e =>
        e.details.asInstanceOf[FlowProgress].status == flowStatus
      },
      s"Found a matching event for flow $identifier. Logs for $identifier are $flowEvents"
    )
  }

  /** Returns a map of flow names to their latest FlowStatus. */
  protected def latestFlowStatuses(eventBuffer: PipelineRunEventBuffer): Map[String, FlowStatus] = {
    eventBuffer.getEvents
      .filter(_.details.isInstanceOf[FlowProgress])
      .groupBy(_.origin.flowName.get)
      .view
      .mapValues { events: Seq[PipelineEvent] =>
        events.reverse
          .map(_.details)
          .collectFirst { case fp: FlowProgress => fp.status }
      }
      .collect { case (k, Some(v)) => k -> v }
      .toMap
  }

  /**
   * Asserts that there is a planning event in the event log with the specified flow name.
   */
  protected def assertPlanningEvent(
      eventBuffer: PipelineRunEventBuffer,
      identifier: TableIdentifier
  ): Unit = {
    val flowEventLogName = identifier.unquotedString
    val expectedPlanningMessage = s"Flow '$flowEventLogName' is PLANNING."
    val foundPlanningEvent = eventBuffer.getEvents
      .filter { e =>
        val matchName = e.origin.flowName.contains(flowEventLogName)
        val matchDetails = e.details match {
          case fp: FlowProgress => fp.status == FlowStatus.PLANNING
          case _ => false
        }
        matchName && matchDetails
      }
    assert(
      foundPlanningEvent.nonEmpty &&
      foundPlanningEvent.head.message.contains(expectedPlanningMessage),
      s"Planning event not found for flow $flowEventLogName"
    )
  }

  /**
   * Asserts that there is a RunProgress event in the event log with the specified id
   * and state and matching the specified error condition.
   *
   * @param state        Expected RunState
   * @param expectedEventLevel Expected EventLevel of the event.
   * @param errorChecker Condition that the event's exception, if any, must pass in order for this
   *                     function to return true.
   * @param msgChecker   Condition that the event's msg must pass in order for the function to
   *                     return true.
   */
  protected def assertRunProgressEvent(
      eventBuffer: PipelineRunEventBuffer,
      state: RunState,
      expectedEventLevel: EventLevel,
      errorChecker: Option[Throwable] => Boolean = null,
      msgChecker: String => Boolean = _ => true): Unit = {
    val errorCheckerWithDefault = Option(errorChecker).getOrElse {
      if (state == RunState.FAILED) { (errorOpt: Option[Throwable]) =>
        errorOpt.nonEmpty
      } else { (errorOpt: Option[Throwable]) =>
        errorOpt.isEmpty
      }
    }

    val runEvents = eventBuffer.getEvents.filter(_.details.isInstanceOf[RunProgress])
    val expectedEvent = eventBuffer.getEvents.find { e =>
      val matchingState = e.details match {
        case RunProgress(up) => up == state
        case _ => false
      }
      matchingState && errorCheckerWithDefault(e.error) && msgChecker(e.message)
    }
    assert(
      expectedEvent.isDefined,
      s"Could not find a matching event with run state $state. " +
      s"Logs are $runEvents"
    )
  }
}
