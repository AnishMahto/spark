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

import java.io.InterruptedIOException
import java.net.SocketTimeoutException
import java.nio.channels.ClosedByInterruptException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicBoolean

import org.apache.spark.internal.Logging
import org.apache.spark.sql.pipelines.common.RunState
import org.apache.spark.sql.pipelines.logging.{
  ConstructPipelineEvent,
  EventLevel,
  PipelineEvent,
  PipelineEventOrigin,
  RunProgress
}
import org.apache.spark.util.Utils

/**
 * Executes a [[DataflowGraph]] by resolving the graph, materializing datasets, and running the
 * flows.
 *
 * A run is single use. It passes through the stages of an update and reports exactly one
 * terminal event, except that a dry run which fails to resolve throws to its caller and reports
 * none. A stop is checked when each stage starts, and a pending interrupt of the
 * caller counts as a stop. A stop from another thread is recorded by `requestStop`, which does not
 * wait.
 *
 * @param context The context for this pipeline update.
 */
class PipelineExecution(context: PipelineUpdateContext) extends Logging {

  /** Created with the run, so a stop recorded at any point is seen. */
  private val stopSignal = new CountDownLatch(1)

  /** Set by the first call that starts the run. A run is single use. */
  private val started = new AtomicBoolean(false)

  /** Set by the first report, or by a dry run's end, so that the run reports at most once. */
  private val reported = new AtomicBoolean(false)

  /** Counted down once the run's terminal event is delivered, or a dry run has ended. */
  private val reportedLatch = new CountDownLatch(1)

  @volatile private var callbackFailure: Option[Throwable] = None

  /** [Visible for testing] Set once the run's graph exists. */
  @volatile private[pipelines] var graphExecution: Option[TriggeredGraphExecution] = None

  private def stopRequested: Boolean = stopSignal.getCount == 0

  /**
   * Records a stop and returns without waiting. The run reports once its flows have stopped; a
   * caller that needs that report waits for it.
   */
  def requestStop(): Unit = stopSignal.countDown()

  /**
   * Sets up the run and starts its graph execution thread. This function does not block on the
   * completion of the graph execution thread.
   */
  def startPipeline(): Unit = {
    enterRun()
    try runStages() catch {
      case e: Throwable =>
        report(failedEvent(e))
        throw e
    }
  }

  /**
   * Starts pipeline execution and waits for it to complete before returning. Rethrows an exception
   * that the run's terminal event callback threw.
   */
  def runPipeline(): Unit = {
    enterRun()
    try {
      runStages()
      awaitCompletion()
    } catch {
      case _: InterruptedException if graphExecution.nonEmpty =>
        // Spark Connect interrupts an operation to cancel it. The caller keeps its interrupt.
        requestStop()
        graphExecution.foreach(_.awaitCompletionUninterruptibly())
        Thread.currentThread().interrupt()
      case e: Throwable => report(failedEvent(e))
    }
    callbackFailure.foreach(throw _)
  }

  /** Validates that the pipeline graph can be successfully resolved and validates it. */
  def dryRunPipeline(): Unit = {
    enterRun()
    try {
      for (_ <- stage()(resolveGraph())) {
        // A pending interrupt of the caller is a stop, as it is at a stage boundary.
        if (Thread.currentThread().isInterrupted) requestStop()
        report(constructTerminationEvent(if (stopRequested) RunCanceled() else RunCompletion()))
      }
    } finally {
      reported.set(true)
      reportedLatch.countDown()
    }
    callbackFailure.foreach(throw _)
  }

  private def failedEvent(e: Throwable): PipelineEvent = {
    ConstructPipelineEvent(
      origin = PipelineEventOrigin(
        flowName = None,
        datasetName = None,
        sourceCodeLocation = None
      ),
      message = "Pipeline execution failed.",
      details = RunProgress(RunState.FAILED),
      exception = Option(e),
      level = EventLevel.ERROR
    )
  }

  private def constructTerminationEvent(
      terminationReason: RunTerminationReason
  ): PipelineEvent = {
    ConstructPipelineEvent(
      origin = PipelineEventOrigin(
        flowName = None,
        datasetName = None,
        sourceCodeLocation = None
      ),
      level = EventLevel.INFO,
      message = terminationReason.message,
      details = RunProgress(terminationReason.terminalState),
      exception = terminationReason.cause
    )
  }

  private def resolveGraph(): DataflowGraph = {
    try {
      val sessionCaseSensitive = context.spark.sessionState.conf.caseSensitiveAnalysis
      context.unresolvedGraph
        .resolve(sessionCaseSensitive)
        .validate(sessionCaseSensitive)
    } catch {
      case e: UnresolvedPipelineException =>
        handleInvalidPipeline(e)
        throw e
    }
  }

  /** Waits for the execution to complete. */
  private[sql] def awaitCompletion(): Unit = {
    graphExecution.foreach(_.awaitCompletion())
  }

  /**
   * Waits for the run's terminal event to be delivered, with no timeout, as SDP's own report has
   * none. A run that never started reports nothing, so there is nothing to wait for.
   */
  private[sql] def awaitReport(): Unit = {
    if (started.get()) reportedLatch.await()
  }

  /**
   * Emits FlowProgress.FAILED events for each flow that failed to resolve. Downstream flow failures
   * (flows that failed to resolve when reading from other flows that also failed to resolve) are
   * written to the event log first at WARN level, while upstream flow failures which are expected
   * to be "real" failures are written at ERROR level and come afterwards. This makes the real
   * errors show up first in the UI.
   *
   * @param e The exception that was raised while executing a stage
   */
  private def handleInvalidPipeline(e: UnresolvedPipelineException): Unit = {
    e.downstreamFailures.foreach { failure =>
      val (flowIdentifier, ex) = failure
      val flow = e.graph.resolutionFailedFlow(flowIdentifier)
      context.flowProgressEventLogger.recordFailed(
        flow = flow,
        exception = ex,
        logAsWarn = true,
        messageOpt = Option(
          s"Failed to resolve flow due to upstream failure: '${flow.displayName}'."
        )
      )
    }
    e.directFailures.foreach { failure =>
      val (flowIdentifier, ex) = failure
      val flow = e.graph.resolutionFailedFlow(flowIdentifier)
      context.flowProgressEventLogger.recordFailed(
        flow = flow,
        exception = ex,
        logAsWarn = true,
        messageOpt = Option(s"Failed to resolve flow: '${flow.displayName}'.")
      )
    }
  }

  /** Starts the run. A run is single use, so a second start fails here. */
  private def enterRun(): Unit = {
    if (!started.compareAndSet(false, true)) {
      throw new IllegalStateException("A pipeline execution runs at most once.")
    }
  }

  /**
   * Runs the stages of an update in order: INITIALIZING, RESETTING (a full refresh only),
   * SETTING_UP_TABLES, then RUNNING. A stop, or a pending interrupt of the caller, ends the run as
   * CANCELED at the start of the next stage. The one exception is the boundary from RESETTING to
   * SETTING_UP_TABLES: the reset has rolled checkpoints that the tables they belong to must match,
   * so the tables are materialized before the next stop check, and a pending interrupt waits for
   * that check.
   */
  private def runStages(): Unit = {
    val reset = context.fullRefreshTables.nonEmpty
    for {
      // Initializing
      resolved <- stage() {
        val graph = resolveGraph()
        // Reject FILE columns that a table cannot store before any checkpoint is rolled.
        DatasetManager.validateFileTypeUsage(graph, context)
        graph
      }
      // Resetting, for a full refresh only
      _ <- if (reset) stage()(State.reset(resolved, context)) else Some(())
      // SettingUpTables
      initialized <- stage(check = !reset) {
        DatasetManager.materializeDatasets(resolved, context)
      }
      // Running
      _ <- stage()(startGraph(initialized))
    } yield ()
  }

  /** Publishes the run's graph, then starts it. */
  private def startGraph(initialized: DataflowGraph): Unit = {
    val graph = new TriggeredGraphExecution(
      initialized,
      context,
      onCompletion = reason => report(constructTerminationEvent(reason)),
      stopSignal = stopSignal
    )
    graphExecution = Some(graph)
    graph.start()
  }

  /**
   * Runs a stage's body, unless a stop has been requested. A pending interrupt of the caller is a
   * stop here. A stop ends the run as CANCELED, and so does a failure of the body after a stop has
   * been requested, or one that the caller's interrupt cut short. Any other failure of the body
   * propagates. `check` is false only at the one boundary without a stop check.
   */
  private def stage[T](check: Boolean = true)(body: => T): Option[T] = {
    if (check && Thread.currentThread().isInterrupted) requestStop()
    val stopped = check && stopRequested
    if (stopped) {
      cancel()
      None
    } else {
      // The boundary without a stop check runs its body with a pending interrupt cleared, so that a
      // reset which returns with the interrupt set does not cut the setup short. The interrupt is
      // restored after the body. A body that throws a non-fatal error while a stop is pending, or
      // while the interrupt was, ends the run as CANCELED. A fatal error propagates to the run's
      // FAILED report. The next stage's stop check honors a stop otherwise.
      val deferred = !check && Thread.interrupted()
      try Some(body) catch {
        case e: Throwable
            if !Utils.isFatalError(e) && (deferred || stopRequested || interruptedBy(e)) =>
          // The caller's interrupt is the stop itself, so only another failure is logged.
          if (!interruptedBy(e)) {
            logWarning("A setup step failed after the run was stopped; the run is CANCELED.", e)
          }
          // The caller's interrupt, if it caused the failure, stays with the caller.
          if (interruptedBy(e)) Thread.currentThread().interrupt()
          cancel()
          None
      } finally {
        if (deferred) Thread.currentThread().interrupt()
      }
    }
  }

  /**
   * Whether a step failed because the caller was interrupted. Only the caller's thread counts: its
   * interrupt flag is set, or the step threw an `InterruptedException`, which clears the flag. Any
   * other interrupt-type error, such as an I/O client's, is not evidence, since it can report an
   * interrupt that is not the caller's. A failure that a resolution thread reports, which can wrap
   * an interrupt, is not the caller's either, and only the flag can make it so.
   */
  private def interruptedBy(e: Throwable): Boolean =
    Thread.currentThread().isInterrupted || e.isInstanceOf[InterruptedException]

  /** Ends the run as CANCELED on this thread, and raises any failure of its callback. */
  private def cancel(): Unit = {
    report(constructTerminationEvent(RunCanceled()))
    callbackFailure.foreach(throw _)
  }

  /** Reports the terminal event unless one was claimed, and keeps the callback's failure. */
  private def report(event: PipelineEvent): Unit = {
    val claimed = !reported.getAndSet(true)
    if (claimed) {
      try context.eventCallback(event) catch {
        case e if !Utils.isFatalError(e) => callbackFailure = Some(e)
      } finally {
        reportedLatch.countDown()
      }
    }
  }

}

object PipelineExecution {

  /** Whether `t` is an interrupt, as raised on the thread that waits or does I/O. */
  private[graph] def isInterruptType(t: Throwable): Boolean = t match {
    case _: InterruptedException | _: ClosedByInterruptException => true
    case io: InterruptedIOException => !io.isInstanceOf[SocketTimeoutException]
    case _ => false
  }
}
