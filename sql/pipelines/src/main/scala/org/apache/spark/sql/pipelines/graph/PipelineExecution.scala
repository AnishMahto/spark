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
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.util.control.NonFatal

import org.apache.spark.sql.pipelines.common.RunState
import org.apache.spark.sql.pipelines.graph.PipelineExecution._
import org.apache.spark.sql.pipelines.logging.{
  ConstructPipelineEvent,
  EventLevel,
  PipelineEvent,
  PipelineEventOrigin,
  RunProgress
}

/**
 * Executes a [[DataflowGraph]] by resolving the graph, materializing datasets, and running the
 * flows.
 *
 * A run is single use. It passes through the stages of an update and reports exactly one
 * terminal event, except that a dry run which fails to resolve throws to its caller and reports
 * none, as it did before. A stop is checked when each stage starts, and a pending interrupt of the
 * caller counts as a stop. A stop from another thread then waits for `doneSignal`.
 *
 * @param context The context for this pipeline update.
 */
class PipelineExecution(context: PipelineUpdateContext) {

  /** Created with the run, so a stop recorded at any point is seen. */
  private val stopSignal = new CountDownLatch(1)

  /** Counted down once the run has reported its terminal event. */
  private val doneSignal = new CountDownLatch(1)

  /** Guards `lifecycle` and the publication of `graphExecution`. Never held while waiting. */
  private val lock = new Object
  private var lifecycle: Lifecycle = NotStarted

  /** The thread that runs the stages, which also reports the terminal event they decide. */
  @volatile private var callerThread: Thread = null

  @volatile private var callbackFailure: Option[Throwable] = None

  /** [Visible for testing] Published under `lock` once the run's graph exists. */
  @volatile private[pipelines] var graphExecution: Option[TriggeredGraphExecution] = None

  def executionStarted: Boolean = graphExecution.nonEmpty

  private def stopRequested: Boolean = stopSignal.getCount == 0

  /** Records a stop without waiting for it. A running run moves to STOPPING. */
  def requestStop(): Unit = lock.synchronized {
    if (lifecycle == Running) lifecycle = Stopping
    stopSignal.countDown()
  }

  /**
   * Sets up the run and starts its graph execution thread. This function does not block on the
   * completion of the graph execution thread.
   */
  def startPipeline(): Unit = {
    enterRun()
    try runStages() catch {
      case e: Throwable =>
        finishRun(failedEvent(e))
        throw e
    } finally leaveRun()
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
      case e: Throwable => finishRun(failedEvent(e))
    } finally leaveRun()
    callbackFailure.foreach(throw _)
  }

  /** Validates that the pipeline graph can be successfully resolved and validates it. */
  def dryRunPipeline(): Unit = {
    enterRun()
    try {
      for (_ <- stage(Initializing)(resolveGraph())) {
        // A pending interrupt of the caller is a stop, as it is at a stage boundary.
        if (Thread.currentThread().isInterrupted) requestStop()
        report(constructTerminationEvent(if (stopRequested) RunCanceled() else RunCompletion()))
      }
    } finally {
      lock.synchronized { lifecycle = Done }
      doneSignal.countDown()
      leaveRun()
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
      val interruptTimeoutMs = context.spark.sessionState.conf.timeoutMsForTerminationJoinAndLock
      context.unresolvedGraph
        .resolve(sessionCaseSensitive, interruptTimeoutMs)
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

  /**
   * Stops the pipeline execution, waiting up to the termination timeout for the run to report its
   * outcome. From the run's own threads or a flow event callback, this only requests the stop.
   */
  def stopPipeline(): Unit = {
    // Whether the run is active, and the stop's record, are decided in one critical section, so a
    // stop that finds the run active is always reported to it.
    val (graph, wasActive) = lock.synchronized {
      val active = lifecycle != NotStarted && doneSignal.getCount > 0
      requestStop()
      (graphExecution, active)
    }
    // Inside a run call, the caller's thread runs the stages or reports their failure, so it must
    // not wait for that.
    val mayWait = (Thread.currentThread() ne callerThread) &&
      !Thread.holdsLock(context.flowProgressEventLogger)
    if (wasActive && mayWait) {
      graph match {
        case Some(g) => g.awaitStopped()
        case None => TriggeredGraphExecution.awaitDone(doneSignal, timeoutMs)
      }
    }
  }

  /**
   * Stops the pipeline execution like [[stopPipeline]], but keeps waiting through interrupts of
   * the caller, up to the termination timeout from the call. The caller's interrupt is restored
   * afterward, so the caller still sees it. The outcome is the one an uninterrupted stop reports.
   */
  private[sql] def stopPipelineUninterruptibly(): Unit = {
    val deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
    try {
      stopPipeline()
    } catch {
      case _: InterruptedException =>
        try {
          lock.synchronized { graphExecution } match {
            case Some(graph) => graph.awaitStoppedUninterruptibly(deadlineNanos)
            case None => TriggeredGraphExecution.awaitDoneUninterruptibly(doneSignal, deadlineNanos)
          }
        } finally {
          Thread.currentThread().interrupt()
        }
    }
  }

  private def timeoutMs: Long =
    context.spark.sessionState.conf.timeoutMsForTerminationJoinAndLock

  /** Moves a run out of its initial phase. A run is single use, so a later run fails here. */
  private def enterRun(): Unit = lock.synchronized {
    if (lifecycle != NotStarted) {
      throw new IllegalStateException("A pipeline execution runs at most once.")
    }
    lifecycle = Initializing
    callerThread = Thread.currentThread()
  }

  /** The caller's thread is the run's own thread only while it is inside a run call. */
  private def leaveRun(): Unit = {
    callerThread = null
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
      resolved <- stage(Initializing) {
        val graph = resolveGraph()
        // Reject FILE columns that a table cannot store before any checkpoint is rolled.
        DatasetManager.validateFileTypeUsage(graph, context)
        graph
      }
      _ <- if (reset) stage(Resetting)(State.reset(resolved, context)) else Some(())
      initialized <- stage(SettingUpTables, check = !reset) {
        DatasetManager.materializeDatasets(resolved, context)
      }
      _ <- stage(Running)(startGraph(initialized))
    } yield ()
  }

  /** Publishes the run's graph under the lock, then starts it. */
  private def startGraph(initialized: DataflowGraph): Unit = {
    val graph = new TriggeredGraphExecution(
      initialized,
      context,
      onCompletion = reason => report(constructTerminationEvent(reason)),
      stopSignal = stopSignal,
      doneSignal = doneSignal
    )
    lock.synchronized { graphExecution = Some(graph) }
    graph.start()
  }

  /**
   * Enters a stage under the lock, then runs its body, unless a stop has been requested. A pending
   * interrupt of the caller is a stop here. A stop ends the run as CANCELED, and so does a step
   * that the caller's interrupt cut short. Any other failure of the body propagates. `check` is
   * false only at the one boundary without a stop check.
   */
  private def stage[T](next: Lifecycle, check: Boolean = true)(body: => T): Option[T] = {
    val stopped = lock.synchronized {
      lifecycle = next
      if (check && Thread.currentThread().isInterrupted) requestStop()
      check && stopRequested
    }
    if (stopped) {
      cancel()
      None
    } else {
      // The boundary without a stop check runs its body with a pending interrupt cleared, so that a
      // reset which returns with the interrupt set does not cut the setup short. The interrupt is
      // restored after the body, and the next stage's stop check honors it.
      val deferred = !check && Thread.interrupted()
      try Some(body) catch {
        case e: RunTerminationException =>
          // A step that could not finish in time ends the run with the reason it names.
          endRun(e.reason)
          None
        case e: Throwable if interruptedBy(e) =>
          // The interrupt stays with the caller, as it did before the run started.
          Thread.currentThread().interrupt()
          cancel()
          None
      } finally {
        if (deferred) Thread.currentThread().interrupt()
      }
    }
  }

  /**
   * Whether a step failed because the caller was interrupted. Only the caller's thread counts: its
   * interrupt flag is set, or the step threw an interrupt itself. A failure that a resolution
   * thread reports, which can wrap an interrupt, is not the caller's, and only the flag can make
   * it so.
   */
  private def interruptedBy(e: Throwable): Boolean =
    Thread.currentThread().isInterrupted || isInterruptType(e)

  /** Ends the run as CANCELED on this thread, and raises any failure of its callback. */
  private def cancel(): Unit = endRun(RunCanceled())

  /** Ends the run with the given reason on this thread, and raises any failure of its callback. */
  private def endRun(reason: RunTerminationReason): Unit = {
    finishRun(constructTerminationEvent(reason))
    callbackFailure.foreach(throw _)
  }

  /** Reports the terminal event unless one was claimed, and keeps the callback's failure. */
  private def report(event: PipelineEvent): Unit = {
    val claimed = lock.synchronized {
      val first = lifecycle != Done
      lifecycle = Done
      first
    }
    if (claimed) {
      try context.eventCallback(event) catch {
        case e if NonFatal(e) || e.isInstanceOf[InterruptedException] => callbackFailure = Some(e)
      }
    }
  }

  /** Reports the terminal event, then counts down `doneSignal`, even if reporting fails. */
  private def finishRun(event: PipelineEvent): Unit = {
    try report(event) finally doneSignal.countDown()
  }
}

object PipelineExecution {

  /** Whether `t` is an interrupt, as raised on the thread that waits or does I/O. */
  private[graph] def isInterruptType(t: Throwable): Boolean = t match {
    case _: InterruptedException | _: ClosedByInterruptException => true
    case io: InterruptedIOException => !io.isInstanceOf[SocketTimeoutException]
    case _ => false
  }


  /**
   * The stages of a run, named after the update stages of the reference engine, and changed only
   * under the lock of its [[PipelineExecution]].
   */
  private sealed trait Lifecycle
  private case object NotStarted extends Lifecycle
  private case object Initializing extends Lifecycle
  private case object Resetting extends Lifecycle
  private case object SettingUpTables extends Lifecycle
  private case object Running extends Lifecycle
  private case object Stopping extends Lifecycle
  private case object Done extends Lifecycle
}
