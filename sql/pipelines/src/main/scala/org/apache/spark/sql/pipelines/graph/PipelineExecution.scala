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

import java.util.concurrent.CountDownLatch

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
 * A run is single use and reports exactly one terminal event. Its phase changes under `lock`.
 * A stop sets `stopSignal`, which setup checks between its steps and the control thread checks
 * before it starts any flow. A stop from another thread then waits for `doneSignal`.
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

  /** The thread that runs setup, which also reports a terminal event that setup decides. */
  @volatile private var callerThread: Thread = null

  @volatile private var callbackFailure: Option[Throwable] = None

  /** [Visible for testing] Published under `lock` once the run's graph exists. */
  @volatile private[pipelines] var graphExecution: Option[TriggeredGraphExecution] = None

  def executionStarted: Boolean = graphExecution.nonEmpty

  private def stopRequested: Boolean = stopSignal.getCount == 0

  /**
   * Sets up the run and starts its graph execution thread. This function does not block on the
   * completion of the graph execution thread.
   */
  def startPipeline(): Unit = {
    enterRun()
    try setUpAndStart() catch {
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
    var startedGraph: Option[TriggeredGraphExecution] = None
    try {
      setUpAndStart()
      startedGraph = graphExecution
      context.pipelineExecution.awaitCompletion()
    } catch {
      case _: InterruptedException if startedGraph.nonEmpty =>
        // Spark Connect interrupts an operation to cancel it.
        startedGraph.foreach { graph =>
          graph.requestStop()
          graph.awaitCompletionUninterruptibly()
        }
      case e: Throwable => finishRun(failedEvent(e))
    } finally leaveRun()
    callbackFailure.foreach(throw _)
  }

  /** Validates that the pipeline graph can be successfully resolved and validates it. */
  def dryRunPipeline(): Unit = {
    enterRun()
    try {
      if (!cancelIfStopped()) {
        resolveGraph()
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
      context.unresolvedGraph.resolve(sessionCaseSensitive).validate(sessionCaseSensitive)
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

  /** Requests a stop of the run, without waiting for it. */
  def requestStop(): Unit = stopSignal.countDown()

  /**
   * Stops the pipeline execution, waiting up to the termination timeout for the run to report its
   * outcome. From the run's own threads or a flow event callback, this only requests the stop.
   */
  def stopPipeline(): Unit = {
    // Inside a run call, the caller's thread sets up the run or reports its failure, so it must
    // not wait for that.
    val mayWait = (Thread.currentThread() ne callerThread) &&
      !Thread.holdsLock(context.flowProgressEventLogger)
    // The graph is published under the lock, so a stop that finds no graph is recorded before any
    // flow can start. A stop that finds one is handed to it.
    val graph = lock.synchronized {
      if (graphExecution.isEmpty) requestStop()
      graphExecution
    }
    graph match {
      // The graph requests the stop itself, after it has read whether the run is still active.
      case Some(g) if mayWait => g.stop()
      case Some(_) => requestStop()
      case None =>
        if (mayWait && lock.synchronized(lifecycle != NotStarted)) {
          TriggeredGraphExecution.awaitStopped(
            doneSignal,
            context.spark.sessionState.conf.timeoutMsForTerminationJoinAndLock)
        }
    }
  }

  /** Moves a run out of its initial phase. A run is single use, so a later run fails here. */
  private def enterRun(): Unit = lock.synchronized {
    if (lifecycle != NotStarted) {
      throw new IllegalStateException("A pipeline execution runs at most once.")
    }
    lifecycle = SettingUp
    callerThread = Thread.currentThread()
  }

  /** The caller's thread is only the run's own thread while it is inside a run call. */
  private def leaveRun(): Unit = {
    callerThread = null
  }

  /**
   * Resolves, validates and materializes the graph on the caller's thread, then starts it. A stop
   * is honored only at the checks below, and the check before [[State.reset]] comes before any
   * change. Once the reset starts rolling a full refresh's checkpoints, the run materializes their
   * tables before it checks for a stop, so no rolled checkpoint is left beside the rows it was
   * rolled for.
   */
  private def setUpAndStart(): Unit = {
    if (cancelIfStopped()) return
    val resolvedGraph = resolveGraph()
    // Reject FILE columns that a table cannot store before State.reset rolls any checkpoint, so a
    // rejected update leaves every table and checkpoint as it was.
    DatasetManager.validateFileTypeUsage(resolvedGraph, context)
    if (cancelIfStopped()) return
    if (context.fullRefreshTables.nonEmpty) {
      State.reset(resolvedGraph, context)
    }
    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, context)
    if (cancelIfStopped()) return

    val graph = new TriggeredGraphExecution(
      initializedGraph,
      context,
      onCompletion = reason => report(constructTerminationEvent(reason)),
      stopSignal = stopSignal,
      doneSignal = doneSignal
    )
    lock.synchronized {
      graphExecution = Some(graph)
      lifecycle = Running
    }
    graph.start()
  }

  /**
   * Ends the run as CANCELED, and returns true, if a stop has been requested. The callback runs on
   * this thread, so a failure of it is raised to this call's caller.
   */
  private def cancelIfStopped(): Boolean = {
    val stopped = stopRequested
    if (stopped) {
      finishRun(constructTerminationEvent(RunCanceled()))
      callbackFailure.foreach(throw _)
    }
    stopped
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

  /** The phases of a run, changed under the lock of its [[PipelineExecution]]. */
  private sealed trait Lifecycle
  private case object NotStarted extends Lifecycle
  private case object SettingUp extends Lifecycle
  private case object Running extends Lifecycle
  private case object Done extends Lifecycle
}
