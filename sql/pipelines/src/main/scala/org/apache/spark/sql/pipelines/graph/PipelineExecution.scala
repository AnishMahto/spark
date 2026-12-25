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

import org.apache.spark.sql.pipelines.common.RunState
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
 * @param context The context for this pipeline update.
 */
class PipelineExecution(context: PipelineUpdateContext) {

  /**
   * Serializes runs and dry runs. It is separate from the monitor, because a run waits for its
   * graph to finish. executionStarted takes the monitor during a run, and stopPipeline takes it
   * only to read the graph.
   */
  private val runLock = new Object

  /** [Visible for testing] */
  private[pipelines] var graphExecution: Option[TriggeredGraphExecution] = None

  def executionStarted: Boolean = synchronized { graphExecution.nonEmpty }

  /**
   * Starts the pipeline execution by initializing the graph and starting the graph execution
   * thread. This function does not block on the completion of the graph execution thread.
   */
  def startPipeline(): Unit = runLock.synchronized {
    startGraph()
  }

  /** Initializes and starts the graph under the monitor, which stopPipeline also takes. */
  private def startGraph(): Unit = synchronized {
    // Initialize the graph.
    val resolvedGraph = resolveGraph()
    // Reject FILE columns that a table cannot store before State.reset rolls any checkpoint, so a
    // rejected update leaves every table and checkpoint as it was.
    DatasetManager.validateFileTypeUsage(resolvedGraph, context)
    if (context.fullRefreshTables.nonEmpty) {
      State.reset(resolvedGraph, context)
    }

    val initializedGraph = DatasetManager.materializeDatasets(resolvedGraph, context)

    // Execute the graph.
    graphExecution = Some(
      new TriggeredGraphExecution(initializedGraph, context, onCompletion = terminationReason => {
        context.eventCallback(constructTerminationEvent(terminationReason))
      })
    )
    graphExecution.foreach(_.start())
  }

  /**
   * Starts pipeline execution and waits for it to complete before returning. Once the run has
   * started, this returns after its flows are done or stopped and the run has been reported, and
   * rethrows an exception that the terminal event's callback threw.
   */
  def runPipeline(): Unit = runLock.synchronized {
    // Set once this call has started its graph, so a call that fails to start never consults the
    // graph of an earlier call.
    var startedGraph: Option[TriggeredGraphExecution] = None
    try {
      startPipeline()
      startedGraph = graphExecution
      context.pipelineExecution.awaitCompletion()
    } catch {
      case _: InterruptedException if startedGraph.nonEmpty =>
        // An interrupt cancels the run, as Spark Connect does to cancel an operation. The run is
        // stopped as by stopPipeline, and this still waits for its flows to stop and the run to be
        // reported. The interrupt is not restored, since the run's events are still delivered.
        startedGraph.foreach { graph =>
          graph.requestStop()
          awaitCompletionUninterruptibly(graph)
        }
      case e: Throwable =>
        context.eventCallback(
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
        )
    }
    startedGraph.flatMap(_.terminalCallbackFailure).foreach(throw _)
  }

  /** Waits for the run even if interrupted again, so that a canceled run is still reported. */
  private def awaitCompletionUninterruptibly(graph: TriggeredGraphExecution): Unit = {
    var completed = false
    while (!completed) {
      try {
        graph.awaitCompletion()
        completed = true
      } catch {
        case _: InterruptedException =>
      }
    }
  }

  /** Validates that the pipeline graph can be successfully resolved and validates it. */
  def dryRunPipeline(): Unit = runLock.synchronized {
    resolveGraph()
    context.eventCallback(
      constructTerminationEvent(RunCompletion())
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

  /**
   * Stops the pipeline execution. Called from the run's control thread or a flow event callback,
   * from a thread that is stopping a flow for the run's wind-down, or from the run's terminal
   * callback, this only requests the stop. Called from another thread, it waits for the control
   * thread to stop the run's flows, report and exit, bounded by the termination timeout, and once
   * more per batch of flow stops if the control thread is winding down by then. If the control
   * thread has not begun its wind-down in time, this thread stops the flows and reports the run,
   * then throws the TimeoutException. Those steps also wait for an event callback in progress,
   * since flow events are recorded one at a time. Concurrent stops all wait for the same wind-down.
   */
  def stopPipeline(): Unit = {
    // The monitor is not held across stop, which waits for the control thread. The terminal
    // callback can call executionStarted, which takes the monitor, so holding it would stall it.
    val execution = synchronized {
      graphExecution.getOrElse(
        throw new IllegalStateException(
          "Pipeline execution has not started yet."
        )
      )
    }
    execution.stop()
  }
}
