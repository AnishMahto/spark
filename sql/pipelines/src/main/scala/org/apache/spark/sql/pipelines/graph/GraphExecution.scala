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

import java.util.UUID
import java.util.concurrent.ThreadPoolExecutor

import scala.concurrent.ExecutionContext

import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.pipelines.logging.StreamListener
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.util.{ThreadUtils, Utils}

abstract class GraphExecution(
    val graphForExecution: DataflowGraph,
    env: PipelineUpdateContext
) extends Logging {

  /** The `Trigger` configuration for a streaming flow. */
  def streamTrigger(flow: Flow): Trigger

  /**
   * `FlowExecution`s currently being executed and tracked by the graph execution.
   */
  val flowExecutions = new collection.concurrent.TrieMap[TableIdentifier, FlowExecution]

  /**
   * The pool that runs this run's flows. Each run has its own pool, so its threads inherit only
   * this run's state. It is shut down once the run reports.
   */
  private[graph] val flowExecutionPool: ThreadPoolExecutor =
    ThreadUtils.newDaemonCachedThreadPool(s"FlowExecution-${UUID.randomUUID()}")

  /**
   * Planner use to convert each logical dataflow (i.e., `Flow`) defined in the
   * `DataflowGraph` into a concrete execution plan `FlowExecution` used by the
   * pipeline execution.
   */
  private val flowPlanner = new FlowPlanner(
    graph = graphForExecution,
    updateContext = env,
    triggerFor = streamTrigger
  )(ExecutionContext.fromExecutor(flowExecutionPool))

  /** Listener to process streaming events and metrics. */
  private val streamListener = new StreamListener(env, graphForExecution)

  /**
   * Plans the logical `ResolvedFlow` into a `FlowExecution` and then starts executing it.
   * Implementation note: Thread safe
   *
   * A failure to start is thrown to the caller, which records it once.
   *
   * @return None if the flow planner decided that there is no actual update required here.
   *         Otherwise returns the corresponding physical flow.
   */
  def planAndStartFlow(flow: ResolvedFlow): Option[FlowExecution] = {
    val flowExecution = flowPlanner.plan(
      flow = graphForExecution.resolvedFlow(flow.identifier)
    )

    env.flowProgressEventLogger.recordStart(flowExecution)

    flowExecution.executeAsync()
    flowExecutions.put(flow.identifier, flowExecution)
    Option(flowExecution)
  }

  /**
   * Starts the execution of flows in `graphForExecution`. Does not block.
   */
  def start(): Unit = {
    env.spark.listenerManager.clear()
    env.spark.streams.addListener(streamListener)
  }

  /**
   * Removes this execution's streaming listener. The streams and any other resources are stopped
   * by the triggered execution's wind-down, not here.
   *
   * This method may be called multiple times due to race conditions and must be idempotent.
   */
  def stop(): Unit = {
    env.spark.streams.removeListener(streamListener)
  }

  /**
   * Stops a `FlowExecution` that the scheduling thread has decided to stop, and records its STOPPED
   * event. A failing STOPPED callback is logged, not a failed stop.
   */
  def stopFlow(pf: FlowExecution): Unit = {
    val flow = graphForExecution.resolvedFlow(pf.identifier)
    try {
      logInfo(log"Stopping ${MDC(LogKeys.FLOW_NAME, pf.identifier)}")
      pf.stop()
    } catch {
      case e: Throwable =>
        val message = s"Error stopping flow ${pf.identifier}"
        logError(message, e)
        try {
          env.flowProgressEventLogger.recordFailed(
            flow = flow,
            exception = e,
            logAsWarn = false,
            messageOpt = Option(s"Flow '${pf.displayName}' has failed to stop.")
          )
        } catch {
          // The stop's error is the one the run reports, so a FAILED callback that also throws is
          // attached to it. A fatal error from the callback still propagates.
          case recordingError: Throwable if !Utils.isFatalError(recordingError) =>
            // addSuppressed rejects the error itself, which a rethrowing callback passes.
            if (recordingError ne e) e.addSuppressed(recordingError)
        }
        throw e
    }
    try {
      env.flowProgressEventLogger.recordStop(flow)
    } catch {
      // The flow has stopped, so a failing STOPPED callback does not make it fail to stop. It is
      // logged as a failing SKIPPED callback is, and does not change the run's outcome.
      case e: Throwable if !Utils.isFatalError(e) =>
        logWarning(
          log"Failed to record that ${MDC(LogKeys.FLOW_NAME, pf.identifier)} was stopped", e)
    }
    logInfo(log"Stopped ${MDC(LogKeys.FLOW_NAME, pf.identifier)}")
  }

  /**
   * Blocks the current thread while any flows are queued or running. Returns when all flows that
   * could be run have completed. When this returns, all flows are either SUCCESSFUL,
   * TERMINATED_WITH_ERROR, SKIPPED, CANCELED, or EXCLUDED.
   */
  def awaitCompletion(): Unit

  /**
   * Returns the reason why this flow execution has terminated.
   * If the function is called before the flow has not terminated yet, the behavior is undefined,
   * and may return `UnexpectedRunFailure`.
   */
  def getRunTerminationReason: RunTerminationReason

  def maxRetryAttemptsForFlow(flowName: TableIdentifier): Int = {
    val flow = graphForExecution.flow(flowName)
    flow.sqlConf
      .get(SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key)
      // Parsed as Spark validated it, so a value that passed validation is read.
      .map(SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.valueConverter) // Flow-level conf
      // Pipeline-level conf, else default flow retry limit
      .getOrElse(env.spark.sessionState.conf.maxFlowRetryAttempts)
  }
}

object GraphExecution extends Logging {

  // Set of states after checking the exception for flow execution retryability analysis.
  sealed trait FlowExecutionAction

  /** Indicates that the flow execution should be retried. */
  case object RetryFlowExecution extends FlowExecutionAction

  /** Indicates that the flow execution should be stopped with a specific reason. */
  case class StopFlowExecution(reason: FlowExecutionStopReason) extends FlowExecutionAction

  /** Represents the reason why a flow execution should be stopped. */
  sealed trait FlowExecutionStopReason {
    def cause: Throwable
    def flowDisplayName: String
    def runTerminationReason: RunTerminationReason
    def failureMessage: String
    // If true, we record this flow execution as STOPPED with a WARNING instead a FAILED with ERROR.
    def warnInsteadOfError: Boolean = false
  }

  /**
   * Represents the `FlowExecution` should be stopped due to it failed with some retryable errors
   * and has exhausted all the retry attempts.
   */
  private case class MaxRetryExceeded(
      cause: Throwable,
      flowDisplayName: String,
      maxAllowedRetries: Int
  ) extends FlowExecutionStopReason {
    override lazy val runTerminationReason: RunTerminationReason = {
      QueryExecutionFailure(flowDisplayName, maxAllowedRetries, Option(cause))
    }
    override lazy val failureMessage: String = {
      s"Flow '$flowDisplayName' has FAILED more than $maxAllowedRetries times and will not be " +
      s"restarted."
    }
  }

  /**
   * Represents that the `FlowExecution` should be stopped because a streaming flow's set of
   * sources changed since the last run. This is unrecoverable without a full refresh, so the flow
   * must not be retried regardless of the remaining retry budget.
   */
  private case class StreamingSourcesChanged(
      cause: Throwable,
      flowDisplayName: String
  ) extends FlowExecutionStopReason {
    override lazy val runTerminationReason: RunTerminationReason = {
      StreamingSourcesChangedFailure(flowDisplayName, Option(cause))
    }
    override lazy val failureMessage: String = {
      s"Flow '$flowDisplayName' had streaming sources added or removed. It will not be " +
      s"retried. Please perform a full refresh to rebuild it against the current sources."
    }
  }

  /**
   * Represents that the `FlowExecution` failed with a fatal error, such as an out-of-memory error.
   * Like any non-retryable failure, the flow is not retried and its downstream flows are skipped,
   * and the run's reason is the earliest such failure's, so this reason ends the run only when
   * it is the earliest.
   */
  private case class FatalFlowError(
      cause: Throwable,
      flowDisplayName: String
  ) extends FlowExecutionStopReason {
    override lazy val runTerminationReason: RunTerminationReason = {
      QueryExecutionFailure(flowDisplayName, 0, Option(cause))
    }
    override lazy val failureMessage: String = {
      s"Flow '$flowDisplayName' failed with a fatal error. It will not be retried."
    }
  }

  /**
   * Analyze the exception thrown by flow execution and decide whether to retry the execution or
   * stop it. The result is either RetryFlowExecution or StopFlowExecution; this function does not
   * reanalyze the flow itself.
   * This should be the narrow waist for all exception analysis in flow execution.
   * Currently it handles fatal errors, streaming source changes and max retries; other
   * non-retryable errors are still routed through the retry path.
   * TODO: extend this to include other non-retryable exceptions as well so we can have a single
   *  SoT for all these error matching logic.
   * @param ex Exception to analyze.
   * @param flowDisplayName The user facing flow name with the error.
   * @param currentNumTries Number of times the flow has been tried.
   * @param maxAllowedRetries Maximum number of retries allowed for the flow.
   */
  def determineFlowExecutionActionFromError(
      ex: => Throwable,
      flowDisplayName: => String,
      currentNumTries: => Int,
      maxAllowedRetries: => Int
  ): FlowExecutionAction = {
    val error = ex
    val flowExecutionNonRetryableReasonOpt = if (PipelinesErrors.streamingSourcesChanged(error)) {
      // Source-set changes need a full refresh, so they are never retried.
      Some(StreamingSourcesChanged(error, flowDisplayName))
    } else if (Utils.isFatalError(error)) {
      // A fatal error is final: the flow is not retried, and its downstream flows are skipped.
      Some(FatalFlowError(error, flowDisplayName))
    } else if (currentNumTries > maxAllowedRetries) {
      Some(MaxRetryExceeded(error, flowDisplayName, maxAllowedRetries))
    } else {
      None
    }

    if (flowExecutionNonRetryableReasonOpt.isDefined) {
      StopFlowExecution(flowExecutionNonRetryableReasonOpt.get)
    } else {
      RetryFlowExecution
    }
  }
}
