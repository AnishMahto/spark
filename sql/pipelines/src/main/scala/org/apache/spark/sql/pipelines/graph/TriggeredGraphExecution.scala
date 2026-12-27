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

import java.util.concurrent.{
  Callable,
  ConcurrentHashMap,
  CountDownLatch,
  Semaphore,
  TimeoutException,
  TimeUnit
}

import scala.collection.mutable
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

import com.google.common.util.concurrent.Uninterruptibles

import org.apache.spark.internal.LogKeys
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.pipelines.graph.TriggeredGraphExecution._
import org.apache.spark.sql.pipelines.util.ExponentialBackoffStrategy
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.util.{Clock, SystemClock, ThreadUtils, Utils}

/**
 * Executes all the flows in the given graph in topological order. Each flow processes
 * all available data before downstream flows are triggered.
 *
 * @param graphForExecution the graph to execute.
 * @param env the context in which the graph is executed.
 * @param onCompletion called once with the run's outcome, after its flows are done or stopped.
 * @param clock a clock used to determine the time of execution.
 * @param stopSignal counted down to stop the run. The control thread waits on it between polls,
 *                   so a stop wakes it rather than interrupting a query's startup.
 * @param doneSignal counted down once the run has reported its outcome.
 */
class TriggeredGraphExecution(
    graphForExecution: DataflowGraph,
    env: PipelineUpdateContext,
    onCompletion: RunTerminationReason => Unit = _ => (),
    clock: Clock = new SystemClock(),
    stopSignal: CountDownLatch = new CountDownLatch(1),
    doneSignal: CountDownLatch = new CountDownLatch(1)
) extends GraphExecution(graphForExecution, env) {

  /**
   * [Visible for testing] A map to store stream state of all flows which should be materialized.
   * This includes flows whose streams have not yet been started, ie they are queued or have been
   * marked as skipped.
   */
  private[pipelines] val pipelineState = {
    new ConcurrentHashMap[TableIdentifier, StreamState]().asScala
  }

  /**
   * Keeps track of flow failure information required for retry logic.
   * This only contains values for flows that either failed previously or are currently in the
   * failed state.
   */
  private val failureTracker = {
    new ConcurrentHashMap[TableIdentifier, TriggeredFailureInfo]().asScala
  }

  /** Back-off strategy used to determine duration between retries. */
  private val backoffStrategy = ExponentialBackoffStrategy(
    maxTime = (env.spark.sessionState.conf.watchdogMaxRetryTimeInSeconds * 1000).millis,
    stepSize = (env.spark.sessionState.conf.watchdogMinRetryTimeInSeconds * 1000).millis
  )

  override def streamTrigger(flow: Flow): Trigger = {
    Trigger.AvailableNow()
  }

  /** The control thread responsible for topologically executing flows. */
  @volatile private var topologicalExecutionThread: Option[Thread] = None

  private def stopRequested: Boolean = stopSignal.getCount == 0

  private[graph] def requestStop(): Unit = stopSignal.countDown()

  @volatile private var flowsFailedToStop: Seq[TableIdentifier] = Nil

  @volatile private var reportedOutcome: Option[RunTerminationReason] = None

  private def reportTerminalOutcome(reason: RunTerminationReason): Unit = {
    if (reportedOutcome.isEmpty) {
      reportedOutcome = Some(reason)
      Thread.interrupted() // An interrupt is not a stop, and must not reach the callback.
      onCompletion(reason)
    }
  }

  /**
   * The outcome of a run that failed or was stopped, from the `reason` decided when that was
   * observed. A stop that arrives during the wind-down does not change it, as on the success path.
   * A flow that failed to stop still makes the run FAILED, whether or not its work changes
   * data, since its work may still be running.
   */
  private def outcomeOfWindDown(reason: RunTerminationReason): RunTerminationReason = {
    if (flowsFailedToStop.nonEmpty) FailureStoppingFlow(flowsFailedToStop) else reason
  }

  private def windDownAndReport(reason: RunTerminationReason): Unit = {
    val outcome = try {
      stopInternal(reason)
      reason
    } catch {
      case e: RunTerminationException => e.reason
      case e: Throwable if Utils.isFatalError(e) =>
        // A fatal error fails the run whatever the stop, unless a flow failed to stop. The run is
        // reported before the error propagates, so it is never left unreported.
        reportTerminalOutcome(outcomeOfWindDown(UnexpectedRunFailure()))
        throw e
      case e: Throwable =>
        logError(s"Exception thrown while stopping the update...", e)
        outcomeOfWindDown(reason)
    }
    reportTerminalOutcome(outcome)
  }

  private def buildTopologicalExecutionThread(): Thread = {
    new Thread("Topological Execution") {
      override def run(): Unit = {
        try {
          topologicalExecution()
        } catch {
          // A failure reports the run before the thread ends, so the run is never left unreported.
          case e: Throwable =>
            // A fatal error from the wind-down has reported the run already. Winding down again
            // would find no running flows and clear the flows that failed to stop.
            if (reportedOutcome.isEmpty) {
              // A fatal error fails the run whatever stop was requested, as the wind-down's fatal
              // branch does. A stop requested from a flow's callback does not make it CANCELED.
              val stopped = stopRequested && !Utils.isFatalError(e)
              windDownAndReport(if (stopped) RunCanceled() else UnexpectedRunFailure())
            }
            throw e
        } finally {
          TriggeredGraphExecution.super.stop()
          // A stop waiting for the run is released only once its listener is removed.
          doneSignal.countDown()
        }
      }
    }
  }

  override def start(): Unit = {
    // If tablesToUpdate is empty, queue all flows; Otherwise, queue flows for which the
    // destination tables are specified in tablesToUpdate.
    env.refreshFlows
      .filter(graphForExecution.materializedFlows)
      .foreach { f =>
        env.flowProgressEventLogger.recordQueued(f)
        pipelineState.put(f.identifier, StreamState.QUEUED)
      }
    env.refreshFlows
      .filterNot(graphForExecution.materializedFlows)
      .foreach { f =>
        env.flowProgressEventLogger.recordExcluded(f)
        pipelineState.put(f.identifier, StreamState.EXCLUDED)
      }
    val thread = buildTopologicalExecutionThread()
    topologicalExecutionThread = Some(thread)
    // The listener is registered only once the control thread that removes it is about to start.
    super.start()
    try thread.start() catch {
      case e: Throwable =>
        super.stop()
        throw e
    }
  }

  /** Used to control how many flows are executing at once. */
  private val concurrencyLimit: Semaphore = new Semaphore(
    env.spark.sessionState.conf.maxConcurrentFlows
  )

  /**
   * Runs the pipeline in a topological order.
   *
   * Non-accepting states: Queued, Running
   * Accepting states: Successful, TerminatedWithError, Skipped, Cancelled, Excluded
   * All [[Flow]]s which can write to a stream begin in a queued state. The following state
   * transitions describe the topological execution of a [[DataflowGraph]].
   *
   * Queued -> Running if Flow has no parents or the parent tables of the queued [[Flow]]
   *   have run successfully.
   * Running -> Successful if the stream associated with the [[Flow]] succeeds.
   * Running -> TerminatedWithError if the stream associated with the [[Flow]] stops with an
   *   exception.
   *
   * Non-fatally failed flows are retried with exponential back-off a bounded no. of times.
   * If a flow cannot be retried, all downstream flows of the failed flow are moved to Skipped
   * state.
   * Running -> Cancelled if the stream associated with the [[Flow]] is stopped mid-run by
   * calling `stop`. All remaining [[Flow]]s in queue are moved to state Skipped. A flow whose
   * startup is in progress when `stop` is called is stopped once it has started.
   *
   * The execution is over once there are no [[Flow]]s left running or in the queue.
   */
  private def topologicalExecution(): Unit = {
    // Done executing once no flows remain running or in queue
    def allFlowsDone = {
      flowsWithState(StreamState.QUEUED).isEmpty && flowsWithState(StreamState.RUNNING).isEmpty &&
      flowsQueuedForRetry().isEmpty
    }

    // LinkedHashSet returns elements in the order inserted. This ensures that flows queued but
    // unable to run because we are at max concurrent execution will get priority on the next round.
    val runnableFlows: mutable.LinkedHashSet[TableIdentifier] = new mutable.LinkedHashSet()

    while (!stopRequested && !allFlowsDone) {
      // The scheduling thread records the final event of each flow whose execution has ended. A
      // stop requested by an event callback leaves the rest to the wind-down, which stops the
      // running flows before it records them.
      flowsWithState(StreamState.RUNNING).foreach { flowIdentifier =>
        // Nothing to be done for a flow still running; let its stream or write continue.
        if (!stopRequested && flowExecutions(flowIdentifier).isCompleted) {
          recordEnded(flowIdentifier)
        }
      }

      // Log info on if we're leaking Semaphore permits. Synchronize here so we don't double-count
      // or mis-count because a batch flow is finishing asynchronously.
      val (runningFlows, availablePermits) = concurrencyLimit.synchronized {
        (flowsWithState(StreamState.RUNNING).size, concurrencyLimit.availablePermits)
      }
      if ((runningFlows + availablePermits) < env.spark.sessionState.conf.maxConcurrentFlows) {
        val errorStr =
          s"The max concurrency is ${env.spark.sessionState.conf.maxConcurrentFlows}, but " +
          s"there are only $availablePermits permits available with $runningFlows flows running. " +
          s"If this happens consistently, it's possible we're leaking permits."
        logError(errorStr)
        if (Utils.isTesting) {
          throw new IllegalStateException(errorStr)
        }
      }

      // All flows which can potentially be run now if their parent tables have successfully
      // completed or have been excluded.
      val queuedForRetry =
        flowsQueuedForRetry().filter(nextRetryTime(_) <= clock.getTimeMillis())
      // Take flows that have terminated but have retry attempts left and flows that are queued, and
      // filter the ones whose parents have all successfully completed, excluded, or idled because
      // they are ONCE flows which already ran.
      runnableFlows ++= (queuedForRetry ++ flowsWithState(StreamState.QUEUED)).filter { id =>
        graphForExecution
          .upstreamFlows(id)
          .intersect(graphForExecution.materializedFlowIdentifiers)
          .forall { id =>
            pipelineState(id) == StreamState.SUCCESSFUL ||
            pipelineState(id) == StreamState.EXCLUDED ||
            pipelineState(id) == StreamState.IDLE
          }
      }

      // collect flows that are ready to start
      val flowsToStart = mutable.ArrayBuffer[ResolvedFlow]()
      while (runnableFlows.nonEmpty && concurrencyLimit.tryAcquire()) {
        val flowIdentifier = runnableFlows.head
        runnableFlows.remove(flowIdentifier)
        flowsToStart.append(graphForExecution.resolvedFlow(flowIdentifier))
      }

      def startFlow(flow: ResolvedFlow): Unit = {
        val flowIdentifier = flow.identifier
        logInfo(log"Starting flow ${MDC(LogKeys.FLOW_NAME, flow.identifier)}")
        env.flowProgressEventLogger.recordPlanningForBatchFlow(flow)
        // The planning event's callback can stop the run.
        if (stopRequested) {
          concurrencyLimit.release()
          return
        }
        try {
          val flowStarted = planAndStartFlow(flow)
          if (flowStarted.nonEmpty) {
            pipelineState.put(flowIdentifier, StreamState.RUNNING)
            logInfo(log"Flow ${MDC(LogKeys.FLOW_NAME, flowIdentifier)} started.")
          } else {
            if (flow.once) {
              // ONCE flows are marked as IDLE in the event buffer for consistency with continuous
              // execution where all unstarted flows are IDLE.
              env.flowProgressEventLogger.recordIdle(flow)
              pipelineState.put(flowIdentifier, StreamState.IDLE)
              concurrencyLimit.release()
            } else {
              env.flowProgressEventLogger.recordSkipped(flow)
              pipelineState.put(flowIdentifier, StreamState.SKIPPED)
              concurrencyLimit.release()
            }
          }
        } catch {
          // A failure to start is the flow's failure, recorded here once, at ERROR even when a
          // retry follows. An interrupt or a fatal error is recorded likewise and fails the run.
          case ex: Throwable =>
            recordFailed(flowIdentifier, ex, failedToStart = true)
            if (Utils.isFatalError(ex) || PipelineExecution.isInterruptType(ex)) throw ex
        }
      }

      // start each flow serially
      flowsToStart.foreach { flow =>
        if (stopRequested) concurrencyLimit.release() else startFlow(flow)
      }

      // Wait for the configured polling interval to avoid busy-waiting and holding one CPU core.
      // An interrupt of this thread is not a stop, so the wait ignores it.
      Uninterruptibles.awaitUninterruptibly(
        stopSignal,
        env.spark.sessionState.conf.streamStatePollingInterval,
        TimeUnit.SECONDS)
      Thread.interrupted()
    }
    if (stopRequested) {
      windDownAndReport(RunCanceled())
    } else if (allFlowsDone) {
      reportTerminalOutcome(getRunTerminationReason)
    } else {
      windDownAndReport(UnexpectedRunFailure())
    }
  }

  /**
   * Records the final event of a flow attempt whose execution has ended. Only the scheduling thread
   * records a final event, so a stop that comes later finds the attempt decided.
   */
  private def recordEnded(flowIdentifier: TableIdentifier): Unit = {
    val execution = flowExecutions(flowIdentifier)
    execution.markFinalEventDecided()
    execution.exception match {
      case None => recordSuccess(flowIdentifier)
      case Some(e) =>
        recordFailed(flowIdentifier = flowIdentifier, e = e)
        // A fatal error fails the run without a retry, as a fatal error from a flow's start does.
        // The rethrow ends the loop, so no other flow starts, and the run is reported by the catch
        // of the thread, or by the wind-down of a stop.
        if (Utils.isFatalError(e)) throw e
    }
  }

  /** Record the specified flow as successful. */
  private def recordSuccess(flowIdentifier: TableIdentifier): Unit = {
    concurrencyLimit.synchronized {
      concurrencyLimit.release()
      pipelineState.put(flowIdentifier, StreamState.SUCCESSFUL)
    }
    env.flowProgressEventLogger.recordCompletion(graphForExecution.resolvedFlow(flowIdentifier))
    logInfo(
      log"Flow ${MDC(LogKeys.FLOW_NAME, flowIdentifier)} has COMPLETED " +
      log"in TriggeredFlowExecution."
    )
  }

  /**
   * Record the specified flow as failed and any downstream flows as failed.
   *
   * @param e The error that caused the query to fail.
   * @param failedToStart Whether the flow failed to start. Such a failure is logged at ERROR even
   *                      when a retry follows.
   */
  private def recordFailed(
      flowIdentifier: TableIdentifier,
      e: Throwable,
      failedToStart: Boolean = false
  ): Unit = {
    logError(log"Flow ${MDC(LogKeys.FLOW_NAME, flowIdentifier)} failed", e)
    concurrencyLimit.synchronized {
      concurrencyLimit.release()
      pipelineState.put(flowIdentifier, StreamState.TERMINATED_WITH_ERROR)
    }
    val prevFailureCount = failureTracker.get(flowIdentifier).map(_.numFailures).getOrElse(0)
    val flow = graphForExecution.resolvedFlow(flowIdentifier)

    failureTracker.put(
      flowIdentifier,
      TriggeredFailureInfo(
        lastFailTimestamp = clock.getTimeMillis(),
        numFailures = prevFailureCount + 1,
        lastException = e,
        lastExceptionAction = GraphExecution.determineFlowExecutionActionFromError(
          ex = e,
          flowDisplayName = flow.displayName,
          currentNumTries = prevFailureCount + 1,
          maxAllowedRetries = maxRetryAttemptsForFlow(flowIdentifier)
        )
      )
    )
    if (graphForExecution.resolvedFlow(flow.identifier).df.isStreaming) {
      PipelinesErrors.checkStreamingErrorsAndRetry(
        ex = e,
        env = env,
        graphExecution = this,
        flow = flow,
        shouldRethrow = false,
        prevFailureCount = prevFailureCount,
        maxRetries = maxRetryAttemptsForFlow(flowIdentifier),
        onRetry = {
          env.flowProgressEventLogger.recordFailed(
            flow = flow,
            exception = e,
            logAsWarn = !failedToStart
          )
        }
      )
    } else {
      env.flowProgressEventLogger.recordFailed(
        flow = flow,
        exception = e,
        logAsWarn = !failedToStart && !failureTracker(flowIdentifier).nonRetryable
      )
    }

    // Don't skip downstream outputs yet if this flow still has retries left and didn't fail
    // fatally.
    if (!flowsQueuedForRetry().contains(flowIdentifier)) {
      graphForExecution
        .downstreamFlows(flowIdentifier)
        .intersect(graphForExecution.materializedFlowIdentifiers)
        .foreach(recordSkippedIfSelected)
    }
  }

  /**
   * Record the specified flow as skipped. This is no-op if the flow is excluded in the refresh
   * selection, or was already skipped by an earlier upstream failure. Once a stop is requested, it
   * is also a no-op, so that the wind-down skips the queued flow with the stop's reason. The stop
   * is checked for each flow, since a callback for an earlier flow can request it.
   */
  private def recordSkippedIfSelected(flowIdentifier: TableIdentifier): Unit = {
    val state = pipelineState(flowIdentifier)
    if (!stopRequested && state != StreamState.EXCLUDED && state != StreamState.SKIPPED) {
      val flow = graphForExecution.resolvedFlow(flowIdentifier)
      pipelineState.put(flowIdentifier, StreamState.SKIPPED)
      logWarning(
        log"Flow ${MDC(LogKeys.FLOW_NAME, flowIdentifier)} SKIPPED due " +
        log"to upstream failure(s)."
      )
      env.flowProgressEventLogger.recordSkippedOnUpStreamFailure(flow)
    }
  }

  private def flowsWithState(state: StreamState): Set[TableIdentifier] = {
    pipelineState
      .filter {
        case (_, flowState) => flowState == state
      }
      .keySet
      .toSet
  }

  /** Set of flows which have failed, but can be queued again for a retry. */
  private def flowsQueuedForRetry(): Set[TableIdentifier] = {
    flowsWithState(StreamState.TERMINATED_WITH_ERROR).filter(!failureTracker(_).nonRetryable)
  }

  /** Earliest time at which flow can be run next. */
  private def nextRetryTime(flowIdentifier: TableIdentifier): Long = {
    failureTracker
      .get(flowIdentifier)
      .map { failureInfo =>
        failureInfo.lastFailTimestamp +
        backoffStrategy.waitDuration(failureInfo.numFailures).toMillis
      }
      .getOrElse(-1)
  }

  /**
   * Stops the running flows and skips the queued ones, with the message for the run's `reason`. A
   * timeout bounds graceful termination: once it runs out, the operation that timed out reports its
   * own failure, and the owner's teardown still cleans up as much as it reasonably can. Runs on the
   * control thread.
   */
  private def stopInternal(reason: RunTerminationReason): Unit = {
    super.stop()
    // Each flow still running is stopped first, and is recorded as STOPPED whatever its write does
    // after the stop. A flow whose execution has ended records its own result after the stops.
    val (ended, running) =
      flowsWithState(StreamState.RUNNING).partition(flowExecutions(_).isCompleted)
    // One thread per running flow, so that every running flow's stop starts at once. Recording a
    // STOPPED event holds the event logger, so the callbacks run one at a time, and a stop that is
    // waiting to record holds only its own thread.
    val stopPool = ThreadUtils.newDaemonCachedThreadPool("stop-flow", math.max(running.size, 1))
    val stopOutcomes = try {
      val flowNames = running.toSeq
      val stops = flowNames.map { flowName =>
        stopPool.submit(new Callable[Option[TableIdentifier]] {
          override def call(): Option[TableIdentifier] = {
            flowExecutions.get(flowName).flatMap { f =>
              try {
                f.markFinalEventDecided()
                pipelineState.put(flowName, StreamState.CANCELED)
                stopFlow(f)
                None
              } catch {
                case e: Throwable if !Utils.isFatalError(e) => Some(f.identifier)
              }
            }
          }
        })
      }
      // Every stop is awaited before a fatal error is rethrown, so that no flow is still stopping
      // when the run reports.
      flowNames.zip(stops).map { case (flowName, stop) =>
        flowName -> Try(Uninterruptibles.getUninterruptibly(stop))
      }
    } finally {
      stopPool.shutdown()
    }
    // A flow whose stop fails with a fatal error has not stopped, so it fails to stop, as the
    // others do.
    flowsFailedToStop = stopOutcomes.flatMap {
      case (_, Success(failedToStop)) => failedToStop
      case (flowName, Failure(_)) => Some(flowName)
    }
    stopOutcomes.collectFirst { case (_, Failure(e)) => e }.foreach { e =>
      throw Option(e.getCause).getOrElse(e)
    }
    ended.foreach(flowIdentifier => recordDuringStop(flowIdentifier)(recordEnded(flowIdentifier)))
    // A flow waiting to retry keeps its last FAILED event. Its retry never started, and the run's
    // CANCELED says so.
    flowsWithState(StreamState.QUEUED).foreach { flowIdentifier =>
      pipelineState.put(flowIdentifier, StreamState.SKIPPED)
      recordDuringStop(flowIdentifier) {
        val flow = graphForExecution.resolvedFlow(flowIdentifier)
        reason match {
          case RunCanceled() => env.flowProgressEventLogger.recordSkippedOnStop(flow)
          case _ => env.flowProgressEventLogger.recordSkippedOnFailure(flow)
        }
      }
    }

    // The outcome depends only on the flows' stops, so a recording above that threw does not
    // change it.
    if (flowsFailedToStop.nonEmpty) {
      throw RunTerminationException(FailureStoppingFlow(flowsFailedToStop))
    }
  }

  /**
   * Records an event while a stop is in progress. A callback that throws is logged, and does not
   * change the run's outcome, which the stop of the flows decides.
   */
  private def recordDuringStop(flowIdentifier: TableIdentifier)(record: => Unit): Unit = {
    try record catch {
      case e: Throwable if !Utils.isFatalError(e) =>
        logWarning(
          log"Failed to record an event of flow ${MDC(LogKeys.FLOW_NAME, flowIdentifier)}", e)
    }
  }

  override def awaitCompletion(): Unit = {
    topologicalExecutionThread.foreach { thread =>
      TriggeredGraphExecution.keepingInterrupt(thread.join())
    }
  }

  private[graph] def awaitCompletionUninterruptibly(): Unit = {
    topologicalExecutionThread.foreach(Uninterruptibles.joinUninterruptibly)
  }

  /**
   * Stops the run and waits up to the termination timeout for the run to report its outcome. On
   * the control thread, or in a flow event callback, which holds the event logger that the control
   * thread needs to stop the flows, this only requests the stop.
   */
  override def stop(): Unit = {
    // Read before the stop is requested, so a run that ends during this call is still waited for.
    val wasActive = doneSignal.getCount > 0
    requestStop()
    if (wasActive) awaitStopped()
  }

  /**
   * Waits for the report of a stop that found the run active, then rethrows a flow that failed to
   * stop. The control thread and a flow event callback only request the stop, since they hold up
   * the report.
   */
  private[graph] def awaitStopped(): Unit = {
    if (!onControlThread && !Thread.holdsLock(env.flowProgressEventLogger)) {
      TriggeredGraphExecution.awaitDone(
        doneSignal,
        env.spark.sessionState.conf.timeoutMsForTerminationJoinAndLock)
      if (flowsFailedToStop.nonEmpty) {
        throw RunTerminationException(FailureStoppingFlow(flowsFailedToStop))
      }
    }
  }

  private def onControlThread: Boolean = topologicalExecutionThread.contains(Thread.currentThread())

  override def getRunTerminationReason: RunTerminationReason = {
    if (reportedOutcome.nonEmpty) {
      return reportedOutcome.get
    }
    val success =
      pipelineState.valuesIterator.forall(TERMINAL_NON_FAILURE_STREAM_STATES.contains)
    if (success) {
      return RunCompletion()
    }

    TriggeredGraphExecution
      .chooseRunTerminationReason(failureTracker.iterator)
      .getOrElse(UnexpectedRunFailure())
  }
}

case class TriggeredFailureInfo(
    lastFailTimestamp: Long,
    numFailures: Int,
    lastException: Throwable,
    lastExceptionAction: GraphExecution.FlowExecutionAction) {

  // Whether this failure can be retried or not with flow execution.
  lazy val nonRetryable: Boolean = {
    lastExceptionAction.isInstanceOf[GraphExecution.StopFlowExecution]
  }
}

object TriggeredGraphExecution {

  /**
   * Runs a wait on a run, whose caller is not the run's caller: an interrupt ends the wait, and the
   * caller keeps the interrupt.
   */
  private[graph] def keepingInterrupt[T](wait: => T): T = {
    try wait
    catch {
      case e: InterruptedException =>
        Thread.currentThread().interrupt()
        throw e
    }
  }

  /**
   * Waits for a run to report its outcome after a stop. Giving up leaves the run to report once its
   * control thread, or its setup, reaches the stop. An interrupt ends the wait, and the caller
   * keeps the interrupt.
   */
  private[graph] def awaitDone(doneSignal: CountDownLatch, timeoutMs: Long): Unit = {
    val reported = keepingInterrupt(doneSignal.await(timeoutMs, TimeUnit.MILLISECONDS))
    if (!reported) {
      throw new TimeoutException("Failed to stop the update before the termination timeout.")
    }
  }

  /**
   * Picks the run-termination reason from the flows whose execution was stopped because they
   * exhausted their retries. Several flows can stop a run and `failures` comes from an unordered
   * map, so the earliest failure is chosen - ties broken by flow name - to keep the reported
   * reason stable across otherwise-identical runs.
   */
  private[graph] def chooseRunTerminationReason(
      failures: Iterator[(TableIdentifier, TriggeredFailureInfo)]): Option[RunTerminationReason] = {
    failures
      .collect {
        case (id, TriggeredFailureInfo(ts, _, _, GraphExecution.StopFlowExecution(r))) =>
          (ts, id.unquotedString, r.runTerminationReason)
      }
      .minByOption { case (ts, flowName, _) => (ts, flowName) }
      .map { case (_, _, reason) => reason }
  }

  // All possible states of a data stream for a flow
  sealed trait StreamState
  object StreamState {
    // Stream is waiting on its parent tables to successfully finish processing
    // data to start running, in triggered execution
    case object QUEUED extends StreamState

    // Stream is processing data
    case object RUNNING extends StreamState

    // Stream excluded if it's not selected in the partial graph update API call.
    case object EXCLUDED extends StreamState

    // Stream will not be rerun because it is a ONCE flow.
    case object IDLE extends StreamState

    // Stream will not be run due to parent tables not finishing successfully in triggered execution
    case object SKIPPED extends StreamState

    // Stream has been stopped with a fatal error
    case object TERMINATED_WITH_ERROR extends StreamState

    // Stream stopped before completion in triggered execution
    case object CANCELED extends StreamState

    // Stream successfully processed all available data in triggered execution
    case object SUCCESSFUL extends StreamState
  }

  /**
   * List of terminal states which we don't consider as failures.
   *
   * An update was successful if all rows either updated successfully or were skipped (if they
   * didn't have any data to process) or excluded (if they were not selected in a refresh
   * selection.)
   */
  private val TERMINAL_NON_FAILURE_STREAM_STATES: Set[StreamState] = Set(
    StreamState.SUCCESSFUL,
    StreamState.SKIPPED,
    StreamState.EXCLUDED,
    StreamState.IDLE
  )
}
