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

import java.util.concurrent.{Callable, ConcurrentHashMap, CountDownLatch, Semaphore,
  TimeoutException, TimeUnit}

import scala.collection.mutable
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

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
 * @param onCompletion called once with the run's outcome, after the run's flows are done or
 *                     stopped. An exception it throws is kept in `terminalCallbackFailure`,
 *                     rather than reported as another outcome.
 * @param clock a clock used to determine the time of execution.
 */
class TriggeredGraphExecution(
    graphForExecution: DataflowGraph,
    env: PipelineUpdateContext,
    onCompletion: RunTerminationReason => Unit = _ => (),
    clock: Clock = new SystemClock()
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

  /**
   * Released when a stop is requested. The control thread's poll waits on it, so a stop wakes the
   * control thread instead of interrupting it, and never interrupts a flow's startup.
   */
  private val stopSignal = new CountDownLatch(1)

  private def stopRequested: Boolean = stopSignal.getCount == 0

  /**
   * Asks the control thread to stop the run: it starts no more flows, stops the running ones,
   * reports the run and exits. Returns without waiting for it.
   */
  private[graph] def requestStop(): Unit = stopSignal.countDown()

  /**
   * The flows whose startup the control thread has begun and not finished. They stay queued
   * meanwhile, but a stop that gives up on the control thread does not skip them: the control
   * thread stops a flow whose startup returns after a stop.
   */
  private val flowsStarting = ConcurrentHashMap.newKeySet[TableIdentifier]()

  /** The threads that are stopping a flow for a wind-down, which waits for them. */
  private val flowStoppingThreads = ConcurrentHashMap.newKeySet[Thread]()

  /** The thread that claimed the run's terminal report, if any. Guarded by `terminalReportLock`. */
  private var terminalReportClaimant: Option[Thread] = None

  /** Ensures that exactly one thread reports the run's outcome. */
  private val terminalReportLock = new Object

  /** Returns true to the one caller that claims the run's terminal report. */
  private def claimTerminalReport(): Boolean = terminalReportLock.synchronized {
    val claimed = terminalReportClaimant.isEmpty
    if (claimed) terminalReportClaimant = Option(Thread.currentThread())
    claimed
  }

  @volatile private var callbackFailure: Option[Throwable] = None

  /** The exception the terminal callback threw, for the caller that waits for the run. */
  private[graph] def terminalCallbackFailure: Option[Throwable] = callbackFailure

  /** Released once the claimed terminal report has been published. */
  private val terminalReportPublished = new CountDownLatch(1)

  /** Whether this thread claimed the terminal report and has not yet published it. */
  private def isReportingRun: Boolean = {
    terminalReportLock.synchronized(terminalReportClaimant).contains(Thread.currentThread()) &&
      terminalReportPublished.getCount > 0
  }

  /** How many flow stops a wind-down runs at once. */
  private[graph] def maxConcurrentFlowStops: Int = TriggeredGraphExecution.MaxConcurrentFlowStops

  /**
   * The most batches that a wind-down's flow stops take. At most maxConcurrentFlows of the run's
   * flows are running, and they are stopped maxConcurrentFlowStops at a time.
   */
  private def flowStopBatches: Int = {
    val maxRunningFlows =
      math.min(env.spark.sessionState.conf.maxConcurrentFlows, pipelineState.size)
    math.max((maxRunningFlows + maxConcurrentFlowStops - 1) / maxConcurrentFlowStops, 1)
  }

  /**
   * Waits for a terminal report that a stop claimed. Only the control thread waits for one, and its
   * interrupts are not stops, so they do not end the wait: the run's caller, which joins this
   * thread, must see the report, and the flows this thread started must still be stopped.
   */
  private def awaitTerminalReport(): Unit = {
    var published = false
    while (!published) {
      try {
        terminalReportPublished.await()
        published = true
      } catch {
        case _: InterruptedException =>
      }
    }
  }

  /** The flows that the run's wind-downs failed to stop, for a stop to rethrow. */
  @volatile private var flowsFailedToStop: Seq[TableIdentifier] = Nil

  /**
   * Whether a wind-down or a report contains an exception that a callback threw. An interrupt is
   * contained too, so that it neither cuts the wind-down short nor escapes as the run's outcome.
   */
  private def containedFailure(e: Throwable): Boolean = {
    NonFatal(e) || e.isInstanceOf[InterruptedException]
  }

  /**
   * Publishes the run's terminal event. Only the thread that claimed the report calls this, so the
   * callback runs once. A stopping thread that the callback's interrupt reaches gets the interrupt
   * back. The control thread's interrupts are not stops, so it does not.
   */
  private def reportTerminalOutcome(reason: RunTerminationReason): Unit = {
    try {
      onCompletion(reason)
    } catch {
      case e if containedFailure(e) =>
        callbackFailure = Option(e)
        if (e.isInstanceOf[InterruptedException] &&
            !topologicalExecutionThread.contains(Thread.currentThread())) {
          Thread.currentThread().interrupt()
        }
    } finally {
      terminalReportPublished.countDown()
    }
  }

  /**
   * Stops the run's flows, then reports the run as `reason`, or as FailureStoppingFlow if a flow
   * failed to stop. Runs on the control thread.
   *
   * The report is claimed first, so a stop that gives up waiting for this thread leaves the flows
   * to it. If such a stop claimed the report first, it stops the flows and reports instead. This
   * thread then waits for that report, so the run's caller, which joins this thread, sees it, and
   * then stops any flow that this thread started since.
   */
  private def windDownAndReport(reason: RunTerminationReason): Unit = {
    // A pending interrupt is not a stop, and must not cut short the waits of the wind-down.
    Thread.interrupted()
    if (claimTerminalReport()) {
      var outcome: RunTerminationReason = UnexpectedRunFailure()
      try {
        val (failed, _) = stopFlows()
        outcome = if (failed.isEmpty) reason else FailureStoppingFlow(failed)
      } catch {
        case NonFatal(e) => logError(s"Exception thrown while stopping the update...", e)
      } finally {
        reportTerminalOutcome(outcome)
      }
    } else {
      awaitTerminalReport()
      try {
        stopFlows()
      } catch {
        case NonFatal(e) => logError(s"Exception thrown while stopping the update...", e)
      }
    }
  }

  private def buildTopologicalExecutionThread(): Thread = {
    new Thread("Topological Execution") {
      override def run(): Unit = {
        try {
          topologicalExecution()
        } finally {
          TriggeredGraphExecution.super.stop()
        }
      }
    }
  }

  override def start(): Unit = {
    super.start()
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
    UncaughtExceptionHandler.addHandler(
      thread, {
        // The run's flows are still stopped and the run reported, unless a stop that gave up on
        // this thread already reported it.
        case _: InterruptedException => windDownAndReport(InterruptedRunFailure())
        case _ => windDownAndReport(UnexpectedRunFailure())
      }
    )
    topologicalExecutionThread = Some(thread)
    thread.start()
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
   * calling `stop`. All remaining [[Flow]]s in queue are moved to state Skipped.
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

    // A stop is seen by the checks of `stopRequested`, and wakes the poll. An interrupt, which no
    // stop sends, is consumed by the poll or by the check in this loop condition. Either leaves
    // the loop, and the outcome is decided once, after it.
    var interrupted = false
    while (!interrupted && !Thread.interrupted() && !stopRequested && !allFlowsDone) {
      // Since queries are managed by FlowExecutions, so update state based on [[FlowExecution]]s.
      flowsWithState(StreamState.RUNNING).foreach { flowIdentifier =>
        flowExecutions(flowIdentifier) match {
          case f if !f.isCompleted => // Nothing to be done; let this stream continue.
          case f if f.isCompleted && f.exception.isEmpty =>
            recordSuccess(flowIdentifier)
          case f =>
            recordFailed(flowIdentifier = flowIdentifier, e = f.exception.get)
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
        // The flow stays queued until its startup is done. Meanwhile, a stop that gives up on this
        // thread leaves the flow to this thread instead of skipping it.
        flowsStarting.add(flowIdentifier)
        try doStartFlow(flow) finally flowsStarting.remove(flowIdentifier)
      }

      def doStartFlow(flow: ResolvedFlow): Unit = {
        val flowIdentifier = flow.identifier
        env.flowProgressEventLogger.recordPlanningForBatchFlow(flow)
        // The flow's startup begins at this check, unless a stop has been requested by then, for
        // example by a callback on the planning event, and then the flow stays queued. A stop
        // requested after this check finds the startup in progress, and the flow is stopped once
        // it has started.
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
          case NonFatal(ex) => recordFailed(flowIdentifier, ex)
        }
      }

      // Start each flow serially. Once a stop is requested, the remaining flows stay queued, and
      // a flow whose startup was in progress is stopped with the running flows after the loop.
      flowsToStart.foreach { flow =>
        if (stopRequested) concurrencyLimit.release() else startFlow(flow)
      }

      try {
        // Wait for the configured polling interval to avoid busy-waiting and holding one CPU
        // core. A stop ends the wait.
        stopSignal.await(env.spark.sessionState.conf.streamStatePollingInterval, TimeUnit.SECONDS)
      } catch {
        case _: InterruptedException => interrupted = true
      }
    }
    if (stopRequested) {
      windDownAndReport(RunCanceled())
    } else if (allFlowsDone) {
      // A pending interrupt must not reach the report.
      Thread.interrupted()
      val reason = getRunTerminationReason
      // A stop that gave up on this thread may have claimed the report. The run's caller joins
      // this thread, so this waits for that report.
      if (claimTerminalReport()) reportTerminalOutcome(reason) else awaitTerminalReport()
    } else {
      // Only an interrupt ends the loop early without a stop.
      windDownAndReport(InterruptedRunFailure())
    }
  }

  /** Record the specified flow as successful. */
  private def recordSuccess(flowIdentifier: TableIdentifier): Unit = {
    concurrencyLimit.synchronized {
      concurrencyLimit.release()
      pipelineState.put(flowIdentifier, StreamState.SUCCESSFUL)
    }
    logInfo(
      log"Flow ${MDC(LogKeys.FLOW_NAME, flowIdentifier)} has COMPLETED " +
      log"in TriggeredFlowExecution."
    )
  }

  /**
   * Record the specified flow as failed and any downstream flows as failed.
   *
   * @param e The error that caused the query to fail.
   */
  private def recordFailed(
      flowIdentifier: TableIdentifier,
      e: Throwable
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
      // Batch query failure log comes from the batch execution thread.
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
            logAsWarn = true
          )
        }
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
   * selection or already skipped, for example by a stop that gave up on the control thread. The
   * flow is taken from the queued state atomically, so that it is skipped once.
   */
  private def recordSkippedIfSelected(flowIdentifier: TableIdentifier): Unit = {
    if (pipelineState.replace(flowIdentifier, StreamState.QUEUED, StreamState.SKIPPED)) {
      val flow = graphForExecution.resolvedFlow(flowIdentifier)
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
   * Skips the queued flows whose startup has not begun, and stops the running flows. Returns every
   * flow that the run's wind-downs failed to stop, and whether this call held back an interrupt of
   * its thread, which would otherwise cut its wait for the flows' stops short.
   *
   * Only the thread that claimed the report calls this, and then a control thread that comes back
   * after a stop gave up on it, once that report is published, so calls do not overlap. A flow
   * that the control thread starts meanwhile is taken from its state atomically, so it is skipped
   * or stopped once.
   */
  private def stopFlows(): (Seq[TableIdentifier], Boolean) = {
    // Removes the stream listener first, so that the termination of a stopped query is not
    // recorded as its completion.
    super.stop()
    var interrupted = Thread.interrupted()
    flowsWithState(StreamState.QUEUED).filterNot(flowsStarting.contains).foreach { flowIdentifier =>
      if (pipelineState.replace(flowIdentifier, StreamState.QUEUED, StreamState.SKIPPED)) {
        // A failing callback must not keep the running flows from being stopped.
        try {
          env.flowProgressEventLogger.recordSkippedOnStop(
            graphForExecution.resolvedFlow(flowIdentifier))
        } catch {
          case e if containedFailure(e) =>
            interrupted ||= e.isInstanceOf[InterruptedException]
            logWarning(log"Failed to record that ${MDC(LogKeys.FLOW_NAME, flowIdentifier)} " +
              log"was skipped", e)
        }
        // A callback can also restore an interrupt and return.
        if (Thread.interrupted()) interrupted = true
      }
    }
    val runningFlows = flowsWithState(StreamState.RUNNING).toSeq
    // The flows are stopped maxConcurrentFlowStops at a time, so that each batch takes about one
    // flow stop's bound, which a stop's wait for this wind-down allows for.
    val stopPool = ThreadUtils.newDaemonCachedThreadPool(
      "stop-flow",
      math.max(math.min(runningFlows.size, maxConcurrentFlowStops), 1))
    val failed = try {
      val stops = runningFlows.map { flowName =>
        stopPool.submit(new Callable[Option[TableIdentifier]] {
          override def call(): Option[TableIdentifier] = stopRunningFlow(flowName)
        })
      }
      // Unlike ThreadUtils.parmap, an interrupt does not end the wait, and so does not let the run
      // be reported before its flows are stopped.
      stops.flatMap { stop =>
        var result: Option[Option[TableIdentifier]] = None
        while (result.isEmpty) {
          try {
            result = Option(stop.get())
          } catch {
            case _: InterruptedException => interrupted = true
          }
        }
        result.get
      }
    } finally {
      // Lets the stops already submitted finish if a submission fails.
      stopPool.shutdown()
    }
    flowsFailedToStop = flowsFailedToStop ++ failed
    (flowsFailedToStop, interrupted)
  }

  /** Stops the flow if it is still running. Returns it if it failed to stop. */
  private def stopRunningFlow(flowName: TableIdentifier): Option[TableIdentifier] = {
    if (pipelineState.replace(flowName, StreamState.RUNNING, StreamState.CANCELED)) {
      flowExecutions.get(flowName).flatMap { f =>
        flowStoppingThreads.add(Thread.currentThread())
        try {
          stopFlow(f)
          None
        } catch {
          case e if containedFailure(e) => Some(f.identifier)
        } finally {
          flowStoppingThreads.remove(Thread.currentThread())
        }
      }
    } else {
      None
    }
  }

  override def awaitCompletion(): Unit = {
    topologicalExecutionThread.foreach(_.join)
  }

  /**
   * Requests a stop. On the control thread, for example from a callback, this only requests it,
   * and the control thread stops the run once the callback returns. On a thread that is stopping
   * a flow for a wind-down, or in a flow event callback, which holds the event logger, this also
   * only requests it, since the wind-down waits for that thread and that logger. So does a stop on
   * a thread that is reporting the run, for example from the terminal callback of a stop that gave
   * up on the control thread, which waits for that report. On another thread, this then waits for
   * the control thread to stop the run's flows, report the run and exit, bounded by the
   * termination timeout. If the control thread is winding down by then, the wait is extended by
   * the timeout once per batch of flow stops, since each flow stop is bounded by it.
   */
  override def stop(): Unit = {
    requestStop()
    // A wind-down waits for the threads that stop its flows, and for the event logger, which an
    // event callback holds, to record their events. The control thread waits for a report that a
    // stop claimed. A stop on such a thread, or on the thread making that report, only requests it.
    if (flowStoppingThreads.contains(Thread.currentThread()) ||
        Thread.holdsLock(env.flowProgressEventLogger) ||
        isReportingRun) {
      return
    }
    topologicalExecutionThread.filter(_ ne Thread.currentThread()).foreach { controlThread =>
      try {
        stopThread(controlThread)
      } catch {
        case timeout: TimeoutException =>
          if (claimTerminalReport()) {
            // The control thread is stuck before its wind-down, for example in a flow's startup,
            // so this thread stops the flows and reports the run. A control thread that comes back
            // later starts nothing, waits for that report, stops any flow it started, and does not
            // report the run again.
            var failed: Seq[TableIdentifier] = Nil
            var interrupted = false
            try {
              val (stopFailures, stopInterrupted) = stopFlows()
              failed = stopFailures
              interrupted = stopInterrupted
            } finally {
              reportTerminalOutcome(FailureStoppingFlow(failed, Option(timeout)))
            }
            // The caller of this stop gets back an interrupt that the wind-down held.
            if (interrupted) Thread.currentThread().interrupt()
            throw timeout
          }
          // A control thread that claimed the report is winding down, not stuck. Its flow stops
          // run in batches, each stop bounded by the timeout, so this waits once more per batch,
          // each wait bounded again. A report that another stop claimed is that stop's.
          val claimant = terminalReportLock.synchronized(terminalReportClaimant)
          if (!claimant.contains(controlThread)) throw timeout
          var waitsLeft = flowStopBatches
          var exited = false
          while (!exited) {
            try {
              stopThread(controlThread)
              exited = true
            } catch {
              case _: TimeoutException if waitsLeft > 1 => waitsLeft -= 1
            }
          }
      }
      if (flowsFailedToStop.nonEmpty) {
        throw RunTerminationException(FailureStoppingFlow(flowsFailedToStop))
      }
    }
  }

  override def getRunTerminationReason: RunTerminationReason = {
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
   * How many flow stops a wind-down runs at once: the default maxConcurrentFlows, so that a run
   * with the default settings stops its flows at once. It bounds the threads that a wind-down
   * creates, since maxConcurrentFlows has no upper bound.
   */
  val MaxConcurrentFlowStops = 16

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
