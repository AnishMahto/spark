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
  ArrayBlockingQueue,
  ConcurrentHashMap,
  CountDownLatch,
  FutureTask,
  LinkedBlockingQueue,
  RejectedExecutionException,
  Semaphore,
  ThreadPoolExecutor,
  TimeoutException,
  TimeUnit
}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}

import scala.collection.mutable
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try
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
 * @param onCompletion a callback to execute after all streams are done. The boolean
 *                     argument is true if the execution was successful.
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
  private var topologicalExecutionThread: Option[Thread] = None

  /** Set once a stop has been requested. The control thread checks it between steps. */
  private val stopRequested = new AtomicBoolean(false)

  /** Flows that failed to stop, recorded before the run's terminal event is emitted. */
  @volatile private var flowsFailedToStop: Seq[TableIdentifier] = Nil

  /**
   * Set by the first terminal event. A run emits at most one, so the control thread and the
   * uncaught-exception handler cannot both report it.
   */
  private val terminalEventEmitted = new AtomicBoolean(false)

  /**
   * Counted down by a stop request, so that the control thread's wait between polls ends early.
   * Waking the control thread this way, rather than interrupting it, means it is never
   * interrupted while it is planning or starting a flow.
   */
  private val stopSignal = new CountDownLatch(1)

  /**
   * When the wind-down must end, in System.nanoTime. It is fixed by the first stop request, so that
   * the caller's wait, which starts after the request, never ends before the wind-down's deadline.
   * Long.MaxValue means that no deadline has been set.
   */
  private val windDownDeadlineNanos = new AtomicLong(Long.MaxValue)

  /**
   * Guards the transition of a flow into RUNNING, and the start of a stop. A flow is recorded as
   * running only while no stop has been requested, so a stop always sees every flow that started
   * before it, and every flow that starts after it is stopped by the control thread.
   */
  private val runningLock = new Object

  /** Released once the stop request has stopped the flows that it took. */
  private val windDownDone = new CountDownLatch(1)

  /** Flows that failed to stop when they were started during a stop. Used by the control thread. */
  private var failedToStopOnStart: Seq[TableIdentifier] = Nil

  /** The record of the terminal event, which is the run's reason once it has been emitted. */
  @volatile private var terminalReason: Option[RunTerminationReason] = None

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
        case _: InterruptedException =>
        case _ =>
          try {
            beginStop().foreach(windDownRunningFlows)
          } catch {
            case ex: Throwable =>
              logError(s"Exception thrown while stopping the update...", ex)
          } finally {
            windDownDone.await()
            emitTerminalEvent(UnexpectedRunFailure())
          }
      }
    )
    thread.start()
    topologicalExecutionThread = Some(thread)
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

    while (!stopRequested.get() && !allFlowsDone) {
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
        env.flowProgressEventLogger.recordPlanningForBatchFlow(flow)
        try {
          val flowStarted = planAndStartFlow(flow)
          if (flowStarted.nonEmpty) {
            val stopRequestedWhileStarting = runningLock.synchronized {
              if (stopRequested.get()) {
                true
              } else {
                pipelineState.put(flowIdentifier, StreamState.RUNNING)
                false
              }
            }
            if (stopRequestedWhileStarting) {
              // The stop request took the running flows before this one was recorded as running,
              // so this flow is stopped here.
              pipelineState.put(flowIdentifier, StreamState.CANCELED)
              failedToStopOnStart ++= stopLateFlow(flowStarted.toSeq)
            } else {
              logInfo(log"Flow ${MDC(LogKeys.FLOW_NAME, flowIdentifier)} started.")
            }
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

      // start each flow serially. Once a stop has been requested the remaining flows stay queued,
      // and the run winds down without starting them.
      flowsToStart.foreach { flow =>
        if (!stopRequested.get()) startFlow(flow)
      }

      // Wait for the polling interval to avoid busy-waiting, but wake up as soon as a stop is
      // requested.
      stopSignal.await(
        env.spark.sessionState.conf.streamStatePollingInterval * 1000,
        TimeUnit.MILLISECONDS)
    }
    if (stopRequested.get()) {
      // The stop request stops the running flows, and the terminal event waits for that, so a
      // stopped run never reports that it has ended while its queries are still running. Canceled
      // flows are not done in the sense of getRunTerminationReason, so the stop is checked first.
      windDownDone.await()
      flowsWithState(StreamState.QUEUED).foreach(recordSkippedIfSelected)
      val failedToStop = (flowsFailedToStop ++ failedToStopOnStart).distinct
      emitTerminalEvent(
        if (failedToStop.nonEmpty) FailureStoppingFlow(failedToStop)
        else RunCanceled()
      )
    } else {
      emitTerminalEvent(getRunTerminationReason)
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
   * Record the specified flow as skipped. This is no-op if the flow is already excluded in the
   * refresh selection.
   */
  private def recordSkippedIfSelected(flowIdentifier: TableIdentifier): Unit = {
    if (pipelineState(flowIdentifier) != StreamState.EXCLUDED) {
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

  /** Emits the terminal event of the run, unless one has already been emitted. */
  private def emitTerminalEvent(reason: RunTerminationReason): Unit = {
    if (terminalEventEmitted.compareAndSet(false, true)) {
      terminalReason = Some(reason)
      onCompletion(reason)
    }
  }

  /**
   * Stops a flow that finished starting during a stop. Before the wind-down deadline, its stop is
   * waited for like the others. After it, the stop is only submitted to the pool, and the flow is
   * reported as not stopped, so that the caller and the terminal event agree and the run does not
   * wait beyond its budget. The submitted stop still runs, so the query is stopped if it can be.
   */
  private def stopLateFlow(flows: Seq[FlowExecution]): Seq[TableIdentifier] = {
    if (System.nanoTime() < windDownDeadline) {
      stopFlowsWithin(flows, windDownDeadline)
    } else {
      flows.foreach(retryStopInBackground)
      flows.map(_.identifier)
    }
  }

  /**
   * Keeps a stop that the pool has not accepted, to be submitted in the background. The caller does
   * not wait for it. The shared retry queue is bounded, and a stop is retried until it is accepted
   * or the termination timeout has passed.
   */
  private def retryStopInBackground(f: FlowExecution): Unit = {
    val giveUpNanos =
      System.nanoTime() + env.spark.sessionState.conf.timeoutMsForTerminationJoinAndLock * 1000000L
    ensureStopRetrierStarted()
    val pending = PendingStop(stopExecutor, () => Try(stopFlow(f)), giveUpNanos)
    if (!pendingStops.offer(pending)) {
      logError(
        s"Could not queue a retry of the stop of ${f.displayName}; its query may be running."
      )
    }
  }

  /** Sets the wind-down deadline, unless a stop request or an earlier wind-down has set it. */
  private def setWindDownDeadlineIfUnset(): Unit = {
    windDownDeadlineNanos.compareAndSet(
      Long.MaxValue,
      System.nanoTime() + env.spark.sessionState.conf.timeoutMsForTerminationJoinAndLock * 1000000L
    )
  }

  /** The wind-down deadline, in System.nanoTime. */
  private def windDownDeadline: Long = {
    setWindDownDeadlineIfUnset()
    windDownDeadlineNanos.get()
  }

  /**
   * Requests a stop. Only the first request takes the running flows, which it stops. It marks them
   * CANCELED under runningLock, so a flow that starts after this point is not recorded as running.
   * Other requests get None.
   */
  private def beginStop(): Option[Seq[FlowExecution]] = runningLock.synchronized {
    if (stopRequested.getAndSet(true)) {
      None
    } else {
      val runningFlowIds = flowsWithState(StreamState.RUNNING).toSeq
      runningFlowIds.foreach(flowName => pipelineState.put(flowName, StreamState.CANCELED))
      Some(runningFlowIds.flatMap(flowExecutions.get))
    }
  }

  /** Stops the flows that a stop request took, then lets the control thread report the run. */
  private def windDownRunningFlows(running: Seq[FlowExecution]): Unit = {
    try {
      flowsFailedToStop = stopFlowsWithin(running, windDownDeadline)
    } finally {
      windDownDone.countDown()
    }
  }

  /**
   * Stops the flows, and waits for them to finish, until the deadline. Returns the flows that
   * failed to stop, or that had not been seen to stop when the deadline passed. The stops run on
   * a bounded pool, so that a stop which never returns can hold only a bounded number of threads.
   * A stop that is still running at the deadline is cancelled, and reported. If the caller is
   * interrupted, the flows not yet seen to stop are reported as failures, rather than ending the
   * wait early, and the interrupt is restored for the caller.
   */
  private def stopFlowsWithin(flows: Seq[FlowExecution], deadline: Long): Seq[TableIdentifier] = {
    var interrupted = false
    val stoppedFlows = mutable.ArrayBuffer[FlowExecution]()
    val failures = mutable.ArrayBuffer[TableIdentifier]()
    val admitted = mutable.ArrayBuffer[(FlowExecution, FutureTask[Unit], AtomicInteger)]()

    // A stop is admitted to the pool as soon as a worker or a queue slot is free, and until the
    // deadline. A stop that is never admitted has not started, so it is a failure.
    flows.foreach { f =>
      // The stop body runs only if it is the first to move the state from 0 to 1. Cancelling before
      // that moves it to 2, so a cancelled stop that never ran is known, and is retried.
      val entered = new AtomicInteger(0)
      val task = new FutureTask[Unit](() => {
        if (entered.compareAndSet(0, 1)) stopFlow(f)
      })
      var accepted = false
      while (!accepted && !interrupted && System.nanoTime() < deadline) {
        try {
          stopExecutor.execute(task)
          accepted = true
        } catch {
          case _: RejectedExecutionException =>
            try {
              Thread.sleep(10)
            } catch {
              case _: InterruptedException => interrupted = true
            }
        }
      }
      if (accepted) {
        admitted += ((f, task, entered))
      } else {
        // The stop was not admitted by the deadline. It is still retried in the background, so
        // that its query is not left running, and it is reported as not stopped.
        retryStopInBackground(f)
        failures += f.identifier
      }
    }

    admitted.foreach { case (f, task, entered) =>
      val succeeded =
        try {
          task.get(math.max(deadline - System.nanoTime(), 0L), TimeUnit.NANOSECONDS)
          true
        } catch {
          case _: InterruptedException =>
            interrupted = true
            false
          case _: Exception => false
        }
      if (!task.isDone) {
        // A stop cancelled before its body ran never ran, so it is retried in the background rather
        // than lost. A stop whose body already runs is interrupted, and is reported as failed.
        val cancelledBeforeBody = entered.compareAndSet(0, 2)
        task.cancel(true)
        stopExecutor.remove(task)
        if (cancelledBeforeBody) retryStopInBackground(f)
      }
      if (succeeded) stoppedFlows += f else failures += f.identifier
    }

    var pending = stoppedFlows.filterNot(_.isCompleted).toSeq
    try {
      while (pending.nonEmpty && System.nanoTime() < deadline) {
        Thread.sleep(100)
        pending = pending.filterNot(_.isCompleted)
      }
    } catch {
      case _: InterruptedException => interrupted = true
    }
    if (interrupted) {
      Thread.currentThread().interrupt()
    }
    (failures ++ pending.map(_.identifier)).distinct.toSeq
  }

  override def awaitCompletion(): Unit = {
    topologicalExecutionThread.foreach(_.join)
  }

  /**
   * Requests a stop and waits for the control thread to wind the run down. The control thread stops
   * the running flows itself, so a flow that is being started when the stop is requested is still
   * stopped, and no flow is left running. If a flow failed to stop, this throws, so that the caller
   * knows a query may still be running.
   */
  override def stop(): Unit = {
    // Remove the listener first, so that the streams stopped by the wind-down don't record
    // completions.
    super.stop()
    setWindDownDeadlineIfUnset()
    beginStop().foreach(windDownRunningFlows)
    stopSignal.countDown()
    // The wind-down ends by the deadline, so the caller allows it a grace period beyond the
    // termination timeout before treating the control thread as hung. That way a hung stop is
    // reported as a failed flow, not as a timeout of this wait.
    topologicalExecutionThread.foreach { t =>
      if (t.threadId != Thread.currentThread().threadId) {
        // The budget is the time left on the wind-down deadline, plus the grace period, so that the
        // caller's wait does not add a second termination timeout to the wind-down.
        val remainingMs = math.max((windDownDeadline - System.nanoTime()) / 1000000L, 0L)
        t.join(remainingMs + StopWaitGraceMs)
        if (t.isAlive) {
          throw new TimeoutException("Failed to stop the update due to a hanging control thread.")
        }
      }
    }
    // Flows that started after the stop snapshot are stopped by the control thread, so their
    // failures are reported with the others, for the caller and for the terminal event alike.
    val failedToStop = (flowsFailedToStop ++ failedToStopOnStart).distinct
    if (failedToStop.nonEmpty) {
      throw RunTerminationException(FailureStoppingFlow(failedToStop))
    }
  }

  /** Whether a stop has been requested for this run. */
  private[pipelines] def isStopRequested: Boolean = stopRequested.get()

  /** The pool that runs flow stops. A subclass may replace it, to exercise a saturated pool. */
  protected def stopExecutor: ThreadPoolExecutor = flowStopPool

  override def getRunTerminationReason: RunTerminationReason = {
    terminalReason.getOrElse(deriveRunTerminationReason())
  }

  private def deriveRunTerminationReason(): RunTerminationReason = {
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

  /** How long a stop waits beyond the termination timeout for the control thread to report. */
  private val StopWaitGraceMs = 10000L

  /**
   * Threads that stop flows, shared by all runs. Both the threads and the queue are bounded: a stop
   * that never returns holds one thread, and a stop that cannot be queued is reported as a failure.
   */
  private val flowStopPool = new ThreadPoolExecutor(
    8,
    8,
    0L,
    TimeUnit.MILLISECONDS,
    new ArrayBlockingQueue[Runnable](64),
    ThreadUtils.namedThreadFactory("stop-flow")
  )

  /** A stop that the stop pool has not accepted yet, retried until it is accepted or gives up. */
  private case class PendingStop(executor: ThreadPoolExecutor, stop: Runnable, giveUpNanos: Long)

  /** The stops waiting for pool capacity. Bounded, so that a saturated pool cannot grow it. */
  private val pendingStops = new LinkedBlockingQueue[PendingStop](256)

  private val stopRetrierStarted = new AtomicBoolean(false)

  /** Starts the one daemon thread that retries the pending stops. */
  private def ensureStopRetrierStarted(): Unit = {
    if (stopRetrierStarted.compareAndSet(false, true)) {
      val retrier = new Thread(() => retryPendingStops(), "stop-retry")
      retrier.setDaemon(true)
      retrier.start()
    }
  }

  /**
   * Submits the pending stops to their pools as capacity allows, and drops those past their give-up
   * time. A dropped stop was already reported as not stopped by the run that owned it.
   */
  private def retryPendingStops(): Unit = {
    val backlog = mutable.ArrayBuffer[PendingStop]()
    while (true) {
      if (backlog.size < 256) {
        val next = pendingStops.poll(50, TimeUnit.MILLISECONDS)
        if (next != null) backlog += next
      } else {
        Thread.sleep(50)
      }
      val now = System.nanoTime()
      val waiting = mutable.ArrayBuffer[PendingStop]()
      backlog.foreach { p =>
        if (now < p.giveUpNanos) {
          try {
            p.executor.execute(p.stop)
          } catch {
            case _: RejectedExecutionException => waiting += p
          }
        }
      }
      backlog.clear()
      backlog ++= waiting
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
