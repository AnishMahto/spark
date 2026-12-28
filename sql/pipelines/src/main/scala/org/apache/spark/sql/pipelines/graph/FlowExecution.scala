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
import java.util.concurrent.{CancellationException, ThreadPoolExecutor, TimeoutException, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.Duration
import scala.util.{Failure, Success}
import scala.util.control.{ControlThrowable, NonFatal}

import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.sql.{Dataset, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.classic.ClassicConversions._
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.pipelines.autocdc.{
  Scd1BatchProcessor,
  Scd1ForeachBatchHandler,
  Scd2BatchProcessor,
  Scd2ForeachBatchHandler
}
import org.apache.spark.sql.pipelines.graph.QueryOrigin.ExceptionHelpers
import org.apache.spark.sql.pipelines.util.SparkSessionUtils
import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery, StreamingQueryException, Trigger}
import org.apache.spark.util.{SparkFatalException, ThreadUtils, Utils}

/**
 * A flow's execution may complete for two reasons:
 * 1. it may finish performing all of its necessary work, or
 * 2. it may be interrupted by a request from a user to stop it.
 *
 * We use this result to disambiguate these two cases, using 'ExecutionResult.FINISHED'
 * for the former and 'ExecutionResult.STOPPED' for the latter.
 */
sealed trait ExecutionResult
object ExecutionResult {
  case object FINISHED extends ExecutionResult
  case object STOPPED extends ExecutionResult
}

/** A `FlowExecution` specifies how to execute a flow and manages its execution. */
trait FlowExecution {

  /** Identifier of this physical flow */
  def identifier: TableIdentifier

  /**
   * Returns the user-visible name of this flow.
   */
  final def displayName: String = identifier.unquotedString

  /**
   * SparkSession to execute this physical flow with.
   *
   * The default value for streaming flows is the pipeline's spark session because the source
   * dataframe is resolved using the pipeline's spark session, and a new session will be started
   * implicitly by the streaming query.
   *
   * The default value for batch flows is a cloned spark session from the pipeline's spark session.
   *
   * Please make sure that the execution thread runs in a different spark session than the
   * pipeline's spark session.
   */
  protected def spark: SparkSession = updateContext.spark

  /**
   * Origin to use when recording events for this flow.
   */
  def getOrigin: QueryOrigin

  /**
   * Returns true if and only if this `FlowExecution` has been completed with either success or an
   * exception. For a stream, that is when its query has terminated, which Spark signals after the
   * query's teardown, so a retry never starts while the query still holds its name or checkpoint.
   * The status future completes later, after its transform runs.
   */
  def isCompleted: Boolean = _attempt.exists(_.isCompleted)

  /** Returns true iff this `FlowExecution` executes using Spark Structured Streaming. */
  def isStreaming: Boolean

  /** Retrieves the future that can be used to track execution status. */
  def getFuture: Future[ExecutionResult] = {
    _future.getOrElse(
      throw new IllegalStateException(s"FlowExecution $identifier has not been executed.")
    )
  }

  /** Tracks the currently running future. */
  private final var _future: Option[Future[ExecutionResult]] = None

  /** Tracks the write's own result, which the scheduling thread reads to classify the attempt. */
  private final var _attempt: Option[Future[Unit]] = None

  /** Context about this pipeline update. */
  def updateContext: PipelineUpdateContext

  /** The session's `spark.sql.caseSensitive` fallback for resolving this flow. */
  protected def sessionCaseSensitive: Boolean =
    spark.sessionState.conf.caseSensitiveAnalysis

  /** The thread execution context for the current `FlowExecution`. */
  implicit val executionContext: ExecutionContext = {
    ExecutionContext.fromExecutor(FlowExecution.threadPool)
  }

  /**
   * Stops execution of this `FlowExecution`. If you override this, please be sure to
   * call `super.stop()` at the beginning of your method, so we can properly handle errors
   * when a user tries to stop a flow.
   */
  def stop(): Unit = {
    stopped.set(true)
  }

  /** Returns an optional exception that occurred during execution, if any. */
  def exception: Option[Throwable] =
    _attempt.flatMap(_.value).flatMap(_.failed.toOption).map(FlowExecution.failureCause)

  /**
   * Executes this FlowExecution synchronously to perform its intended update.
   * This method should be overridden by subclasses to provide the actual execution logic.
   *
   * @return a Future that completes when the execution is finished or stopped.
   */
  def executeInternal(): Future[Unit]

  /**
   * Executes this FlowExecution asynchronously to perform its intended update. A future that can be
   * used to track execution status is saved, and can be retrieved with `getFuture`.
   */
  final def executeAsync(): Unit = {
    if (_future.isDefined) {
      throw new IllegalStateException(
        s"FlowExecution ${identifier.unquotedString} has already been executed."
      )
    }

    val queryOrigin = QueryOrigin(filePath = getOrigin.filePath)

    _future = try {
      val attempt = executeInternal()
      _attempt = Option(attempt)
      Option(
        attempt.transform { outcome =>
          // The scheduling thread decides this attempt's final event, reading this result only as a
          // status. A flow that was stopped ends as STOPPED, whatever its write did after the stop.
          if (stopped.get()) Success(ExecutionResult.STOPPED)
          else outcome.map(_ => ExecutionResult.FINISHED)
        }
      )
    } catch {
      case NonFatal(e) =>
        // Add query origin to exceptions raised while starting a flow
        throw e.addOrigin(queryOrigin)
    }
  }

  /** The destination that this `FlowExecution` is writing to. */
  def destination: Output

  /** Whether this `FlowExecution` has been stopped. Set by `FlowExecution.stop()`. */
  protected val stopped: AtomicBoolean = new AtomicBoolean(false)
}

object FlowExecution {

  /**
   * Undoes the wrapping that `completingFuture` applies, so that the error's own class is seen.
   * A fatal error on a stream's query thread is the direct cause of its query failure, and it ends
   * the stream. An executor error reaches that thread inside a job abort, so its direct cause is
   * not fatal, and the stream stays retryable. Walking the cause chain would make it final.
   */
  private[graph] def failureCause(error: Throwable): Throwable = error match {
    case wrapped: SparkFatalException => wrapped.throwable
    // isFatalError treats null as fatal, so a query failure with no cause stays the failure.
    case failed: StreamingQueryException
        if failed.getCause != null && Utils.isFatalError(failed.getCause) =>
      failed.getCause
    case other => other
  }

  /** A thread pool used to execute `FlowExecutions`. */
  private[graph] val threadPool: ThreadPoolExecutor = {
    ThreadUtils.newDaemonCachedThreadPool("FlowExecution")
  }

  /**
   * Runs `body` in a future that always completes, so that a waiter never waits for a body that has
   * already exited. Scala's `Future` leaves it incomplete when `body` throws an error that
   * `NonFatal` rejects, such as a `LinkageError`. The errors that a promise boxes in an
   * `ExecutionException`, which hides them from `Utils.isFatalError`, are wrapped in a
   * `SparkFatalException`: `Error`, `InterruptedException` and `ControlThrowable`. Other errors are
   * passed as they are. `FlowExecution.exception` unwraps the wrapper.
   */
  private[graph] def completingFuture[T](
      spark: SparkSession)(body: => T)(implicit ec: ExecutionContext): Future[T] = {
    val promise = Promise[T]()
    // A pool thread outlives the run that submitted the body, so the body runs with that run's
    // thread-local state, captured here, on the submitting thread.
    val threadLocals = SQLExecution.captureThreadLocals(spark)
    // Spark Connect installs a session's classloader on its thread, and data source lookup uses it,
    // so the worker takes the submitting thread's classloader for the body as well.
    val classLoader = Thread.currentThread().getContextClassLoader
    // The session's managed job tags are an inheritable thread-local, which a pool worker keeps
    // from the thread that created it. runWith applies them, so the worker takes the submitter's
    // copy.
    val managedTags = spark.managedJobTags.get().toMap
    ec.execute(() => {
      val worker = Thread.currentThread()
      val previousTags = spark.managedJobTags.get()
      spark.managedJobTags.set(mutable.Map.from(managedTags))
      try {
        // runWith resets the worker's state only when its body returns, so the body's error is
        // caught inside it, and the state is reset when the attempt fails.
        promise.complete(
          threadLocals.runWith {
            val previous = worker.getContextClassLoader
            worker.setContextClassLoader(classLoader)
            try {
              Success(body)
            } catch {
              case e @ (_: Error | _: InterruptedException | _: ControlThrowable) =>
                Failure(new SparkFatalException(e))
              case e: Throwable => Failure(e)
            } finally {
              worker.setContextClassLoader(previous)
            }
          })
      } finally {
        spark.managedJobTags.set(previousTags)
      }
    })
    promise.future
  }
}

/** A 'FlowExecution' that processes data statefully using Structured Streaming. */
trait StreamingFlowExecution extends FlowExecution with Logging {

  /** The `ResolvedFlow` that this `StreamingFlowExecution` is executing. */
  def flow: ResolvedFlow

  /** Structured Streaming checkpoint. */
  def checkpointPath: String

  /** Structured Streaming trigger. */
  def trigger: Trigger

  def isStreaming: Boolean = true

  /** Spark confs that must be set when starting this flow. */
  protected def sqlConf: Map[String, String]

  /** Starts a stream and returns its streaming query. */
  protected def startStream(): StreamingQuery

  @volatile private var _streamingQuery: Option[StreamingQuery] = None

  /** Stops the stream, waiting for it up to the termination timeout. */
  override def stop(): Unit = {
    super.stop()
    _streamingQuery.foreach { query =>
      val timeoutMs = spark.sessionState.conf.timeoutMsForTerminationJoinAndLock
      // Saturates at the longest finite wait, so a timeout too large for a finite duration still
      // bounds the stop.
      val timeout = Duration(TimeUnit.MILLISECONDS.toNanos(timeoutMs), TimeUnit.NANOSECONDS)
      // Runs on the pool with the run's thread state, as the flow's other work does. Its failures
      // are wrapped as the flow's attempts are, so awaitResult rethrows them.
      ThreadUtils.awaitResult(FlowExecution.completingFuture(spark)(query.stop()), timeout)
    }
  }

  /** Visible for testing */
  def getStreamingQuery: StreamingQuery =
    _streamingQuery.getOrElse(
      throw new IllegalStateException("StreamingPhysicalFlow has not been started")
    )

  /**
   * Executes this `StreamingFlowExecution` by starting its stream with the correct scheduling pool
   * and confs.
   */
  override final def executeInternal(): Future[Unit] = {
    logInfo(
      log"Starting ${MDC(LogKeys.TABLE_NAME, identifier)} with " +
      log"checkpoint location ${MDC(LogKeys.CHECKPOINT_PATH, checkpointPath)}"
    )
    val streamingQuery = SparkSessionUtils.withSqlConf(spark, sqlConf.toList: _*)(startStream())
    _streamingQuery = Option(streamingQuery)
    FlowExecution.completingFuture(spark)(streamingQuery.awaitTermination())
  }
}

/** A `StreamingFlowExecution` that writes a streaming `DataFrame` to a `Table`. */
class StreamingTableWrite(
    val identifier: TableIdentifier,
    val flow: ResolvedFlow,
    val graph: DataflowGraph,
    val updateContext: PipelineUpdateContext,
    val checkpointPath: String,
    val trigger: Trigger,
    val destination: Table,
    val sqlConf: Map[String, String]
) extends StreamingFlowExecution {

  override def getOrigin: QueryOrigin = flow.origin

  def startStream(): StreamingQuery = {
    val data = graph.reanalyzeFlow(flow, sessionCaseSensitive).df
    val dataStreamWriter = data
      .writeStream
      .queryName(displayName)
      .option("checkpointLocation", checkpointPath)
      .trigger(trigger)
      .outputMode(OutputMode.Append())
    destination.format.foreach(dataStreamWriter.format)
    dataStreamWriter.toTable(destination.identifier.unquotedString)
  }
}

/** A `FlowExecution` that writes a batch `DataFrame` to a `Table`. */
class BatchTableWrite(
    val identifier: TableIdentifier,
    val flow: ResolvedFlow,
    val graph: DataflowGraph,
    val destination: Table,
    val updateContext: PipelineUpdateContext,
    val sqlConf: Map[String, String]
) extends FlowExecution {

  override final def isStreaming: Boolean = false
  override def getOrigin: QueryOrigin = flow.origin

  private val jobTag = s"sdp-flow-${UUID.randomUUID()}"

  @volatile private var write: Option[Future[Unit]] = None

  /** Cancels the write's jobs until it ends, up to the termination timeout. */
  override def stop(): Unit = {
    super.stop()
    val timeoutMs = spark.sessionState.conf.timeoutMsForTerminationJoinAndLock
    // Elapsed time is measured against the timeout, not a deadline: a timeout too large for a
    // nanosecond count would overflow when added to a clock reading.
    val start = System.nanoTime()
    val timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMs)
    // The write can submit a job after an earlier cancel, so one cancel is not enough. The deadline
    // is checked before completion: a write that SDP does not see end before the deadline fails the
    // stop, whether or not it stops later.
    while (true) {
      val nanosLeft = timeoutNanos - (System.nanoTime() - start)
      if (nanosLeft < 0) {
        throw new TimeoutException(s"Failed to stop the write of flow $identifier.")
      }
      val pending = write.filterNot(_.isCompleted)
      if (pending.isEmpty) return
      spark.sparkContext.cancelJobsWithTag(jobTag)
      // Waits on the write itself, so its end is seen as soon as it happens. The wait is capped, so
      // the cancel is sent again for a write that submits a job after an earlier cancel. Its length
      // is taken after the cancel, so the wait does not run past the deadline.
      val remaining = math.max(0L, timeoutNanos - (System.nanoTime() - start))
      val wait = Duration(math.min(100000000L, remaining), TimeUnit.NANOSECONDS)
      try ThreadUtils.awaitReady(pending.get, wait)
      catch { case _: TimeoutException => }
      // The end counts only if SDP observes it before the deadline, so the clock is read here.
      if (pending.get.isCompleted) {
        if (System.nanoTime() - start > timeoutNanos) {
          throw new TimeoutException(s"Failed to stop the write of flow $identifier.")
        }
        return
      }
    }
  }

  def executeInternal(): Future[Unit] = {
    SparkSessionUtils.withSqlConf(spark, sqlConf.toList: _*) {
      updateContext.flowProgressEventLogger.recordRunning(flow = flow)
      val data = graph.reanalyzeFlow(flow, sessionCaseSensitive).df
      val future = FlowExecution.completingFuture(spark) {
        spark.sparkContext.addJobTag(jobTag)
        try {
          // Fails rather than succeeds, so that a flow stopped before it writes ends as STOPPED.
          if (stopped.get()) throw new CancellationException(s"Flow $identifier was stopped.")
          val dataFrameWriter = data.write
          destination.format.foreach(dataFrameWriter.format)

          // In "append" mode with saveAsTable, partition/cluster columns must be specified in query
          // because the format and options of the existing table is used, and the table could
          // have been created with partition columns.
          destination.clusterCols.foreach { clusterCols =>
            dataFrameWriter.clusterBy(clusterCols.head, clusterCols.tail: _*)
          }
          destination.partitionCols.foreach { partitionCols =>
            dataFrameWriter.partitionBy(partitionCols: _*)
          }

          dataFrameWriter
            .mode("append")
            .saveAsTable(destination.identifier.unquotedString)
        } finally {
          spark.sparkContext.removeJobTag(jobTag)
        }
      }
      write = Some(future)
      future
    }
  }
}

/** A `StreamingFlowExecution` that writes a streaming `DataFrame` to a `Sink`. */
class SinkWrite(
  val identifier: TableIdentifier,
  val flow: ResolvedFlow,
  val graph: DataflowGraph,
  val updateContext: PipelineUpdateContext,
  val checkpointPath: String,
  val trigger: Trigger,
  val destination: Sink,
  val sqlConf: Map[String, String]
) extends StreamingFlowExecution {

  override def getOrigin: QueryOrigin = flow.origin

  def startStream(): StreamingQuery = {
    val data = graph.reanalyzeFlow(flow, sessionCaseSensitive).df
    data.writeStream
      .queryName(displayName)
      .option("checkpointLocation", checkpointPath)
      .trigger(trigger)
      .outputMode(OutputMode.Append())
      .format(destination.format)
      .options(destination.options)
      .start()
  }
}

/**
 * A [[StreamingFlowExecution]] that applies a CDC event stream to a target [[Table]] via
 * SCD Type 1 MERGE semantics.
 */
class Scd1MergeStreamingWrite(
    val identifier: TableIdentifier,
    val flow: AutoCdcMergeFlow,
    val graph: DataflowGraph,
    val updateContext: PipelineUpdateContext,
    val checkpointPath: String,
    val trigger: Trigger,
    val destination: Table,
    val sqlConf: Map[String, String]
) extends StreamingFlowExecution {

  override def getOrigin: QueryOrigin = flow.origin

  override def startStream(): StreamingQuery = {
    val sourceChangeDataFeed = graph.reanalyzeFlow(flow, sessionCaseSensitive).df

    // The auxiliary table is created and evolved during dataset materialization (see
    // [[DatasetManager]]), so it already exists by the time this flow executes; resolve its
    // identifier to hand to the foreachBatch handler.
    val auxiliaryTableIdentifier = AutoCdcAuxiliaryTable.identifier(destination.identifier)

    val foreachBatchHandler = Scd1ForeachBatchHandler(
      batchProcessor = Scd1BatchProcessor(
        changeArgs = flow.changeArgs,
        resolvedSequencingType = flow.sequencingType
      ),
      auxiliaryTableIdentifier = auxiliaryTableIdentifier,
      targetTableIdentifier = destination.identifier
    )

    sourceChangeDataFeed.writeStream
      .queryName(displayName)
      .option("checkpointLocation", checkpointPath)
      .trigger(trigger)
      .foreachBatch((batch: Dataset[Row], batchId: Long) => {
        foreachBatchHandler.execute(batch, batchId)
      })
      .start()
  }
}

/**
 * A [[StreamingFlowExecution]] that applies a CDC event stream to a target [[Table]] via
 * SCD Type 2 MERGE semantics.
 */
class Scd2MergeStreamingWrite(
    val identifier: TableIdentifier,
    val flow: AutoCdcMergeFlow,
    val graph: DataflowGraph,
    val updateContext: PipelineUpdateContext,
    val checkpointPath: String,
    val trigger: Trigger,
    val destination: Table,
    val sqlConf: Map[String, String]
) extends StreamingFlowExecution {

  override def getOrigin: QueryOrigin = flow.origin

  override def startStream(): StreamingQuery = {
    val sourceChangeDataFeed = graph.reanalyzeFlow(flow, sessionCaseSensitive).df

    // The auxiliary table is created and evolved during dataset materialization (see
    // [[DatasetManager]]), so it already exists by the time this flow executes; resolve its
    // identifier to hand to the foreachBatch handler.
    val auxiliaryTableIdentifier = AutoCdcAuxiliaryTable.identifier(destination.identifier)

    val foreachBatchHandler = Scd2ForeachBatchHandler(
      batchProcessor = Scd2BatchProcessor(
        changeArgs = flow.changeArgs,
        resolvedSequencingType = flow.sequencingType
      ),
      auxiliaryTableIdentifier = auxiliaryTableIdentifier,
      targetTableIdentifier = destination.identifier
    )

    sourceChangeDataFeed.writeStream
      .queryName(displayName)
      .option("checkpointLocation", checkpointPath)
      .trigger(trigger)
      .foreachBatch((batch: Dataset[Row], batchId: Long) => {
        foreachBatchHandler.execute(batch, batchId)
      })
      .start()
  }
}
