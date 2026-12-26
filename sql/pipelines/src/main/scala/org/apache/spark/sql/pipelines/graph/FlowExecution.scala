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

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.Duration
import scala.util.Success
import scala.util.control.NonFatal

import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.sql.{Dataset, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.classic.ClassicConversions._
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.pipelines.autocdc.{
  Scd1BatchProcessor,
  Scd1ForeachBatchHandler,
  Scd2BatchProcessor,
  Scd2ForeachBatchHandler
}
import org.apache.spark.sql.pipelines.graph.QueryOrigin.ExceptionHelpers
import org.apache.spark.sql.pipelines.util.SparkSessionUtils
import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery, Trigger}
import org.apache.spark.util.ThreadUtils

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
   * Returns true if and only if this `FlowExecution` has been completed with
   * either success or an exception.
   */
  def isCompleted: Boolean = _future.exists(_.isCompleted)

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
  def exception: Option[Throwable] = _future.flatMap(_.value).flatMap(_.failed.toOption)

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
      Option(
        executeInternal().transform { attempt =>
          if (isStreaming) {
            // The scheduler claims a streaming flow's final event, so this result is a status only.
            if (stopped.get()) Success(ExecutionResult.STOPPED)
            else attempt.map(_ => ExecutionResult.FINISHED)
          } else if (claimFinalEvent()) {
            attempt.map(_ => ExecutionResult.FINISHED)
          } else {
            // A stop claimed the final event first, so the write ends as stopped.
            Success(ExecutionResult.STOPPED)
          }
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

  /** Set by the first claim of this attempt's final event: a stop, or the flow's own end. */
  private val finalEventClaimed = new AtomicBoolean(false)

  /**
   * Claims the final event of this attempt. The first claim wins, and its claimant sends the event.
   */
  private[graph] def claimFinalEvent(): Boolean = finalEventClaimed.compareAndSet(false, true)

  /** Whether the final event of this attempt has been claimed. */
  private[graph] def hasClaimedFinalEvent: Boolean = finalEventClaimed.get

  private val finalEventHanded = new AtomicBoolean(false)

  /** Marks this attempt's final event as handed to the event callback, once. */
  private[graph] def markFinalEventHanded(): Boolean = finalEventHanded.compareAndSet(false, true)
}

object FlowExecution {

  /** A thread pool used to execute `FlowExecutions`. */
  private val threadPool: ThreadPoolExecutor = {
    ThreadUtils.newDaemonCachedThreadPool("FlowExecution")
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
      ThreadUtils.awaitResult(Future(query.stop()), Duration(timeoutMs, TimeUnit.MILLISECONDS))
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
    Future(streamingQuery.awaitTermination())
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
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
    // The write can submit a job after an earlier cancel, so one cancel is not enough.
    while (write.exists(!_.isCompleted)) {
      if (System.nanoTime() > deadline) {
        throw new TimeoutException(s"Failed to stop the write of flow $identifier.")
      }
      spark.sparkContext.cancelJobsWithTag(jobTag)
      Thread.sleep(math.max(math.min(100L, (deadline - System.nanoTime()) / 1000000L), 1L))
    }
  }

  def executeInternal(): Future[Unit] = {
    SparkSessionUtils.withSqlConf(spark, sqlConf.toList: _*) {
      // A flow whose final event is claimed has ended, so it reports no later progress.
      if (!hasClaimedFinalEvent) updateContext.flowProgressEventLogger.recordRunning(flow = flow)
      val data = graph.reanalyzeFlow(flow, sessionCaseSensitive).df
      val future = Future {
        // Job tags are per thread, and this thread runs other flows later.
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
