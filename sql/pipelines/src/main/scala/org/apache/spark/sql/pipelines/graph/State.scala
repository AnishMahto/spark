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

import scala.util.Try

import org.apache.hadoop.fs.Path

import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier

object State extends Logging {

  /**
   * The tables that a full refresh rewrites. An explicitly selected table that is not resettable is
   * an error, while a full graph update skips the tables that are not resettable.
   * @param graph The graph to reset.
   * @param env The current update context.
   */
  private def tablesToReset(graph: DataflowGraph, env: PipelineUpdateContext): Seq[Table] = {
    // If tableFilter is an instance of SomeTables, this is a refresh selection and all tables
    // to reset should be resettable; Otherwise, this is a full graph update, and we reset all
    // tables that are resettable.
    val specifiedTables = env.fullRefreshTables.filter(graph.tables)
    env.fullRefreshTables match {
      case SomeTables(_) =>
        specifiedTables.foreach { t =>
          if (!PipelinesTableProperties.resetAllowed.fromMap(t.properties)) {
            throw new AnalysisException(
              "TABLE_NOT_RESETTABLE",
              Map("tableName" -> t.displayName)
            )
          }
        }
        specifiedTables
      case AllTables =>
        specifiedTables.filter(t => PipelinesTableProperties.resetAllowed.fromMap(t.properties))
      case NoTables => Seq.empty
    }
  }

  /**
   * The sinks that a full refresh resets, given the current update context.
   * @param graph The graph to reset.
   * @param env The current update context.
   */
  private def sinksToReset(graph: DataflowGraph, env: PipelineUpdateContext): Seq[Sink] = {
    env.fullRefreshTables match {
      case SomeTables(tablesAndSinks) =>
        graph.sinks.filter(sink => tablesAndSinks.contains(sink.identifier))
      case AllTables =>
        graph.sinks
      case NoTables => Seq.empty
    }
  }

  /**
   * Find the flows to reset given the current update context.
   * @param graph The graph to reset.
   * @param env The current update context.
   */
  private def findFlowsToReset(
      graph: DataflowGraph,
      env: PipelineUpdateContext): Seq[ResolvedFlow] = {
    tablesToReset(graph, env).flatMap(t => graph.resolvedFlowsTo(t.identifier)) ++
    sinksToReset(graph, env).flatMap(s => graph.resolvedFlowsTo(s.identifier))
  }

  /**
   * The tables that `flow` reads as a stream, from its analyzed plan. Analysis can keep the CTE
   * definitions that the query does not reference, so only the definitions that a reference reaches
   * count.
   */
  private def streamedTables(flow: ResolvedFlow): Set[TableIdentifier] =
    FlowAnalysis.streamedPipelineTableReads(flow.df.logicalPlan)

  /**
   * Whether the checkpoint version that `flow` resumes from holds saved offsets. The version is the
   * highest numbered one under the flow's checkpoint directory, as in
   * [[SystemMetadata.getLatestCheckpointDir]]. An update can roll a checkpoint and fail before the
   * flow starts, which leaves an empty version, and the flow then resumes with no offsets. Unlike
   * [[FlowSystemMetadata.latestCheckpointLocationOpt]], this reads the directories and creates
   * none.
   */
  private def hasSavedOffsets(
      flow: ResolvedFlow,
      env: PipelineUpdateContext,
      graph: DataflowGraph): Boolean =
    FlowSystemMetadata(env, flow, graph).flowCheckpointsDirOpt().exists { root =>
      val fs = root.getFileSystem(env.spark.sessionState.newHadoopConf())
      val versions = if (fs.exists(root)) {
        fs.listStatus(root).toSeq.filter(v => Try(v.getPath.getName.toInt).isSuccess)
      } else {
        Seq.empty
      }
      versions.sortBy(_.getPath.getName.toInt).lastOption.exists { latest =>
        val offsets = new Path(latest.getPath, "offsets")
        // The offset log names a batch file by its number. Temporary files are not saved offsets.
        fs.exists(offsets) &&
          fs.listStatus(offsets).exists(f => Try(f.getPath.getName.toLong).isSuccess)
      }
    }

  /**
   * Rejects a full refresh that rewrites a table which a streaming flow with a checkpoint reads,
   * unless that flow's destination is also fully refreshed. The flow's checkpoint records offsets
   * into the previous contents of the table. An update that does not fully refresh the flow's
   * destination does not reset that checkpoint, so the next update would read the rewritten table
   * from stale offsets. Runs before any checkpoint rolls, so a rejected update leaves every table
   * and checkpoint as it was.
   * @param graph The resolved graph for the update.
   * @param env The current update context.
   */
  def validateStreamingReadersOfFullRefresh(
      graph: DataflowGraph,
      env: PipelineUpdateContext): Unit = {
    val tables = tablesToReset(graph, env)
    if (tables.nonEmpty) {
      val refreshedTableIds = tables.map(_.identifier).toSet
      val resetDestinationIds =
        (tables.map(_.identifier) ++ sinksToReset(graph, env).map(_.identifier)).toSet
      // A flow whose resumed checkpoint version has no offsets has not read a table, so its next
      // run reads the rewritten table from the start. Only saved offsets go stale on a rewrite.
      val unresetReaders = graph.materializedFlows.flatMap { flow =>
        val readRefreshed = streamedTables(flow).intersect(refreshedTableIds)
        val stale = !resetDestinationIds.contains(flow.destinationIdentifier) &&
          readRefreshed.nonEmpty &&
          hasSavedOffsets(flow, env, graph)
        if (stale) Some(flow -> readRefreshed) else None
      }
      if (unresetReaders.nonEmpty) {
        val readRefreshedTables = unresetReaders.flatMap(_._2).distinct.map(_.quotedString).sorted
        val readerFlows = unresetReaders.map(_._1.identifier.quotedString).sorted
        val readerDatasets =
          unresetReaders.map(_._1.destinationIdentifier.quotedString).distinct.sorted
        throw new AnalysisException(
          "INVALID_FULL_REFRESH_SELECTION",
          Map(
            "refreshedTables" -> readRefreshedTables.mkString(", "),
            "streamingFlows" -> readerFlows.mkString(", "),
            "readerDatasets" -> readerDatasets.mkString(", ")
          )
        )
      }
    }
  }

  /**
   * Rolls the streaming checkpoint directory of every flow selected for full refresh. Table
   * truncation is handled in [[DatasetManager.materializeTables]] since the Hive metastore does
   * not support removing all columns from a table.
   */
  def reset(resolvedGraph: DataflowGraph, env: PipelineUpdateContext): Unit = {
    findFlowsToReset(resolvedGraph, env).foreach(reset(_, env, resolvedGraph))
  }

  /**
   * Resets the checkpoint for the given flow by creating the next consecutive directory.
   */
  private def reset(flow: ResolvedFlow, env: PipelineUpdateContext, graph: DataflowGraph): Unit = {
    logInfo(log"Clearing out state for flow ${MDC(LogKeys.FLOW_NAME, flow.displayName)}")
    val flowMetadata = FlowSystemMetadata(env, flow, graph)
    flow match {
      case f if flowMetadata.latestCheckpointLocationOpt().isEmpty =>
        logInfo(
          log"Skipping resetting flow ${MDC(LogKeys.FLOW_NAME, f.identifier)} since its " +
          log"destination has not been previously materialized and we can't find the " +
          log"checkpoint location."
        )
      case _ =>
        val hadoopConf = env.spark.sessionState.newHadoopConf()

        // Write a new checkpoint folder if needed
        val checkpointDir = new Path(flowMetadata.latestCheckpointLocation)
        val fs1 = checkpointDir.getFileSystem(hadoopConf)
        if (fs1.exists(checkpointDir)) {
          val nextVersion = checkpointDir.getName.toInt + 1
          val nextPath = new Path(checkpointDir.getParent, nextVersion.toString)
          fs1.mkdirs(nextPath)
          logInfo(
            log"Created new checkpoint for stream ${MDC(LogKeys.FLOW_NAME, flow.displayName)} " +
            log"at ${MDC(LogKeys.CHECKPOINT_PATH, nextPath.toString)}."
          )
        }
    }
  }
}
