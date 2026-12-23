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

import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.{AnalysisException, DataFrame, Row, SQLContext}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.connector.catalog.{
  DelegatingCatalogExtension,
  Identifier,
  InMemoryTableCatalog,
  TableCapability,
  TableCatalog,
  TableProvider
}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.datasources.FileFormat
import org.apache.spark.sql.execution.datasources.noop.NoopDataSource
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetDataSourceV2
import org.apache.spark.sql.execution.streaming.Sink
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.pipelines.common.FlowStatus
import org.apache.spark.sql.pipelines.logging.{EventLevel, FlowProgress}
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, TestGraphRegistrationContext}
import org.apache.spark.sql.sources.StreamSinkProvider
import org.apache.spark.sql.streaming.OutputMode
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.{CaseInsensitiveStringMap, QueryExecutionListener}

class MultiFlowFileFormatTableSuite extends ExecutionTest with SharedSparkSession {
  import testImplicits._

  /**
   * The graph with every table's format cleared, so that the default format decides, as it does for
   * a pipeline that declares no format. The test helper gives each registered table a format.
   */
  private def withoutDeclaredFormats(graph: DataflowGraph): DataflowGraph =
    graph.copy(tables = graph.tables.map(_.copy(format = None)))

  /** Builds a graph with streaming table `t` written by two streaming flows, in `format`. */
  private def twoStreamingFlowsGraph(
      format: Option[String],
      stream1: MemoryStream[Int],
      stream2: MemoryStream[Int]): DataflowGraph = {
    val graph = new TestGraphRegistrationContext(spark) {
      registerTable("t", format = format)
      registerFlow("t", "flow_1", dfFlowFunc(stream1.toDF()))
      registerFlow("t", "flow_2", dfFlowFunc(stream2.toDF()))
    }.toDataflowGraph
    if (format.isEmpty) withoutDeclaredFormats(graph) else graph
  }

  private def expectedFlowsParameter: String =
    Seq(fullyQualifiedIdentifier("flow_1"), fullyQualifiedIdentifier("flow_2"))
      .map(_.unquotedString)
      .mkString(", ")

  /** The checkpoint root of the update, which the checkpoints of flows are written under. */
  private def checkpointRoot: Path = Paths.get(new URI(storageRoot)).resolve("_checkpoints")

  /** Writes a checkpoint version for `flowName` of the table with `tableParts`, as a run would. */
  private def seedCheckpoint(tableParts: Seq[String], flowName: String): Unit = {
    val version = checkpointRoot.resolve(tableParts.mkString("/")).resolve(flowName).resolve("0")
    Files.createDirectories(version)
    Files.write(version.resolve("seeded"), "seeded".getBytes(StandardCharsets.UTF_8))
  }

  /** Every path under the checkpoint root, so that a change to any checkpoint shows up. */
  private def checkpointPaths: Set[String] = {
    if (Files.exists(checkpointRoot)) {
      val walk = Files.walk(checkpointRoot)
      try walk.iterator().asScala.map(_.toString).toSet finally walk.close()
    } else {
      Set.empty
    }
  }

  test("two streaming flows into a table with the default format are rejected when the update " +
    "starts, before any flow runs") {
    val stream1 = MemoryStream[Int]
    val stream2 = MemoryStream[Int]
    val updateContext = TestPipelineUpdateContext(
      spark, twoStreamingFlowsGraph(None, stream1, stream2), storageRoot)

    checkError(
      exception = intercept[AnalysisException] {
        updateContext.pipelineExecution.startPipeline()
      },
      condition = "STREAMING_TABLE_WITH_MULTIPLE_FLOWS_IN_FILE_FORMAT",
      parameters = Map(
        "tableName" -> fullyQualifiedIdentifier("t").unquotedString,
        "flows" -> expectedFlowsParameter,
        "format" -> spark.sessionState.conf.defaultDataSourceName))
    assert(updateContext.eventBuffer.getEvents.forall(!_.details.isInstanceOf[FlowProgress]))
    // The catalog created the table before the check, and it holds no rows.
    checkAnswer(spark.table(fullyQualifiedIdentifier("t").unquotedString), Seq.empty)
  }
  test("two streaming flows into a table with a declared file format are rejected when the " +
    "update starts") {
    val stream1 = MemoryStream[Int]
    val stream2 = MemoryStream[Int]
    val updateContext = TestPipelineUpdateContext(
      spark, twoStreamingFlowsGraph(Some("parquet"), stream1, stream2), storageRoot)

    checkError(
      exception = intercept[AnalysisException] {
        updateContext.pipelineExecution.startPipeline()
      },
      condition = "STREAMING_TABLE_WITH_MULTIPLE_FLOWS_IN_FILE_FORMAT",
      parameters = Map(
        "tableName" -> fullyQualifiedIdentifier("t").unquotedString,
        "flows" -> expectedFlowsParameter,
        "format" -> "parquet"))
  }
  test("a single streaming flow into a file-format table runs and keeps its rows") {
    val stream = MemoryStream[Int]
    val graph = new TestGraphRegistrationContext(spark) {
      registerTable("t")
      registerFlow("t", "flow_1", dfFlowFunc(stream.toDF()))
    }.toDataflowGraph
    stream.addData(1, 2)

    val updateContext = TestPipelineUpdateContext(spark, graph, storageRoot)
    updateContext.pipelineExecution.runPipeline()
    updateContext.pipelineExecution.awaitCompletion()

    assertFlowProgressEvent(
      eventBuffer = updateContext.eventBuffer,
      identifier = fullyQualifiedIdentifier("flow_1"),
      expectedFlowStatus = FlowStatus.COMPLETED,
      expectedEventLevel = EventLevel.INFO
    )
    checkAnswer(
      spark.read.table(fullyQualifiedIdentifier("t").toString),
      Seq(Row(1), Row(2))
    )
  }

  // `noop` refuses the schema that a pipeline gives the table it creates, so these two tests
  // check only that the graph resolves, which is where the rejection happens.
  test("two streaming flows into a table with a format that is not a file format are not " +
    "rejected") {
    val updateContext = TestPipelineUpdateContext(
      spark,
      twoStreamingFlowsGraph(Some("noop"), MemoryStream[Int], MemoryStream[Int]),
      storageRoot)

    updateContext.pipelineExecution.dryRunPipeline()
  }

  test("two streaming flows into an existing table in a non-file format are not rejected even " +
    "without a declared format") {
    spark.sql(s"CREATE TABLE ${fullyQualifiedIdentifier("t").unquotedString} USING noop")
    val updateContext = TestPipelineUpdateContext(
      spark,
      twoStreamingFlowsGraph(None, MemoryStream[Int], MemoryStream[Int]),
      storageRoot)

    updateContext.pipelineExecution.dryRunPipeline()
  }
  test("two streaming flows into an existing file-format table are rejected without a declared " +
    "format") {
    spark.sql(s"CREATE TABLE ${fullyQualifiedIdentifier("t").unquotedString} (value INT) " +
      "USING parquet")
    val updateContext = TestPipelineUpdateContext(
      spark,
      twoStreamingFlowsGraph(None, MemoryStream[Int], MemoryStream[Int]),
      storageRoot)

    checkError(
      exception = intercept[AnalysisException] {
        updateContext.pipelineExecution.dryRunPipeline()
      },
      condition = "STREAMING_TABLE_WITH_MULTIPLE_FLOWS_IN_FILE_FORMAT",
      parameters = Map(
        "tableName" -> fullyQualifiedIdentifier("t").unquotedString,
        "flows" -> expectedFlowsParameter,
        "format" -> "parquet"))
  }

  test("a streaming flow and a batch append flow into one file-format table are rejected by " +
    "graph validation") {
    val stream = MemoryStream[Int]
    val graph = new TestGraphRegistrationContext(spark) {
      registerTable("t")
      registerFlow("t", "stream_flow", dfFlowFunc(stream.toDF()))
      registerFlow("t", "batch_flow", dfFlowFunc(Seq(3, 4).toDF("value")), once = true)
    }.toDataflowGraph
    val updateContext = TestPipelineUpdateContext(spark, graph, storageRoot)

    checkError(
      exception = intercept[AnalysisException] {
        updateContext.pipelineExecution.dryRunPipeline()
      },
      condition = "MATERIALIZED_VIEW_WITH_MULTIPLE_QUERIES",
      parameters = Map(
        "tableName" -> fullyQualifiedIdentifier("t").unquotedString,
        "flows" -> Seq(
          fullyQualifiedIdentifier("batch_flow"),
          fullyQualifiedIdentifier("stream_flow")).map(_.unquotedString).mkString(", ")))
  }

  test("two streaming flows into a missing table in a catalog other than the session catalog " +
    "are not rejected before the table is created") {
    val catalogName = "test_cat"
    val namespace = "test_db"
    spark.conf.set(s"spark.sql.catalog.$catalogName", classOf[InMemoryTableCatalog].getName)
    try {
      spark.sql(s"CREATE NAMESPACE IF NOT EXISTS $catalogName.$namespace")
      val stream1 = MemoryStream[Int]
      val stream2 = MemoryStream[Int]
      val graph = new TestGraphRegistrationContext(spark) {
        registerTable("t", catalog = Some(catalogName), database = Some(namespace))
        registerFlow("t", "flow_1", dfFlowFunc(stream1.toDF()),
          catalog = Some(catalogName), database = Some(namespace))
        registerFlow("t", "flow_2", dfFlowFunc(stream2.toDF()),
          catalog = Some(catalogName), database = Some(namespace))
      }.toDataflowGraph
      val graphWithoutFormat = withoutDeclaredFormats(graph)
      stream1.addData(1, 2)
      stream2.addData(3)

      // The table does not exist yet, so the catalog decides its kind when it is created. This
      // catalog creates an in-memory table that accepts streaming writes, so both flows run.
      val updateContext = TestPipelineUpdateContext(spark, graphWithoutFormat, storageRoot)
      updateContext.pipelineExecution.runPipeline()
      updateContext.pipelineExecution.awaitCompletion()

      checkAnswer(
        spark.read.table(s"$catalogName.$namespace.t"),
        Seq(Row(1), Row(2), Row(3))
      )
    } finally {
      spark.conf.unset(s"spark.sql.catalog.$catalogName")
    }
  }
  test("two streaming flows into a missing table in a replacement session catalog are not " +
    "rejected before the table is created") {
    // A replacement session catalog may create any kind of table, so its missing tables are not
    // decided before they are created. A new session takes the replacement, so the other tests
    // keep the built-in session catalog.
    val session = spark.newSession()
    session.conf.set("spark.sql.catalog.spark_catalog", classOf[InMemoryTableCatalog].getName)
    session.sql("CREATE NAMESPACE IF NOT EXISTS spark_catalog.test_db")
    val stream1 = MemoryStream[Int]
    val stream2 = MemoryStream[Int]
    val graph = twoStreamingFlowsGraph(None, stream1, stream2)
    stream1.addData(1, 2)
    stream2.addData(3)

    // The session catalog configuration is read from the active session, so the replacement only
    // applies while the new session is active.
    session.withActive {
      val updateContext = TestPipelineUpdateContext(session, graph, storageRoot)
      updateContext.pipelineExecution.runPipeline()
      updateContext.pipelineExecution.awaitCompletion()

      checkAnswer(
        session.read.table(fullyQualifiedIdentifier("t").toString),
        Seq(Row(1), Row(2), Row(3))
      )
    }
  }

  test("an existing file-format table in a non-session catalog is rejected before " +
    "materialization touches other tables") {
    // The rejection runs before materialization, so a fully refreshed materialized view keeps its
    // rows when the update is rejected.
    val catalogName = "file_cat"
    val namespace = "test_db"
    spark.conf.set(s"spark.sql.catalog.$catalogName",
      classOf[DelegatingSessionTableCatalog].getName)
    try {
      spark.sql(s"CREATE NAMESPACE IF NOT EXISTS $catalogName.$namespace")
      spark.sql(s"CREATE TABLE $catalogName.$namespace.t (value INT) USING parquet")
      spark.sql(s"CREATE TABLE ${fullyQualifiedIdentifier("other").unquotedString} " +
        "(value INT) USING parquet")
      spark.sql(s"INSERT INTO ${fullyQualifiedIdentifier("other").unquotedString} VALUES (9)")
      val stream1 = MemoryStream[Int]
      val stream2 = MemoryStream[Int]
      val graph = new TestGraphRegistrationContext(spark) {
        registerTable("t", catalog = Some(catalogName), database = Some(namespace))
        registerFlow("t", "flow_1", dfFlowFunc(stream1.toDF()),
          catalog = Some(catalogName), database = Some(namespace))
        registerFlow("t", "flow_2", dfFlowFunc(stream2.toDF()),
          catalog = Some(catalogName), database = Some(namespace))
        registerMaterializedView("other", query = dfFlowFunc(Seq(1).toDF("value")))
      }.toDataflowGraph
      seedCheckpoint(Seq(catalogName, namespace, "t"), "flow_1")
      val checkpointsBefore = checkpointPaths
      val updateContext = TestPipelineUpdateContext(
        spark, graph, storageRoot, fullRefreshTables = AllTables)

      checkError(
        exception = intercept[AnalysisException] {
          updateContext.pipelineExecution.startPipeline()
        },
        condition = "STREAMING_TABLE_WITH_MULTIPLE_FLOWS_IN_FILE_FORMAT",
        parameters = Map(
          "tableName" -> fullyQualifiedIdentifier("t", Some(catalogName), Some(namespace))
            .unquotedString,
          "flows" -> Seq("flow_1", "flow_2")
            .map(fullyQualifiedIdentifier(_, Some(catalogName), Some(namespace)).unquotedString)
            .mkString(", "),
          "format" -> "parquet"))
      checkAnswer(
        spark.table(fullyQualifiedIdentifier("other").unquotedString),
        Seq(Row(9))
      )
      // The checkpoint reset comes after the check, so the seeded checkpoint is untouched.
      assert(checkpointPaths == checkpointsBefore && checkpointsBefore.nonEmpty)
    } finally {
      spark.conf.unset(s"spark.sql.catalog.$catalogName")
    }
  }

  test("a table that a non-session catalog creates as a file-format table is rejected before " +
    "any flow or checkpoint changes") {
    // The catalog creates the table on this first update, so it is decided after its creation and
    // before the checkpoint reset and any materialization.
    val catalogName = "file_cat"
    val namespace = "test_db"
    spark.conf.set(s"spark.sql.catalog.$catalogName",
      classOf[DelegatingSessionTableCatalog].getName)
    try {
      spark.sql(s"CREATE NAMESPACE IF NOT EXISTS $catalogName.$namespace")
      spark.sql(s"CREATE TABLE ${fullyQualifiedIdentifier("other").unquotedString} " +
        "(value INT) USING parquet")
      spark.sql(s"INSERT INTO ${fullyQualifiedIdentifier("other").unquotedString} VALUES (9)")
      seedCheckpoint(Seq(catalogName, namespace, "created_t"), "flow_1")
      val checkpointsBefore = checkpointPaths
      val stream1 = MemoryStream[Int]
      val stream2 = MemoryStream[Int]
      val graph = new TestGraphRegistrationContext(spark) {
        registerTable("created_t", catalog = Some(catalogName), database = Some(namespace))
        registerFlow("created_t", "flow_1", dfFlowFunc(stream1.toDF()),
          catalog = Some(catalogName), database = Some(namespace))
        registerFlow("created_t", "flow_2", dfFlowFunc(stream2.toDF()),
          catalog = Some(catalogName), database = Some(namespace))
        registerMaterializedView("other", query = dfFlowFunc(Seq(1).toDF("value")))
      }.toDataflowGraph
      val updateContext = TestPipelineUpdateContext(
        spark, withoutDeclaredFormats(graph), storageRoot, fullRefreshTables = AllTables)

      checkError(
        exception = intercept[AnalysisException] {
          updateContext.pipelineExecution.startPipeline()
        },
        condition = "STREAMING_TABLE_WITH_MULTIPLE_FLOWS_IN_FILE_FORMAT",
        parameters = Map(
          "tableName" -> fullyQualifiedIdentifier("created_t", Some(catalogName), Some(namespace))
            .unquotedString,
          "flows" -> Seq("flow_1", "flow_2")
            .map(fullyQualifiedIdentifier(_, Some(catalogName), Some(namespace)).unquotedString)
            .mkString(", "),
          "format" -> "parquet"))
      assert(updateContext.eventBuffer.getEvents.forall(!_.details.isInstanceOf[FlowProgress]))
      assert(checkpointPaths == checkpointsBefore)
      checkAnswer(
        spark.table(fullyQualifiedIdentifier("other").unquotedString),
        Seq(Row(9))
      )
      // The table the catalog created stays, empty, so a corrected update starts from it.
      checkAnswer(spark.table(s"$catalogName.$namespace.created_t"), Seq.empty)
    } finally {
      spark.conf.unset(s"spark.sql.catalog.$catalogName")
    }
  }

  test("two streaming flows into a table whose file source supplies a streaming sink are " +
    "rejected, because the file sink is used") {
    // A file source writes through its fallback format, so a streaming sink on the source itself is
    // ignored, and the file sink's shared log applies.
    val graph = new TestGraphRegistrationContext(spark) {
      registerTable("t", format = Some(classOf[SinkProvidingParquetSourceV2].getName))
      registerFlow("t", "flow_1", dfFlowFunc(MemoryStream[Int].toDF()))
      registerFlow("t", "flow_2", dfFlowFunc(MemoryStream[Int].toDF()))
    }.toDataflowGraph

    checkError(
      exception = intercept[AnalysisException] {
        TestPipelineUpdateContext(spark, graph, storageRoot).pipelineExecution.startPipeline()
      },
      condition = "STREAMING_TABLE_WITH_MULTIPLE_FLOWS_IN_FILE_FORMAT",
      parameters = Map(
        "tableName" -> fullyQualifiedIdentifier("t").unquotedString,
        "flows" -> expectedFlowsParameter,
        "format" -> classOf[SinkProvidingParquetSourceV2].getName))
  }
  test("two streaming flows into a table whose file source falls back to a format with its own " +
    "streaming sink are rejected, because a file source is a file sink") {
    // The fallback format's own sink is not seen without instantiating the source, so the source is
    // treated as a file sink. This rejects that case; see OPEN_QUESTIONS.md section 13.
    val graph = new TestGraphRegistrationContext(spark) {
      registerTable("t", format = Some(classOf[FallbackToSinkFormatSourceV2].getName))
      registerFlow("t", "flow_1", dfFlowFunc(MemoryStream[Int].toDF()))
      registerFlow("t", "flow_2", dfFlowFunc(MemoryStream[Int].toDF()))
    }.toDataflowGraph

    checkError(
      exception = intercept[AnalysisException] {
        TestPipelineUpdateContext(spark, graph, storageRoot).pipelineExecution.startPipeline()
      },
      condition = "STREAMING_TABLE_WITH_MULTIPLE_FLOWS_IN_FILE_FORMAT",
      parameters = Map(
        "tableName" -> fullyQualifiedIdentifier("t").unquotedString,
        "flows" -> expectedFlowsParameter,
        "format" -> classOf[FallbackToSinkFormatSourceV2].getName))
  }

  test("a format is classified by the kind of file sink that its class selects") {
    val conf = spark.sessionState.conf
    // The built-in file formats write through the file sink.
    // Avro is named by its class, because its short name is registered by a module that the
    // pipelines tests do not load.
    Seq("parquet", "orc", "json", "csv", "text", "org.apache.spark.sql.avro.AvroFileFormat")
      .foreach { format =>
      assert(
        DatasetManager.fileSinkKind(format, conf) == Some(DatasetManager.FileSinkKind.Definite),
        s"for format $format")
    }
    // A file source is a file sink, whatever its own streaming sink says.
    Seq(
      classOf[SinkProvidingParquetSourceV2].getName,
      classOf[FallbackToSinkFormatSourceV2].getName
    ).foreach { format =>
      assert(
        DatasetManager.fileSinkKind(format, conf) == Some(DatasetManager.FileSinkKind.Definite),
        s"for format $format")
    }
    // A format that is also a table or streaming sink provider is a hybrid, which is warned about.
    Seq(
      classOf[SinkProvidingParquetFormat].getName,
      classOf[StreamingFileFormatTableProvider].getName,
      classOf[NonStreamingFileFormatTableProvider].getName
    ).foreach { format =>
      assert(DatasetManager.fileSinkKind(format, conf) == Some(DatasetManager.FileSinkKind.Hybrid),
        s"for format $format")
    }
    assert(DatasetManager.fileSinkKind("noop", conf).isEmpty)
  }

  test("an update that refreshes only other tables does not reject an existing shared file table") {
    spark.sql(s"CREATE TABLE ${fullyQualifiedIdentifier("unrelated_t").unquotedString} " +
      "(value INT) USING parquet")
    val stream1 = MemoryStream[Int]
    val stream2 = MemoryStream[Int]
    val graph = new TestGraphRegistrationContext(spark) {
      registerTable("unrelated_t")
      registerFlow("unrelated_t", "flow_1", dfFlowFunc(stream1.toDF()))
      registerFlow("unrelated_t", "flow_2", dfFlowFunc(stream2.toDF()))
      registerMaterializedView("other", query = dfFlowFunc(Seq(1).toDF("value")))
    }.toDataflowGraph
    val updateContext = TestPipelineUpdateContext(
      spark,
      graph,
      storageRoot,
      refreshTables = SomeTables(Set(fullyQualifiedIdentifier("other"))),
      resetCheckpointFlows = NoFlows)

    updateContext.pipelineExecution.startPipeline()
    updateContext.pipelineExecution.awaitCompletion()

    checkAnswer(spark.table(fullyQualifiedIdentifier("other").unquotedString), Seq(Row(1)))
  }

  test("an update that does not refresh a missing shared table does not create it") {
    // The table is outside the refresh, so neither its flows nor its creation run. The check, which
    // would reject a file-format table, therefore has nothing to decide.
    val catalogName = "file_cat"
    val namespace = "test_db"
    spark.conf.set(s"spark.sql.catalog.$catalogName",
      classOf[DelegatingSessionTableCatalog].getName)
    try {
      spark.sql(s"CREATE NAMESPACE IF NOT EXISTS $catalogName.$namespace")
      val stream1 = MemoryStream[Int]
      val stream2 = MemoryStream[Int]
      val graph = new TestGraphRegistrationContext(spark) {
        registerTable("unrefreshed_t", catalog = Some(catalogName), database = Some(namespace))
        registerFlow("unrefreshed_t", "flow_1", dfFlowFunc(stream1.toDF()),
          catalog = Some(catalogName), database = Some(namespace))
        registerFlow("unrefreshed_t", "flow_2", dfFlowFunc(stream2.toDF()),
          catalog = Some(catalogName), database = Some(namespace))
        registerMaterializedView("other", query = dfFlowFunc(Seq(1).toDF("value")))
      }.toDataflowGraph
      val updateContext = TestPipelineUpdateContext(
        spark,
        withoutDeclaredFormats(graph),
        storageRoot,
        refreshTables = SomeTables(Set(fullyQualifiedIdentifier("other"))),
        // Production resets no checkpoints outside the refresh (PipelineUpdateContextImpl), so the
        // flows of the unrefreshed table do not run. The test default, AllFlows, would run them.
        resetCheckpointFlows = NoFlows)

      updateContext.pipelineExecution.startPipeline()
      updateContext.pipelineExecution.awaitCompletion()

      val catalog =
        spark.sessionState.catalogManager.catalog(catalogName).asInstanceOf[TableCatalog]
      assert(!catalog.tableExists(Identifier.of(Array(namespace), "unrefreshed_t")))
    } finally {
      spark.conf.unset(s"spark.sql.catalog.$catalogName")
    }
  }

  test("the first full refresh of a shared streaming table created in this update is not " +
    "truncated") {
    // Materialization truncates a full-refreshed table that exists. A table this update created
    // holds no data, so it is not truncated, and its catalog need not support truncation.
    val catalogName = "trunc_cat"
    spark.conf.set(s"spark.sql.catalog.$catalogName", classOf[InMemoryTableCatalog].getName)
    try {
      spark.sql(s"CREATE NAMESPACE IF NOT EXISTS $catalogName.test_db")
      val truncations = new ConcurrentLinkedQueue[String]()
      val listener = new QueryExecutionListener {
        override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
          if (qe.logical.getClass.getSimpleName.startsWith("Truncate")) {
            truncations.add(qe.logical.toString)
          }
        }
        override def onFailure(
            funcName: String,
            qe: QueryExecution,
            exception: Exception): Unit = ()
      }
      val stream1 = MemoryStream[Int]
      val stream2 = MemoryStream[Int]
      val graph = new TestGraphRegistrationContext(spark) {
        registerTable("t", catalog = Some(catalogName), database = Some("test_db"))
        registerFlow("t", "flow_1", dfFlowFunc(stream1.toDF()),
          catalog = Some(catalogName), database = Some("test_db"))
        registerFlow("t", "flow_2", dfFlowFunc(stream2.toDF()),
          catalog = Some(catalogName), database = Some("test_db"))
      }.toDataflowGraph
      stream1.addData(1, 2)
      stream2.addData(3)

      spark.listenerManager.register(listener)
      try {
        val updateContext = TestPipelineUpdateContext(
          spark, withoutDeclaredFormats(graph), storageRoot, fullRefreshTables = AllTables)
        updateContext.pipelineExecution.runPipeline()
        updateContext.pipelineExecution.awaitCompletion()
        // The query listener is notified asynchronously, so drain the bus before removing it.
        spark.sparkContext.listenerBus.waitUntilEmpty(10000)
      } finally {
        spark.listenerManager.unregister(listener)
      }

      assert(truncations.isEmpty, s"unexpected truncation: $truncations")
      checkAnswer(
        spark.read.table(s"$catalogName.test_db.t"),
        Seq(Row(1), Row(2), Row(3))
      )
    } finally {
      spark.conf.unset(s"spark.sql.catalog.$catalogName")
    }
  }

  test("a provider table property that names a file format decides the table that is created") {
    val graph = new TestGraphRegistrationContext(spark) {
      registerTable("t", properties = Map("provider" -> "parquet"))
      registerFlow("t", "flow_1", dfFlowFunc(MemoryStream[Int].toDF()))
      registerFlow("t", "flow_2", dfFlowFunc(MemoryStream[Int].toDF()))
    }.toDataflowGraph

    checkError(
      exception = intercept[AnalysisException] {
        TestPipelineUpdateContext(spark, withoutDeclaredFormats(graph), storageRoot)
          .pipelineExecution.startPipeline()
      },
      condition = "STREAMING_TABLE_WITH_MULTIPLE_FLOWS_IN_FILE_FORMAT",
      parameters = Map(
        "tableName" -> fullyQualifiedIdentifier("t").unquotedString,
        "flows" -> expectedFlowsParameter,
        "format" -> "parquet"))
  }
  test("two streaming flows into a table whose format supplies its own streaming sink start") {
    // `DataSource.createSink` gives a `StreamSinkProvider` its own sink, so this format writes
    // without a `FileStreamSink` even though it is a file format.
    val graph = new TestGraphRegistrationContext(spark) {
      registerTable("t", format = Some(classOf[SinkProvidingParquetFormat].getName))
      registerFlow("t", "flow_1", dfFlowFunc(MemoryStream[Int].toDF()))
      registerFlow("t", "flow_2", dfFlowFunc(MemoryStream[Int].toDF()))
    }.toDataflowGraph

    val updateContext = TestPipelineUpdateContext(spark, graph, storageRoot)
    updateContext.pipelineExecution.startPipeline()
    updateContext.pipelineExecution.awaitCompletion()
    Seq("flow_1", "flow_2").foreach { flow =>
      assertFlowProgressEvent(
        eventBuffer = updateContext.eventBuffer,
        identifier = fullyQualifiedIdentifier(flow),
        expectedFlowStatus = FlowStatus.COMPLETED,
        expectedEventLevel = EventLevel.INFO
      )
    }
    // The sink cannot be determined for a hybrid, so the update warns rather than rejects it.
    val warnings = updateContext.eventBuffer.getEvents.filter { e =>
      e.level == EventLevel.WARN && e.message.contains("Could not determine")
    }
    assert(warnings.map(_.origin.flowName).toSet ==
      Set(Option(fullyQualifiedIdentifier("flow_1").unquotedString),
        Option(fullyQualifiedIdentifier("flow_2").unquotedString)))
  }
}

/**
 * A catalog whose tables are the session catalog's tables, so a table it creates without a format
 * is a V1 table in the default format.
 */
class DelegatingSessionTableCatalog extends DelegatingCatalogExtension {
  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    setDelegateCatalog(SparkSession.active.sessionState.catalogManager.v2SessionCatalog)
  }
}

/** A file format that supplies its own streaming sink, which `DataSource.createSink` prefers. */
class SinkProvidingParquetFormat extends ParquetFileFormat with StreamSinkProvider {
  override def createSink(
      sqlContext: SQLContext,
      parameters: Map[String, String],
      partitionColumns: Seq[String],
      outputMode: OutputMode): Sink = new Sink {
    override def addBatch(batchId: Long, data: DataFrame): Unit = ()
  }
}

/** A file source whose streaming sink is ignored, because the writer uses its fallback format. */
class SinkProvidingParquetSourceV2 extends ParquetDataSourceV2 with StreamSinkProvider {
  override def createSink(
      sqlContext: SQLContext,
      parameters: Map[String, String],
      partitionColumns: Seq[String],
      outputMode: OutputMode): Sink = new Sink {
    override def addBatch(batchId: Long, data: DataFrame): Unit = ()
  }
}

/** A file source whose fallback format supplies its own streaming sink. */
class FallbackToSinkFormatSourceV2 extends ParquetDataSourceV2 {
  override def fallbackFileFormat: Class[_ <: FileFormat] = classOf[SinkProvidingParquetFormat]
}

/** A file format that is also a table provider, whose table supports streaming writes. */
class StreamingFileFormatTableProvider extends ParquetFileFormat with TableProvider {
  override def inferSchema(options: CaseInsensitiveStringMap): StructType =
    new NoopDataSource().inferSchema(options)

  override def getTable(
      schema: StructType,
      partitioning: Array[Transform],
      properties: java.util.Map[String, String])
      : org.apache.spark.sql.connector.catalog.Table =
    new NoopDataSource().getTable(schema, partitioning, properties)
}

/** A file format that is also a table provider, whose table does not support streaming writes. */
class NonStreamingFileFormatTableProvider extends ParquetFileFormat with TableProvider {
  override def inferSchema(options: CaseInsensitiveStringMap): StructType = new StructType()

  override def getTable(
      schema: StructType,
      partitioning: Array[Transform],
      properties: java.util.Map[String, String])
      : org.apache.spark.sql.connector.catalog.Table =
    new org.apache.spark.sql.connector.catalog.Table {
      override def name(): String = "non_streaming"
      override def schema(): StructType = new StructType()
      override def capabilities(): java.util.Set[TableCapability] =
        java.util.Set.of()
    }
}
