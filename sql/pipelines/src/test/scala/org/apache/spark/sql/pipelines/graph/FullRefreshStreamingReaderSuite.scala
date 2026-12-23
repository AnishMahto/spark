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

import org.apache.hadoop.fs.Path

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.connector.catalog.InMemoryTableCatalog
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, TestGraphRegistrationContext}
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Full refresh of a table that a streaming flow reads. The reader's checkpoint records offsets into
 * the table's previous contents, and an update that rewrites the table without also fully
 * refreshing the reader would leave the reader on those offsets, so such an update is rejected
 * before any checkpoint rolls.
 */
class FullRefreshStreamingReaderSuite extends ExecutionTest with SharedSparkSession {
  import testImplicits._

  private val v2Catalog = "fr_cat"
  private val v2Namespace = "fr_ns"

  /** Names of the tables `a` and `b`, in the default catalog and in an in-memory DSv2 catalog. */
  private val fileTables = ("ra", "rb")
  private val v2Tables = (s"$v2Catalog.$v2Namespace.ra", s"$v2Catalog.$v2Namespace.rb")

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    spark.conf.set(s"spark.sql.catalog.$v2Catalog", classOf[InMemoryTableCatalog].getName)
    spark.sql(s"CREATE NAMESPACE IF NOT EXISTS $v2Catalog.$v2Namespace")
  }

  override protected def afterEach(): Unit = {
    spark.sessionState.catalogManager.reset()
    spark.sessionState.conf.unsetConf(s"spark.sql.catalog.$v2Catalog")
    super.afterEach()
  }

  private def qualified(name: String): String =
    if (name.contains(".")) name else s"spark_catalog.test_db.$name"

  private def tableId(name: String): TableIdentifier =
    GraphIdentifierManager.parseTableIdentifier(qualified(name), spark)

  private def quoted(name: String): String = tableId(name).quotedString

  private def rows(name: String): Set[Int] =
    spark.table(qualified(name)).collect().map(_.getInt(0)).toSet

  /**
   * `a` streams from the view `src`, which reads `mem`, and `b` streams from `a`. With `viaView`,
   * `b` streams from a temporary view over `a` instead.
   */
  private def chainGraph(
      tables: (String, String),
      mem: MemoryStream[Int],
      viaView: Boolean = false): DataflowGraph = {
    val (aName, bName) = tables
    new TestGraphRegistrationContext(spark) {
      registerView("src", query = dfFlowFunc(mem.toDF()))
      registerTable(aName)
      registerFlow(aName, aName, query = readStreamFlowFunc("src"))
      if (viaView) {
        registerView("v", query = readStreamFlowFunc(aName))
      }
      registerTable(bName)
      registerFlow(bName, bName, query = readStreamFlowFunc(if (viaView) "v" else aName))
    }.toDataflowGraph
  }

  /**
   * An update context that matches the production one: a selected table's flows are the only
   * flows that get checkpoint resets (see [[PipelineUpdateContextImpl]]). The test default
   * `AllFlows` would also run every reader during a full refresh and hide the behavior under test.
   */
  private def update(
      graph: DataflowGraph,
      refreshTables: TableFilter,
      fullRefreshTables: TableFilter): TestPipelineUpdateContext =
    TestPipelineUpdateContext(
      spark = spark,
      unresolvedGraph = graph,
      storageRoot = storageRoot,
      refreshTables = refreshTables,
      fullRefreshTables = fullRefreshTables,
      resetCheckpointFlows = NoFlows,
      failOnErrorEvent = true
    )

  private def runUpdate(
      graph: DataflowGraph,
      refreshTables: TableFilter,
      fullRefreshTables: TableFilter): Unit = {
    val ctx = update(graph, refreshTables, fullRefreshTables)
    ctx.pipelineExecution.startPipeline()
    ctx.pipelineExecution.awaitCompletion()
  }

  private def checkpointVersions(
      graph: DataflowGraph,
      name: String): Set[String] = checkpointVersionsOf(graph, tableId(name))

  private def checkpointVersionsOf(graph: DataflowGraph, id: TableIdentifier): Set[String] = {
    val ctx = update(graph, AllTables, NoTables)
    val flow = graph.flow(id)
    val dir = FlowSystemMetadata(ctx, flow, graph).flowCheckpointsDirOpt().get
    dir.getFileSystem(spark.sessionState.newHadoopConf())
      .listStatus(dir)
      .map(_.getPath.getName)
      .toSet
  }

  /**
   * Asserts that `update` fails with INVALID_FULL_REFRESH_SELECTION, naming `readerFlow` as the
   * streaming flow that reads `refreshedTable` and `readerDataset` as the dataset to add.
   */
  private def assertRejected(
      graph: DataflowGraph,
      refreshTables: TableFilter,
      fullRefreshTables: TableFilter,
      refreshedTable: String,
      readerFlow: String,
      readerDataset: String): Unit = {
    val ex = intercept[AnalysisException] {
      update(graph, refreshTables, fullRefreshTables).pipelineExecution.startPipeline()
    }
    checkError(
      exception = ex,
      condition = "INVALID_FULL_REFRESH_SELECTION",
      sqlState = Some("42000"),
      parameters = Map(
        "refreshedTables" -> refreshedTable,
        "streamingFlows" -> readerFlow,
        "readerDatasets" -> readerDataset
      )
    )
  }

  private def checkRejectsStreamingReader(tables: (String, String)): Unit = {
    val (aName, bName) = tables
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    val graph = chainGraph(tables, mem)
    runUpdate(graph, refreshTables = AllTables, fullRefreshTables = NoTables)

    assertRejected(
      graph,
      refreshTables = NoTables,
      fullRefreshTables = SomeTables(Set(tableId(aName))),
      refreshedTable = quoted(aName),
      readerFlow = quoted(bName),
      readerDataset = quoted(bName)
    )
    // The rejected update changed neither table nor either checkpoint.
    assert(rows(aName) === Set(1, 2, 3))
    assert(rows(bName) === Set(1, 2, 3))
    assert(checkpointVersions(graph, aName) === Set("0"))
    assert(checkpointVersions(graph, bName) === Set("0"))
  }

  test("full refresh of a table rejects a streaming reader that is not fully refreshed") {
    checkRejectsStreamingReader(fileTables)
  }

  test("full refresh of a DSv2 table rejects a streaming reader that is not fully refreshed") {
    checkRejectsStreamingReader(v2Tables)
  }

  test("full refresh of a table and of its streaming reader resets both") {
    val (aName, bName) = v2Tables
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    val graph = chainGraph(v2Tables, mem)
    runUpdate(graph, refreshTables = AllTables, fullRefreshTables = NoTables)

    runUpdate(
      graph,
      refreshTables = NoTables,
      fullRefreshTables = SomeTables(Set(tableId(aName), tableId(bName))))

    assert(rows(aName) === Set(1, 2, 3))
    // The reader's checkpoint was rolled and it read the rewritten table from the start.
    assert(rows(bName) === Set(1, 2, 3))
    assert(checkpointVersions(graph, bName) === Set("0", "1"))
  }

  test("full refresh of all datasets rejects nothing") {
    val (aName, bName) = fileTables
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    val graph = chainGraph(fileTables, mem)
    runUpdate(graph, refreshTables = AllTables, fullRefreshTables = NoTables)

    runUpdate(graph, refreshTables = NoTables, fullRefreshTables = AllTables)

    assert(rows(aName) === Set(1, 2, 3))
    assert(rows(bName) === Set(1, 2, 3))
  }

  test("full refresh of a table that only a batch flow reads is accepted") {
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    val graph = new TestGraphRegistrationContext(spark) {
      registerView("src", query = dfFlowFunc(mem.toDF()))
      registerTable("ra")
      registerFlow("ra", "ra", query = readStreamFlowFunc("src"))
      registerMaterializedView("rm", query = sqlFlowFunc(spark, "SELECT value FROM ra"))
    }.toDataflowGraph
    runUpdate(graph, refreshTables = AllTables, fullRefreshTables = NoTables)

    runUpdate(graph, refreshTables = NoTables, fullRefreshTables = SomeTables(Set(tableId("ra"))))

    assert(rows("ra") === Set(1, 2, 3))
  }

  test("full refresh of a table rejects a streaming reader that reads it through a view") {
    val (aName, bName) = fileTables
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    val graph = chainGraph(fileTables, mem, viaView = true)
    runUpdate(graph, refreshTables = AllTables, fullRefreshTables = NoTables)

    assertRejected(
      graph,
      refreshTables = NoTables,
      fullRefreshTables = SomeTables(Set(tableId(aName))),
      refreshedTable = quoted(aName),
      readerFlow = quoted(bName),
      readerDataset = quoted(bName)
    )
    runUpdate(
      graph,
      refreshTables = NoTables,
      fullRefreshTables = SomeTables(Set(tableId(aName), tableId(bName))))
    assert(rows(bName) === Set(1, 2, 3))
  }

  test("a non-full refresh of a streaming reader does not satisfy the check") {
    val (aName, bName) = fileTables
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    val graph = chainGraph(fileTables, mem)
    runUpdate(graph, refreshTables = AllTables, fullRefreshTables = NoTables)

    assertRejected(
      graph,
      refreshTables = SomeTables(Set(tableId(bName))),
      fullRefreshTables = SomeTables(Set(tableId(aName))),
      refreshedTable = quoted(aName),
      readerFlow = quoted(bName),
      readerDataset = quoted(bName)
    )
  }

  test("the error names only the refreshed tables that the unreset reader streams from") {
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    val graph = new TestGraphRegistrationContext(spark) {
      registerView("src", query = dfFlowFunc(mem.toDF()))
      registerTable("ra")
      registerFlow("ra", "ra", query = readStreamFlowFunc("src"))
      registerTable("rb")
      registerFlow("rb", "rb", query = readStreamFlowFunc("ra"))
      registerTable("rc")
      registerFlow("rc", "rc", query = readStreamFlowFunc("src"))
    }.toDataflowGraph
    runUpdate(graph, refreshTables = AllTables, fullRefreshTables = NoTables)

    // `rc` is refreshed too, but it reads `src`, not `ra`, so `ra` is the only table in the error.
    assertRejected(
      graph,
      refreshTables = NoTables,
      fullRefreshTables = SomeTables(Set(tableId("ra"), tableId("rc"))),
      refreshedTable = quoted("ra"),
      readerFlow = quoted("rb"),
      readerDataset = quoted("rb")
    )
  }

  test("a batch-form read of a streaming view is checked like a streaming read") {
    val (aName, bName) = fileTables
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    // With the view check off, a batch-form read of a view that streams is accepted, and the
    // reader's plan still streams from `a`.
    val graph = new TestGraphRegistrationContext(
      spark,
      sqlConf = Map("pipelines.incompatibleViewCheck.enabled" -> "false")
    ) {
      registerView("src", query = dfFlowFunc(mem.toDF()))
      registerTable(aName)
      registerFlow(aName, aName, query = readStreamFlowFunc("src"))
      registerView("v", query = readStreamFlowFunc(aName))
      registerTable(bName)
      registerFlow(bName, bName, query = sqlFlowFunc(spark, "SELECT value FROM v"))
    }.toDataflowGraph
    runUpdate(graph, refreshTables = AllTables, fullRefreshTables = NoTables)

    assertRejected(
      graph,
      refreshTables = NoTables,
      fullRefreshTables = SomeTables(Set(tableId(aName))),
      refreshedTable = quoted(aName),
      readerFlow = quoted(bName),
      readerDataset = quoted(bName)
    )
  }

  test("a streaming read in an unused CTE does not make a flow a reader") {
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    val graph = new TestGraphRegistrationContext(spark) {
      registerView("src", query = dfFlowFunc(mem.toDF()))
      registerTable("ra")
      registerFlow("ra", "ra", query = readStreamFlowFunc("src"))
      registerTable("rc")
      registerFlow("rc", "rc", query = readStreamFlowFunc("src"))
      registerTable("rb")
      // `ra` is read as a stream inside a CTE that the query never uses, so the flow's plan has no
      // stream of `ra` and its checkpoint does not depend on `ra`.
      registerFlow("rb", "rb", query = sqlFlowFunc(
        spark,
        "WITH unused AS (SELECT value FROM STREAM(ra)) SELECT value FROM STREAM(rc)"
      ))
    }.toDataflowGraph
    runUpdate(graph, refreshTables = AllTables, fullRefreshTables = NoTables)

    runUpdate(graph, refreshTables = NoTables, fullRefreshTables = SomeTables(Set(tableId("ra"))))

    assert(checkpointVersions(graph, "rb") === Set("0"))
  }

  test("a full refresh of a table rejects a sink that streams from it unless selected") {
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    val sinkId = TableIdentifier("sink")
    val graph = new TestGraphRegistrationContext(spark) {
      registerView("src", query = dfFlowFunc(mem.toDF()))
      registerTable("ra")
      registerFlow("ra", "ra", query = readStreamFlowFunc("src"))
      registerSink("sink", format = "console")
      registerFlow("sink", "sink", query = readStreamFlowFunc("ra"))
    }.toDataflowGraph
    runUpdate(graph, refreshTables = AllTables, fullRefreshTables = NoTables)

    assertRejected(
      graph,
      refreshTables = NoTables,
      fullRefreshTables = SomeTables(Set(tableId("ra"))),
      refreshedTable = quoted("ra"),
      readerFlow = sinkId.quotedString,
      readerDataset = sinkId.quotedString
    )

    runUpdate(
      graph,
      refreshTables = NoTables,
      fullRefreshTables = SomeTables(Set(tableId("ra"), sinkId)))

    // The sink's flow was reset, so its checkpoint moved to a new version.
    assert(checkpointVersionsOf(graph, sinkId) === Set("0", "1"))
  }

  test("a streaming read in a CTE that the query uses makes the flow a reader") {
    val (aName, bName) = fileTables
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    val graph = new TestGraphRegistrationContext(spark) {
      registerView("src", query = dfFlowFunc(mem.toDF()))
      registerTable(aName)
      registerFlow(aName, aName, query = readStreamFlowFunc("src"))
      registerTable(bName)
      registerFlow(bName, bName, query = sqlFlowFunc(
        spark,
        "WITH s AS (SELECT value FROM STREAM(ra)) SELECT value FROM s UNION ALL SELECT value FROM s"
      ))
    }.toDataflowGraph
    runUpdate(graph, refreshTables = AllTables, fullRefreshTables = NoTables)

    assertRejected(
      graph,
      refreshTables = NoTables,
      fullRefreshTables = SomeTables(Set(tableId(aName))),
      refreshedTable = quoted(aName),
      readerFlow = quoted(bName),
      readerDataset = quoted(bName)
    )
  }

  test("a non-resettable streaming reader is rejected by the graph check on every update") {
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    val graph = new TestGraphRegistrationContext(spark) {
      registerView("src", query = dfFlowFunc(mem.toDF()))
      registerTable("ra")
      registerFlow("ra", "ra", query = readStreamFlowFunc("src"))
      registerTable("rb", properties = Map("pipelines.reset.allowed" -> "false"))
      registerFlow("rb", "rb", query = readStreamFlowFunc("ra"))
    }.toDataflowGraph

    // The graph itself is invalid: a resettable table has a streaming reader that cannot be reset.
    // The check is in DataflowGraph.validate, so it fails the update before any full refresh, both
    // for a default refresh that rewrites nothing and for a full refresh of all datasets.
    Seq(AllTables -> NoTables, NoTables -> AllTables).foreach {
      case (refreshTables, fullRefreshTables) =>
        val ex = intercept[AnalysisException] {
          update(graph, refreshTables, fullRefreshTables).pipelineExecution.startPipeline()
        }
        checkError(
          exception = ex,
          condition = "INVALID_RESETTABLE_DEPENDENCY",
          sqlState = Some("42000"),
          parameters = Map(
            "downstreamTable" -> qualified("rb"),
            "upstreamResettableTables" -> s"'${qualified("ra")}'",
            "resetAllowedKey" -> "pipelines.reset.allowed"
          )
        )
    }
  }

  test("a streaming flow that batch-reads a refreshed table in a stream-static join is accepted") {
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    val graph = new TestGraphRegistrationContext(spark) {
      registerView("src", query = dfFlowFunc(mem.toDF()))
      registerTable("ra")
      registerFlow("ra", "ra", query = readStreamFlowFunc("src"))
      registerTable("rb")
      // `rb` streams from `src` and joins it with a batch read of `ra`. The batch read is not a
      // stream of `ra`, so rewriting `ra` leaves `rb`'s checkpoint valid.
      registerFlow("rb", "rb", query = sqlFlowFunc(
        spark,
        "SELECT s.value FROM STREAM(src) AS s JOIN ra AS t ON s.value = t.value"
      ))
    }.toDataflowGraph
    runUpdate(graph, refreshTables = AllTables, fullRefreshTables = NoTables)

    runUpdate(graph, refreshTables = NoTables, fullRefreshTables = SomeTables(Set(tableId("ra"))))

    assert(rows("ra") === Set(1, 2, 3))
    assert(checkpointVersions(graph, "rb") === Set("0"))
  }

  test("a full refresh does not reject a streaming reader that has never run") {
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    val graph = chainGraph(fileTables, mem)

    // No earlier update: `rb` has no checkpoint, so its first run reads `ra` from the beginning.
    runUpdate(graph, refreshTables = NoTables, fullRefreshTables = SomeTables(Set(tableId("ra"))))

    assert(rows("ra") === Set(1, 2, 3))
    runUpdate(graph, refreshTables = AllTables, fullRefreshTables = NoTables)
    assert(rows("rb") === Set(1, 2, 3))
  }

  test("a full refresh accepts a reader whose latest checkpoint version has no offsets") {
    val (aName, bName) = fileTables
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    val graph = chainGraph(fileTables, mem)
    runUpdate(graph, refreshTables = AllTables, fullRefreshTables = NoTables)

    // An update that rolls the reader's checkpoint and fails before the reader starts leaves an
    // empty latest version. The reader resumes from it with no offsets, so it is not stale, even
    // though an older version holds offsets.
    val ctx = update(graph, AllTables, NoTables)
    val root = FlowSystemMetadata(ctx, graph.flow(tableId(bName)), graph)
      .flowCheckpointsDirOpt()
      .get
    root.getFileSystem(spark.sessionState.newHadoopConf()).mkdirs(new Path(root, "1"))

    runUpdate(graph, refreshTables = NoTables, fullRefreshTables = SomeTables(Set(tableId(aName))))

    assert(rows(aName) === Set(1, 2, 3))
    assert(checkpointVersions(graph, bName) === Set("0", "1"))
  }

  test("a full refresh accepts a reader whose latest offsets hold only a temporary file") {
    val (aName, bName) = fileTables
    val mem = MemoryStream[Int]
    mem.addData(1, 2, 3)
    val graph = chainGraph(fileTables, mem)
    runUpdate(graph, refreshTables = AllTables, fullRefreshTables = NoTables)

    // An interrupted offset write leaves a temporary file, which the offset log ignores.
    val ctx = update(graph, AllTables, NoTables)
    val root = FlowSystemMetadata(ctx, graph.flow(tableId(bName)), graph)
      .flowCheckpointsDirOpt()
      .get
    val fs = root.getFileSystem(spark.sessionState.newHadoopConf())
    val offsets = new Path(new Path(root, "1"), "offsets")
    fs.mkdirs(offsets)
    fs.create(new Path(offsets, ".0.5f0c1f2e-tmp.tmp"), true).close()

    runUpdate(graph, refreshTables = NoTables, fullRefreshTables = SomeTables(Set(tableId(aName))))

    assert(rows(aName) === Set(1, 2, 3))
    assert(checkpointVersions(graph, bName) === Set("0", "1"))
  }
}
