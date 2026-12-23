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

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.concurrent.duration.DurationInt

import org.apache.spark.sql.{functions, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.classic.DataFrame
import org.apache.spark.sql.connector.catalog.{Identifier, InMemoryTableCatalog, TableCatalog}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.pipelines.common.FlowStatus
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, TestGraphRegistrationContext}
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{IntegerType, StringType, StructType}
import org.apache.spark.util.ThreadUtils

/**
 * A materialized view refresh replaces the view's contents with the refresh's result, in one write.
 * These tests cover what a refresh must keep, on a V1 session-catalog table (Parquet) and on a DSv2
 * catalog table.
 */
class MaterializedViewRefreshSuite extends ExecutionTest with SharedSparkSession {

  private val catalog = "mv_refresh_cat"
  private val namespace = "mv_refresh_ns"

  /** Where a test's materialized view lives: the session catalog (V1), or a DSv2 catalog. */
  private val locations: Seq[(String, Option[String])] = Seq(
    ("session catalog", None),
    ("DSv2 catalog", Some(catalog))
  )

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    spark.conf.set(s"spark.sql.catalog.$catalog", classOf[InMemoryTableCatalog].getName)
    spark.sql(s"CREATE NAMESPACE IF NOT EXISTS $catalog.$namespace")
  }

  override protected def afterEach(): Unit = {
    spark.sessionState.catalogManager.reset()
    spark.sessionState.conf.unsetConf(s"spark.sql.catalog.$catalog")
    super.afterEach()
  }

  /** The name a test reads the materialized view back with. */
  private def qualifiedName(name: String, catalogOpt: Option[String]): String =
    catalogOpt match {
      case Some(c) => s"$c.$namespace.$name"
      case None => s"${TestGraphRegistrationContext.DEFAULT_DATABASE}.$name"
    }

  /**
   * Runs one pipeline update that refreshes the materialized view `name` from `df`, and waits for
   * it to finish. Returns the update's context, so that tests can inspect its flow events.
   */
  private def refresh(
      name: String,
      catalogOpt: Option[String],
      df: DataFrame,
      specifiedSchema: Option[StructType] = None,
      partitionCols: Option[Seq[String]] = None,
      clusterCols: Option[Seq[String]] = None): TestPipelineUpdateContext = {
    val graph = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        name,
        query = dfFlowFunc(df),
        specifiedSchema = specifiedSchema,
        partitionCols = partitionCols,
        clusterCols = clusterCols,
        catalog = catalogOpt,
        database = catalogOpt.map(_ => namespace)
      )
    }.toDataflowGraph
    val ctx = TestPipelineUpdateContext(spark, graph, storageRoot)
    ctx.pipelineExecution.runPipeline()
    ctx.pipelineExecution.awaitCompletion()
    ctx
  }

  /** The partition columns of a materialized view, as its catalog records them. */
  private def partitionColumns(name: String, catalogOpt: Option[String]): Seq[String] =
    catalogOpt match {
      case Some(c) =>
        spark.sessionState.catalogManager.catalog(c).asInstanceOf[TableCatalog]
          .loadTable(Identifier.of(Array(namespace), name))
          .partitioning().toSeq.map(_.references().map(_.describe()).mkString(","))
      case None =>
        spark.sessionState.catalog.getTableMetadata(
          TableIdentifier(name, Some(TestGraphRegistrationContext.DEFAULT_DATABASE)))
          .partitionColumnNames
    }

  /** The clustering columns of a materialized view, as its catalog records them. */
  private def clusteringColumns(name: String, catalogOpt: Option[String]): Seq[String] =
    catalogOpt match {
      case Some(c) =>
        spark.sessionState.catalogManager.catalog(c).asInstanceOf[TableCatalog]
          .loadTable(Identifier.of(Array(namespace), name))
          .partitioning().toSeq.filter(_.name() == "cluster_by")
          .flatMap(_.references().toSeq.map(_.describe()))
      case None =>
        spark.sessionState.catalog.getTableMetadata(
          TableIdentifier(name, Some(TestGraphRegistrationContext.DEFAULT_DATABASE)))
          .clusterBySpec.toSeq.flatMap(_.columnNames.map(_.fieldNames.mkString(".")))
    }

  /** Runs a refresh of `name` whose query fails while it runs, after it has started writing. */
  private def failingRefresh(
      name: String,
      catalogOpt: Option[String]): TestPipelineUpdateContext = {
    // The failure is injected by a UDF that reads a flag, so it fires on the executors.
    val failIfRequested = functions.udf((id: Long) => {
      if (MaterializedViewRefreshSuite.failRefresh.get()) {
        MaterializedViewRefreshSuite.failureInjected.set(true)
        throw new IllegalStateException("injected refresh failure")
      }
      id
    })
    MaterializedViewRefreshSuite.failureInjected.set(false)
    MaterializedViewRefreshSuite.failRefresh.set(true)
    try {
      withSQLConf(SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS.key -> "0") {
        refresh(
          name,
          catalogOpt,
          spark.range(5, 7).toDF("id").select(failIfRequested(functions.col("id")).as("id")))
      }
    } finally {
      MaterializedViewRefreshSuite.failRefresh.set(false)
    }
  }

  for ((label, catalogOpt) <- locations) {

    test(s"re-running a materialized view replaces its rows ($label)") {
      refresh("mv", catalogOpt, spark.range(3).toDF("id"))
      checkAnswer(spark.table(qualifiedName("mv", catalogOpt)), Seq(Row(0L), Row(1L), Row(2L)))

      refresh("mv", catalogOpt, spark.range(5, 7).toDF("id"))
      checkAnswer(spark.table(qualifiedName("mv", catalogOpt)), Seq(Row(5L), Row(6L)))
    }

    test(s"a materialized view with a specified schema matches columns by name ($label)") {
      // The specified schema lists the columns in the opposite order from the query, and the types
      // differ, so a positional write would fail or write the wrong values.
      val specified = new StructType().add("b", StringType).add("a", IntegerType)
      refresh(
        "mv",
        catalogOpt,
        spark.sql("SELECT 1 AS a, 'x' AS b"),
        specifiedSchema = Option(specified))
      checkAnswer(spark.table(qualifiedName("mv", catalogOpt)), Seq(Row("x", 1)))
    }

    test(s"re-running a partitioned materialized view drops partitions it no longer produces " +
        s"($label)") {
      // Under dynamic partition overwrite, a write would keep the partitions it does not produce.
      // The partition column comes last: a session-catalog table whose partition column comes
      // first does not read back (a separate, pre-existing problem).
      withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> "dynamic") {
        refresh(
          "mv",
          catalogOpt,
          spark.sql("SELECT * FROM VALUES ('a', 1), ('b', 2) AS t(v, p)"),
          partitionCols = Option(Seq("p")))
        // The view must really be partitioned, and both partitions must exist, so that the second
        // refresh has a partition to drop.
        assert(partitionColumns("mv", catalogOpt) == Seq("p"))
        checkAnswer(
          spark.table(qualifiedName("mv", catalogOpt)).select("p", "v"),
          Seq(Row(1, "a"), Row(2, "b")))

        refresh(
          "mv",
          catalogOpt,
          spark.sql("SELECT * FROM VALUES ('c', 2) AS t(v, p)"),
          partitionCols = Option(Seq("p")))
        checkAnswer(
          spark.table(qualifiedName("mv", catalogOpt)).select("p", "v"),
          Seq(Row(2, "c")))
      }
    }

    test(s"re-running a clustered materialized view replaces its rows ($label)") {
      refresh("mv", catalogOpt, spark.range(3).toDF("id"), clusterCols = Option(Seq("id")))
      assert(clusteringColumns("mv", catalogOpt) == Seq("id"))
      refresh("mv", catalogOpt, spark.range(5, 7).toDF("id"), clusterCols = Option(Seq("id")))
      assert(clusteringColumns("mv", catalogOpt) == Seq("id"))
      checkAnswer(spark.table(qualifiedName("mv", catalogOpt)), Seq(Row(5L), Row(6L)))
    }

    test(s"re-running a materialized view with a new column replaces its rows ($label)") {
      refresh("mv", catalogOpt, spark.sql("SELECT 1 AS id"))
      assert(spark.table(qualifiedName("mv", catalogOpt)).columns.toSeq == Seq("id"))
      checkAnswer(spark.table(qualifiedName("mv", catalogOpt)), Seq(Row(1)))
      refresh("mv", catalogOpt, spark.sql("SELECT 2 AS id, 'x' AS extra"))
      val table = spark.table(qualifiedName("mv", catalogOpt))
      assert(table.columns.toSeq == Seq("id", "extra"))
      checkAnswer(table, Seq(Row(2, "x")))
    }

    test(s"writing a materialized view's flow twice in one run keeps one copy of its rows " +
        s"($label)") {
      val unresolved = new TestGraphRegistrationContext(spark) {
        registerMaterializedView(
          "mv",
          query = dfFlowFunc(spark.range(3).toDF("id")),
          catalog = catalogOpt,
          database = catalogOpt.map(_ => namespace)
        )
      }.toDataflowGraph
      val ctx = TestPipelineUpdateContext(spark, unresolved, storageRoot)
      val graph = DatasetManager.materializeDatasets(
        unresolved.resolve(spark.sessionState.conf.caseSensitiveAnalysis),
        ctx)
      val planner = new FlowPlanner(graph, ctx, _ => Trigger.AvailableNow())
      // A continuous run writes a materialized view again within the same run. The second write
      // must replace the first one's rows rather than append to them.
      for (_ <- 1 to 2) {
        val execution = planner.plan(graph.resolvedFlows.head)
        execution.executeAsync()
        ThreadUtils.awaitResult(execution.getFuture, 2.minutes)
      }
      checkAnswer(spark.table(qualifiedName("mv", catalogOpt)), Seq(Row(0L), Row(1L), Row(2L)))
    }

    test(s"writing a partitioned materialized view twice in one run under dynamic partition " +
        s"overwrite keeps only the second write's partitions ($label)") {
      withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> "dynamic") {
        // A UDF drops partition 1 from the source once the flag is cleared, so the second write
        // really omits a partition that the first write produced.
        val keepPartitionOne = functions.udf((p: Int) => {
          MaterializedViewRefreshSuite.keepPartitionOne.get() || p != 1
        })
        val source = spark.sql("SELECT * FROM VALUES ('a', 1), ('b', 2) AS t(v, p)")
          .filter(keepPartitionOne(functions.col("p")))
        val unresolved = new TestGraphRegistrationContext(spark) {
          registerMaterializedView(
            "mv",
            query = dfFlowFunc(source),
            partitionCols = Option(Seq("p")),
            catalog = catalogOpt,
            database = catalogOpt.map(_ => namespace)
          )
        }.toDataflowGraph
        val ctx = TestPipelineUpdateContext(spark, unresolved, storageRoot)
        val graph = DatasetManager.materializeDatasets(
          unresolved.resolve(spark.sessionState.conf.caseSensitiveAnalysis),
          ctx)
        val planner = new FlowPlanner(graph, ctx, _ => Trigger.AvailableNow())
        def write(): Unit = {
          val execution = planner.plan(graph.resolvedFlows.head)
          execution.executeAsync()
          ThreadUtils.awaitResult(execution.getFuture, 2.minutes)
        }

        write()
        checkAnswer(
          spark.table(qualifiedName("mv", catalogOpt)).select("p", "v"),
          Seq(Row(1, "a"), Row(2, "b")))

        MaterializedViewRefreshSuite.keepPartitionOne.set(false)
        try {
          write()
        } finally {
          MaterializedViewRefreshSuite.keepPartitionOne.set(true)
        }
        checkAnswer(
          spark.table(qualifiedName("mv", catalogOpt)).select("p", "v"),
          Seq(Row(2, "b")))
      }
    }
  }

  test("a failed materialized view refresh keeps the rows of the previous refresh (DSv2 catalog)") {
    val catalogOpt = Option(catalog)
    refresh("mv", catalogOpt, spark.range(3).toDF("id"))
    val ctx = failingRefresh("mv", catalogOpt)
    assert(MaterializedViewRefreshSuite.failureInjected.get(), "the injected failure did not fire")
    assert(latestFlowStatuses(ctx.eventBuffer).values.toSeq.contains(FlowStatus.FAILED))
    checkAnswer(spark.table(qualifiedName("mv", catalogOpt)), Seq(Row(0L), Row(1L), Row(2L)))
  }

  test("a failed materialized view refresh leaves a session-catalog view readable") {
    refresh("mv", None, spark.range(3).toDF("id"))
    val ctx = failingRefresh("mv", None)
    assert(MaterializedViewRefreshSuite.failureInjected.get(), "the injected failure did not fire")
    assert(latestFlowStatuses(ctx.eventBuffer).values.toSeq.contains(FlowStatus.FAILED))
    // The overwrite deleted the view's files before its write failed. The view must read as empty,
    // rather than throw on the deleted files.
    checkAnswer(spark.table(qualifiedName("mv", None)), Seq.empty)
  }

  test("a materialized view whose column type changes between runs is rewritten " +
      "(session catalog)") {
    refresh("mv", None, spark.range(3).select(functions.col("id").cast("int").as("id")))
    refresh("mv", None, spark.range(5, 7).toDF("id"))
    val table = spark.table(qualifiedName("mv", None))
    assert(table.schema("id").dataType.simpleString == "bigint")
    checkAnswer(table, Seq(Row(5L), Row(6L)))
  }

  test("a failed refresh after a column type change leaves a session-catalog view readable") {
    refresh("mv", None, spark.range(3).select(functions.col("id").cast("int").as("id")))
    val ctx = failingRefresh("mv", None)
    assert(MaterializedViewRefreshSuite.failureInjected.get(), "the injected failure did not fire")
    assert(latestFlowStatuses(ctx.eventBuffer).values.toSeq.contains(FlowStatus.FAILED))
    // The type change is applied to an empty view, so the view reads as empty rather than failing
    // on files written with the old type.
    checkAnswer(spark.table(qualifiedName("mv", None)), Seq.empty)
  }

  test("a materialized view whose column is dropped between runs keeps the other column " +
      "(session catalog)") {
    refresh("mv", None, spark.range(3).select(functions.col("id"), functions.lit("x").as("extra")))
    refresh("mv", None, spark.range(5, 7).toDF("id"))
    val table = spark.table(qualifiedName("mv", None))
    assert(table.columns.toSeq == Seq("id"))
    checkAnswer(table, Seq(Row(5L), Row(6L)))
  }

  test("a failed refresh after a column is dropped leaves a session-catalog view readable") {
    refresh("mv", None, spark.range(3).select(functions.col("id"), functions.lit("x").as("extra")))
    val ctx = failingRefresh("mv", None)
    assert(MaterializedViewRefreshSuite.failureInjected.get(), "the injected failure did not fire")
    assert(latestFlowStatuses(ctx.eventBuffer).values.toSeq.contains(FlowStatus.FAILED))
    // The dropped column is removed from the empty view, so the view reads as empty rather than
    // returning rows whose column no longer matches the table.
    checkAnswer(spark.table(qualifiedName("mv", None)), Seq.empty)
  }

  test("a reader sees the previous rows until a materialized view refresh commits (DSv2 catalog)") {
    val catalogOpt = Option(catalog)
    refresh("mv", catalogOpt, spark.range(3).toDF("id"))
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    // Only one task waits here. The test SparkContext has two cores; holding both would leave
    // the reader's job without a core. The other task finishes and frees one for the reader.
    val holdIfRequested = functions.udf((id: Long) => {
      if (id == 5L) {
        MaterializedViewRefreshSuite.holdRefresh.foreach { case (e, r) =>
          e.countDown()
          r.await(2, TimeUnit.MINUTES)
        }
      }
      id
    })
    MaterializedViewRefreshSuite.holdRefresh = Some((entered, release))
    try {
      val refreshing = new Thread(() => {
        refresh(
          "mv",
          catalogOpt,
          spark.range(5, 7).toDF("id").select(holdIfRequested(functions.col("id")).as("id")))
      })
      refreshing.start()
      assert(entered.await(1, TimeUnit.MINUTES), "the refresh did not start writing")
      // The write has not committed, so a reader still sees the previous rows.
      checkAnswer(spark.table(qualifiedName("mv", catalogOpt)), Seq(Row(0L), Row(1L), Row(2L)))
      release.countDown()
      refreshing.join(2.minutes.toMillis)
    } finally {
      MaterializedViewRefreshSuite.holdRefresh = None
      release.countDown()
    }
    checkAnswer(spark.table(qualifiedName("mv", catalogOpt)), Seq(Row(5L), Row(6L)))
  }
}

object MaterializedViewRefreshSuite {
  /** Whether a source still produces partition 1, which a test can drop between two writes. */
  val keepPartitionOne: AtomicBoolean = new AtomicBoolean(true)

  /** Makes a refresh's query fail while it runs on the executors. */
  val failRefresh: AtomicBoolean = new AtomicBoolean(false)

  /** Set by the failing query once it has thrown. */
  val failureInjected: AtomicBoolean = new AtomicBoolean(false)

  /**
   * When set, a refresh's query counts down the first latch and then waits on the second, so that a
   * test can read the view while the refresh is writing.
   */
  @volatile var holdRefresh: Option[(CountDownLatch, CountDownLatch)] = None
}
