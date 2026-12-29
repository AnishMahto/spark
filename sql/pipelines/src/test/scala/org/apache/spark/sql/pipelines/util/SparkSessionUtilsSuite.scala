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
package org.apache.spark.sql.pipelines.util

import org.apache.logging.log4j.Level

import org.apache.spark.internal.config
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession

class SparkSessionUtilsSuite extends SharedSparkSession {

  private val rejectFlag = SQLConf.SET_COMMAND_REJECTS_SPARK_CORE_CONFS.key
  // A Spark core conf, which the reject flag refuses to set once the flag is true.
  private val coreKey = config.CPUS_PER_TASK.key
  private val partitionsKey = SQLConf.SHUFFLE_PARTITIONS.key

  /** Runs `body` with the reject flag set to `value`, and restores the flag's prior setting. */
  private def withRejectFlag(value: String)(body: => Unit): Unit = {
    val prior = spark.conf.getOption(rejectFlag)
    spark.conf.set(rejectFlag, value)
    try body
    finally {
      prior match {
        case Some(v) => spark.conf.set(rejectFlag, v)
        case None => spark.conf.unset(rejectFlag)
      }
    }
  }

  /** Sets the core conf back to its prior value. The reject flag must be false. */
  private def restoreCoreConf(prior: Option[String]): Unit = {
    prior match {
      case Some(v) => spark.conf.set(coreKey, v)
      case None => spark.conf.unset(coreKey)
    }
  }

  test("overrides of a core conf and the reject flag restore without throwing") {
    withRejectFlag("false") {
      val coreBefore = spark.conf.getOption(coreKey)
      val result = SparkSessionUtils.withSqlConf(spark, coreKey -> "2", rejectFlag -> "true") {
        42
      }
      assert(result == 42)
      assert(spark.conf.getOption(coreKey) == coreBefore)
      assert(spark.conf.get(rejectFlag) == "false")
    }
  }

  test("a restore that fails is logged, and the other keys are still restored") {
    val appender = new LogAppender("a failed SQL conf restore")
    withLogAppender(appender) {
      withRejectFlag("false") {
        val coreBefore = spark.conf.getOption(coreKey)
        val partitionsBefore = spark.conf.get(partitionsKey)
        try {
          val result = SparkSessionUtils.withSqlConf(
            spark,
            partitionsKey -> "7",
            coreKey -> "2") {
            // The flag is not an override, so the core key cannot be restored under it.
            spark.conf.set(rejectFlag, "true")
            42
          }
          assert(result == 42)
          assert(spark.conf.get(partitionsKey) == partitionsBefore)
          assert(
            spark.conf.getOption(coreKey).contains("2"),
            "The rejected restore changed the key.")
        } finally {
          spark.conf.set(rejectFlag, "false")
          restoreCoreConf(coreBefore)
        }
      }
    }
    assert(
      appender.loggingEvents.exists { event =>
        event.getLevel == Level.WARN &&
          event.getMessage.getFormattedMessage.contains(s"Could not restore SQL conf $coreKey")
      },
      "The failed restore was not logged as a warning.")
  }

  test("a restore failure does not replace the exception of the body") {
    withRejectFlag("false") {
      val coreBefore = spark.conf.getOption(coreKey)
      val partitionsBefore = spark.conf.get(partitionsKey)
      try {
        val error = intercept[IllegalStateException] {
          SparkSessionUtils.withSqlConf(
            spark,
            partitionsKey -> "7",
            coreKey -> "2") {
            spark.conf.set(rejectFlag, "true")
            throw new IllegalStateException("The body's own failure.")
          }
        }
        assert(error.getMessage == "The body's own failure.")
        assert(spark.conf.get(partitionsKey) == partitionsBefore, "The other key was not restored.")
      } finally {
        spark.conf.set(rejectFlag, "false")
        restoreCoreConf(coreBefore)
      }
    }
  }

  test("a rejected override restores the overrides set before it") {
    val partitionsBefore = spark.conf.getOption(partitionsKey)
    // A static conf is rejected by RuntimeConfig.set, after the valid key before it is set.
    intercept[AnalysisException] {
      SparkSessionUtils.withSqlConf(
        spark,
        partitionsKey -> "7",
        StaticSQLConf.WAREHOUSE_PATH.key -> "unused") {
        42
      }
    }
    assert(
      spark.conf.getOption(partitionsKey) == partitionsBefore,
      "The override set before the rejected one was not restored.")
  }

  test("a restore does not write back a conf that the rejected set never reached") {
    val reachedKey = SQLConf.CASE_SENSITIVE.key
    assert(!spark.sessionState.conf.contains(reachedKey))
    intercept[AnalysisException] {
      SparkSessionUtils.withSqlConf(
        spark,
        partitionsKey -> "7",
        StaticSQLConf.WAREHOUSE_PATH.key -> "unused",
        reachedKey -> "true") {
        42
      }
    }
    assert(
      !spark.sessionState.conf.contains(reachedKey),
      "A conf that the rejected set never reached was written back.")
  }
}
