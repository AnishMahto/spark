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

import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.sql.SparkSession
import org.apache.spark.util.Utils

object SparkSessionUtils extends Logging {

  /**
   * Sets all SQL configurations specified in `pairs`, calls `f`, and then restores them, in the
   * reverse of the order they were set, so that each is restored under the confs it was set under.
   * A set that is rejected still restores the confs set before it. A restore that fails is logged,
   * and the rest are still restored; a fatal error propagates.
   */
  def withSqlConf[T](spark: SparkSession, pairs: (String, String)*)(f: => T): T = {
    val conf = spark.conf
    val (keys, values) = pairs.unzip
    val currentValues = keys.map(conf.getOption)
    var setCount = 0
    try {
      keys.lazyZip(values).foreach { (k, v) =>
        conf.set(k, v)
        setCount += 1
      }
      f
    } finally {
      // A flow's work has started when `f` returns. A throw here would skip its registration and
      // leave the work unstoppable, so a failed restore is only logged. A rejected set changed
      // nothing, and the confs after it were never written, so only the confs set are restored.
      keys.zip(currentValues).take(setCount).reverse.foreach { case (key, current) =>
        try {
          current match {
            case Some(value) => conf.set(key, value)
            case None => conf.unset(key)
          }
        } catch {
          case e: Throwable if !Utils.isFatalError(e) =>
            logWarning(
              log"Could not restore SQL conf ${MDC(LogKeys.CONFIG, key)}. It stays set.",
              e)
        }
      }
    }
  }
}
