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

import scala.concurrent.{ExecutionContext, Future, Promise}

import org.apache.spark.sql.catalyst.TableIdentifier

/**
 * A flow whose attempt the test controls. The attempt ends when `result` completes, so an
 * uncompleted `result` is a held flow. A stop runs `onStop` first, and the attempt ends only if
 * `onStop` returns, so a stop that throws leaves the flow running.
 */
class FakeFlow(
    val identifier: TableIdentifier,
    val updateContext: PipelineUpdateContext,
    onStop: () => Unit = () => (),
    val result: Promise[Unit] = Promise[Unit]())
    extends FlowExecution {
  override def isStreaming: Boolean = true
  override def getOrigin: QueryOrigin = QueryOrigin()
  override def destination: Output = null
  override implicit def executionContext: ExecutionContext = ExecutionContext.parasitic
  override def executeInternal(): Future[Unit] = result.future

  override def stop(): Unit = {
    super.stop()
    onStop()
    result.trySuccess(())
  }

  /** Ends the attempt with `error`, wrapped as the planner's write wraps its failures. */
  def fail(error: Throwable): Unit =
    result.completeWith(FlowExecution.completingFuture(spark)(throw error))
}
