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

package org.apache.spark.sql.pipelines.utils

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.internal.Logging
import org.apache.spark.sql.pipelines.common.RunState
import org.apache.spark.sql.pipelines.logging.{PipelineEvent, RunProgress}

/**
 * An in-memory buffer which contains the internal events that are emitted during a run of a
 * pipeline.
 */
class PipelineRunEventBuffer extends Logging {

  /**
   * A buffer to hold the events emitted during a pipeline run.
   * This buffer is thread-safe and can be accessed concurrently.
   */
  private val events = ArrayBuffer[PipelineEvent]()

  // The events recorded up to the run's terminal event. A run reports one, after its flows' final
  // events, so a test can compare what a run reported with what was recorded afterwards.
  private var eventsAtTerminal: Option[Seq[PipelineEvent]] = None

  def addEvent(event: PipelineEvent): Unit = synchronized {
    val eventToAdd = event
    events.append(eventToAdd)
    event.details match {
      case RunProgress(RunState.COMPLETED | RunState.FAILED | RunState.CANCELED)
          if eventsAtTerminal.isEmpty =>
        eventsAtTerminal = Some(events.toSeq)
      case _ =>
    }
  }

  def clear(): Unit = synchronized {
    events.clear()
    eventsAtTerminal = None
  }

  def getEvents: Seq[PipelineEvent] = synchronized { events.toSeq }

  /** The events as of the run's terminal event, if the run has reported one. */
  def getEventsAtTerminal: Option[Seq[PipelineEvent]] = synchronized { eventsAtTerminal }
}
