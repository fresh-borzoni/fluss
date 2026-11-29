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

package org.apache.fluss.spark.read.lake

import org.apache.fluss.client.table.scanner.batch.dv.DvPinnedViews

import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging
import org.apache.spark.scheduler.{SparkListener, SparkListenerApplicationEnd, SparkListenerEvent}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd

import java.util.Collections
import java.util.concurrent.{ScheduledFuture, ScheduledThreadPoolExecutor, ThreadFactory, TimeUnit}

import scala.collection.mutable

/**
 * Owns, on the driver, the views that union reads with deletion vectors pinned on the buckets'
 * leaders. It renews them while the SQL execution that planned them runs, and releases them when it
 * ends, or at their next renewal if the end event was dropped. Views planned outside an execution,
 * like by an explain, expire on their leaders; a read of them derives the masks from the keys.
 */
private[spark] object FlussDvViews extends Logging {

  private case class Owned(views: DvPinnedViews, lease: AutoCloseable, renewal: ScheduledFuture[_])

  private val executor = {
    val pool = new ScheduledThreadPoolExecutor(
      2,
      new ThreadFactory {
        override def newThread(r: Runnable): Thread = {
          val thread = new Thread(r, "fluss-dv-views")
          thread.setDaemon(true)
          thread
        }
      })
    pool.setRemoveOnCancelPolicy(true)
    pool
  }

  // the views of each running SQL execution, by its id
  private val byExecution = mutable.Map[Long, mutable.Buffer[Owned]]()
  private val listenedTo =
    Collections.newSetFromMap(new java.util.WeakHashMap[SparkContext, java.lang.Boolean]())

  /**
   * Takes over `views` and `lease`, the connection their requests use, for the SQL execution that
   * runs on this thread.
   */
  def own(views: DvPinnedViews, lease: AutoCloseable): Unit = {
    val session = SparkSession.getActiveSession.orElse(SparkSession.getDefaultSession)
    val executionId = session.flatMap(
      s => Option(s.sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)).map(_.toLong))
    (session, executionId) match {
      case (Some(s), Some(id)) =>
        listenTo(s.sparkContext)
        val interval = views.renewIntervalMs()
        val renewal = executor.scheduleWithFixedDelay(
          () => renew(id, views),
          interval,
          interval,
          TimeUnit.MILLISECONDS)
        synchronized {
          byExecution.getOrElseUpdate(id, mutable.Buffer.empty[Owned]) +=
            Owned(views, lease, renewal)
        }
      case _ =>
        logInfo(
          s"The views ${views.pinId()} were pinned outside a SQL execution; they expire on" +
            " their leaders.")
        lease.close()
    }
  }

  /** The number of SQL executions whose views are owned; for tests. */
  private[spark] def executions: Int = synchronized(byExecution.size)

  private def listenTo(context: SparkContext): Unit = listenedTo.synchronized {
    if (listenedTo.add(context)) {
      context.addSparkListener(Listener)
    }
  }

  /**
   * Renews `views` while the SQL execution `executionId` runs, and releases them once it does not:
   * a full listener queue drops events, the end of an execution too.
   */
  private def renew(executionId: Long, views: DvPinnedViews): Unit = {
    if (SQLExecution.getQueryExecution(executionId) == null) {
      logInfo(
        s"The SQL execution $executionId ended without its end event reaching the owner of" +
          s" the views ${views.pinId()}; they are released.")
      ended(executionId)
    } else {
      views.renew()
    }
  }

  private def ended(executionId: Long): Unit = {
    val owned = synchronized(byExecution.remove(executionId))
    owned.foreach(release)
  }

  private def release(owned: Seq[Owned]): Unit = owned.foreach {
    o =>
      o.renewal.cancel(false)
      // a release waits for the leaders' answers, which the listener bus must not
      executor.execute(
        () =>
          try {
            o.views.release()
          } finally {
            o.lease.close()
          })
  }

  private[spark] object Listener extends SparkListener {
    override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
      case end: SparkListenerSQLExecutionEnd => ended(end.executionId)
      case _ =>
    }

    override def onApplicationEnd(end: SparkListenerApplicationEnd): Unit = {
      val owned = FlussDvViews.synchronized {
        val all = byExecution.values.flatten.toList
        byExecution.clear()
        all
      }
      release(owned)
    }
  }
}
