// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.jdbc

import java.sql.Connection
import java.util.concurrent.atomic.AtomicReference

import scala.util.control.NonFatal

import io.trino.jdbc.{QueryStats, TrinoStatement}

import lakeindex.benchmark.ResultSet
import lakeindex.maintenance.CancellationToken
import lakeindex.model.Clock

/** Engine statistics captured for one execution from the trino-jdbc progress monitor.
  *
  * Every field is optional: the driver may not report a metric, and a monitor update received
  * before the query reached `FINISHED` is not trusted by the report. `physicalInputRows` is not
  * exposed by trino-jdbc and is filled from persisted telemetry events by query ID.
  */
final case class CapturedStats(
    queryId: Option[String] = None,
    state: Option[String] = None,
    cpuMs: Option[Double] = None,
    planningMs: Option[Double] = None,
    queueMs: Option[Double] = None,
    physicalInputBytes: Option[Double] = None,
    physicalInputRows: Option[Double] = None,
    processedInputBytes: Option[Double] = None,
    processedInputRows: Option[Double] = None
) {
  def withPhysicalInputRows(rows: Option[Long]): CapturedStats =
    rows match {
      case Some(value) => copy(physicalInputRows = Some(value.toDouble))
      case None        => this
    }
}

object CapturedStats {

  def fromTrino(stats: QueryStats): CapturedStats =
    CapturedStats(
      queryId = Option(stats.getQueryId),
      state = Option(stats.getState),
      cpuMs = Some(stats.getCpuTimeMillis.toDouble),
      planningMs = Some((stats.getPlanningTimeMillis + stats.getAnalysisTimeMillis).toDouble),
      queueMs = Some(stats.getQueuedTimeMillis.toDouble),
      physicalInputBytes = Some(stats.getPhysicalInputBytes.toDouble),
      processedInputBytes = Some(stats.getProcessedBytes.toDouble),
      processedInputRows = Some(stats.getProcessedRows.toDouble)
    )
}

/** One execution: the typed result, its wall-clock duration (query plus result fetch) and the
  * engine statistics captured during it.
  */
final case class QueryRun(
    result: ResultSet,
    elapsedMs: Double,
    stats: CapturedStats = CapturedStats()
)

/** The shared cancellation token fired before a statement could start. */
final class QueryCancelled(reason: String) extends RuntimeException(s"query cancelled: $reason")

/** Minimal JDBC query executor. A fresh statement is used per execution; statements are closed
  * after the result has been fully materialized.
  *
  * With a [[CancellationToken]] the executor cancels the currently active statement when the token
  * fires (cooperative Trino cancellation, ARCHITECTURE §10.7) and refuses to start new statements
  * once cancelled.
  */
final class TrinoJdbcExecutor(
    connection: Connection,
    clock: Clock = Clock.system,
    queryTimeoutSeconds: Int = 600,
    cancellation: Option[CancellationToken] = None
) {

  private val activeStatement = new AtomicReference[java.sql.Statement](null)

  cancellation.foreach { token =>
    token.onCancel { () =>
      val statement = activeStatement.get()
      if (statement != null)
        try statement.cancel()
        catch { case NonFatal(_) => () }
    }
  }

  def execute(sql: String): QueryRun = {
    cancellation.foreach { token =>
      if (token.isCancelled)
        throw new QueryCancelled(token.reason.getOrElse("cancelled before query"))
    }
    val statement = connection.createStatement()
    activeStatement.set(statement)
    try {
      // Close the race where the token fired after the pre-check but before the statement was
      // registered as active: the cancellation listener already ran and saw no statement.
      cancellation.foreach { token =>
        if (token.isCancelled)
          throw new QueryCancelled(token.reason.getOrElse("cancelled before query"))
      }
      statement.setQueryTimeout(queryTimeoutSeconds)
      val monitor = new AtomicReference[QueryStats](null)
      statement match {
        case trino: TrinoStatement =>
          trino.setProgressMonitor((stats: QueryStats) => monitor.set(stats))
        case _ => ()
      }
      val started = clock.nanoTime
      val resultSet = statement.executeQuery(sql)
      try {
        val result = JdbcResultReader.read(resultSet)
        val elapsedNanos = clock.nanoTime - started
        val stats = Option(monitor.get())
          .map(CapturedStats.fromTrino)
          .getOrElse(CapturedStats())
        QueryRun(result, elapsedNanos.toDouble / 1000000.0, stats)
      } finally resultSet.close()
    } finally {
      activeStatement.compareAndSet(statement, null)
      statement.close()
    }
  }
}
