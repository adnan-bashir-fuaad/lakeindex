package lakeindex.benchmark.jdbc

import java.sql.Connection

import lakeindex.benchmark.ResultSet
import lakeindex.model.Clock

/** One execution: the typed result and its wall-clock duration (query plus result fetch). */
final case class QueryRun(result: ResultSet, elapsedMs: Double)

/** Minimal JDBC query executor. A fresh statement is used per execution; statements are closed
  * after the result has been fully materialized.
  */
final class TrinoJdbcExecutor(
    connection: Connection,
    clock: Clock = Clock.system,
    queryTimeoutSeconds: Int = 600
) {

  def execute(sql: String): QueryRun = {
    val statement = connection.createStatement()
    try {
      statement.setQueryTimeout(queryTimeoutSeconds)
      val started = clock.nanoTime
      val resultSet = statement.executeQuery(sql)
      try {
        val result = JdbcResultReader.read(resultSet)
        val elapsedNanos = clock.nanoTime - started
        QueryRun(result, elapsedNanos.toDouble / 1_000_000.0)
      } finally {
        resultSet.close()
      }
    } finally {
      statement.close()
    }
  }
}
