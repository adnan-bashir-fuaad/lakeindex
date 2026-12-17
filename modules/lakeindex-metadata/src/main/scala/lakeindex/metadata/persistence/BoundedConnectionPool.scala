// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.persistence

import java.sql.{Connection, DriverManager, SQLException}
import java.util.Properties
import java.util.concurrent.{ArrayBlockingQueue, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._

import lakeindex.metadata.config.PostgresSettings

/** Fixed-size JDBC connection pool for LakeIndex operational state.
  *
  * Bounded on purpose: the scan already bounds catalog concurrency, and PostgreSQL locally allows
  * only a small budget (ARCHITECTURE §11.1). Connections are created lazily up to the cap; a
  * borrower waits at most `borrowTimeout`. A connection that fails a validity check on return is
  * discarded, so a broken socket never poisons the pool.
  */
final class BoundedConnectionPool(
    settings: PostgresSettings,
    borrowTimeout: FiniteDuration = 10.seconds
) extends AutoCloseable {

  private val idle = new ArrayBlockingQueue[Connection](settings.maxConnections)
  private val created = new AtomicInteger(0)
  private val closed = new java.util.concurrent.atomic.AtomicBoolean(false)

  def withConnection[A](
      operation: String
  )(body: Connection => Either[MetadataError, A]): Either[MetadataError, A] =
    borrow(operation).flatMap { connection =>
      val result =
        try body(connection)
        catch {
          case sql: SQLException =>
            Left(MetadataError.PersistenceFailed(operation, sqlDetail(sql)))
        }
      release(connection)
      result
    }

  override def close(): Unit =
    if (closed.compareAndSet(false, true)) {
      var connection = idle.poll()
      while (connection != null) {
        closeQuietly(connection)
        connection = idle.poll()
      }
    }

  private def borrow(operation: String): Either[MetadataError, Connection] = {
    if (closed.get()) {
      Left(MetadataError.PersistenceFailed(operation, "connection pool is closed"))
    } else {
      // Reuse an idle connection when one exists; otherwise grow while below the cap.
      Option(idle.poll()) match {
        case Some(connection) => Right(connection)
        case None =>
          if (tryReserveSlot()) {
            try Right(open())
            catch {
              case sql: SQLException =>
                created.decrementAndGet()
                Left(MetadataError.PersistenceFailed(operation, sqlDetail(sql)))
            }
          } else {
            try {
              Option(idle.poll(borrowTimeout.toMillis, TimeUnit.MILLISECONDS)) match {
                case Some(connection) => Right(connection)
                case None             => Left(MetadataError.PoolExhausted(operation, borrowTimeout))
              }
            } catch {
              case _: InterruptedException =>
                Thread.currentThread().interrupt()
                Left(
                  MetadataError.PersistenceFailed(
                    operation,
                    "interrupted while waiting for a connection"
                  )
                )
            }
          }
      }
    }
  }

  private def release(connection: Connection): Unit =
    if (closed.get()) closeQuietly(connection)
    else if (!isValid(connection)) {
      closeQuietly(connection)
      created.decrementAndGet()
    } else if (!idle.offer(connection)) {
      closeQuietly(connection)
      created.decrementAndGet()
    }

  /** Reserve one slot below the cap atomically, so concurrent borrowers cannot overshoot it. */
  private def tryReserveSlot(): Boolean = {
    var current = created.get()
    var reserved = false
    while (!reserved && current < settings.maxConnections) {
      if (created.compareAndSet(current, current + 1)) reserved = true
      else current = created.get()
    }
    reserved
  }

  private def open(): Connection = {
    val properties = new Properties()
    properties.setProperty("user", settings.user)
    properties.setProperty("password", settings.password)
    properties.setProperty("connectTimeout", settings.connectTimeout.toSeconds.max(1L).toString)
    properties.setProperty("socketTimeout", settings.socketTimeout.toSeconds.max(1L).toString)
    properties.setProperty("ApplicationName", "lakeindex")
    DriverManager.getConnection(settings.jdbcUrl, properties)
  }

  private def isValid(connection: Connection): Boolean =
    try !connection.isClosed && connection.isValid(1)
    catch { case _: SQLException => false }

  private def closeQuietly(connection: Connection): Unit =
    try connection.close()
    catch { case _: SQLException => () }

  private def sqlDetail(sql: SQLException): String = {
    val state = Option(sql.getSQLState).map(state => s"SQLSTATE $state: ").getOrElse("")
    state + Option(sql.getMessage).getOrElse(sql.getClass.getSimpleName)
  }
}
