// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import java.time.Instant

import scala.concurrent.duration._

/** Expected telemetry failures. Infrastructure exceptions stay exceptions at the IO boundary. */
sealed trait TelemetryError extends Product with Serializable {
  def detail: String
}

object TelemetryError {

  /** The request body is not a query event LakeIndex can understand. */
  final case class MalformedEvent(detail: String) extends TelemetryError

  /** The event is well formed but of a kind LakeIndex does not persist. */
  final case class UnsupportedEvent(detail: String) extends TelemetryError

  /** The bounded queue is full; the caller should retry later. */
  final case class QueueFull(capacity: Int) extends TelemetryError {
    override def detail: String = s"telemetry queue is full (capacity $capacity)"
  }

  /** The sink could not persist a batch. */
  final case class PersistenceFailed(operation: String, detail: String) extends TelemetryError

  /** The receiver could not bind its listening address. */
  final case class BindFailed(host: String, port: Int, detail: String) extends TelemetryError

  /** Receiver configuration is invalid. Every problem is collected. */
  final case class ConfigurationError(problems: Vector[String]) extends TelemetryError {
    override def detail: String = problems.mkString("; ")
  }
}

/** A decoded Trino event. Only completed events produce a persisted observation. */
sealed trait DecodedEvent extends Product with Serializable

object DecodedEvent {
  final case class Completed(observation: QueryObservation) extends DecodedEvent
  final case class Created(queryId: String) extends DecodedEvent
  final case class Ignored(kind: String, queryId: Option[String]) extends DecodedEvent
}

/** Destination for decoded observations.
  *
  * The receiver never writes to a database itself. Tests use an in-memory sink; the control plane
  * binds this interface to the PostgreSQL DAO.
  */
trait TelemetrySink {

  /** Persist a batch. Implementations must make duplicate event IDs a no-op. Returns the number of
    * newly inserted observations.
    */
  def persist(observations: Vector[QueryObservation]): Either[TelemetryError, Int]

  /** Enforce the retention setting. Returns the number of deleted events. */
  def deleteOlderThan(cutoff: Instant): Either[TelemetryError, Int]
}

/** Receiver counters. They are cumulative for the receiver's lifetime. */
final case class ReceiverStats(
    accepted: Long,
    duplicates: Long,
    malformed: Long,
    queueFull: Long,
    ignored: Long,
    persisted: Long,
    persistenceFailures: Long,
    dropped: Long,
    queueDepth: Int
)

/** Receiver and retention configuration.
  *
  * Defaults are deliberately conservative for the 24 GB local profile: one bounded queue, a small
  * HTTP pool and a single persistence worker.
  */
final case class TelemetrySettings(
    host: String,
    port: Int,
    path: String,
    queueCapacity: Int,
    httpThreads: Int,
    batchSize: Int,
    maxEventBytes: Int,
    dedupCapacity: Int,
    retention: FiniteDuration,
    retentionSweepInterval: FiniteDuration
)

object TelemetrySettings {

  val defaultPort = 8091
  val defaultPath = "/api/events"

  def fromEnv(env: String => Option[String]): Either[TelemetryError, TelemetrySettings] = {
    val problems = Vector.newBuilder[String]

    def lookup(key: String): Option[String] =
      try Option(env(key)).flatten.map(_.trim).filter(_.nonEmpty)
      catch { case _: NoSuchElementException => None }

    def text(key: String, default: String): String = lookup(key).getOrElse(default)

    def int(key: String, default: Int, minimum: Int, maximum: Int): Int =
      lookup(key) match {
        case None => default
        case Some(raw) =>
          raw.toIntOption match {
            case Some(value) if value >= minimum && value <= maximum => value
            case _ =>
              problems += s"$key must be an integer in [$minimum, $maximum] (was '$raw')"
              default
          }
      }

    val host = text("LAKEINDEX_TELEMETRY_HOST", "0.0.0.0")
    val port = int("LAKEINDEX_TELEMETRY_PORT", defaultPort, 0, 65535)
    val path = text("LAKEINDEX_TELEMETRY_PATH", defaultPath)
    if (!path.startsWith("/")) problems += "LAKEINDEX_TELEMETRY_PATH must start with '/'"

    val queueCapacity = int("LAKEINDEX_TELEMETRY_QUEUE_CAPACITY", 10000, 1, 1000000)
    val httpThreads = int("LAKEINDEX_TELEMETRY_HTTP_THREADS", 4, 1, 64)
    val batchSize = int("LAKEINDEX_TELEMETRY_BATCH_SIZE", 50, 1, 10000)
    val maxEventBytes =
      int("LAKEINDEX_TELEMETRY_MAX_EVENT_BYTES", 16 * 1024 * 1024, 1024, 256 * 1024 * 1024)
    val dedupCapacity = int("LAKEINDEX_TELEMETRY_DEDUP_CAPACITY", 100000, 0, 10000000)
    val retentionDays = int("LAKEINDEX_TELEMETRY_RETENTION_DAYS", 30, 1, 3650)
    val sweepSeconds = int("LAKEINDEX_TELEMETRY_SWEEP_SECONDS", 3600, 1, 86400)

    val collected = problems.result()
    if (collected.nonEmpty) Left(TelemetryError.ConfigurationError(collected))
    else
      Right(
        TelemetrySettings(
          host = host,
          port = port,
          path = path,
          queueCapacity = queueCapacity,
          httpThreads = httpThreads,
          batchSize = batchSize,
          maxEventBytes = maxEventBytes,
          dedupCapacity = dedupCapacity,
          retention = retentionDays.days,
          retentionSweepInterval = sweepSeconds.seconds
        )
      )
  }
}
