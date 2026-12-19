// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.persistence

import java.sql.{PreparedStatement, SQLException, Types, Timestamp}
import java.time.Instant

import lakeindex.model.{SnapshotId, TableUuid}

/** One completed lookup/synopsis probe observation.
  *
  * `predicateShape`/`predicateHash` contain no literal values; `probeId`/`sessionId` are bounded
  * labels. The lookup service never stores raw predicates in this table.
  */
final case class LookupProbeEvent(
    tableUuid: Option[TableUuid],
    tableRef: String,
    snapshotId: SnapshotId,
    probeId: Option[String],
    sessionId: Option[String],
    probePhase: Option[String],
    probeIntent: Option[String],
    predicateShape: String,
    predicateHash: String,
    requestedFields: Vector[Int],
    outcome: String,
    errorCode: Option[String],
    totalFiles: Option[Int],
    indexedFiles: Option[Int],
    fallbackFiles: Option[Int],
    prunedFiles: Option[Int],
    truncated: Option[Boolean],
    cacheHit: Boolean,
    latencyMicros: Long,
    observedAt: Instant
)

trait LookupTelemetrySink {
  def record(event: LookupProbeEvent): Either[MetadataError, Unit]
}

final class LookupTelemetryDao(pool: BoundedConnectionPool) extends LookupTelemetrySink {

  override def record(event: LookupProbeEvent): Either[MetadataError, Unit] =
    pool.withConnection("recordLookupProbeEvent") { connection =>
      val statement = connection.prepareStatement(
        """INSERT INTO lookup_probe_events (
          |  table_uuid, table_ref, snapshot_id, probe_id, session_id, probe_phase, probe_intent,
          |  predicate_shape, predicate_hash, requested_fields, outcome, error_code,
          |  total_files, indexed_files, fallback_files, pruned_files, truncated, cache_hit,
          |  latency_micros, observed_at
          |) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin
      )
      try {
        setOptionalUuid(statement, 1, event.tableUuid)
        statement.setString(2, event.tableRef)
        statement.setLong(3, event.snapshotId.value)
        setOptionalString(statement, 4, event.probeId)
        setOptionalString(statement, 5, event.sessionId)
        setOptionalString(statement, 6, event.probePhase)
        setOptionalString(statement, 7, event.probeIntent)
        statement.setString(8, event.predicateShape)
        statement.setString(9, event.predicateHash)
        statement.setString(10, event.requestedFields.sorted.mkString(","))
        statement.setString(11, event.outcome)
        setOptionalString(statement, 12, event.errorCode)
        setOptionalInt(statement, 13, event.totalFiles)
        setOptionalInt(statement, 14, event.indexedFiles)
        setOptionalInt(statement, 15, event.fallbackFiles)
        setOptionalInt(statement, 16, event.prunedFiles)
        event.truncated match {
          case Some(value) => statement.setBoolean(17, value)
          case None        => statement.setNull(17, Types.BOOLEAN)
        }
        statement.setBoolean(18, event.cacheHit)
        statement.setLong(19, event.latencyMicros)
        statement.setTimestamp(20, Timestamp.from(event.observedAt))
        statement.executeUpdate()
        Right(())
      } catch {
        case sql: SQLException =>
          Left(MetadataError.PersistenceFailed("recordLookupProbeEvent", sqlDetail(sql)))
      } finally statement.close()
    }

  def countEventsForSnapshot(
      tableUuid: TableUuid,
      snapshotId: SnapshotId
  ): Either[MetadataError, Long] =
    pool.withConnection("countLookupProbeEvents") { connection =>
      val statement = connection.prepareStatement(
        """SELECT count(*) FROM lookup_probe_events
          |WHERE table_uuid = ? AND snapshot_id = ?""".stripMargin
      )
      try {
        statement.setObject(1, tableUuid.value)
        statement.setLong(2, snapshotId.value)
        val result = statement.executeQuery()
        try Right(if (result.next()) result.getLong(1) else 0L)
        finally result.close()
      } catch {
        case sql: SQLException =>
          Left(MetadataError.PersistenceFailed("countLookupProbeEvents", sqlDetail(sql)))
      } finally statement.close()
    }

  private def setOptionalUuid(
      statement: PreparedStatement,
      index: Int,
      value: Option[TableUuid]
  ): Unit =
    value match {
      case Some(uuid) => statement.setObject(index, uuid.value)
      case None       => statement.setNull(index, Types.OTHER)
    }

  private def setOptionalString(
      statement: PreparedStatement,
      index: Int,
      value: Option[String]
  ): Unit =
    value match {
      case Some(text) => statement.setString(index, text)
      case None       => statement.setNull(index, Types.VARCHAR)
    }

  private def setOptionalInt(
      statement: PreparedStatement,
      index: Int,
      value: Option[Int]
  ): Unit =
    value match {
      case Some(number) => statement.setInt(index, number)
      case None         => statement.setNull(index, Types.INTEGER)
    }

  private def sqlDetail(sql: SQLException): String = {
    val state = Option(sql.getSQLState).map(value => s"SQLSTATE $value: ").getOrElse("")
    state + Option(sql.getMessage).getOrElse(sql.getClass.getSimpleName)
  }
}
