// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.persistence

import java.sql.{Connection, PreparedStatement, ResultSet, SQLException, Types, Timestamp}
import java.time.Instant

import lakeindex.index.IndexType
import lakeindex.model.{DataFileId, FieldId, SnapshotId, TableUuid}

/** One immutable sidecar artifact row. */
final case class IndexArtifactRecord(
    tableUuid: TableUuid,
    fileId: DataFileId,
    fileSizeBytes: Long,
    fieldId: FieldId,
    indexType: IndexType,
    formatVersion: Int,
    builderVersion: Int,
    artifactPath: String,
    artifactBytes: Long,
    artifactCrc32c: Long,
    rowCount: Long
)

/** One data file of an inventory snapshot plus every registered artifact for it. */
final case class SnapshotFileArtifact(
    filePath: DataFileId,
    fileSizeBytes: Long,
    recordCount: Long,
    artifacts: Vector[IndexArtifactRecord]
)

final case class IndexIngestState(
    tableUuid: TableUuid,
    lastSnapshotId: Option[SnapshotId],
    lastIngestedAt: Instant,
    filesConsidered: Long,
    filesIndexed: Long,
    filesFailed: Long,
    artifactsWritten: Long,
    bytesRead: Long
)

final case class IndexStatusRow(
    namespace: String,
    tableName: String,
    indexType: String,
    artifacts: Long,
    artifactBytes: Long
)

/** Persistence for the derived sidecar index registry (ARCHITECTURE §4.4, §6.7).
  *
  * All writes are idempotent inserts; artifacts are immutable and keyed by the full identity. This
  * is LakeIndex operational state only: Iceberg stays authoritative and a missing or stale row
  * simply means a lookup falls back to a normal scan.
  */
final case class IndexIngestSummary(
    tableUuid: TableUuid,
    namespace: String,
    tableName: String,
    lastSnapshotId: Option[SnapshotId],
    lastIngestedAt: Instant,
    filesConsidered: Long,
    filesIndexed: Long,
    filesFailed: Long,
    artifactsWritten: Long,
    bytesRead: Long
)

/** Read-only registry status surface used by the HTTP service. */
trait IndexStatusSource {
  def status(namespace: Option[String]): Either[MetadataError, Vector[IndexStatusRow]]

  /** Freshness summary; default empty for lightweight test surfaces. */
  def ingestStatus(namespace: Option[String]): Either[MetadataError, Vector[IndexIngestSummary]] =
    Right(Vector.empty)
}

final class IndexRegistryDao(pool: BoundedConnectionPool) extends IndexStatusSource {

  def registerArtifacts(records: Vector[IndexArtifactRecord]): Either[MetadataError, Int] =
    if (records.isEmpty) Right(0)
    else
      pool.withConnection("registerIndexArtifacts") { connection =>
        val operation = "registerIndexArtifacts"
        val previousAutoCommit = connection.getAutoCommit
        connection.setAutoCommit(false)
        val sql =
          """INSERT INTO index_artifacts (
            |  table_uuid, file_path, file_size_bytes, field_id, index_type, format_version,
            |  builder_version, artifact_path, artifact_bytes, artifact_crc32c, row_count
            |) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            |ON CONFLICT (
            |  table_uuid, file_path, field_id, index_type, format_version, builder_version
            |) DO NOTHING""".stripMargin
        val statement = connection.prepareStatement(sql)
        try {
          var inserted = 0
          records.foreach { record =>
            statement.setObject(1, record.tableUuid.value)
            statement.setString(2, record.fileId.value)
            statement.setLong(3, record.fileSizeBytes)
            statement.setInt(4, record.fieldId.value)
            statement.setString(5, record.indexType.name)
            statement.setInt(6, record.formatVersion)
            statement.setInt(7, record.builderVersion)
            statement.setString(8, record.artifactPath)
            statement.setLong(9, record.artifactBytes)
            statement.setLong(10, record.artifactCrc32c)
            statement.setLong(11, record.rowCount)
            inserted += statement.executeUpdate()
          }
          connection.commit()
          Right(inserted)
        } catch {
          case sqlFailure: SQLException =>
            try connection.rollback()
            catch { case _: SQLException => () }
            Left(MetadataError.PersistenceFailed(operation, sqlDetail(sqlFailure)))
        } finally {
          statement.close()
          connection.setAutoCommit(previousAutoCommit)
        }
      }

  def listArtifacts(tableUuid: TableUuid): Either[MetadataError, Vector[IndexArtifactRecord]] =
    pool.withConnection("listIndexArtifacts") { connection =>
      query(
        connection,
        """SELECT file_path, file_size_bytes, field_id, index_type, format_version,
          |       builder_version, artifact_path, artifact_bytes, artifact_crc32c, row_count
          |FROM index_artifacts
          |WHERE table_uuid = ?
          |ORDER BY file_path, field_id, index_type, format_version, builder_version""".stripMargin,
        s"listIndexArtifacts ${tableUuid.value}",
        statement => statement.setObject(1, tableUuid.value)
      ) { result =>
        val builder = Vector.newBuilder[IndexArtifactRecord]
        while (result.next()) builder += readArtifact(result, tableUuid, offset = 1)
        builder.result()
      }
    }

  /** Coverage for one inventory snapshot. `None` means the inventory has no walked membership for
    * this snapshot (unknown, or a branch/tag/time-travel snapshot); the caller resolves membership
    * through the catalog and builds file rows from immutable registry artifacts.
    */
  def coverageForSnapshot(
      tableUuid: TableUuid,
      snapshotId: SnapshotId
  ): Either[MetadataError, Option[Vector[SnapshotFileArtifact]]] =
    pool.withConnection("indexCoverage") { connection =>
      for {
        exists <- query(
          connection,
          "SELECT 1 FROM iceberg_snapshots WHERE table_uuid = ? AND snapshot_id = ?",
          s"snapshotExists ${tableUuid.value}",
          statement => {
            statement.setObject(1, tableUuid.value)
            statement.setLong(2, snapshotId.value)
          }
        )(result => result.next())
        coverage <-
          if (!exists) Right(None: Option[Vector[SnapshotFileArtifact]])
          else
            query(
              connection,
              """SELECT sf.file_path, f.size_bytes, f.record_count,
                |       a.field_id, a.index_type, a.format_version, a.builder_version,
                |       a.artifact_path, a.artifact_bytes, a.artifact_crc32c, a.row_count
                |FROM iceberg_snapshot_files sf
                |JOIN iceberg_files f
                |  ON f.table_uuid = sf.table_uuid AND f.file_path = sf.file_path
                |LEFT JOIN index_artifacts a
                |  ON a.table_uuid = sf.table_uuid AND a.file_path = sf.file_path
                |WHERE sf.table_uuid = ? AND sf.snapshot_id = ? AND sf.content = 0
                |ORDER BY sf.file_path, a.field_id, a.index_type, a.format_version, a.builder_version""".stripMargin,
              s"indexCoverage ${tableUuid.value}",
              statement => {
                statement.setObject(1, tableUuid.value)
                statement.setLong(2, snapshotId.value)
              }
            ) { result =>
              val files = scala.collection.mutable.LinkedHashMap.empty[
                String,
                (Long, Long, scala.collection.mutable.ArrayBuffer[IndexArtifactRecord])
              ]
              while (result.next()) {
                val path = result.getString(1)
                val sizeBytes = result.getLong(2)
                val recordCount = result.getLong(3)
                val entry = files.getOrElseUpdate(
                  path,
                  (sizeBytes, recordCount, scala.collection.mutable.ArrayBuffer.empty)
                )
                val fieldId = result.getObject(4)
                if (fieldId != null) {
                  val typeName = result.getString(5)
                  val indexType = IndexType.fromName(typeName).getOrElse {
                    throw new IllegalStateException(s"unknown index type '$typeName' in registry")
                  }
                  entry._3 += IndexArtifactRecord(
                    tableUuid = tableUuid,
                    fileId = DataFileId(path),
                    fileSizeBytes = sizeBytes,
                    fieldId = FieldId(result.getInt(4)),
                    indexType = indexType,
                    formatVersion = result.getInt(6),
                    builderVersion = result.getInt(7),
                    artifactPath = result.getString(8),
                    artifactBytes = result.getLong(9),
                    artifactCrc32c = result.getLong(10),
                    rowCount = result.getLong(11)
                  )
                }
              }
              val fileRows = files.toVector.map {
                case (path, (sizeBytes, recordCount, artifacts)) =>
                  SnapshotFileArtifact(
                    DataFileId(path),
                    sizeBytes,
                    recordCount,
                    artifacts.toVector
                  )
              }
              if (fileRows.isEmpty) None else Some(fileRows)
            }
      } yield coverage
    }

  def recordIngest(state: IndexIngestState): Either[MetadataError, Unit] =
    pool.withConnection("recordIndexIngest") { connection =>
      update(
        connection,
        """INSERT INTO index_ingest_state (
          |  table_uuid, last_snapshot_id, last_ingested_at, files_considered, files_indexed,
          |  files_failed, artifacts_written, bytes_read
          |) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
          |ON CONFLICT (table_uuid) DO UPDATE SET
          |  last_snapshot_id = EXCLUDED.last_snapshot_id,
          |  last_ingested_at = EXCLUDED.last_ingested_at,
          |  files_considered = EXCLUDED.files_considered,
          |  files_indexed = EXCLUDED.files_indexed,
          |  files_failed = EXCLUDED.files_failed,
          |  artifacts_written = EXCLUDED.artifacts_written,
          |  bytes_read = EXCLUDED.bytes_read""".stripMargin,
        s"recordIndexIngest ${state.tableUuid.value}",
        statement => {
          statement.setObject(1, state.tableUuid.value)
          setOptionalLong(statement, 2, state.lastSnapshotId.map(_.value))
          statement.setTimestamp(3, Timestamp.from(state.lastIngestedAt))
          statement.setLong(4, state.filesConsidered)
          statement.setLong(5, state.filesIndexed)
          statement.setLong(6, state.filesFailed)
          statement.setLong(7, state.artifactsWritten)
          statement.setLong(8, state.bytesRead)
        }
      )
    }

  def readIngestState(tableUuid: TableUuid): Either[MetadataError, Option[IndexIngestState]] =
    pool.withConnection("readIndexIngestState") { connection =>
      query(
        connection,
        """SELECT last_snapshot_id, last_ingested_at, files_considered, files_indexed,
          |       files_failed, artifacts_written, bytes_read
          |FROM index_ingest_state WHERE table_uuid = ?""".stripMargin,
        s"readIndexIngestState ${tableUuid.value}",
        statement => statement.setObject(1, tableUuid.value)
      ) { result =>
        if (result.next())
          Some(
            IndexIngestState(
              tableUuid = tableUuid,
              lastSnapshotId = optionalLong(result, 1).map(SnapshotId.apply),
              lastIngestedAt = result.getTimestamp(2).toInstant,
              filesConsidered = result.getLong(3),
              filesIndexed = result.getLong(4),
              filesFailed = result.getLong(5),
              artifactsWritten = result.getLong(6),
              bytesRead = result.getLong(7)
            )
          )
        else None
      }
    }

  def status(namespace: Option[String]): Either[MetadataError, Vector[IndexStatusRow]] =
    pool.withConnection("indexStatus") { connection =>
      val where = namespace.map(_ => "WHERE t.namespace = ?").getOrElse("")
      query(
        connection,
        s"""SELECT COALESCE(t.namespace, '(unknown)') AS ns,
           |       COALESCE(t.table_name, a.table_uuid::text) AS tbl,
           |       a.index_type, count(*), COALESCE(sum(a.artifact_bytes), 0)
           |FROM index_artifacts a
           |LEFT JOIN iceberg_tables t ON t.table_uuid = a.table_uuid
           |$where
           |GROUP BY 1, 2, 3
           |ORDER BY 1, 2, 3""".stripMargin,
        "indexStatus",
        statement => namespace.foreach(value => statement.setString(1, value))
      ) { result =>
        val builder = Vector.newBuilder[IndexStatusRow]
        while (result.next()) {
          builder += IndexStatusRow(
            namespace = result.getString(1),
            tableName = result.getString(2),
            indexType = result.getString(3),
            artifacts = result.getLong(4),
            artifactBytes = result.getLong(5)
          )
        }
        builder.result()
      }
    }

  override def ingestStatus(
      namespace: Option[String]
  ): Either[MetadataError, Vector[IndexIngestSummary]] =
    pool.withConnection("ingestStatus") { connection =>
      val where = namespace.map(_ => "WHERE t.namespace = ?").getOrElse("")
      query(
        connection,
        s"""SELECT i.table_uuid, COALESCE(t.namespace, '(unknown)') AS ns,
           |       COALESCE(t.table_name, i.table_uuid::text) AS tbl,
           |       i.last_snapshot_id, i.last_ingested_at, i.files_considered, i.files_indexed,
           |       i.files_failed, i.artifacts_written, i.bytes_read
           |FROM index_ingest_state i
           |LEFT JOIN iceberg_tables t ON t.table_uuid = i.table_uuid
           |$where
           |ORDER BY 2, 3, i.table_uuid""".stripMargin,
        "ingestStatus",
        statement => namespace.foreach(value => statement.setString(1, value))
      ) { result =>
        val builder = Vector.newBuilder[IndexIngestSummary]
        while (result.next()) {
          builder += IndexIngestSummary(
            tableUuid = TableUuid(result.getObject(1, classOf[java.util.UUID])),
            namespace = result.getString(2),
            tableName = result.getString(3),
            lastSnapshotId = optionalLong(result, 4).map(SnapshotId.apply),
            lastIngestedAt = result.getTimestamp(5).toInstant,
            filesConsidered = result.getLong(6),
            filesIndexed = result.getLong(7),
            filesFailed = result.getLong(8),
            artifactsWritten = result.getLong(9),
            bytesRead = result.getLong(10)
          )
        }
        builder.result()
      }
    }

  private def readArtifact(
      result: ResultSet,
      tableUuid: TableUuid,
      offset: Int
  ): IndexArtifactRecord = {
    val filePath = result.getString(offset)
    val typeName = result.getString(offset + 3)
    val indexType = IndexType.fromName(typeName).getOrElse {
      throw new IllegalStateException(s"unknown index type '$typeName' in registry")
    }
    IndexArtifactRecord(
      tableUuid = tableUuid,
      fileId = DataFileId(filePath),
      fileSizeBytes = result.getLong(offset + 1),
      fieldId = FieldId(result.getInt(offset + 2)),
      indexType = indexType,
      formatVersion = result.getInt(offset + 4),
      builderVersion = result.getInt(offset + 5),
      artifactPath = result.getString(offset + 6),
      artifactBytes = result.getLong(offset + 7),
      artifactCrc32c = result.getLong(offset + 8),
      rowCount = result.getLong(offset + 9)
    )
  }

  private def query[A](
      connection: Connection,
      sql: String,
      operation: String,
      bind: PreparedStatement => Unit
  )(read: ResultSet => A): Either[MetadataError, A] = {
    val statement = connection.prepareStatement(sql)
    try {
      bind(statement)
      val result = statement.executeQuery()
      try Right(read(result))
      finally result.close()
    } catch {
      case sqlFailure: SQLException =>
        Left(MetadataError.PersistenceFailed(operation, sqlDetail(sqlFailure)))
    } finally statement.close()
  }

  private def update(
      connection: Connection,
      sql: String,
      operation: String,
      bind: PreparedStatement => Unit
  ): Either[MetadataError, Unit] = {
    val statement = connection.prepareStatement(sql)
    try {
      bind(statement)
      statement.execute()
      Right(())
    } catch {
      case sqlFailure: SQLException =>
        Left(MetadataError.PersistenceFailed(operation, sqlDetail(sqlFailure)))
    } finally statement.close()
  }

  private def setOptionalLong(statement: PreparedStatement, index: Int, value: Option[Long]): Unit =
    value match {
      case Some(number) => statement.setLong(index, number)
      case None         => statement.setNull(index, Types.BIGINT)
    }

  private def optionalLong(result: ResultSet, index: Int): Option[Long] = {
    val value = result.getLong(index)
    if (result.wasNull()) None else Some(value)
  }

  private def sqlDetail(sql: SQLException): String = {
    val state = Option(sql.getSQLState).map(state => s"SQLSTATE $state: ").getOrElse("")
    state + Option(sql.getMessage).getOrElse(sql.getClass.getSimpleName)
  }
}
