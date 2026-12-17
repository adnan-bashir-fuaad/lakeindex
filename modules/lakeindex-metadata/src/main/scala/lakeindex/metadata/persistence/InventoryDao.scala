// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.persistence

import java.sql.{Connection, PreparedStatement, SQLException, Types}
import java.time.Instant

import lakeindex.catalog.{
  FieldInfo,
  FileMembership,
  PartitionSpecField,
  PartitionSpecInfo,
  SchemaInfo,
  SortFieldInfo,
  SortOrderInfo,
  TableInfo
}
import lakeindex.model._

/** One physical file as seen from a snapshot membership. */
final case class FileKey(path: String, content: FileContent)

/** Read-only inventory snapshot for the advisor.
  *
  * This is intentionally a dumb row: the advisor decides what the metadata means. `dataFiles` and
  * `deleteFiles` are separated so a plan can fail closed when delete semantics are present.
  */
final case class TableInventoryRow(
    tableUuid: TableUuid,
    namespace: String,
    tableName: String,
    currentSnapshotId: Option[SnapshotId],
    currentSchemaId: SchemaId,
    currentSchema: Option[SchemaInfo],
    sortOrders: Vector[SortOrderInfo],
    defaultSortOrderId: SortOrderId,
    dataFiles: Vector[DataFileRecord],
    deleteFiles: Vector[DataFileRecord]
)

private[persistence] final case class InventoryTableBase(
    tableUuid: TableUuid,
    namespace: String,
    tableName: String,
    currentSnapshotId: Option[SnapshotId],
    currentSchemaId: SchemaId,
    defaultSortOrderId: SortOrderId
)

private[persistence] final case class InventoryFileRow(
    tableUuid: TableUuid,
    path: String,
    content: Short,
    format: String,
    sizeBytes: Long,
    recordCount: Long,
    partitionSpecId: Int,
    sequenceNumber: Option[Long],
    sortOrderId: Option[Int]
)

/** The last completed scan for a table. */
final case class CheckpointRow(
    tableUuid: TableUuid,
    scanSequence: Long,
    lastSnapshotId: Option[SnapshotId],
    dataFileCount: Long,
    deleteFileCount: Long,
    dataBytes: Long,
    deleteBytes: Long
)

final case class CheckpointWrite(
    lastSnapshotId: Option[SnapshotId],
    startedAt: Instant,
    finishedAt: Instant,
    durationMillis: Long,
    metadataBytesRead: Long,
    dataFileCount: Long,
    deleteFileCount: Long,
    dataBytes: Long,
    deleteBytes: Long,
    filesAdded: Long,
    filesRemoved: Long
)

/** Everything one table scan persists, applied in a single transaction. */
final case class TableScanWrite(
    catalogName: String,
    info: TableInfo,
    snapshotRecords: Vector[SnapshotRecord],
    membership: FileMembership,
    checkpoint: CheckpointWrite
)

/** Persistence for the logical-plane inventory.
  *
  * All writes are idempotent upserts inside one transaction per table, guarded by a
  * transaction-scoped advisory lock on the table UUID so two syncs cannot interleave. Writes are
  * never retried: a failed transaction leaves the previous state intact.
  */
final class InventoryDao(pool: BoundedConnectionPool) {

  private val contentCodes: Map[FileContent, Short] = Map(
    FileContent.Data -> 0.toShort,
    FileContent.PositionDelete -> 1.toShort,
    FileContent.EqualityDelete -> 2.toShort
  )
  private val contentByCode: Map[Short, FileContent] = contentCodes.map { case (k, v) => v -> k }

  private def formatName(format: FileFormat): String =
    format match {
      case FileFormat.Parquet => "parquet"
      case FileFormat.Orc     => "orc"
      case FileFormat.Avro    => "avro"
    }

  private val formatByCode: Map[String, FileFormat] = Map(
    "parquet" -> FileFormat.Parquet,
    "orc" -> FileFormat.Orc,
    "avro" -> FileFormat.Avro
  )

  def readCheckpoint(tableUuid: TableUuid): Either[MetadataError, Option[CheckpointRow]] =
    pool.withConnection(s"readCheckpoint ${tableUuid.value}")(readCheckpoint(_, tableUuid))

  def persistedSnapshotIds(tableUuid: TableUuid): Either[MetadataError, Set[SnapshotId]] =
    pool.withConnection(s"persistedSnapshotIds ${tableUuid.value}") { connection =>
      query(
        connection,
        "SELECT snapshot_id FROM iceberg_snapshots WHERE table_uuid = ?",
        s"persistedSnapshotIds ${tableUuid.value}",
        statement => statement.setObject(1, tableUuid.value)
      ) { result =>
        val builder = Set.newBuilder[SnapshotId]
        while (result.next()) builder += SnapshotId(result.getLong(1))
        builder.result()
      }
    }

  def membershipOf(
      tableUuid: TableUuid,
      snapshotId: SnapshotId
  ): Either[MetadataError, Vector[FileKey]] =
    pool.withConnection(s"membershipOf ${tableUuid.value}/${snapshotId.value}") { connection =>
      query(
        connection,
        "SELECT file_path, content FROM iceberg_snapshot_files WHERE table_uuid = ? AND snapshot_id = ?",
        s"membershipOf ${tableUuid.value}/${snapshotId.value}",
        statement => {
          statement.setObject(1, tableUuid.value)
          statement.setLong(2, snapshotId.value)
        }
      ) { result =>
        val builder = Vector.newBuilder[FileKey]
        while (result.next()) {
          builder += FileKey(result.getString(1), contentByCode(result.getShort(2)))
        }
        builder.result()
      }
    }

  /** Read the current-snapshot inventory for the advisor.
    *
    * Only current-snapshot membership is returned; stale snapshots never contribute candidates.
    * Data and delete files stay separate so the advisor can fail closed on delete semantics.
    */
  def readTableInventories(
      namespace: Option[String]
  ): Either[MetadataError, Vector[TableInventoryRow]] =
    pool.withConnection("readTableInventories") { connection =>
      val operation = "readTableInventories"
      val where = if (namespace.isDefined) "WHERE t.namespace = ?" else ""
      val sql =
        s"""SELECT t.table_uuid, t.namespace, t.table_name, t.current_snapshot_id,
           |       t.current_schema_id, t.default_sort_order_id
           |FROM iceberg_tables t
           |$where
           |ORDER BY t.namespace, t.table_name, t.table_uuid""".stripMargin

      for {
        bases <- query(
          connection,
          sql,
          operation,
          statement => namespace.foreach(value => statement.setString(1, value))
        ) { result =>
          val builder = Vector.newBuilder[InventoryTableBase]
          while (result.next()) {
            builder += InventoryTableBase(
              tableUuid = TableUuid(result.getObject(1, classOf[java.util.UUID])),
              namespace = result.getString(2),
              tableName = result.getString(3),
              currentSnapshotId = optionalLong(result, 4).map(SnapshotId.apply),
              currentSchemaId = SchemaId(result.getInt(5)),
              defaultSortOrderId = SortOrderId(result.getInt(6))
            )
          }
          builder.result()
        }
        ids = bases.map(_.tableUuid)
        schemas <-
          if (ids.isEmpty) Right(Map.empty[TableUuid, Vector[SchemaInfo]])
          else readSchemas(connection, ids, operation)
        sortOrders <-
          if (ids.isEmpty) Right(Map.empty[TableUuid, Vector[SortOrderInfo]])
          else readSortOrders(connection, ids, operation)
        files <-
          if (ids.isEmpty) Right(Vector.empty[InventoryFileRow])
          else readFileRows(connection, ids, operation)
        partitionValues <-
          if (ids.isEmpty) Right(Map.empty[(TableUuid, String), Map[FieldId, String]])
          else readPartitionValues(connection, ids, operation)
        metrics <-
          if (ids.isEmpty) Right(Map.empty[(TableUuid, String), Map[FieldId, ColumnMetrics]])
          else readFileMetrics(connection, ids, operation)
        rows <- assembleInventories(
          bases,
          schemas,
          sortOrders,
          files,
          partitionValues,
          metrics,
          operation
        )
      } yield rows
    }

  def applyScan(write: TableScanWrite): Either[MetadataError, Unit] =
    pool.withConnection(s"applyScan ${write.info.ref.qualified}") { connection =>
      val operation = s"applyScan ${write.info.ref.qualified}"
      val previousAutoCommit = connection.getAutoCommit
      connection.setAutoCommit(false)
      try {
        val result =
          for {
            _ <- lockTable(connection, write.info.tableUuid, operation)
            _ <- upsertTable(connection, write, operation)
            _ <- replaceSchemas(connection, write.info, operation)
            _ <- replacePartitionSpecs(connection, write.info, operation)
            _ <- replaceSortOrders(connection, write.info, operation)
            _ <- upsertSnapshots(connection, write.info.tableUuid, write.snapshotRecords, operation)
            _ <- upsertFiles(connection, write.info.tableUuid, write.membership, operation)
            _ <- replaceMembership(connection, write.info.tableUuid, write, operation)
            _ <- upsertCheckpoint(connection, write.info.tableUuid, write.checkpoint, operation)
          } yield ()

        result match {
          case Right(()) =>
            connection.commit()
            Right(())
          case Left(error) =>
            connection.rollback()
            Left(error)
        }
      } catch {
        case sql: SQLException =>
          try connection.rollback()
          catch { case _: SQLException => () }
          Left(MetadataError.PersistenceFailed(operation, sqlDetail(sql)))
      } finally {
        connection.setAutoCommit(previousAutoCommit)
      }
    }

  // --- statements ------------------------------------------------------------

  private def lockTable(
      connection: Connection,
      tableUuid: TableUuid,
      operation: String
  ): Either[MetadataError, Unit] =
    update(
      connection,
      "SELECT pg_advisory_xact_lock(hashtext(?))",
      operation,
      statement => statement.setString(1, tableUuid.value.toString)
    )

  private def upsertTable(
      connection: Connection,
      write: TableScanWrite,
      operation: String
  ): Either[MetadataError, Unit] = {
    val info = write.info
    update(
      connection,
      """INSERT INTO iceberg_tables (
        |  table_uuid, catalog_name, namespace, table_name, format_version, location,
        |  current_snapshot_id, current_schema_id, default_sort_order_id, last_synced_at
        |) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        |ON CONFLICT (table_uuid) DO UPDATE SET
        |  catalog_name = EXCLUDED.catalog_name,
        |  namespace = EXCLUDED.namespace,
        |  table_name = EXCLUDED.table_name,
        |  format_version = EXCLUDED.format_version,
        |  location = EXCLUDED.location,
        |  current_snapshot_id = EXCLUDED.current_snapshot_id,
        |  current_schema_id = EXCLUDED.current_schema_id,
        |  default_sort_order_id = EXCLUDED.default_sort_order_id,
        |  last_synced_at = EXCLUDED.last_synced_at""".stripMargin,
      operation,
      statement => {
        statement.setObject(1, info.tableUuid.value)
        statement.setString(2, write.catalogName)
        statement.setString(3, info.ref.namespace)
        statement.setString(4, info.ref.name)
        statement.setInt(5, info.formatVersion)
        statement.setString(6, info.location)
        setOptionalLong(statement, 7, write.checkpoint.lastSnapshotId.map(_.value))
        statement.setInt(8, info.currentSchemaId.value)
        statement.setInt(9, info.defaultSortOrderId.value)
        statement.setTimestamp(10, java.sql.Timestamp.from(write.checkpoint.finishedAt))
      }
    )
  }

  private def replaceSchemas(
      connection: Connection,
      info: TableInfo,
      operation: String
  ): Either[MetadataError, Unit] =
    for {
      _ <- update(
        connection,
        "DELETE FROM iceberg_schemas WHERE table_uuid = ?",
        operation,
        statement => statement.setObject(1, info.tableUuid.value)
      )
      _ <- batch(
        connection,
        "INSERT INTO iceberg_schemas (table_uuid, schema_id, field_id, field_name, type_string, is_optional) VALUES (?, ?, ?, ?, ?, ?)",
        operation,
        info.schemas.flatMap { schema =>
          schema.fields.map(field => (schema.schemaId, field))
        },
        (statement: PreparedStatement, row: (SchemaId, FieldInfo)) => {
          val (schemaId, field) = row
          statement.setObject(1, info.tableUuid.value)
          statement.setInt(2, schemaId.value)
          statement.setInt(3, field.fieldId.value)
          statement.setString(4, field.name)
          statement.setString(5, field.typeString)
          statement.setBoolean(6, field.optional)
        }
      )
    } yield ()

  private def replacePartitionSpecs(
      connection: Connection,
      info: TableInfo,
      operation: String
  ): Either[MetadataError, Unit] =
    for {
      _ <- update(
        connection,
        "DELETE FROM iceberg_partition_spec_fields WHERE table_uuid = ?",
        operation,
        statement => statement.setObject(1, info.tableUuid.value)
      )
      _ <- update(
        connection,
        "DELETE FROM iceberg_partition_specs WHERE table_uuid = ?",
        operation,
        statement => statement.setObject(1, info.tableUuid.value)
      )
      _ <- batch(
        connection,
        "INSERT INTO iceberg_partition_specs (table_uuid, spec_id) VALUES (?, ?)",
        operation,
        info.partitionSpecs,
        (statement: PreparedStatement, spec: PartitionSpecInfo) => {
          statement.setObject(1, info.tableUuid.value)
          statement.setInt(2, spec.specId.value)
        }
      )
      _ <- batch(
        connection,
        "INSERT INTO iceberg_partition_spec_fields (table_uuid, spec_id, field_id, source_id, field_name, transform) VALUES (?, ?, ?, ?, ?, ?)",
        operation,
        info.partitionSpecs.flatMap(spec => spec.fields.map(field => (spec.specId, field))),
        (statement: PreparedStatement, row: (PartitionSpecId, PartitionSpecField)) => {
          val (specId, field) = row
          statement.setObject(1, info.tableUuid.value)
          statement.setInt(2, specId.value)
          statement.setInt(3, field.fieldId.value)
          statement.setInt(4, field.sourceId.value)
          statement.setString(5, field.name)
          statement.setString(6, field.transform)
        }
      )
    } yield ()

  private def replaceSortOrders(
      connection: Connection,
      info: TableInfo,
      operation: String
  ): Either[MetadataError, Unit] =
    for {
      _ <- update(
        connection,
        "DELETE FROM iceberg_sort_order_fields WHERE table_uuid = ?",
        operation,
        statement => statement.setObject(1, info.tableUuid.value)
      )
      _ <- update(
        connection,
        "DELETE FROM iceberg_sort_orders WHERE table_uuid = ?",
        operation,
        statement => statement.setObject(1, info.tableUuid.value)
      )
      _ <- batch(
        connection,
        "INSERT INTO iceberg_sort_orders (table_uuid, sort_order_id) VALUES (?, ?)",
        operation,
        info.sortOrders,
        (statement: PreparedStatement, order: SortOrderInfo) => {
          statement.setObject(1, info.tableUuid.value)
          statement.setInt(2, order.sortOrderId.value)
        }
      )
      _ <- batch(
        connection,
        "INSERT INTO iceberg_sort_order_fields (table_uuid, sort_order_id, ordinal, source_id, transform, direction, null_order) VALUES (?, ?, ?, ?, ?, ?, ?)",
        operation,
        info.sortOrders.flatMap(order =>
          order.fields.zipWithIndex.map { case (field, index) => (order.sortOrderId, index, field) }
        ),
        (statement: PreparedStatement, row: (SortOrderId, Int, SortFieldInfo)) => {
          val (sortOrderId, ordinal, field) = row
          statement.setObject(1, info.tableUuid.value)
          statement.setInt(2, sortOrderId.value)
          statement.setInt(3, ordinal)
          statement.setInt(4, field.sourceId.value)
          statement.setString(5, field.transform)
          statement.setString(6, field.direction)
          statement.setString(7, field.nullOrder)
        }
      )
    } yield ()

  private def upsertSnapshots(
      connection: Connection,
      tableUuid: TableUuid,
      records: Vector[SnapshotRecord],
      operation: String
  ): Either[MetadataError, Unit] =
    batch(
      connection,
      """INSERT INTO iceberg_snapshots (
        |  table_uuid, snapshot_id, parent_id, sequence_number, schema_id, partition_spec_id,
        |  sort_order_id, timestamp_millis, manifest_list_location, branch_name, tag_name
        |) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        |ON CONFLICT (table_uuid, snapshot_id) DO UPDATE SET
        |  parent_id = EXCLUDED.parent_id,
        |  sequence_number = EXCLUDED.sequence_number,
        |  schema_id = EXCLUDED.schema_id,
        |  partition_spec_id = EXCLUDED.partition_spec_id,
        |  sort_order_id = EXCLUDED.sort_order_id,
        |  timestamp_millis = EXCLUDED.timestamp_millis,
        |  manifest_list_location = EXCLUDED.manifest_list_location,
        |  branch_name = EXCLUDED.branch_name,
        |  tag_name = EXCLUDED.tag_name""".stripMargin,
      operation,
      records,
      (statement: PreparedStatement, record: SnapshotRecord) => {
        statement.setObject(1, tableUuid.value)
        statement.setLong(2, record.snapshotId.value)
        setOptionalLong(statement, 3, record.parentId.map(_.value))
        setOptionalLong(statement, 4, record.sequenceNumber)
        statement.setInt(5, record.schemaId.value)
        statement.setInt(6, record.partitionSpecId.value)
        statement.setInt(7, record.sortOrderId.value)
        statement.setLong(8, record.timestampMillis)
        statement.setString(9, record.manifestListLocation)
        setOptionalString(statement, 10, record.branch)
        setOptionalString(statement, 11, record.tag)
      }
    )

  private def upsertFiles(
      connection: Connection,
      tableUuid: TableUuid,
      membership: FileMembership,
      operation: String
  ): Either[MetadataError, Unit] =
    for {
      _ <- batch(
        connection,
        """INSERT INTO iceberg_files (
          |  table_uuid, file_path, content, file_format, size_bytes, record_count,
          |  partition_spec_id, data_sequence_number, sort_order_id
          |) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
          |ON CONFLICT (table_uuid, file_path) DO NOTHING""".stripMargin,
        operation,
        membership.files,
        (statement: PreparedStatement, file: DataFileRecord) => {
          statement.setObject(1, tableUuid.value)
          statement.setString(2, file.path)
          statement.setShort(3, contentCodes(file.content))
          statement.setString(4, formatName(file.format))
          statement.setLong(5, file.sizeBytes)
          statement.setLong(6, file.recordCount)
          statement.setInt(7, file.partitionSpecId.value)
          setOptionalLong(statement, 8, file.sequenceNumber)
          setOptionalLong(statement, 9, file.sortOrderId.map(_.value.toLong))
        }
      )
      _ <- batch(
        connection,
        """INSERT INTO iceberg_file_partition_values (table_uuid, file_path, field_id, value)
          |VALUES (?, ?, ?, ?)
          |ON CONFLICT (table_uuid, file_path, field_id) DO NOTHING""".stripMargin,
        operation,
        membership.files.flatMap(file =>
          file.partition.map { case (fieldId, value) => (file.path, fieldId, value) }
        ),
        (statement: PreparedStatement, row: (String, FieldId, String)) => {
          val (path, fieldId, value) = row
          statement.setObject(1, tableUuid.value)
          statement.setString(2, path)
          statement.setInt(3, fieldId.value)
          statement.setString(4, value)
        }
      )
      _ <- batch(
        connection,
        """INSERT INTO iceberg_file_column_metrics (
          |  table_uuid, file_path, field_id, value_count, null_count, nan_count,
          |  lower_bound_hex, upper_bound_hex
          |) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
          |ON CONFLICT (table_uuid, file_path, field_id) DO NOTHING""".stripMargin,
        operation,
        membership.files.flatMap(file =>
          file.metrics.toVector.map { case (fieldId, metrics) => (file.path, fieldId, metrics) }
        ),
        (statement: PreparedStatement, row: (String, FieldId, ColumnMetrics)) => {
          val (path, fieldId, metrics) = row
          statement.setObject(1, tableUuid.value)
          statement.setString(2, path)
          statement.setInt(3, fieldId.value)
          setOptionalLong(statement, 4, metrics.valueCount)
          setOptionalLong(statement, 5, metrics.nullCount)
          setOptionalLong(statement, 6, metrics.nanCount)
          setOptionalString(statement, 7, metrics.lowerBound)
          setOptionalString(statement, 8, metrics.upperBound)
        }
      )
    } yield ()

  private def replaceMembership(
      connection: Connection,
      tableUuid: TableUuid,
      write: TableScanWrite,
      operation: String
  ): Either[MetadataError, Unit] =
    write.checkpoint.lastSnapshotId match {
      case None => Right(())
      case Some(snapshotId) =>
        for {
          _ <- update(
            connection,
            "DELETE FROM iceberg_snapshot_files WHERE table_uuid = ? AND snapshot_id = ?",
            operation,
            statement => {
              statement.setObject(1, tableUuid.value)
              statement.setLong(2, snapshotId.value)
            }
          )
          _ <- batch(
            connection,
            "INSERT INTO iceberg_snapshot_files (table_uuid, snapshot_id, file_path, content) VALUES (?, ?, ?, ?)",
            operation,
            write.membership.files,
            (statement: PreparedStatement, file: DataFileRecord) => {
              statement.setObject(1, tableUuid.value)
              statement.setLong(2, snapshotId.value)
              statement.setString(3, file.path)
              statement.setShort(4, contentCodes(file.content))
            }
          )
        } yield ()
    }

  private def upsertCheckpoint(
      connection: Connection,
      tableUuid: TableUuid,
      checkpoint: CheckpointWrite,
      operation: String
  ): Either[MetadataError, Unit] =
    update(
      connection,
      """INSERT INTO scan_checkpoints (
        |  table_uuid, scan_sequence, last_snapshot_id, scan_started_at, scan_finished_at,
        |  duration_millis, metadata_bytes_read, data_file_count, delete_file_count, data_bytes,
        |  delete_bytes, files_added, files_removed
        |) VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        |ON CONFLICT (table_uuid) DO UPDATE SET
        |  scan_sequence = scan_checkpoints.scan_sequence + 1,
        |  last_snapshot_id = EXCLUDED.last_snapshot_id,
        |  scan_started_at = EXCLUDED.scan_started_at,
        |  scan_finished_at = EXCLUDED.scan_finished_at,
        |  duration_millis = EXCLUDED.duration_millis,
        |  metadata_bytes_read = EXCLUDED.metadata_bytes_read,
        |  data_file_count = EXCLUDED.data_file_count,
        |  delete_file_count = EXCLUDED.delete_file_count,
        |  data_bytes = EXCLUDED.data_bytes,
        |  delete_bytes = EXCLUDED.delete_bytes,
        |  files_added = EXCLUDED.files_added,
        |  files_removed = EXCLUDED.files_removed""".stripMargin,
      operation,
      statement => {
        statement.setObject(1, tableUuid.value)
        setOptionalLong(statement, 2, checkpoint.lastSnapshotId.map(_.value))
        statement.setTimestamp(3, java.sql.Timestamp.from(checkpoint.startedAt))
        statement.setTimestamp(4, java.sql.Timestamp.from(checkpoint.finishedAt))
        statement.setLong(5, checkpoint.durationMillis)
        statement.setLong(6, checkpoint.metadataBytesRead)
        statement.setLong(7, checkpoint.dataFileCount)
        statement.setLong(8, checkpoint.deleteFileCount)
        statement.setLong(9, checkpoint.dataBytes)
        statement.setLong(10, checkpoint.deleteBytes)
        statement.setLong(11, checkpoint.filesAdded)
        statement.setLong(12, checkpoint.filesRemoved)
      }
    )

  // --- inventory reads -------------------------------------------------------

  private def readSchemas(
      connection: Connection,
      ids: Vector[TableUuid],
      operation: String
  ): Either[MetadataError, Map[TableUuid, Vector[SchemaInfo]]] =
    query(
      connection,
      """SELECT table_uuid, schema_id, field_id, field_name, type_string, is_optional
        |FROM iceberg_schemas WHERE table_uuid = ANY(?)
        |ORDER BY table_uuid, schema_id, field_id""".stripMargin,
      operation,
      statement => statement.setArray(1, uuidArray(connection, ids))
    ) { result =>
      val rows = Vector.newBuilder[(TableUuid, SchemaId, FieldInfo)]
      while (result.next()) {
        rows += (
          (
            TableUuid(result.getObject(1, classOf[java.util.UUID])),
            SchemaId(result.getInt(2)),
            FieldInfo(
              FieldId(result.getInt(3)),
              result.getString(4),
              result.getString(5),
              result.getBoolean(6)
            )
          )
        )
      }
      rows
        .result()
        .groupBy(_._1)
        .map { case (tableUuid, entries) =>
          val schemas = entries
            .groupBy(_._2)
            .toVector
            .sortBy(_._1.value)
            .map { case (schemaId, fields) =>
              SchemaInfo(schemaId, fields.map(_._3).sortBy(_.fieldId.value))
            }
          tableUuid -> schemas
        }
    }

  private def readSortOrders(
      connection: Connection,
      ids: Vector[TableUuid],
      operation: String
  ): Either[MetadataError, Map[TableUuid, Vector[SortOrderInfo]]] =
    query(
      connection,
      """SELECT o.table_uuid, o.sort_order_id, f.ordinal, f.source_id, f.transform,
        |       f.direction, f.null_order
        |FROM iceberg_sort_orders o
        |LEFT JOIN iceberg_sort_order_fields f
        |  ON f.table_uuid = o.table_uuid AND f.sort_order_id = o.sort_order_id
        |WHERE o.table_uuid = ANY(?)
        |ORDER BY o.table_uuid, o.sort_order_id, f.ordinal""".stripMargin,
      operation,
      statement => statement.setArray(1, uuidArray(connection, ids))
    ) { result =>
      val rows =
        Vector.newBuilder[(TableUuid, SortOrderId, Option[(Int, SortFieldInfo)])]
      while (result.next()) {
        val tableUuid = TableUuid(result.getObject(1, classOf[java.util.UUID]))
        val sortOrderId = SortOrderId(result.getInt(2))
        val ordinal = optionalInt(result, 3)
        val sourceId = optionalInt(result, 4)
        val field = for {
          position <- ordinal
          source <- sourceId
        } yield (
          position,
          SortFieldInfo(
            FieldId(source),
            result.getString(5),
            result.getString(6),
            result.getString(7)
          )
        )
        rows += ((tableUuid, sortOrderId, field))
      }
      rows
        .result()
        .groupBy(_._1)
        .map { case (tableUuid, entries) =>
          val orders = entries
            .groupBy(_._2)
            .toVector
            .sortBy(_._1.value)
            .map { case (sortOrderId, fields) =>
              SortOrderInfo(
                sortOrderId,
                fields.flatMap(_._3).sortBy(_._1).map(_._2)
              )
            }
          tableUuid -> orders
        }
    }

  private def readFileRows(
      connection: Connection,
      ids: Vector[TableUuid],
      operation: String
  ): Either[MetadataError, Vector[InventoryFileRow]] =
    query(
      connection,
      """SELECT t.table_uuid, f.file_path, f.content, f.file_format, f.size_bytes,
        |       f.record_count, f.partition_spec_id, f.data_sequence_number, f.sort_order_id
        |FROM iceberg_tables t
        |JOIN iceberg_snapshot_files sf
        |  ON sf.table_uuid = t.table_uuid AND sf.snapshot_id = t.current_snapshot_id
        |JOIN iceberg_files f
        |  ON f.table_uuid = t.table_uuid AND f.file_path = sf.file_path
        |WHERE t.table_uuid = ANY(?)
        |ORDER BY t.table_uuid, f.file_path""".stripMargin,
      operation,
      statement => statement.setArray(1, uuidArray(connection, ids))
    ) { result =>
      val rows = Vector.newBuilder[InventoryFileRow]
      while (result.next()) {
        rows += InventoryFileRow(
          tableUuid = TableUuid(result.getObject(1, classOf[java.util.UUID])),
          path = result.getString(2),
          content = result.getShort(3),
          format = result.getString(4),
          sizeBytes = result.getLong(5),
          recordCount = result.getLong(6),
          partitionSpecId = result.getInt(7),
          sequenceNumber = optionalLong(result, 8),
          sortOrderId = optionalInt(result, 9)
        )
      }
      rows.result()
    }

  private def readPartitionValues(
      connection: Connection,
      ids: Vector[TableUuid],
      operation: String
  ): Either[MetadataError, Map[(TableUuid, String), Map[FieldId, String]]] =
    query(
      connection,
      """SELECT p.table_uuid, p.file_path, p.field_id, p.value
        |FROM iceberg_file_partition_values p
        |JOIN iceberg_snapshot_files sf
        |  ON sf.table_uuid = p.table_uuid AND sf.file_path = p.file_path
        |JOIN iceberg_tables t
        |  ON t.table_uuid = sf.table_uuid AND t.current_snapshot_id = sf.snapshot_id
        |WHERE p.table_uuid = ANY(?)
        |ORDER BY p.table_uuid, p.file_path, p.field_id""".stripMargin,
      operation,
      statement => statement.setArray(1, uuidArray(connection, ids))
    ) { result =>
      val rows = Vector.newBuilder[(TableUuid, String, FieldId, String)]
      while (result.next()) {
        rows += (
          (
            TableUuid(result.getObject(1, classOf[java.util.UUID])),
            result.getString(2),
            FieldId(result.getInt(3)),
            result.getString(4)
          )
        )
      }
      rows
        .result()
        .groupBy(row => (row._1, row._2))
        .map { case (key, entries) =>
          key -> entries.map(row => row._3 -> row._4).toMap
        }
    }

  private def readFileMetrics(
      connection: Connection,
      ids: Vector[TableUuid],
      operation: String
  ): Either[MetadataError, Map[(TableUuid, String), Map[FieldId, ColumnMetrics]]] =
    query(
      connection,
      """SELECT m.table_uuid, m.file_path, m.field_id, m.value_count, m.null_count,
        |       m.nan_count, m.lower_bound_hex, m.upper_bound_hex
        |FROM iceberg_file_column_metrics m
        |JOIN iceberg_snapshot_files sf
        |  ON sf.table_uuid = m.table_uuid AND sf.file_path = m.file_path
        |JOIN iceberg_tables t
        |  ON t.table_uuid = sf.table_uuid AND t.current_snapshot_id = sf.snapshot_id
        |WHERE m.table_uuid = ANY(?)
        |ORDER BY m.table_uuid, m.file_path, m.field_id""".stripMargin,
      operation,
      statement => statement.setArray(1, uuidArray(connection, ids))
    ) { result =>
      val rows = Vector.newBuilder[(TableUuid, String, FieldId, ColumnMetrics)]
      while (result.next()) {
        rows += (
          (
            TableUuid(result.getObject(1, classOf[java.util.UUID])),
            result.getString(2),
            FieldId(result.getInt(3)),
            ColumnMetrics(
              valueCount = optionalLong(result, 4),
              nullCount = optionalLong(result, 5),
              nanCount = optionalLong(result, 6),
              lowerBound = optionalString(result, 7),
              upperBound = optionalString(result, 8)
            )
          )
        )
      }
      rows
        .result()
        .groupBy(row => (row._1, row._2))
        .map { case (key, entries) =>
          key -> entries.map(row => row._3 -> row._4).toMap
        }
    }

  private def assembleInventories(
      bases: Vector[InventoryTableBase],
      schemas: Map[TableUuid, Vector[SchemaInfo]],
      sortOrders: Map[TableUuid, Vector[SortOrderInfo]],
      files: Vector[InventoryFileRow],
      partitionValues: Map[(TableUuid, String), Map[FieldId, String]],
      metrics: Map[(TableUuid, String), Map[FieldId, ColumnMetrics]],
      operation: String
  ): Either[MetadataError, Vector[TableInventoryRow]] = {
    val filesByTable = files.groupBy(_.tableUuid)
    bases.foldLeft[Either[MetadataError, Vector[TableInventoryRow]]](Right(Vector.empty)) {
      case (Left(error), _) => Left(error)
      case (Right(rows), base) =>
        val records = filesByTable
          .getOrElse(base.tableUuid, Vector.empty)
          .foldLeft[Either[MetadataError, Vector[DataFileRecord]]](Right(Vector.empty)) {
            case (Left(error), _) => Left(error)
            case (Right(acc), row) =>
              inventoryFileRecord(base.tableUuid, row, partitionValues, metrics, operation)
                .map(acc :+ _)
          }
        records.map { built =>
          val ordered = built.sortBy(_.path)
          rows :+ TableInventoryRow(
            tableUuid = base.tableUuid,
            namespace = base.namespace,
            tableName = base.tableName,
            currentSnapshotId = base.currentSnapshotId,
            currentSchemaId = base.currentSchemaId,
            currentSchema = schemas
              .getOrElse(base.tableUuid, Vector.empty)
              .find(_.schemaId == base.currentSchemaId),
            sortOrders = sortOrders.getOrElse(base.tableUuid, Vector.empty),
            defaultSortOrderId = base.defaultSortOrderId,
            dataFiles = ordered.filter(_.content == FileContent.Data),
            deleteFiles = ordered.filterNot(_.content == FileContent.Data)
          )
        }
    }
  }

  private def inventoryFileRecord(
      tableUuid: TableUuid,
      row: InventoryFileRow,
      partitionValues: Map[(TableUuid, String), Map[FieldId, String]],
      metrics: Map[(TableUuid, String), Map[FieldId, ColumnMetrics]],
      operation: String
  ): Either[MetadataError, DataFileRecord] = {
    val content = contentByCode
      .get(row.content)
      .toRight(
        MetadataError.PersistenceFailed(operation, s"unknown file content code ${row.content}")
      )
    val format = formatByCode
      .get(row.format)
      .toRight(MetadataError.PersistenceFailed(operation, s"unknown file format '${row.format}'"))
    for {
      resolvedContent <- content
      resolvedFormat <- format
    } yield DataFileRecord(
      tableUuid = tableUuid,
      fileId = DataFileId(row.path),
      content = resolvedContent,
      format = resolvedFormat,
      sizeBytes = row.sizeBytes,
      recordCount = row.recordCount,
      partitionSpecId = PartitionSpecId(row.partitionSpecId),
      partition = partitionValues.getOrElse((tableUuid, row.path), Map.empty),
      sequenceNumber = row.sequenceNumber,
      sortOrderId = row.sortOrderId.map(SortOrderId.apply),
      metrics = metrics.getOrElse((tableUuid, row.path), Map.empty)
    )
  }

  private def uuidArray(connection: Connection, ids: Vector[TableUuid]): java.sql.Array =
    connection.createArrayOf(
      "uuid",
      ids.map(uuid => uuid.value.asInstanceOf[Object]).toArray[Object]
    )

  private def optionalInt(result: java.sql.ResultSet, index: Int): Option[Int] = {
    val value = result.getInt(index)
    if (result.wasNull()) None else Some(value)
  }

  private def optionalString(result: java.sql.ResultSet, index: Int): Option[String] = {
    val value = result.getString(index)
    if (result.wasNull()) None else Option(value)
  }

  // --- plumbing --------------------------------------------------------------

  private def readCheckpoint(
      connection: Connection,
      tableUuid: TableUuid
  ): Either[MetadataError, Option[CheckpointRow]] =
    query(
      connection,
      """SELECT table_uuid, scan_sequence, last_snapshot_id, data_file_count, delete_file_count,
        |       data_bytes, delete_bytes
        |FROM scan_checkpoints WHERE table_uuid = ?""".stripMargin,
      s"readCheckpoint ${tableUuid.value}",
      statement => statement.setObject(1, tableUuid.value)
    ) { result =>
      if (result.next())
        Some(
          CheckpointRow(
            tableUuid = TableUuid(result.getObject(1, classOf[java.util.UUID])),
            scanSequence = result.getLong(2),
            lastSnapshotId = optionalLong(result, 3).map(SnapshotId.apply),
            dataFileCount = result.getLong(4),
            deleteFileCount = result.getLong(5),
            dataBytes = result.getLong(6),
            deleteBytes = result.getLong(7)
          )
        )
      else None
    }

  private def query[A](
      connection: Connection,
      sql: String,
      operation: String,
      bind: PreparedStatement => Unit
  )(read: java.sql.ResultSet => A): Either[MetadataError, A] = {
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

  private def batch[A](
      connection: Connection,
      sql: String,
      operation: String,
      rows: Iterable[A],
      bind: (PreparedStatement, A) => Unit
  ): Either[MetadataError, Unit] = {
    if (rows.isEmpty) Right(())
    else {
      val statement = connection.prepareStatement(sql)
      try {
        var pending = 0
        rows.foreach { row =>
          bind(statement, row)
          statement.addBatch()
          pending += 1
          if (pending >= 1000) {
            statement.executeBatch()
            pending = 0
          }
        }
        if (pending > 0) statement.executeBatch()
        Right(())
      } catch {
        case sqlFailure: SQLException =>
          Left(MetadataError.PersistenceFailed(operation, sqlDetail(sqlFailure)))
      } finally statement.close()
    }
  }

  private def setOptionalLong(statement: PreparedStatement, index: Int, value: Option[Long]): Unit =
    value match {
      case Some(number) => statement.setLong(index, number)
      case None         => statement.setNull(index, Types.BIGINT)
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

  private def optionalLong(result: java.sql.ResultSet, index: Int): Option[Long] = {
    val value = result.getLong(index)
    if (result.wasNull()) None else Some(value)
  }

  private def sqlDetail(sql: SQLException): String = {
    val state = Option(sql.getSQLState).map(state => s"SQLSTATE $state: ").getOrElse("")
    state + Option(sql.getMessage).getOrElse(sql.getClass.getSimpleName)
  }
}
