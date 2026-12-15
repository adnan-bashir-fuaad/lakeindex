package lakeindex.metadata.persistence

import java.sql.{Connection, PreparedStatement, SQLException, Types}
import java.time.Instant

import lakeindex.catalog.{
  FieldInfo,
  FileMembership,
  PartitionSpecField,
  PartitionSpecInfo,
  SortFieldInfo,
  SortOrderInfo,
  TableInfo
}
import lakeindex.model._

/** One physical file as seen from a snapshot membership. */
final case class FileKey(path: String, content: FileContent)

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
