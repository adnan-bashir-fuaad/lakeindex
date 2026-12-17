// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.advisor

import java.nio.{ByteBuffer, ByteOrder}
import java.time.Instant
import java.util.UUID

import lakeindex.catalog.{FieldInfo, SchemaInfo, SortFieldInfo, SortOrderInfo}
import lakeindex.metadata.persistence.TableInventoryRow
import lakeindex.model._
import lakeindex.workload._

/** Fixtures for the pure advisor tests.
  *
  * Names here are arbitrary: the advisor code never mentions a table or column name. Keeping the
  * fixtures free of TPC-H names is the point.
  */
object AdvisorFixtures {

  val observedAt: Instant = Instant.parse("2026-12-15T00:00:10Z")

  def dateHex(days: Int): String = {
    val buffer = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
    buffer.putInt(days)
    buffer.array().map(byte => f"${byte & 0xff}%02x").mkString
  }

  def file(
      tableUuid: TableUuid,
      path: String,
      sizeBytes: Long,
      recordCount: Long,
      fieldId: FieldId,
      bounds: Option[(Int, Int)]
  ): DataFileRecord =
    DataFileRecord(
      tableUuid = tableUuid,
      fileId = DataFileId(path),
      content = FileContent.Data,
      format = FileFormat.Parquet,
      sizeBytes = sizeBytes,
      recordCount = recordCount,
      partitionSpecId = PartitionSpecId(0),
      partition = Map.empty,
      sequenceNumber = Some(1L),
      sortOrderId = Some(SortOrderId(0)),
      metrics = bounds
        .map { case (lower, upper) =>
          Map(
            fieldId -> ColumnMetrics(
              valueCount = Some(recordCount),
              nullCount = Some(0L),
              lowerBound = Some(dateHex(lower)),
              upperBound = Some(dateHex(upper))
            )
          )
        }
        .getOrElse(Map.empty)
    )

  def table(
      tableUuid: TableUuid,
      namespace: String,
      tableName: String,
      fieldId: FieldId,
      fieldName: String,
      typeString: String,
      tableBytes: Long,
      fileCount: Int,
      ranges: Vector[(Int, Int)],
      defaultSortField: Option[FieldId] = None
  ): TableInventoryRow = {
    val perFile = math.max(1L, tableBytes / math.max(1, fileCount).toLong)
    val files = (0 until fileCount).toVector.map { index =>
      val bounds = ranges.lift(index).orElse(ranges.lastOption)
      file(
        tableUuid,
        s"s3://fixture/$tableName/part-$index.parquet",
        perFile,
        1000L,
        fieldId,
        bounds
      )
    }
    val sortOrders = defaultSortField match {
      case None => Vector(SortOrderInfo(SortOrderId(0), Vector.empty))
      case Some(source) =>
        Vector(
          SortOrderInfo(
            SortOrderId(1),
            Vector(SortFieldInfo(source, "identity", "ASC", "NULLS_FIRST"))
          )
        )
    }
    TableInventoryRow(
      tableUuid = tableUuid,
      namespace = namespace,
      tableName = tableName,
      currentSnapshotId = Some(SnapshotId(100L)),
      currentSchemaId = SchemaId(0),
      currentSchema = Some(
        SchemaInfo(
          SchemaId(0),
          Vector(FieldInfo(fieldId, fieldName, typeString, optional = true))
        )
      ),
      sortOrders = sortOrders,
      defaultSortOrderId = defaultSortField.map(_ => SortOrderId(1)).getOrElse(SortOrderId(0)),
      dataFiles = files,
      deleteFiles = Vector.empty
    )
  }

  def uuid(value: String): TableUuid = TableUuid(UUID.fromString(value))

  def observation(
      fingerprint: String,
      queryId: String,
      tables: Vector[String],
      filters: Vector[(String, String, String)],
      physicalInputBytes: Option[Long],
      joinKeys: Vector[(String, String)] = Vector.empty
  ): QueryObservation = {
    val analysis = QueryAnalysis(
      tables = tables,
      filters = filters.map { case (column, operator, literalClass) =>
        FilterPredicate(ColumnRef(column, None), operator, literalClass)
      },
      projectionColumns = Vector.empty,
      joinKeys = joinKeys.map { case (left, right) =>
        JoinKey(ColumnRef(left, None), ColumnRef(right, None))
      },
      aggregationColumns = Vector.empty,
      groupByColumns = Vector.empty
    )
    QueryObservation(
      eventId = WorkloadEventId.completed("trino", queryId),
      engine = "trino",
      engineVersion = "484",
      queryId = queryId,
      fingerprint = QueryFingerprint(fingerprint),
      redactedSql = s"select * from ${tables.mkString(", ")} where ?",
      queryState = "FINISHED",
      success = true,
      failureType = None,
      classification = QueryClassification.Classified(analysis),
      stats = EngineQueryStats(physicalInputBytes = physicalInputBytes),
      queryEndTime = observedAt,
      observedAt = observedAt
    )
  }

  def unclassifiedObservation(
      fingerprint: String,
      queryId: String,
      physicalInputBytes: Option[Long]
  ): QueryObservation =
    QueryObservation(
      eventId = WorkloadEventId.completed("trino", queryId),
      engine = "trino",
      engineVersion = "484",
      queryId = queryId,
      fingerprint = QueryFingerprint(fingerprint),
      redactedSql = "select ?",
      queryState = "FINISHED",
      success = true,
      failureType = None,
      classification = QueryClassification.Unclassified("SqlParseException at line 1, column 1"),
      stats = EngineQueryStats(physicalInputBytes = physicalInputBytes),
      queryEndTime = observedAt,
      observedAt = observedAt
    )
}
