// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.catalog

import java.nio.ByteBuffer
import java.util.UUID

import scala.jdk.CollectionConverters._

import org.scalatest.funsuite.AnyFunSuite

import org.apache.iceberg.{
  DataFiles,
  FileMetadata,
  Metrics,
  PartitionData,
  PartitionSpec,
  Schema,
  SnapshotParser,
  SortOrder,
  TableMetadata
}
import org.apache.iceberg.types.Types

import lakeindex.model._

final class IcebergConversionsSpec extends AnyFunSuite {

  private val tableUuid = TableUuid(UUID.nameUUIDFromBytes("inventory-test".getBytes("UTF-8")))

  private val schema = new Schema(
    Types.NestedField.required(1, "l_orderkey", Types.LongType.get()),
    Types.NestedField.optional(2, "l_shipdate", Types.DateType.get()),
    Types.NestedField.optional(
      3,
      "l_comment",
      Types.StringType.get(),
      "free text"
    )
  )

  private val unpartitioned = PartitionSpec.unpartitioned()

  private def bytesOf(value: Long): ByteBuffer = {
    val buffer = ByteBuffer.allocate(java.lang.Long.BYTES)
    buffer.putLong(value)
    buffer.flip()
    buffer
  }

  private def metrics(
      valueCounts: Map[Int, Long],
      nullCounts: Map[Int, Long],
      lower: Map[Int, ByteBuffer],
      upper: Map[Int, ByteBuffer]
  ): Metrics =
    new Metrics(
      100L,
      null,
      valueCounts.map { case (k, v) => Integer.valueOf(k) -> java.lang.Long.valueOf(v) }.asJava,
      nullCounts.map { case (k, v) => Integer.valueOf(k) -> java.lang.Long.valueOf(v) }.asJava,
      null,
      lower.map { case (k, v) => Integer.valueOf(k) -> v }.asJava,
      upper.map { case (k, v) => Integer.valueOf(k) -> v }.asJava
    )

  test("schema fields are keyed by field ID and include nested fields") {
    val nested = new Schema(
      Types.NestedField.required(
        10,
        "payload",
        Types.StructType.of(
          Types.NestedField.optional(11, "inner", Types.LongType.get())
        )
      )
    )

    val info = IcebergConversions.schemaInfo(nested)

    assert(info.schemaId == SchemaId(nested.schemaId()))
    assert(
      info.fields.map(f => (f.fieldId, f.name, f.optional)) ==
        Vector(
          (FieldId(10), "payload", false),
          (FieldId(11), "payload.inner", true)
        )
    )
  }

  test("partition spec fields keep both partition and source IDs") {
    val spec = PartitionSpec
      .builderFor(schema)
      .identity("l_shipdate", "ship_day")
      .build()

    val info = IcebergConversions.partitionSpecInfo(spec)

    assert(info.specId == PartitionSpecId(spec.specId()))
    assert(info.fields.size == 1)
    assert(info.fields.head.name == "ship_day")
    assert(info.fields.head.sourceId == FieldId(2))
    assert(info.fields.head.fieldId == FieldId(spec.fields().get(0).fieldId()))
  }

  test("sort order fields record direction and null order") {
    val order = SortOrder
      .builderFor(schema)
      .asc("l_shipdate", org.apache.iceberg.NullOrder.NULLS_FIRST)
      .build()

    val info = IcebergConversions.sortOrderInfo(order)

    assert(info.sortOrderId == SortOrderId(order.orderId()))
    assert(info.fields == Vector(SortFieldInfo(FieldId(2), "identity", "ASC", "NULLS_FIRST")))
  }

  test("data file metrics keep bounds as hex and leave absent stats absent") {
    val file = DataFiles
      .builder(unpartitioned)
      .withPath("s3://bucket/data/f1.parquet")
      .withFileSizeInBytes(1024L)
      .withRecordCount(100L)
      .withSortOrderId(3)
      .withMetrics(
        metrics(
          valueCounts = Map(1 -> 100L, 2 -> 100L),
          nullCounts = Map(1 -> 0L),
          lower = Map(2 -> bytesOf(19000L)),
          upper = Map(2 -> bytesOf(20000L))
        )
      )
      .build()

    val record = IcebergConversions.toDataFileRecord(tableUuid, file, Map(0 -> unpartitioned))
    assert(record.isRight)
    val dataFile = record.toOption.get

    assert(dataFile.content == FileContent.Data)
    assert(dataFile.format == FileFormat.Parquet)
    assert(dataFile.sizeBytes == 1024L)
    assert(dataFile.recordCount == 100L)
    assert(dataFile.metrics(FieldId(1)).valueCount == Some(100L))
    assert(dataFile.metrics(FieldId(1)).nullCount == Some(0L))
    assert(dataFile.metrics(FieldId(1)).lowerBound.isEmpty)
    assert(dataFile.metrics(FieldId(2)).lowerBound.contains("0000000000004a38"))
    assert(dataFile.metrics(FieldId(2)).upperBound.contains("0000000000004e20"))
    assert(dataFile.metrics(FieldId(2)).nullCount.isEmpty)
    assert(dataFile.sequenceNumber.isEmpty)
    assert(dataFile.sortOrderId.contains(SortOrderId(3)))
  }

  test("a file without statistics has no metrics rather than zeroed metrics") {
    val file = DataFiles
      .builder(unpartitioned)
      .withPath("s3://bucket/data/no-stats.parquet")
      .withFileSizeInBytes(10L)
      .withRecordCount(1L)
      .build()

    val dataFile =
      IcebergConversions.toDataFileRecord(tableUuid, file, Map(0 -> unpartitioned)).toOption.get

    assert(dataFile.metrics.isEmpty)
  }

  test("numeric bounds survive a hex round-trip") {
    val original = bytesOf(-42L)
    val hex = IcebergConversions.hexOf(original)
    assert(hex.isDefined)
    assert(IcebergConversions.bytesOfHex(hex.get).contains(original))
    assert(IcebergConversions.bytesOfHex("not-hex") == None)
    assert(IcebergConversions.hexOf(ByteBuffer.allocate(0)) == None)
  }

  test("partition values are keyed by partition field ID and rendered") {
    val spec = PartitionSpec
      .builderFor(schema)
      .identity("l_shipdate", "ship_day")
      .build()
    val partition = new PartitionData(spec.partitionType())
    partition.put(0, Integer.valueOf(19000))

    val rendered = IcebergConversions.renderPartition(partition, spec)

    assert(rendered == Map(FieldId(spec.fields().get(0).fieldId()) -> "19000"))
  }

  test("a null partition value is explicit, not omitted") {
    val spec = PartitionSpec
      .builderFor(schema)
      .identity("l_comment", "comment")
      .build()
    val partition = new PartitionData(spec.partitionType())
    partition.put(0, null)

    val rendered = IcebergConversions.renderPartition(partition, spec)

    assert(rendered == Map(FieldId(spec.fields().get(0).fieldId()) -> "<null>"))
  }

  test("a file whose spec is missing from the metadata is a typed failure") {
    val file = DataFiles
      .builder(unpartitioned)
      .withPath("s3://bucket/data/orphan.parquet")
      .withFileSizeInBytes(1L)
      .withRecordCount(1L)
      .build()

    val result = IcebergConversions.toDataFileRecord(tableUuid, file, Map.empty)

    assert(result.left.exists(_.isInstanceOf[CatalogError.Unsupported]))
  }

  test("position delete files stay distinguishable from data files") {
    val delete = FileMetadata
      .deleteFileBuilder(unpartitioned)
      .ofPositionDeletes()
      .withPath("s3://bucket/data/deletes-1.parquet")
      .withFileSizeInBytes(64L)
      .withRecordCount(3L)
      .build()

    val record =
      IcebergConversions.toDataFileRecord(tableUuid, delete, Map(0 -> unpartitioned)).toOption.get

    assert(record.content == FileContent.PositionDelete)
    assert(record.format == FileFormat.Parquet)
  }

  test("snapshot records carry parent, sequence, schema and manifest list") {
    val sortOrder = SortOrder
      .builderFor(schema)
      .asc("l_shipdate", org.apache.iceberg.NullOrder.NULLS_LAST)
      .build()
    val metadata = TableMetadata.newTableMetadata(
      schema,
      unpartitioned,
      sortOrder,
      "s3://warehouse/test",
      new java.util.HashMap[String, String]()
    )
    val snapshot = SnapshotParser.fromJson(
      """{"snapshot-id":123,"parent-snapshot-id":45,"sequence-number":7,"timestamp-ms":1700000000000,
        |"manifest-list":"s3://warehouse/test/metadata/snap-123.avro","schema-id":0,
        |"summary":{"operation":"append"}}""".stripMargin
    )

    val record = IcebergConversions.snapshotRecord(
      tableUuid,
      snapshot,
      metadata,
      PartitionSpecId(0),
      Some("main"),
      None
    )

    assert(record.snapshotId == SnapshotId(123L))
    assert(record.parentId == Some(SnapshotId(45L)))
    assert(record.sequenceNumber == Some(7L))
    assert(record.schemaId == SchemaId(0))
    assert(record.sortOrderId == SortOrderId(metadata.defaultSortOrderId()))
    assert(record.timestampMillis == 1700000000000L)
    assert(record.manifestListLocation == "s3://warehouse/test/metadata/snap-123.avro")
    assert(record.branch == Some("main"))
    assert(record.tag.isEmpty)
    assert(record.validate.isRight)
  }
}
