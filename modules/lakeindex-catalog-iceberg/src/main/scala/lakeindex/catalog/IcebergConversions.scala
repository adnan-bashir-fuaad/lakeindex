// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.catalog

import java.nio.ByteBuffer
import java.util.HexFormat

import scala.jdk.CollectionConverters._

import org.apache.iceberg.{
  ContentFile,
  PartitionSpec,
  Schema,
  Snapshot,
  SortOrder,
  StructLike,
  TableMetadata
}
import org.apache.iceberg.types.{Type, Types}

import lakeindex.model._

/** Pure translation from Iceberg Java objects to the LakeIndex domain model.
  *
  * Invariants:
  *   - A statistic that Iceberg does not report becomes `None`, never `0` or an empty range.
  *   - Bounds are preserved as hex-encoded raw Iceberg bytes (lossless, unsigned); typed decoding
  *     needs the persisted schema and is the advisor's job.
  *   - Partition values are rendered informationally; they are never used as correctness evidence
  *     until decoded against the partition type.
  */
object IcebergConversions {

  private val hex: HexFormat = HexFormat.of()

  def schemaInfo(schema: Schema): SchemaInfo = {
    val builder = Vector.newBuilder[FieldInfo]

    def walkType(prefix: String, fieldId: Int, fieldType: Type, optional: Boolean): Unit = {
      builder += FieldInfo(FieldId(fieldId), prefix, fieldType.toString, optional)
      fieldType match {
        case struct: Types.StructType => walkStruct(prefix, struct)
        case list: Types.ListType =>
          walkType(s"$prefix.element", list.elementId(), list.elementType(), optional = true)
        case map: Types.MapType =>
          walkType(s"$prefix.key", map.keyId(), map.keyType(), optional = false)
          walkType(s"$prefix.value", map.valueId(), map.valueType(), optional = true)
        case _ => ()
      }
    }

    def walkStruct(prefix: String, struct: Types.StructType): Unit =
      struct.fields().asScala.foreach { field =>
        val name = if (prefix.isEmpty) field.name() else s"$prefix.${field.name()}"
        walkType(name, field.fieldId(), field.`type`(), field.isOptional)
      }

    walkStruct("", schema.asStruct())
    SchemaInfo(SchemaId(schema.schemaId()), builder.result())
  }

  def partitionSpecInfo(spec: PartitionSpec): PartitionSpecInfo =
    PartitionSpecInfo(
      PartitionSpecId(spec.specId()),
      spec.fields().asScala.toVector.map { field =>
        PartitionSpecField(
          fieldId = FieldId(field.fieldId()),
          sourceId = FieldId(field.sourceId()),
          name = field.name(),
          transform = field.transform().toString
        )
      }
    )

  def sortOrderInfo(order: SortOrder): SortOrderInfo =
    SortOrderInfo(
      SortOrderId(order.orderId()),
      order.fields().asScala.toVector.map { field =>
        SortFieldInfo(
          sourceId = FieldId(field.sourceId()),
          transform = field.transform().toString,
          direction = field.direction().name(),
          nullOrder = field.nullOrder().name()
        )
      }
    )

  /** Convert one manifest entry.
    *
    * `specsById` is the table's full spec map: a file written under an older spec must still
    * resolve its partition type, otherwise its partition tuple would be silently dropped.
    */
  def toDataFileRecord(
      tableUuid: TableUuid,
      file: ContentFile[_],
      specsById: Map[Int, PartitionSpec]
  ): Either[CatalogError, DataFileRecord] = {
    val path = file.location()
    val operation = s"read file $path"

    for {
      spec <- specsById
        .get(file.specId())
        .toRight(
          CatalogError.Unsupported(
            operation,
            s"partition spec ${file.specId()} is not present in the table metadata"
          )
        )
      content <- contentOf(file, operation)
      format <- formatOf(file.format(), operation)
      record = DataFileRecord(
        tableUuid = tableUuid,
        fileId = DataFileId(path),
        content = content,
        format = format,
        sizeBytes = file.fileSizeInBytes(),
        recordCount = file.recordCount(),
        partitionSpecId = PartitionSpecId(file.specId()),
        partition = renderPartition(file.partition(), spec),
        sequenceNumber = Option(file.dataSequenceNumber()).map(_.longValue()),
        sortOrderId = Option(file.sortOrderId()).map(id => SortOrderId(id.intValue())),
        metrics = metricsOf(file)
      )
      validated <- record.validated.left.map(error =>
        CatalogError.MalformedResponse(operation, s"$error")
      )
    } yield validated
  }

  /** One snapshot record. `specId` is derived from the snapshot's manifests by the adapter; Iceberg
    * stores no per-snapshot partition-spec ID. `sortOrderId` is the table-level sort order at scan
    * time, because Iceberg records sort order per data file, not per snapshot.
    */
  def snapshotRecord(
      tableUuid: TableUuid,
      snapshot: Snapshot,
      metadata: TableMetadata,
      specId: PartitionSpecId,
      branch: Option[String],
      tag: Option[String]
  ): SnapshotRecord = {
    val schemaId = Option(snapshot.schemaId())
      .map(_.intValue())
      .getOrElse(metadata.currentSchemaId())
    val sequenceNumber =
      if (metadata.formatVersion() >= 2) Some(snapshot.sequenceNumber()) else None

    SnapshotRecord(
      tableUuid = tableUuid,
      snapshotId = SnapshotId(snapshot.snapshotId()),
      parentId = Option(snapshot.parentId()).map(id => SnapshotId(id.longValue())),
      sequenceNumber = sequenceNumber,
      schemaId = SchemaId(schemaId),
      partitionSpecId = specId,
      sortOrderId = SortOrderId(metadata.defaultSortOrderId()),
      timestampMillis = snapshot.timestampMillis(),
      manifestListLocation = snapshot.manifestListLocation(),
      branch = branch,
      tag = tag
    )
  }

  def contentOf(file: ContentFile[_], operation: String): Either[CatalogError, FileContent] =
    file.content() match {
      case org.apache.iceberg.FileContent.DATA             => Right(FileContent.Data)
      case org.apache.iceberg.FileContent.POSITION_DELETES => Right(FileContent.PositionDelete)
      case org.apache.iceberg.FileContent.EQUALITY_DELETES => Right(FileContent.EqualityDelete)
      case other =>
        Left(
          CatalogError.Unsupported(operation, s"manifest content $other is not a file entry")
        )
    }

  def formatOf(
      format: org.apache.iceberg.FileFormat,
      operation: String
  ): Either[CatalogError, FileFormat] =
    format match {
      case org.apache.iceberg.FileFormat.PARQUET => Right(FileFormat.Parquet)
      case org.apache.iceberg.FileFormat.ORC     => Right(FileFormat.Orc)
      case org.apache.iceberg.FileFormat.AVRO    => Right(FileFormat.Avro)
      case other =>
        Left(CatalogError.Unsupported(operation, s"file format $other is not a data format"))
    }

  /** Union of every per-field statistic map. Absent keys stay absent. */
  def metricsOf(file: ContentFile[_]): Map[FieldId, ColumnMetrics] = {
    val valueCounts = Option(file.valueCounts()).map(_.asScala.toMap).getOrElse(Map.empty)
    val nullCounts = Option(file.nullValueCounts()).map(_.asScala.toMap).getOrElse(Map.empty)
    val nanCounts = Option(file.nanValueCounts()).map(_.asScala.toMap).getOrElse(Map.empty)
    val lower = Option(file.lowerBounds()).map(_.asScala.toMap).getOrElse(Map.empty)
    val upper = Option(file.upperBounds()).map(_.asScala.toMap).getOrElse(Map.empty)

    val fieldIds =
      (valueCounts.keySet ++ nullCounts.keySet ++ nanCounts.keySet ++ lower.keySet ++ upper.keySet).toVector.sorted

    fieldIds.map { id =>
      FieldId(id) -> ColumnMetrics(
        valueCount = valueCounts.get(id).map(_.longValue()),
        nullCount = nullCounts.get(id).map(_.longValue()),
        nanCount = nanCounts.get(id).map(_.longValue()),
        lowerBound = lower.get(id).flatMap(hexOf),
        upperBound = upper.get(id).flatMap(hexOf)
      )
    }.toMap
  }

  def hexOf(buffer: ByteBuffer): Option[String] =
    if (buffer == null) None
    else {
      val duplicate = buffer.duplicate()
      val bytes = new Array[Byte](duplicate.remaining())
      duplicate.get(bytes)
      if (bytes.isEmpty) None else Some(hex.formatHex(bytes))
    }

  def bytesOfHex(value: String): Option[ByteBuffer] =
    try Some(ByteBuffer.wrap(hex.parseHex(value)))
    catch { case _: IllegalArgumentException => None }

  /** Render a partition tuple keyed by partition field ID. */
  def renderPartition(partition: StructLike, spec: PartitionSpec): Map[FieldId, String] = {
    val fields = spec.partitionType().fields()
    (0 until math.min(partition.size(), fields.size())).map { position =>
      val field = fields.get(position)
      val rendered = valueClassFor(field.`type`()) match {
        case None => "<unsupported:type>"
        case Some(clazz) =>
          try renderValue(partition.get(position, clazz))
          catch { case _: RuntimeException => "<undecodable>" }
      }
      FieldId(field.fieldId()) -> rendered
    }.toMap
  }

  private def renderValue(value: Any): String =
    value match {
      case null                       => "<null>"
      case buffer: ByteBuffer         => hexOf(buffer).getOrElse("<empty>")
      case charSequence: CharSequence => charSequence.toString
      case other                      => other.toString
    }

  private def valueClassFor(fieldType: Type): Option[Class[_]] =
    fieldType.typeId() match {
      case Type.TypeID.BOOLEAN        => Some(classOf[java.lang.Boolean])
      case Type.TypeID.INTEGER        => Some(classOf[java.lang.Integer])
      case Type.TypeID.DATE           => Some(classOf[java.lang.Integer])
      case Type.TypeID.LONG           => Some(classOf[java.lang.Long])
      case Type.TypeID.TIME           => Some(classOf[java.lang.Long])
      case Type.TypeID.TIMESTAMP      => Some(classOf[java.lang.Long])
      case Type.TypeID.TIMESTAMP_NANO => Some(classOf[java.lang.Long])
      case Type.TypeID.STRING         => Some(classOf[CharSequence])
      case Type.TypeID.UUID           => Some(classOf[java.util.UUID])
      case Type.TypeID.FIXED          => Some(classOf[ByteBuffer])
      case Type.TypeID.BINARY         => Some(classOf[ByteBuffer])
      case Type.TypeID.DECIMAL        => Some(classOf[java.math.BigDecimal])
      case Type.TypeID.FLOAT          => Some(classOf[java.lang.Float])
      case Type.TypeID.DOUBLE         => Some(classOf[java.lang.Double])
      case _                          => None
    }
}
