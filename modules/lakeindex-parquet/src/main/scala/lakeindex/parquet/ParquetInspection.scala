// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import lakeindex.model.FieldId

/** Half-open byte range `[offset, offset + length)` inside the inspected file. */
final case class ByteRange(offset: Long, length: Int) {
  def end: Long = offset + length.toLong
}

/** Column-index and offset-index presence for one column chunk.
  *
  * `columnIndex` and `offsetIndex` are defined only when the footer carries a positive length and
  * an offset that lies before the footer. Malformed references are reported in `issues` and never
  * treated as present.
  */
final case class PageIndexPresence(
    columnIndex: Option[ByteRange],
    offsetIndex: Option[ByteRange],
    issues: Vector[String]
) {

  /** Both structures are present and structurally plausible. */
  def complete: Boolean = columnIndex.isDefined && offsetIndex.isDefined
}

object PageIndexPresence {
  val absent: PageIndexPresence = PageIndexPresence(None, None, Vector.empty)
}

/** One column chunk (one leaf column in one row group). */
final case class ColumnChunkInspection(
    rowGroupOrdinal: Int,
    path: Vector[String],
    fieldId: Option[FieldId],
    physicalType: String,
    codec: String,
    encodings: Vector[String],
    numValues: Long,
    totalCompressedBytes: Long,
    totalUncompressedBytes: Long,
    dataPageOffset: Long,
    dictionaryPageOffset: Option[Long],
    indexPageOffset: Option[Long],
    bloomFilterOffset: Option[Long],
    bloomFilterLength: Option[Int],
    statistics: Option[ParquetStatistics],
    pageIndex: PageIndexPresence,
    externalFilePath: Option[String]
)

/** One row group. `ordinal` is the array position; `declaredOrdinal` is the optional footer field.
  */
final case class RowGroupInspection(
    ordinal: Int,
    declaredOrdinal: Option[Int],
    numRows: Long,
    totalUncompressedBytes: Long,
    totalCompressedBytes: Option[Long],
    fileOffset: Option[Long],
    columns: Vector[ColumnChunkInspection]
)

/** Footer facts that are independent of row groups. */
final case class FooterInfo(
    version: Int,
    createdBy: Option[String],
    numRows: Long,
    rowGroupCount: Int,
    keyValueMetadataKeys: Vector[String],
    columnOrdersPresent: Boolean,
    encryptionAlgorithmPresent: Boolean,
    footerStartOffset: Long,
    footerLengthBytes: Long
)

/** Raw small-file signals. Thresholds belong to the advisor policy, never to the inspector. */
final case class SmallFileIndicators(
    fileSizeBytes: Long,
    rowCount: Long,
    rowGroupCount: Int,
    rowGroupUncompressedBytesMin: Option[Long],
    rowGroupUncompressedBytesMax: Option[Long],
    rowGroupUncompressedBytesAverage: Option[Double],
    rowGroupCompressedBytesTotal: Option[Long],
    rowsPerRowGroupAverage: Option[Double],
    bytesPerRow: Option[Double]
)

/** Complete, immutable physical inspection of one Parquet file.
  *
  * Every column fact is keyed by the Parquet `field_id` (an Iceberg field ID). Columns whose field
  * ID is absent or non-positive are listed in `unmappedColumns`; names are never used as identity.
  */
final case class ParquetInspection(
    key: InspectionKey,
    fileSizeBytes: Long,
    footer: FooterInfo,
    schemaLeaves: Vector[SchemaLeaf],
    rowGroups: Vector[RowGroupInspection],
    fieldLocality: Vector[FieldLocality],
    smallFile: SmallFileIndicators,
    unmappedColumns: Vector[Vector[String]],
    issues: Vector[String]
) {

  def columnChunks: Vector[ColumnChunkInspection] = rowGroups.flatMap(_.columns)
}
