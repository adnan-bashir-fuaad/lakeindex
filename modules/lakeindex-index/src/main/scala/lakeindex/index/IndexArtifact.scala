// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import lakeindex.model.{DataFileId, FieldId, IndexFormatVersion, TableUuid}
import lakeindex.parquet.RangeValue

/** Derived sidecar index kinds (ARCHITECTURE §6.7).
  *
  * Sidecars are acceleration metadata, never Iceberg table state. A missing, stale, corrupt or
  * unknown-version artifact is always a cache miss that falls back to a normal scan.
  */
sealed trait IndexType extends Product with Serializable {
  def name: String
}

object IndexType {
  case object RangeBlocks extends IndexType { val name: String = "range-blocks" }
  case object Xray extends IndexType { val name: String = "xray" }
  case object BloomBlocks extends IndexType { val name: String = "bloom-blocks" }
  case object Synopsis extends IndexType { val name: String = "synopsis" }

  val all: Vector[IndexType] = Vector(RangeBlocks, Xray, BloomBlocks, Synopsis)

  /** Index types built from Parquet footer/page-index metadata without reading data pages. */
  val metadataTier: Vector[IndexType] = Vector(RangeBlocks, Xray, Synopsis)

  def fromName(value: String): Option[IndexType] = all.find(_.name == value)
}

/** Version of the concrete builder implementation; part of artifact identity so a behavior change
  * never reuses an old artifact.
  */
object IndexBuilderVersion {
  // v2: page-level xray byte spans when a Parquet OffsetIndex is present (v1 used row-group
  // column-chunk spans). Version bump keeps mixed builder artifacts out of current coverage.
  val Current: Int = 2
}

/** Immutable identity of one sidecar artifact.
  *
  * Field IDs — not names — are authoritative; the file identity is path + size because a data file
  * is immutable in Iceberg. Artifacts are shared across snapshots, branches and tags that reference
  * the same file.
  */
final case class IndexIdentity(
    tableUuid: TableUuid,
    fileId: DataFileId,
    fileSizeBytes: Long,
    fieldId: FieldId,
    indexType: IndexType,
    formatVersion: IndexFormatVersion,
    builderVersion: Int
)

/** Half-open row interval `[rowStart, rowStart + rowCount)` inside one data file. */
final case class RowBlock(rowStart: Long, rowCount: Long) {
  def rowEnd: Long = rowStart + rowCount
}

object RowBlocks {

  /** True when positive-sized blocks tile `[0, rowCount)` exactly, in order. A partial or
    * overlapping block list must never be used to prune: rows outside it would be lost.
    */
  def coverAll(blocks: Vector[RowBlock], rowCount: Long): Boolean =
    if (rowCount < 0L) false
    else if (blocks.isEmpty) rowCount == 0L
    else {
      var expected = 0L
      var ok = true
      var index = 0
      while (index < blocks.length && ok) {
        val block = blocks(index)
        if (block.rowCount <= 0L || block.rowStart != expected) ok = false
        else {
          expected += block.rowCount
          if (expected > rowCount) ok = false
        }
        index += 1
      }
      ok && expected == rowCount
    }
}

/** Conservative min/max bounds for one row block. Missing bounds never prune. */
final case class BlockBounds(
    row: RowBlock,
    allNull: Boolean,
    lower: Option[RangeValue],
    upper: Option[RangeValue]
)

final case class RangeBlocksPayload(
    rowCount: Long,
    blocks: Vector[BlockBounds]
) extends IndexPayload {
  def complete: Boolean = RowBlocks.coverAll(blocks.map(_.row), rowCount)
}

/** Half-open byte range `[offset, offset + length)` inside the data file. */
final case class XrayRange(offset: Long, length: Long) {
  def end: Long = offset + length
}

final case class XrayBlock(row: RowBlock, ranges: Vector[XrayRange])

final case class XrayPayload(
    rowCount: Long,
    blocks: Vector[XrayBlock]
) extends IndexPayload {
  def complete: Boolean = RowBlocks.coverAll(blocks.map(_.row), rowCount)
}

/** Params for the deterministic block bloom filter (format v1). */
final case class BloomParams(bitsPerElement: Int, hashFunctions: Int)

object BloomParams {
  val Default: BloomParams = BloomParams(bitsPerElement = 8, hashFunctions = 5)
}

final case class BloomBlock(row: RowBlock, bits: Vector[Byte])

final case class BloomPayload(
    rowCount: Long,
    params: BloomParams,
    valueKind: Option[String],
    blocks: Vector[BloomBlock]
) extends IndexPayload {
  def complete: Boolean = RowBlocks.coverAll(blocks.map(_.row), rowCount)
}

/** File-level, field-level metadata synopsis for cheap agent exploration. */
final case class SynopsisPayload(
    rowCount: Long,
    rowGroupCount: Int,
    hasPageIndex: Boolean,
    nullCount: Option[Long],
    distinctCount: Option[Long],
    lower: Option[RangeValue],
    upper: Option[RangeValue]
) extends IndexPayload

sealed trait IndexPayload extends Product with Serializable

final case class IndexArtifact(identity: IndexIdentity, payload: IndexPayload)

/** Expected sidecar-index failures. Any of these is a cache miss, never a correctness failure. */
sealed trait IndexError extends Product with Serializable {
  def detail: String
}

object IndexError {
  final case class InspectFailure(detail: String) extends IndexError
  final case class CorruptArtifact(reason: String) extends IndexError {
    override def detail: String = s"corrupt sidecar artifact: $reason"
  }
  final case class UnsupportedFormat(detail: String) extends IndexError
  final case class IoFailure(operation: String, reason: String) extends IndexError {
    override def detail: String = s"$operation failed: $reason"
  }
  final case class MissingField(fieldId: FieldId) extends IndexError {
    override def detail: String = s"field id ${fieldId.value} is not mapped in the file schema"
  }
  final case class UnsupportedValue(detail: String) extends IndexError
  final case class InvalidRequest(detail: String) extends IndexError
}
