// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research

import scala.jdk.CollectionConverters._

import org.apache.iceberg.io.FileIO
import org.apache.parquet.ParquetReadOptions
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData
import org.apache.parquet.hadoop.metadata.ColumnPath

import lakeindex.index._
import lakeindex.model.FieldId

/** Byte span of one data page inside one column chunk (`[start, end)`); header bytes belong to the
  * span of the page that owns them. `rowCount` comes from the OffsetIndex row indexes.
  */
final case class PageSpan(
    rowGroup: Int,
    fieldId: FieldId,
    pageOrdinal: Int,
    start: Long,
    end: Long,
    rowCount: Int
)

/** Page geometry of a file for a set of fields, read through a separate, uncounted stream.
  *
  * This pass is measurement tooling, not part of the measured scan: it exists so page counts and
  * page reads can be derived from the instrumented read log of the scan. The scan itself reads only
  * what its pruning level requires.
  */
final case class FileLayout(
    rowGroups: Int,
    spans: Vector[PageSpan],
    chunkBytes: Map[FieldId, Long]
) {

  /** Total compressed column-chunk bytes of the requested fields across all row groups, from the
    * footer metadata (independent of the scan's read accounting; used for the cross-check).
    */
  def compressedChunkBytes(fields: Vector[FieldId]): Long =
    fields.map(fieldId => chunkBytes.getOrElse(fieldId, 0L)).sum

  def pagesTotal(fields: Vector[FieldId]): Long =
    spans.count(span => fields.contains(span.fieldId)).toLong

  /** Distinct data pages overlapped by at least one read event. */
  def pagesRead(fields: Vector[FieldId], events: Vector[ReadEvent]): Long =
    spans.count { span =>
      fields.contains(span.fieldId) &&
      events.exists(event => event.offset < span.end && event.end > span.start)
    }.toLong
}

object FileLayout {

  def inspect(io: FileIO, path: String, fields: Vector[FieldId]): FileLayout = {
    // Uncouned wrapper: its reads are discarded and never enter the scan accounting.
    val raw = new CountingInputFile(io.newInputFile(path), new ReadLog)
    val options = ParquetReadOptions
      .builder()
      .useStatsFilter(false)
      .useDictionaryFilter(false)
      .useBloomFilter(false)
      .useRecordFilter(false)
      .useColumnIndexFilter(false)
      .build()
    val reader = ParquetFileReader.open(raw, options)
    try {
      val schema = reader.getFooter.getFileMetaData.getSchema
      val columns = FileColumns.from(schema)
      val descriptors =
        fields.flatMap(fieldId => columns.descriptor(fieldId).map(d => (fieldId, d)))
      val pathToField = descriptors.map { case (fieldId, descriptor) =>
        ColumnPath.get(descriptor.getPath: _*) -> fieldId
      }.toMap
      val blocks = reader.getRowGroups.asScala.toVector
      val spans = Vector.newBuilder[PageSpan]
      val chunkBytes = scala.collection.mutable.Map.empty[FieldId, Long]
      blocks.indices.foreach { rowGroup =>
        val block = blocks(rowGroup)
        val totalRows = block.getRowCount
        block.getColumns.asScala.foreach { chunk =>
          pathToField.get(chunk.getPath).foreach { fieldId =>
            chunkBytes.update(fieldId, chunkBytes.getOrElse(fieldId, 0L) + chunk.getTotalSize)
            val offsetIndex = reader.readOffsetIndex(chunk)
            if (offsetIndex != null && offsetIndex.getPageCount > 0) {
              val chunkEnd = chunkStart(chunk) + chunk.getTotalSize
              val pageCount = offsetIndex.getPageCount
              var page = 0
              while (page < pageCount) {
                val start = offsetIndex.getOffset(page)
                val end =
                  if (page + 1 < pageCount) math.max(offsetIndex.getOffset(page + 1), start)
                  else math.max(chunkEnd, start + offsetIndex.getCompressedPageSize(page).toLong)
                val rows =
                  offsetIndex.getLastRowIndex(page, totalRows) - offsetIndex.getFirstRowIndex(
                    page
                  ) + 1L
                spans += PageSpan(
                  rowGroup = rowGroup,
                  fieldId = fieldId,
                  pageOrdinal = page,
                  start = start,
                  end = end,
                  rowCount = math.max(0L, rows).toInt
                )
                page += 1
              }
            }
          }
        }
      }
      FileLayout(blocks.length, spans.result(), chunkBytes.toMap)
    } finally reader.close()
  }

  private def chunkStart(chunk: ColumnChunkMetaData): Long = {
    val dict = chunk.getDictionaryPageOffset
    val data = chunk.getFirstDataPageOffset
    if (dict > 0L && dict < data) dict else data
  }
}
