// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData

import lakeindex.parquet.RangeValue

/** Page-level bounds decoded from a chunk's ColumnIndex plus page geometry from its OffsetIndex. */
final case class PageBounds(nullPage: Boolean, lower: Option[RangeValue], upper: Option[RangeValue])

final case class ChunkPageIndex(
    pages: Vector[PageBounds],
    firstRowIndex: Vector[Long],
    rowCounts: Vector[Int],
    compressedSizes: Vector[Int],
    offsets: Vector[Long]
) {
  def pageCount: Int = pages.length
}

/** Decodes the ColumnIndex and OffsetIndex of one column chunk through a [[ParquetFileReader]].
  *
  * When called on the scan reader the two structure reads go through the instrumented stream and
  * are accounted as index bytes (this is what a page-index-aware reader pays). The same decoder
  * runs on an uncounted reader for layout analysis and cross-checks.
  */
object PageIndexes {

  def read(
      reader: ParquetFileReader,
      chunk: ColumnChunkMetaData,
      totalRows: Long
  ): Option[ChunkPageIndex] = {
    val columnIndex = reader.readColumnIndex(chunk)
    val offsetIndex = reader.readOffsetIndex(chunk)
    if (columnIndex == null || offsetIndex == null) return None
    val pageCount = offsetIndex.getPageCount
    if (pageCount <= 0) return None
    val nullPages = columnIndex.getNullPages
    val mins = columnIndex.getMinValues
    val maxs = columnIndex.getMaxValues
    if (
      nullPages == null || mins == null || maxs == null ||
      nullPages.size != pageCount || mins.size != pageCount || maxs.size != pageCount
    ) return None
    val physical = chunk.getPrimitiveType.getPrimitiveTypeName
    val pages = (0 until pageCount).toVector.map { i =>
      if (nullPages.get(i).booleanValue()) PageBounds(nullPage = true, None, None)
      else
        PageBounds(
          nullPage = false,
          lower = BoundDecode.fromColumnIndex(mins.get(i), physical),
          upper = BoundDecode.fromColumnIndex(maxs.get(i), physical)
        )
    }
    val firstRows = (0 until pageCount).toVector.map(i => offsetIndex.getFirstRowIndex(i))
    val rowCounts = (0 until pageCount).toVector.map { i =>
      val last = offsetIndex.getLastRowIndex(i, totalRows)
      math.max(0L, last - onlyFirstRow(offsetIndex, i) + 1L).toInt
    }
    val compressedSizes =
      (0 until pageCount).toVector.map(i => offsetIndex.getCompressedPageSize(i))
    val offsets = (0 until pageCount).toVector.map(i => offsetIndex.getOffset(i))
    Some(ChunkPageIndex(pages, firstRows, rowCounts, compressedSizes, offsets))
  }

  private def onlyFirstRow(
      offsetIndex: org.apache.parquet.internal.column.columnindex.OffsetIndex,
      page: Int
  ): Long = offsetIndex.getFirstRowIndex(page)

  /** Indices of pages that may contain a row satisfying every comparison on the column.
    *
    * Conservative: a page is dropped only when at least one comparison is provably unsatisfiable
    * from the page bounds (all-null page, or bounds that exclude every matching value). Missing or
    * unusable bounds keep the page.
    */
  def mayMatchPages(index: ChunkPageIndex, comparisons: Vector[Comparison]): Vector[Int] =
    index.pages.indices.filter { i =>
      val page = index.pages(i)
      if (page.nullPage) false
      else
        comparisons.forall(comparison =>
          PredicateOps.intervalMayMatch(comparison, page.lower, page.upper, allNull = false)
        )
    }.toVector
}
