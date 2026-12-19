// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research

import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters._

import org.apache.parquet.ParquetReadOptions
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.ColumnPath
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.scalatest.funsuite.AnyFunSuite

import lakeindex.index._
import lakeindex.model.FieldId
import lakeindex.parquet.RangeValue

final class PageIndexSpec extends AnyFunSuite {

  private val field = FieldId(1)
  private val io = new LocalFileIo

  private def tempFile(name: String): Path = {
    val dir = Files.createTempDirectory("lakeindex-research-pi")
    dir.resolve(name)
  }

  private def openReader(path: Path): ParquetFileReader = {
    val counting = new CountingInputFile(io.newInputFile(path.toString), new ReadLog)
    ParquetFileReader.open(
      counting,
      ParquetReadOptions
        .builder()
        .useStatsFilter(false)
        .useDictionaryFilter(false)
        .useBloomFilter(false)
        .useRecordFilter(false)
        .useColumnIndexFilter(false)
        .build()
    )
  }

  test("ColumnIndex and OffsetIndex decode with the known page geometry") {
    val path = tempFile("dates.parquet")
    // 90 rows, row groups of 30, pages of 10: three pages per row group with values 0..89.
    ResearchFixtures.writeDates(path.toString, (0 until 90).map(d => Some(d)).toVector, 30, 10)
    val reader = openReader(path)
    try {
      val block = reader.getRowGroups.get(0)
      val chunk = block.getColumns.asScala.find(_.getPath == ColumnPath.get("d")).get
      val pages = PageIndexes.read(reader, chunk, block.getRowCount)
      assert(pages.isDefined)
      val index = pages.get
      assert(index.pageCount == 3)
      assert(index.pages(0).lower.contains(RangeValue.SignedIntegral(0L)))
      assert(index.pages(0).upper.contains(RangeValue.SignedIntegral(9L)))
      assert(index.pages(1).lower.contains(RangeValue.SignedIntegral(10L)))
      assert(index.pages(1).upper.contains(RangeValue.SignedIntegral(19L)))
      assert(index.pages(2).lower.contains(RangeValue.SignedIntegral(20L)))
      assert(index.pages(2).upper.contains(RangeValue.SignedIntegral(29L)))
      assert(index.firstRowIndex == Vector(0L, 10L, 20L))
      assert(index.rowCounts == Vector(10, 10, 10))
      // Conservative page selection: d >= 25 keeps only the third page.
      val comparison = Comparison(field, ComparisonOp.Ge, Literal.DateLit(25))
      assert(PageIndexes.mayMatchPages(index, Vector(comparison)) == Vector(2))
    } finally reader.close()
  }

  test("all-null pages are marked nullPage and never match a comparison") {
    val path = tempFile("nulls.parquet")
    // Row group 0: first page all null, second page values 100..109.
    val days = Vector.fill(10)(None) ++ (100 until 110).map(d => Some(d))
    ResearchFixtures.writeDates(path.toString, days, 20, 10)
    val reader = openReader(path)
    try {
      val block = reader.getRowGroups.get(0)
      val chunk = block.getColumns.asScala.find(_.getPath == ColumnPath.get("d")).get
      val index = PageIndexes.read(reader, chunk, block.getRowCount).get
      assert(index.pageCount == 2)
      assert(index.pages(0).nullPage)
      assert(!index.pages(1).nullPage)
      val comparison = Comparison(field, ComparisonOp.Eq, Literal.DateLit(105))
      assert(PageIndexes.mayMatchPages(index, Vector(comparison)) == Vector(1))
      // Even an unconstrained comparison never matches an all-null page.
      val any = Comparison(field, ComparisonOp.Ge, Literal.DateLit(0))
      assert(PageIndexes.mayMatchPages(index, Vector(any)) == Vector(1))
    } finally reader.close()
  }

  test("bound decoding is numeric-only and rejects NaN and unsupported types") {
    import java.nio.ByteBuffer
    import java.nio.ByteOrder
    def int32(v: Int): ByteBuffer = {
      val buffer = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
      buffer.putInt(v)
      buffer.flip()
      buffer
    }
    def double(v: Double): ByteBuffer = {
      val buffer = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
      buffer.putDouble(v)
      buffer.flip()
      buffer
    }

    assert(
      BoundDecode
        .fromColumnIndex(int32(42), PrimitiveTypeName.INT32)
        .contains(
          RangeValue.SignedIntegral(42L)
        )
    )
    assert(
      BoundDecode
        .fromColumnIndex(double(2.5d), PrimitiveTypeName.DOUBLE)
        .contains(
          RangeValue.Floating(2.5d)
        )
    )
    assert(BoundDecode.fromColumnIndex(double(Double.NaN), PrimitiveTypeName.DOUBLE).isEmpty)
    assert(BoundDecode.fromColumnIndex(int32(1), PrimitiveTypeName.BINARY).isEmpty)
    assert(BoundDecode.fromColumnIndex(int32(1), PrimitiveTypeName.INT64).isEmpty)
  }
}
