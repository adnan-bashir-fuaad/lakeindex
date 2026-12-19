// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research

import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters._

import org.apache.parquet.ParquetReadOptions
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.ColumnPath
import org.scalatest.funsuite.AnyFunSuite

import lakeindex.index._
import lakeindex.model.FieldId
import lakeindex.parquet.RangeValue

final class MeasurementDriverSpec extends AnyFunSuite {

  private val io = new LocalFileIo
  private val dayField = FieldId(1)
  private val valueField = FieldId(2)
  private val names: FieldId => String = fieldId => if (fieldId == dayField) "d" else "v"

  private def tempPath(name: String): Path =
    Files.createTempDirectory("lakeindex-research-measurement-driver").resolve(name)

  private def planned(path: Path): PlannedFile = PlannedFile(path.toString, Files.size(path))

  private def predicate(comparisons: Comparison*): Predicate =
    Predicate("test", comparisons.toVector)

  private def ge(field: FieldId, literal: Literal): Comparison =
    Comparison(field, ComparisonOp.Ge, literal)
  private def lt(field: FieldId, literal: Literal): Comparison =
    Comparison(field, ComparisonOp.Lt, literal)
  private def gt(field: FieldId, literal: Literal): Comparison =
    Comparison(field, ComparisonOp.Gt, literal)
  private def eq(field: FieldId, literal: Literal): Comparison =
    Comparison(field, ComparisonOp.Eq, literal)

  /** Total compressed chunk size of column `d` per row group, from an independent reader. */
  private def dayChunkSizes(path: Path): Vector[Long] = {
    val counting = new CountingInputFile(io.newInputFile(path.toString), new ReadLog)
    val reader = ParquetFileReader.open(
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
    try
      reader.getRowGroups.asScala.toVector.map { block =>
        block.getColumns.asScala
          .find(_.getPath == ColumnPath.get("d"))
          .map(_.getTotalSize)
          .getOrElse(0L)
      }
    finally reader.close()
  }

  test("L1/L2/L3 prune files, row groups and pages and match the full scan") {
    val path = tempPath("dates.parquet")
    // 90 rows: three row groups of 30, three pages of 10 rows per group, values 0..89.
    ResearchFixtures.writeDates(path.toString, (0 until 90).map(d => Some(d)).toVector, 30, 10)
    val files = Vector(planned(path))
    // d in [50, 55): rows 50..54 → 5 matches.
    val p = predicate(ge(dayField, Literal.DateLit(50)), lt(dayField, Literal.DateLit(55)))

    val full = MeasurementDriver.scanWith(io, names, files, p, ScanLevel.Full)
    val l1 = MeasurementDriver.scanWith(io, names, files, p, ScanLevel.Files)
    val l2 = MeasurementDriver.scanWith(io, names, files, p, ScanLevel.RowGroups)
    val l3 = MeasurementDriver.scanWith(io, names, files, p, ScanLevel.Pages)

    // Correctness gate: every level returns the full-scan result.
    for (result <- Vector(full, l1, l2, l3))
      assert(result.rowsMatched == 5L, s"${result.level}: ${result.rowsMatched}")

    assert(full.rowGroupsRead == 3L && full.rowsDecoded == 90L)
    assert(full.pagesTotal == 9L && full.pagesRead == 9L)
    assert(l1.rowGroupsRead == 3L && l1.rowsDecoded == 90L && l1.pagesRead == 9L)
    assert(l2.rowGroupsStatsPruned == 2L && l2.rowGroupsRead == 1L)
    assert(l2.rowsDecoded == 30L && l2.pagesRead == 3L)
    assert(l3.rowGroupsStatsPruned == 2L && l3.rowGroupsRead == 1L)
    assert(l3.rowsDecoded == 10L && l3.pagesRead == 1L)

    // Accounting cross-check against file arithmetic (only column d is projected).
    val chunkSizes = dayChunkSizes(path)
    assert(chunkSizes.length == 3)
    assert(l1.accounting.dataBytes == chunkSizes.sum)
    assert(l2.accounting.dataBytes == chunkSizes(1))
    assert(l1.accounting.footerBytes == l2.accounting.footerBytes)
    assert(l2.accounting.footerBytes == l3.accounting.footerBytes)
    assert(l1.accounting.indexBytes == 0L && l2.accounting.indexBytes == 0L)
    assert(l3.accounting.indexBytes > 0L)
    assert(l3.accounting.dataBytes < l2.accounting.dataBytes)
    for (result <- Vector(full, l1, l2, l3)) {
      val accounting = result.accounting
      assert(
        accounting.bytesFetched ==
          accounting.footerBytes + accounting.indexBytes + accounting.dataBytes
      )
      assert(accounting.bytesFetched > 0L && accounting.requests > 0L)
    }
  }

  test("two-column conjunction keeps rows aligned across differently pruned pages") {
    val path = tempPath("dates_values.parquet")
    // 60 rows: row groups of 30, pages of 10; v = i % 10.
    val rows = (0 until 60).map(i => (Some(i), Some((i % 10).toDouble))).toVector
    ResearchFixtures.writeDatesAndValues(path.toString, rows, 30, 10)
    val files = Vector(planned(path))
    val p = predicate(
      ge(dayField, Literal.DateLit(10)),
      lt(dayField, Literal.DateLit(30)),
      eq(valueField, Literal.DoubleLit(0.0d))
    )
    val results = ScanLevel.all.map(level => MeasurementDriver.scanWith(io, names, files, p, level))
    // Rows 10 and 20 are the only rows in [10, 30) with v = 0.0.
    results.foreach(result =>
      assert(result.rowsMatched == 2L, s"${result.level}: ${result.rowsMatched}")
    )
    val full = results.find(_.level == ScanLevel.Full).get
    val l2 = results.find(_.level == ScanLevel.RowGroups).get
    val l3 = results.find(_.level == ScanLevel.Pages).get
    assert(full.rowsDecoded == 60L)
    assert(l2.rowGroupsStatsPruned == 1L) // row group 30..59 pruned by d statistics
    assert(l2.rowsDecoded == 30L)
    // The d >= 10 comparison excludes the first page [0..9] of the surviving row group.
    assert(l3.rowsDecoded < l2.rowsDecoded)
    assert(l3.rowsDecoded > 0L)
  }

  test("NaN values never match a comparison and never break the correctness gate") {
    val path = tempPath("nan.parquet")
    val rows = (0 until 20).map { i =>
      val value: Option[Double] =
        if (i % 5 == 0) Some(Double.NaN) else Some(i.toDouble)
      (Some(i), value)
    }.toVector
    ResearchFixtures.writeDatesAndValues(path.toString, rows, 10, 5)
    val files = Vector(planned(path))
    val p = predicate(gt(valueField, Literal.DoubleLit(10.0d)))
    val results = ScanLevel.all.map(level => MeasurementDriver.scanWith(io, names, files, p, level))
    // Values > 10 are 11..19 except 15 (NaN) → 8 rows.
    results.foreach(result =>
      assert(result.rowsMatched == 8L, s"${result.level}: ${result.rowsMatched}")
    )
  }

  test("random fixtures and predicates: all pruning levels equal the full scan") {
    val random = new scala.util.Random(20261216L)
    val ops = Vector(
      ComparisonOp.Lt,
      ComparisonOp.Le,
      ComparisonOp.Gt,
      ComparisonOp.Ge,
      ComparisonOp.Eq
    )
    var iteration = 0
    while (iteration < 25) {
      val path = tempPath(s"random-$iteration.parquet")
      val rowCount = 20 + random.nextInt(40)
      val days: Vector[Option[Int]] = Vector.fill(rowCount) {
        if (random.nextInt(8) == 0) None else Some(random.nextInt(24))
      }
      ResearchFixtures.writeDates(path.toString, days, rowsPerGroup = 10, rowsPerPage = 4)
      val comparisonCount = 1 + random.nextInt(2)
      val comparisons = Vector.fill(comparisonCount) {
        Comparison(dayField, ops(random.nextInt(ops.size)), Literal.IntLit(random.nextInt(24)))
      }
      val p = Predicate(s"random-$iteration", comparisons)
      val naive = days.count {
        case Some(day) =>
          comparisons.forall(c => PredicateOps.matches(c, RangeValue.SignedIntegral(day.toLong)))
        case None => false
      }.toLong
      val files = Vector(planned(path))
      val results =
        ScanLevel.all.map(level => MeasurementDriver.scanWith(io, names, files, p, level))
      results.foreach(result =>
        assert(result.rowsMatched == naive, s"iteration $iteration ${result.level}")
      )
      val l1 = results.find(_.level == ScanLevel.Files).get
      val l2 = results.find(_.level == ScanLevel.RowGroups).get
      val l3 = results.find(_.level == ScanLevel.Pages).get
      assert(l2.rowsDecoded <= l1.rowsDecoded)
      assert(l3.rowsDecoded <= l2.rowsDecoded)
      assert(l2.pagesRead <= l1.pagesRead)
      assert(l3.pagesRead <= l2.pagesRead)
      iteration += 1
    }
  }
}
