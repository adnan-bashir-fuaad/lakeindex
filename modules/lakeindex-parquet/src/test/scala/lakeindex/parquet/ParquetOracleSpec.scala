// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import lakeindex.model.{DataFileId, TableUuid}

/** D9: compare the production inspector with the independent Thrift-IDL footer decoder. */
final class ParquetOracleSpec extends AnyFunSuite with BeforeAndAfterAll {

  private var directory: Path = _

  override def beforeAll(): Unit =
    directory = Files.createTempDirectory("lakeindex-parquet-oracle-")

  override def afterAll(): Unit =
    if (directory != null) deleteRecursively(directory)

  private def path(name: String): Path = directory.resolve(name)

  private def inspectorFor(file: Path): ParquetInspection =
    new ParquetInspector().inspectPath(file, TableUuid.random(), DataFileId(file.toString)) match {
      case Right(value) => value
      case Left(error)  => fail(s"inspection failed: ${error.operation}: ${error.detail}")
    }

  private def oracleFor(file: Path): ParquetOracle.OracleFooter = {
    val bytes = Files.readAllBytes(file)
    ParquetOracle.read(new ByteArrayInputFile(bytes), DataFileId(file.toString)) match {
      case Right(value) => value
      case Left(error)  => fail(s"oracle failed: ${error.operation}: ${error.detail}")
    }
  }

  private def assertSameFacts(file: Path): ParquetInspection = {
    val inspection = inspectorFor(file)
    val oracle = oracleFor(file)
    val oracleChunks = ParquetOracle.chunks(oracle.footer)
    val inspectorChunks = inspection.columnChunks

    assert(oracle.footer.getVersion == inspection.footer.version)
    assert(oracle.footer.getNum_rows == inspection.footer.numRows)
    assert(Option(oracle.footer.getCreated_by) == inspection.footer.createdBy)
    assert(
      Option(oracle.footer.getRow_groups).map(_.size()).getOrElse(0) ==
        inspection.footer.rowGroupCount
    )
    assert(oracleChunks.size == inspectorChunks.size)

    oracleChunks.zip(inspectorChunks).foreach { case (expected, actual) =>
      assert(expected.path == actual.path)
      assert(expected.physicalType == actual.physicalType)
      assert(expected.codec == actual.codec)
      assert(expected.encodings == actual.encodings)
      assert(expected.numValues == actual.numValues)
      assert(expected.compressedBytes == actual.totalCompressedBytes)
      assert(expected.uncompressedBytes == actual.totalUncompressedBytes)
      assert(expected.dataPageOffset == actual.dataPageOffset)
      assert(expected.dictionaryPageOffset == actual.dictionaryPageOffset)
      assert(
        expected.pageIndex.columnIndex ==
          actual.pageIndex.columnIndex.map(range => (range.offset, range.length))
      )
      assert(
        expected.pageIndex.offsetIndex ==
          actual.pageIndex.offsetIndex.map(range => (range.offset, range.length))
      )

      (expected.statistics, actual.statistics) match {
        case (None, None) => ()
        case (Some(oracleStats), Some(actualStats)) =>
          assert(oracleStats.nullCount == actualStats.nullCount)
          assert(oracleStats.distinctCount == actualStats.distinctCount)
          assert(oracleStats.nanCount == actualStats.nanCount)
          assert(oracleStats.minValue == actualStats.lower.map(_.rawBytes))
          assert(oracleStats.maxValue == actualStats.upper.map(_.rawBytes))
          val source =
            if (oracleStats.minValue.isDefined || oracleStats.maxValue.isDefined)
              BoundsSource.ValueBounds
            else if (oracleStats.legacyMin.isDefined || oracleStats.legacyMax.isDefined)
              BoundsSource.LegacyBounds
            else BoundsSource.Absent
          assert(source == actualStats.source)
        case (oracle, actual) =>
          fail(s"statistics presence differs: oracle=$oracle inspector=$actual")
      }
    }
    inspection
  }

  private def deleteRecursively(target: Path): Unit = {
    if (Files.isDirectory(target)) {
      val stream = Files.list(target)
      try stream.forEach(child => deleteRecursively(child))
      finally stream.close()
    }
    Files.deleteIfExists(target)
    ()
  }

  test("plain fixture agrees on row groups, chunks, statistics and page indexes") {
    val file = path("plain.parquet")
    ParquetFixtures.writePlain(file)
    val inspection = assertSameFacts(file)
    assert(inspection.issues.isEmpty)
  }

  test("truncated fixture agrees on raw truncated bounds") {
    val file = path("truncated.parquet")
    ParquetFixtures.writeTruncatedNames(file)
    val inspection = assertSameFacts(file)
    val oracle = oracleFor(file)
    val oracleName = ParquetOracle
      .chunks(oracle.footer)
      .find(_.path == Vector("name"))
      .get
    val inspectorName = inspection.columnChunks.find(_.path == Vector("name")).get

    assert(oracleName.statistics.exists(_.minExact.isEmpty))
    assert(oracleName.statistics.exists(_.maxExact.isEmpty))
    assert(inspectorName.statistics.exists(_.lower.exists(bound => !bound.exact)))
    assert(inspectorName.statistics.exists(_.upper.exists(bound => !bound.exact)))
  }

  test("missing-statistics fixture agrees on absence") {
    val file = path("no-statistics.parquet")
    ParquetFixtures.writeWithoutStatistics(file)
    val inspection = assertSameFacts(file)
    assert(inspection.columnChunks.forall(_.statistics.isEmpty))
  }

  test("all-null fixture agrees on an empty statistics struct") {
    val file = path("all-null.parquet")
    ParquetFixtures.writeAllNull(file)
    val inspection = assertSameFacts(file)
    assert(inspection.columnChunks.exists(_.path == Vector("always_null")))
  }

  test("nested fixture agrees on nested chunk paths") {
    val file = path("nested.parquet")
    ParquetFixtures.writeNested(file)
    assertSameFacts(file)
  }

  test("overlapping-id fixture agrees on overlapping bounds") {
    val file = path("overlapping.parquet")
    ParquetFixtures.writeIds(file, Vector(10, 100, 20, 90, 30, 80))
    assertSameFacts(file)
  }

  test("page-index absence survives a footer rewrite and both readers agree") {
    val source = path("page-index-source.parquet")
    ParquetFixtures.writePlain(source)
    val mutated = path("page-index-absent.parquet")
    ParquetFixtures.rewriteFooter(source, mutated)(ParquetFixtures.withoutPageIndex)

    val inspection = assertSameFacts(mutated)
    assert(inspection.columnChunks.forall(_.pageIndex.columnIndex.isEmpty))
    assert(inspection.columnChunks.forall(_.pageIndex.offsetIndex.isEmpty))
  }

  test("the oracle rejects bytes that are not a footer struct") {
    val result = ParquetOracle.decode(Array.fill(16)(0xff.toByte), DataFileId("memory://bad"))
    assert(result.isLeft)
  }
}
