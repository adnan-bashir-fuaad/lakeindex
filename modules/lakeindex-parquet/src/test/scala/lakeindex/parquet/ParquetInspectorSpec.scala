// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import lakeindex.model.{DataFileId, FieldId, TableUuid}

final class ParquetInspectorSpec extends AnyFunSuite with BeforeAndAfterAll {

  private var directory: Path = _

  override def beforeAll(): Unit =
    directory = Files.createTempDirectory("lakeindex-parquet-inspector-")

  override def afterAll(): Unit =
    if (directory != null) deleteRecursively(directory)

  private def path(name: String): Path = directory.resolve(name)

  private def inspect(file: Path): ParquetInspection =
    new ParquetInspector().inspectPath(file, TableUuid.random(), DataFileId(file.toString)) match {
      case Right(value) => value
      case Left(error)  => fail(s"inspection failed: ${error.operation}: ${error.detail}")
    }

  private def inspectBytes(bytes: Array[Byte]): Either[ParquetError, ParquetInspection] =
    new ParquetInspector().inspect(
      new ByteArrayInputFile(bytes),
      InspectionKey(TableUuid.random(), DataFileId("memory://file"), InspectorVersion.Current)
    )

  private def chunk(
      inspection: ParquetInspection,
      rowGroup: Int,
      column: String
  ): ColumnChunkInspection =
    inspection
      .rowGroups(rowGroup)
      .columns
      .find(_.path == Vector(column))
      .getOrElse(fail(s"column $column missing from row group $rowGroup"))

  private def locality(inspection: ParquetInspection, fieldId: Int): FieldLocality =
    inspection.fieldLocality
      .find(_.fieldId == FieldId(fieldId))
      .getOrElse(fail(s"locality for field $fieldId missing"))

  private def bytesOf(value: String): Vector[Byte] = value.getBytes("UTF-8").toVector

  private def deleteRecursively(target: Path): Unit = {
    if (Files.isDirectory(target)) {
      val stream = Files.list(target)
      try stream.forEach(child => deleteRecursively(child))
      finally stream.close()
    }
    Files.deleteIfExists(target)
    ()
  }

  test("footer, row groups and field IDs are keyed by Parquet field_id") {
    val file = path("plain.parquet")
    ParquetFixtures.writePlain(file)
    val inspection = inspect(file)

    assert(inspection.footer.version == 1)
    assert(inspection.footer.numRows == 6L)
    assert(inspection.footer.rowGroupCount == 3)
    assert(inspection.footer.createdBy.exists(_.startsWith("parquet-mr")))
    assert(inspection.footer.columnOrdersPresent)
    assert(!inspection.footer.encryptionAlgorithmPresent)
    assert(
      inspection.footer.footerStartOffset + inspection.footer.footerLengthBytes + 8L ==
        inspection.fileSizeBytes
    )
    assert(inspection.fileSizeBytes == Files.size(file))

    assert(inspection.rowGroups.map(_.numRows) == Vector(2L, 2L, 2L))
    assert(
      inspection.schemaLeaves.map(_.fieldId) ==
        Vector(
          Some(FieldId(1)),
          Some(FieldId(2)),
          Some(FieldId(3)),
          Some(FieldId(4)),
          Some(FieldId(5)),
          Some(FieldId(6)),
          None,
          Some(FieldId(8))
        )
    )
    assert(
      inspection.schemaLeaves.map(_.path) == Vector(
        Vector("id"),
        Vector("name"),
        Vector("amount"),
        Vector("flag"),
        Vector("event_time"),
        Vector("price"),
        Vector("unmapped"),
        Vector("no_stats")
      )
    )
    assert(inspection.unmappedColumns == Vector(Vector("unmapped")))
    assert(inspection.issues.isEmpty)

    assert(chunk(inspection, 0, "id").fieldId.contains(FieldId(1)))
    assert(chunk(inspection, 2, "id").fieldId.contains(FieldId(1)))
    assert(chunk(inspection, 0, "unmapped").fieldId.isEmpty)
  }

  test("statistics keep null counts, NaN counts and typed bounds") {
    val file = path("plain-stats.parquet")
    ParquetFixtures.writePlain(file)
    val inspection = inspect(file)

    val id0 = chunk(inspection, 0, "id").statistics.get
    assert(id0.nullCount.contains(0L))
    assert(id0.distinctCount.isEmpty)
    assert(id0.source == BoundsSource.ValueBounds)
    assert(id0.lower.flatMap(_.value).contains(RangeValue.SignedIntegral(1L)))
    assert(id0.upper.flatMap(_.value).contains(RangeValue.SignedIntegral(2L)))
    assert(id0.lower.exists(_.exact))
    assert(id0.upper.exists(_.exact))
    assert(id0.usableRange.isDefined)

    val name1 = chunk(inspection, 1, "name").statistics.get
    assert(name1.nullCount.contains(1L))
    assert(name1.lower.map(_.rawBytes).contains(bytesOf("delta")))
    assert(name1.upper.map(_.rawBytes).contains(bytesOf("delta")))
    assert(!name1.lower.exists(_.exact))
    assert(!name1.upper.exists(_.exact))
    assert(name1.usableRange.isEmpty)

    val amount2 = chunk(inspection, 2, "amount").statistics.get
    assert(amount2.nullCount.contains(0L))
    assert(amount2.nanCount.contains(0L))
    assert(amount2.lower.flatMap(_.value).contains(RangeValue.Floating(50.75d)))
    assert(amount2.upper.flatMap(_.value).contains(RangeValue.Floating(60.0d)))

    val price0 = chunk(inspection, 0, "price").statistics.get
    assert(price0.lower.flatMap(_.value).contains(RangeValue.SignedBigInt(BigInt(12345))))
    assert(price0.upper.flatMap(_.value).contains(RangeValue.SignedBigInt(BigInt(23456))))

    val eventTime2 = chunk(inspection, 2, "event_time").statistics.get
    assert(eventTime2.lower.flatMap(_.value).contains(RangeValue.SignedIntegral(5000L)))
    assert(eventTime2.upper.flatMap(_.value).contains(RangeValue.SignedIntegral(6000L)))

    val flag0 = chunk(inspection, 0, "flag").statistics.get
    assert(flag0.lower.flatMap(_.value).contains(RangeValue.SignedIntegral(0L)))
    assert(flag0.upper.flatMap(_.value).contains(RangeValue.SignedIntegral(1L)))
  }

  test("disabled statistics are absent, not zero") {
    val file = path("plain-no-stats.parquet")
    ParquetFixtures.writePlain(file)
    val inspection = inspect(file)
    val noStats = chunk(inspection, 0, "no_stats")
    assert(noStats.statistics.isEmpty)
    assert(locality(inspection, 8).missingBounds == 3)
    assert(locality(inspection, 8).usableRanges == 0)
  }

  test("truncated binary statistics are retained but never used as bounds") {
    val file = path("truncated.parquet")
    ParquetFixtures.writeTruncatedNames(file)
    val inspection = inspect(file)

    inspection.columnChunks.filter(_.path == Vector("name")).foreach { chunk =>
      val statistics = chunk.statistics.get
      assert(statistics.lower.exists(bound => !bound.exact && bound.rawBytes.length == 4))
      assert(statistics.upper.exists(bound => !bound.exact && bound.rawBytes.length == 4))
      assert(statistics.usableRange.isEmpty)
    }

    val nameLocality = locality(inspection, 1)
    assert(nameLocality.usableRanges == 0)
    assert(nameLocality.unusableBounds == 2)
    assert(nameLocality.missingBounds == 0)
    assert(nameLocality.comparablePairs == 0L)
    assert(nameLocality.overlapPairRatio.isEmpty)
    assert(nameLocality.adjacentDisjointRatio.isEmpty)
  }

  test("a statistics struct with no bounds stays empty and unusable") {
    val file = path("all-null.parquet")
    ParquetFixtures.writeAllNull(file)
    val inspection = inspect(file)

    inspection.columnChunks.filter(_.path == Vector("always_null")).foreach { chunk =>
      val statistics = chunk.statistics.get
      assert(!statistics.hasAnyBound)
      assert(statistics.lower.isEmpty)
      assert(statistics.upper.isEmpty)
      assert(statistics.usableRange.isEmpty)
      assert(statistics.nullCount.exists(_ >= 0L))
    }
    assert(locality(inspection, 2).missingBounds == 2)
    assert(locality(inspection, 2).usableRanges == 0)
  }

  test("missing statistics are not confused with zero nulls") {
    val file = path("no-statistics.parquet")
    ParquetFixtures.writeWithoutStatistics(file)
    val inspection = inspect(file)

    inspection.columnChunks.foreach { chunk =>
      assert(chunk.statistics.isEmpty)
      assert(chunk.statistics.flatMap(_.nullCount).isEmpty)
      assert(chunk.statistics.flatMap(_.usableRange).isEmpty)
    }
    assert(locality(inspection, 1).missingBounds == 2)
    assert(locality(inspection, 2).missingBounds == 2)
  }

  test("page-index presence is detected per chunk and never assumed") {
    val file = path("page-index.parquet")
    ParquetFixtures.writePlain(file)
    val inspection = inspect(file)

    assert(chunk(inspection, 0, "id").pageIndex.complete)
    assert(chunk(inspection, 0, "id").pageIndex.issues.isEmpty)
    assert(chunk(inspection, 0, "no_stats").pageIndex.columnIndex.isEmpty)
    assert(chunk(inspection, 0, "no_stats").pageIndex.offsetIndex.isDefined)
    assert(!chunk(inspection, 0, "no_stats").pageIndex.complete)

    val without = path("page-index-absent.parquet")
    ParquetFixtures.rewriteFooter(file, without)(ParquetFixtures.withoutPageIndex)
    val withoutInspection = inspect(without)
    assert(withoutInspection.columnChunks.forall(chunk => !chunk.pageIndex.complete))
    assert(withoutInspection.columnChunks.forall(chunk => chunk.pageIndex.issues.isEmpty))

    val corrupt = path("page-index-corrupt.parquet")
    ParquetFixtures.rewriteFooter(file, corrupt)(footer =>
      ParquetFixtures.corruptPageIndex(footer, 1_000_000L, 100)
    )
    val corruptInspection = inspect(corrupt)
    assert(corruptInspection.columnChunks.forall(chunk => chunk.pageIndex.columnIndex.isEmpty))
    assert(corruptInspection.columnChunks.forall(chunk => chunk.pageIndex.offsetIndex.isEmpty))
    assert(corruptInspection.columnChunks.forall(chunk => chunk.pageIndex.issues.size == 2))
    assert(corruptInspection.issues.exists(_.contains("outside the data region")))
  }

  test("locality separates sorted row groups from overlapping ones") {
    val sortedFile = path("locality-sorted.parquet")
    ParquetFixtures.writePlain(sortedFile)
    val sorted = locality(inspect(sortedFile), 1)
    assert(sorted.columnChunks == 3)
    assert(sorted.usableRanges == 3)
    assert(sorted.comparablePairs == 3L)
    assert(sorted.overlappingPairs == 0L)
    assert(sorted.maxConcurrentOverlap == 1)
    assert(sorted.adjacentPairs == 2L)
    assert(sorted.adjacentDisjointPairs == 2L)
    assert(sorted.overlapPairRatio.contains(0.0d))
    assert(sorted.adjacentDisjointRatio.contains(1.0d))

    val overlappingFile = path("locality-overlapping.parquet")
    ParquetFixtures.writeIds(overlappingFile, Vector(10, 100, 20, 90, 30, 80))
    val overlapping = locality(inspect(overlappingFile), 1)
    assert(overlapping.usableRanges == 3)
    assert(overlapping.comparablePairs == 3L)
    assert(overlapping.overlappingPairs == 3L)
    assert(overlapping.maxConcurrentOverlap == 3)
    assert(overlapping.adjacentPairs == 2L)
    assert(overlapping.adjacentDisjointPairs == 0L)
    assert(overlapping.overlapPairRatio.contains(1.0d))
  }

  test("nested leaves carry their own field IDs and levels") {
    val file = path("nested.parquet")
    ParquetFixtures.writeNested(file)
    val inspection = inspect(file)

    assert(inspection.schemaLeaves.map(_.path) == Vector(Vector("address", "zip"), Vector("id")))
    assert(
      inspection.schemaLeaves.map(_.fieldId) ==
        Vector(Some(FieldId(11)), Some(FieldId(12)))
    )
    assert(inspection.schemaLeaves.head.maxDefinitionLevel == 2)
    assert(inspection.schemaLeaves.head.maxRepetitionLevel == 0)
    assert(inspection.schemaLeaves(1).maxDefinitionLevel == 1)
    assert(inspection.fieldLocality.map(_.fieldId).toSet == Set(FieldId(11), FieldId(12)))
    assert(inspection.issues.isEmpty)
  }

  test("small-file indicators are raw facts, not policy decisions") {
    val file = path("small-file.parquet")
    ParquetFixtures.writePlain(file)
    val inspection = inspect(file)
    val indicators = inspection.smallFile

    assert(indicators.fileSizeBytes == inspection.fileSizeBytes)
    assert(indicators.rowCount == 6L)
    assert(indicators.rowGroupCount == 3)
    assert(indicators.rowsPerRowGroupAverage.contains(2.0d))
    assert(indicators.rowGroupUncompressedBytesAverage.exists(_ > 0.0d))
    assert(indicators.rowGroupCompressedBytesTotal.exists(_ > 0L))
    assert(indicators.bytesPerRow.exists(_ > 0.0d))
  }

  test("malformed files fail with typed errors") {
    assert(
      inspectBytes(new Array[Byte](4)).left.exists(_.isInstanceOf[ParquetError.NotParquetFile])
    )
    assert(
      inspectBytes(new Array[Byte](12)).left.exists(_.isInstanceOf[ParquetError.NotParquetFile])
    )

    val validFile = path("valid-for-corruption.parquet")
    ParquetFixtures.writePlain(validFile)
    val valid = Files.readAllBytes(validFile)

    val zeroLength = valid.clone()
    zeroLength(valid.length - 8) = 0
    zeroLength(valid.length - 7) = 0
    zeroLength(valid.length - 6) = 0
    zeroLength(valid.length - 5) = 0
    assert(inspectBytes(zeroLength).left.exists(_.isInstanceOf[ParquetError.CorruptFooter]))

    val tooLong = valid.clone()
    val oversized = valid.length
    tooLong(valid.length - 8) = (oversized & 0xff).toByte
    tooLong(valid.length - 7) = ((oversized >>> 8) & 0xff).toByte
    tooLong(valid.length - 6) = ((oversized >>> 16) & 0xff).toByte
    tooLong(valid.length - 5) = ((oversized >>> 24) & 0xff).toByte
    assert(inspectBytes(tooLong).left.exists(_.isInstanceOf[ParquetError.CorruptFooter]))

    val truncated = java.util.Arrays.copyOf(valid, valid.length - 40)
    assert(inspectBytes(truncated).isLeft)
  }
}
