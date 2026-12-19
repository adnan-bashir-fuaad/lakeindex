// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import java.nio.file.{Files, Path}

import org.apache.parquet.io.LocalInputFile
import org.scalatest.funsuite.AnyFunSuite

import lakeindex.model.{DataFileId, FieldId, TableUuid}
import lakeindex.parquet.RangeValue

final class IndexBuilderSpec extends AnyFunSuite {

  private def withFixture[A](rowsPerGroup: Int = 8, rowsPerPage: Int = 4)(body: Path => A): A = {
    val dir = IndexFixtures.tempDir("lakeindex-index-builder")
    val path = dir.resolve("fixture.parquet")
    try {
      IndexFixtures.write(path, IndexFixtures.standardRows(32), rowsPerGroup, rowsPerPage)
      body(path)
    } finally {
      Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete)
    }
  }

  private val tableUuid = TableUuid.random()

  test("metadata tier builds complete range, xray and synopsis artifacts per field") {
    withFixture() { path =>
      val fileId = DataFileId(path.toString)
      val fields =
        Vector(FieldId(1), FieldId(2), FieldId(3), FieldId(4))
      val result = IndexBuilder.buildMetadata(
        new LocalInputFile(path),
        tableUuid,
        fileId,
        Files.size(path),
        fields,
        IndexType.metadataTier
      )
      val build = result.fold(error => fail(error.detail), identity)
      assert(build.missingFields.isEmpty)
      assert(build.artifacts.size == fields.size * IndexType.metadataTier.size)
      assert(build.metadataBytesReadEstimate > 0L)

      def artifactFor(fieldId: Int, indexType: IndexType): IndexArtifact = {
        val found = build.artifacts.filter(a =>
          a.identity.fieldId == FieldId(fieldId) && a.identity.indexType == indexType
        )
        assert(found.size == 1, s"expected one artifact for field $fieldId type $indexType")
        found.head
      }

      val range = artifactFor(1, IndexType.RangeBlocks).payload.asInstanceOf[RangeBlocksPayload]
      assert(range.rowCount == 32L)
      assert(range.complete)
      // Page index present: at least one row group is split into pages (more blocks than the four
      // row groups), and every block still tiles the file's rows exactly.
      assert(range.blocks.size > 4, s"expected page blocks, got ${range.blocks.size}")
      // Every block has conservative bounds for this non-null INT32 column.
      assert(range.blocks.forall(b => b.lower.isDefined && b.upper.isDefined))
      // The block containing row 0 starts at row 0 and includes day 0 as its lower bound.
      val first = range.blocks.sortBy(_.row.rowStart).head
      assert(first.row.rowStart == 0L)
      assert(first.lower.contains(RangeValue.SignedIntegral(0L)))

      val xray = artifactFor(1, IndexType.Xray).payload.asInstanceOf[XrayPayload]
      assert(xray.rowCount == 32L)
      assert(xray.complete)
      assert(xray.blocks.forall(_.ranges.nonEmpty))
      assert(xray.blocks.flatMap(_.ranges).forall(r => r.offset >= 0L && r.length > 0L))
      // Page index present: xray blocks follow the same page row grid as range blocks rather
      // than one whole row-group chunk span per row group.
      assert(xray.blocks.map(_.row) == range.blocks.map(_.row))
      assert(xray.blocks.size > 4)

      val synopsis = artifactFor(1, IndexType.Synopsis).payload.asInstanceOf[SynopsisPayload]
      assert(synopsis.rowCount == 32L)
      assert(synopsis.rowGroupCount == 4)
      assert(synopsis.nullCount.contains(0L))
      assert(synopsis.lower.contains(RangeValue.SignedIntegral(0L)))
      assert(synopsis.upper.contains(RangeValue.SignedIntegral(31L)))

      // The string column's footer bounds are unusable without an exactness flag, so range
      // blocks stay unknown (conservative) rather than pruning.
      val stringRange =
        artifactFor(3, IndexType.RangeBlocks).payload.asInstanceOf[RangeBlocksPayload]
      assert(stringRange.complete)
      assert(stringRange.blocks.forall(b => b.lower.isEmpty && b.upper.isEmpty))
    }
  }

  test("page-level xray includes dictionary spans and stays within the file") {
    val dir = IndexFixtures.tempDir("lakeindex-index-xray-dict")
    val path = dir.resolve("dict.parquet")
    try {
      IndexFixtures.write(
        path,
        IndexFixtures.standardRows(32),
        rowsPerGroup = 8,
        rowsPerPage = 4,
        dictionaryEncoding = true
      )
      val result = IndexBuilder.buildMetadata(
        new LocalInputFile(path),
        tableUuid,
        DataFileId(path.toString),
        Files.size(path),
        Vector(FieldId(1)),
        Vector(IndexType.Xray)
      )
      val xray = result.toOption.get.artifacts.head.payload.asInstanceOf[XrayPayload]
      assert(xray.complete)
      assert(xray.blocks.size > 4)
      val size = Files.size(path)
      assert(xray.blocks.forall(_.ranges.nonEmpty))
      assert(
        xray.blocks
          .flatMap(_.ranges)
          .forall(range =>
            range.offset >= 0L && range.length > 0L && range.offset + range.length <= size
          )
      )
    } finally {
      Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete)
    }
  }

  test("missing fields are reported and not guessed") {
    withFixture() { path =>
      val result = IndexBuilder.buildMetadata(
        new LocalInputFile(path),
        tableUuid,
        DataFileId(path.toString),
        Files.size(path),
        Vector(FieldId(99)),
        IndexType.metadataTier
      )
      val build = result.fold(error => fail(error.detail), identity)
      assert(build.artifacts.isEmpty)
      assert(build.missingFields == Vector(FieldId(99)))
    }
  }

  test("bloom tier reads values once and produces complete aligned blocks") {
    withFixture() { path =>
      val fileId = DataFileId(path.toString)
      val rangeResult = IndexBuilder.buildMetadata(
        new LocalInputFile(path),
        tableUuid,
        fileId,
        Files.size(path),
        Vector(FieldId(1)),
        Vector(IndexType.RangeBlocks)
      )
      val range =
        rangeResult.toOption.get.artifacts.head.payload.asInstanceOf[RangeBlocksPayload]
      val bloom = IndexBuilder
        .buildBloom(
          new LocalInputFile(path),
          tableUuid,
          fileId,
          Files.size(path),
          FieldId(1),
          range
        )
        .fold(error => fail(error.detail), identity)
      assert(bloom.dataBytesRead > 0L)
      val payload = bloom.artifact.payload.asInstanceOf[BloomPayload]
      assert(payload.rowCount == 32L)
      assert(payload.complete)
      assert(payload.valueKind.contains("signed-integral"))
      assert(payload.blocks.map(_.row) == range.blocks.map(_.row))

      val xrayResult = IndexBuilder.buildMetadata(
        new LocalInputFile(path),
        tableUuid,
        fileId,
        Files.size(path),
        Vector(FieldId(1)),
        Vector(IndexType.Xray)
      )
      val xray = xrayResult.toOption.get.artifacts.head.payload.asInstanceOf[XrayPayload]
      val lookupFile = LookupFile(
        fileId,
        Files.size(path),
        Some(32L),
        Map(
          FieldId(1) -> FieldIndexes(
            ranges = Some(range),
            xray = Some(xray),
            bloom = Some(payload)
          )
        )
      )
      // A present equality value keeps at least its block; an absent value prunes everything.
      val present = LookupPlanner.plan(
        LookupExpr.Cmp(Comparison(FieldId(1), ComparisonOp.Eq, Literal.DateLit(5))),
        Vector(lookupFile)
      )
      assert(present.coverage.complete)
      assert(present.coverage.prunedFiles == 0)
      val rows = present.candidates.flatMap(_.rowRanges)
      assert(rows.exists(r => r.startRow <= 5L && r.endRow > 5L))

      val absent = LookupPlanner.plan(
        LookupExpr.Cmp(Comparison(FieldId(1), ComparisonOp.Eq, Literal.DateLit(100))),
        Vector(lookupFile)
      )
      assert(absent.candidates.isEmpty)
      assert(absent.coverage.prunedFiles == 1)
    }
  }

  test("bloom on a string column prunes without any range bounds") {
    withFixture() { path =>
      val fileId = DataFileId(path.toString)
      val rangeResult = IndexBuilder.buildMetadata(
        new LocalInputFile(path),
        tableUuid,
        fileId,
        Files.size(path),
        Vector(FieldId(3)),
        Vector(IndexType.RangeBlocks)
      )
      val range =
        rangeResult.toOption.get.artifacts.head.payload.asInstanceOf[RangeBlocksPayload]
      val bloom = IndexBuilder
        .buildBloom(
          new LocalInputFile(path),
          tableUuid,
          fileId,
          Files.size(path),
          FieldId(3),
          range
        )
        .fold(error => fail(error.detail), identity)
      val payload = bloom.artifact.payload.asInstanceOf[BloomPayload]
      assert(payload.valueKind.contains("bytes"))
      val lookupFile = LookupFile(
        fileId,
        Files.size(path),
        Some(32L),
        Map(FieldId(3) -> FieldIndexes(ranges = Some(range), bloom = Some(payload)))
      )
      val present = LookupPlanner.plan(
        LookupExpr.Cmp(
          Comparison(FieldId(3), ComparisonOp.Eq, Literal.BytesLit(BloomFilter.utf8("n2")))
        ),
        Vector(lookupFile)
      )
      assert(present.candidates.nonEmpty)
      val matchedRows = present.candidates.flatMap(_.rowRanges)
      // Rows with name n2 are indices 2, 6, 10, ..., 30: every one must be inside candidates.
      Vector(2, 6, 10, 14, 18, 22, 26, 30).foreach { row =>
        assert(
          matchedRows.exists(r => r.startRow <= row.toLong && r.endRow > row.toLong),
          s"row $row was dropped from bloom candidates"
        )
      }
      val absent = LookupPlanner.plan(
        LookupExpr.Cmp(
          Comparison(FieldId(3), ComparisonOp.Eq, Literal.BytesLit(BloomFilter.utf8("absent")))
        ),
        Vector(lookupFile)
      )
      assert(absent.candidates.isEmpty)
    }
  }

  test("the value reader preserves null rows and row order") {
    val dir = IndexFixtures.tempDir("lakeindex-index-values")
    val path = dir.resolve("nulls.parquet")
    try {
      val rows = Vector(
        IndexFixtures.Row(Some(1), None, None, None),
        IndexFixtures.Row(None, None, Some("x"), None),
        IndexFixtures.Row(Some(3), None, None, Some(true)),
        IndexFixtures.Row(None, None, None, None)
      )
      IndexFixtures.write(path, rows, rowsPerGroup = 2, rowsPerPage = 2)
      val read = ParquetValueReader
        .readAll(new LocalInputFile(path), FieldId(1))
        .fold(error => fail(error.detail), identity)
      assert(read.values.length == 4)
      assert(read.values(0).contains(RangeValue.SignedIntegral(1L)))
      assert(read.values(1).isEmpty)
      assert(read.values(2).contains(RangeValue.SignedIntegral(3L)))
      assert(read.values(3).isEmpty)
      assert(read.dataBytesRead > 0L)
    } finally {
      Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete)
    }
  }
}
