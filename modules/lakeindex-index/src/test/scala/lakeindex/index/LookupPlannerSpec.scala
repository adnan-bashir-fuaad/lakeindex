// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.model.{DataFileId, FieldId, SnapshotId, TableUuid}
import lakeindex.parquet.RangeValue

final class LookupPlannerSpec extends AnyFunSuite {

  private val f1 = FieldId(1)
  private val f2 = FieldId(2)

  private def intBlock(
      start: Long,
      count: Long,
      lower: Int,
      upper: Int,
      allNull: Boolean = false
  ): BlockBounds =
    BlockBounds(
      RowBlock(start, count),
      allNull,
      if (allNull) None else Some(RangeValue.SignedIntegral(lower.toLong)),
      if (allNull) None else Some(RangeValue.SignedIntegral(upper.toLong))
    )

  private def file(
      id: String,
      ranges: Map[FieldId, RangeBlocksPayload],
      recordCount: Option[Long],
      bloom: Map[FieldId, BloomPayload] = Map.empty,
      xray: Map[FieldId, XrayPayload] = Map.empty
  ): LookupFile = {
    val fields = (ranges.keySet ++ bloom.keySet ++ xray.keySet)
      .map(field =>
        field -> FieldIndexes(
          ranges = ranges.get(field),
          xray = xray.get(field),
          bloom = bloom.get(field)
        )
      )
      .toMap
    LookupFile(DataFileId(id), 1000L, recordCount, fields)
  }

  private def cmp(fieldId: FieldId, op: ComparisonOp, literal: Literal): LookupExpr =
    LookupExpr.Cmp(Comparison(fieldId, op, literal))

  test("AND intersects candidate intervals across different block grids") {
    val f1Blocks = RangeBlocksPayload(
      20L,
      Vector(intBlock(0L, 10L, 0, 9), intBlock(10L, 10L, 10, 19))
    )
    val f2Blocks = RangeBlocksPayload(
      20L,
      Vector(intBlock(0L, 5L, 100, 104), intBlock(5L, 10L, 105, 109), intBlock(15L, 5L, 110, 114))
    )
    val lookupFile = file("a", Map(f1 -> f1Blocks, f2 -> f2Blocks), Some(20L))
    val expr = LookupExpr.And(
      Vector(
        cmp(f1, ComparisonOp.Ge, Literal.IntLit(8)),
        cmp(f2, ComparisonOp.Le, Literal.IntLit(104))
      )
    )
    val result = LookupPlanner.plan(expr, Vector(lookupFile))
    assert(result.coverage.complete)
    assert(result.candidates.size == 1)
    assert(result.candidates.head.rowRanges == Vector(RowRange(0L, 5L)))
  }

  test("OR unions and IN is equality-or over literals") {
    val f1Blocks =
      RangeBlocksPayload(20L, Vector(intBlock(0L, 10L, 0, 9), intBlock(10L, 10L, 10, 19)))
    val f2Blocks =
      RangeBlocksPayload(20L, Vector(intBlock(0L, 10L, 100, 109), intBlock(10L, 10L, 110, 119)))
    val lookupFile = file("a", Map(f1 -> f1Blocks, f2 -> f2Blocks), Some(20L))
    val or = LookupExpr.Or(
      Vector(
        cmp(f1, ComparisonOp.Eq, Literal.IntLit(3)),
        cmp(f2, ComparisonOp.Eq, Literal.IntLit(115))
      )
    )
    assert(
      LookupPlanner.plan(or, Vector(lookupFile)).candidates.head.rowRanges == Vector(
        RowRange(0L, 20L)
      )
    )

    val in = LookupExpr.In(f1, Vector(Literal.IntLit(3), Literal.IntLit(15)))
    assert(
      LookupPlanner.plan(in, Vector(lookupFile)).candidates.head.rowRanges == Vector(
        RowRange(0L, 20L)
      )
    )

    val one = LookupExpr.In(f1, Vector(Literal.IntLit(3)))
    assert(
      LookupPlanner.plan(one, Vector(lookupFile)).candidates.head.rowRanges == Vector(
        RowRange(0L, 10L)
      )
    )

    val none = LookupExpr.In(f1, Vector(Literal.IntLit(100), Literal.IntLit(200)))
    val empty = LookupPlanner.plan(none, Vector(lookupFile))
    assert(empty.candidates.isEmpty)
    assert(empty.coverage.prunedFiles == 1)
  }

  test("unindexed, incomplete or kind-unsafe files fall back conservatively") {
    val missing = LookupFile(DataFileId("missing"), 500L, Some(50L), Map.empty)
    val incomplete = file(
      "incomplete",
      Map(f1 -> RangeBlocksPayload(20L, Vector(intBlock(0L, 10L, 0, 9)))),
      Some(20L)
    )
    val expr = cmp(f1, ComparisonOp.Eq, Literal.IntLit(3))
    val result = LookupPlanner.plan(expr, Vector(missing, incomplete))
    assert(result.coverage.totalFiles == 2)
    assert(result.coverage.fallbackFiles == 2)
    assert(!result.coverage.complete)
    assert(result.candidates.size == 2)
    assert(result.candidates.forall(_.fallback))
    assert(
      result.candidates.find(_.fileId.value == "missing").get.rowRanges == Vector(RowRange(0L, 50L))
    )
  }

  test("AND prunes on an indexed conjunct while ignoring an unindexed one") {
    val f1Blocks = RangeBlocksPayload(10L, Vector(intBlock(0L, 10L, 0, 9)))
    val lookupFile = file("a", Map(f1 -> f1Blocks), Some(10L))
    val expr = LookupExpr.And(
      Vector(
        cmp(f1, ComparisonOp.Ge, Literal.IntLit(50)),
        cmp(f2, ComparisonOp.Eq, Literal.IntLit(1))
      )
    )
    val result = LookupPlanner.plan(expr, Vector(lookupFile))
    assert(result.coverage.complete)
    assert(result.candidates.isEmpty)
    assert(result.coverage.prunedFiles == 1)

    val onlyUnknown = LookupExpr.And(Vector(cmp(f2, ComparisonOp.Eq, Literal.IntLit(1))))
    val fallback = LookupPlanner.plan(onlyUnknown, Vector(lookupFile))
    assert(fallback.coverage.fallbackFiles == 1)
    assert(fallback.candidates.head.fallback)
  }

  test("all-null blocks prune, missing bounds and NaN bounds keep blocks") {
    val blocks = RangeBlocksPayload(
      30L,
      Vector(
        intBlock(0L, 10L, 0, 0, allNull = true),
        BlockBounds(RowBlock(10L, 10L), allNull = false, None, None),
        BlockBounds(
          RowBlock(20L, 10L),
          allNull = false,
          Some(RangeValue.Floating(Double.NaN)),
          Some(RangeValue.Floating(Double.NaN))
        )
      )
    )
    val lookupFile = file("a", Map(f1 -> blocks), Some(30L))
    val result = LookupPlanner.plan(
      cmp(f1, ComparisonOp.Lt, Literal.DoubleLit(1000.0d)),
      Vector(lookupFile)
    )
    assert(result.candidates.head.rowRanges == Vector(RowRange(10L, 20L)))
  }

  test("bloom refines equality but never prunes NaN or mismatched kinds") {
    val range = RangeBlocksPayload(20L, Vector(intBlock(0L, 10L, 0, 9), intBlock(10L, 10L, 10, 19)))
    val firstBits = BloomFilter.build(BloomParams.Default, Vector(RangeValue.SignedIntegral(1L)))
    val secondBits = BloomFilter.build(BloomParams.Default, Vector(RangeValue.SignedIntegral(15L)))
    val bloom = BloomPayload(
      20L,
      BloomParams.Default,
      Some("signed-integral"),
      Vector(BloomBlock(RowBlock(0L, 10L), firstBits), BloomBlock(RowBlock(10L, 10L), secondBits))
    )
    val lookupFile = file("a", Map(f1 -> range), Some(20L), bloom = Map(f1 -> bloom))

    val absent = LookupPlanner.plan(cmp(f1, ComparisonOp.Eq, Literal.IntLit(5)), Vector(lookupFile))
    assert(absent.candidates.isEmpty)

    val present =
      LookupPlanner.plan(cmp(f1, ComparisonOp.Eq, Literal.IntLit(15)), Vector(lookupFile))
    assert(present.candidates.head.rowRanges == Vector(RowRange(10L, 10L)))

    // Mismatched literal kind cannot safely use the bloom; range bounds still keep the blocks.
    val mismatch =
      LookupPlanner.plan(cmp(f1, ComparisonOp.Eq, Literal.DoubleLit(5.0d)), Vector(lookupFile))
    assert(mismatch.candidates.nonEmpty)

    // NaN never prunes.
    val nan = LookupPlanner.plan(
      LookupExpr.Cmp(Comparison(f1, ComparisonOp.Eq, Literal.DoubleLit(Double.NaN))),
      Vector(lookupFile)
    )
    assert(nan.candidates.nonEmpty)
  }

  test("xray byte ranges cover only intersecting candidate blocks and are deduplicated") {
    val range = RangeBlocksPayload(20L, Vector(intBlock(0L, 10L, 0, 9), intBlock(10L, 10L, 10, 19)))
    val xray = XrayPayload(
      20L,
      Vector(
        XrayBlock(RowBlock(0L, 10L), Vector(XrayRange(100L, 50L), XrayRange(0L, 10L))),
        XrayBlock(RowBlock(10L, 10L), Vector(XrayRange(300L, 70L)))
      )
    )
    val lookupFile =
      file("a", Map(f1 -> range, f2 -> range), Some(20L), xray = Map(f1 -> xray, f2 -> xray))
    val result = LookupPlanner.plan(
      cmp(f1, ComparisonOp.Eq, Literal.IntLit(15)),
      Vector(lookupFile),
      requestedFields = Vector(f2)
    )
    val candidate = result.candidates.head
    assert(candidate.rowRanges == Vector(RowRange(10L, 10L)))
    assert(candidate.byteRanges == Vector(ByteSpan(300L, 70L)))
  }

  test("satisficing limits report truncation instead of claiming absence") {
    val range = RangeBlocksPayload(10L, Vector(intBlock(0L, 10L, 0, 9)))
    val a = file("a", Map(f1 -> range), Some(10L))
    val b = file("b", Map(f1 -> range), Some(10L))
    val whole = LookupPlanner.plan(cmp(f1, ComparisonOp.Ge, Literal.IntLit(0)), Vector(a, b))
    assert(!whole.truncated)
    assert(whole.candidates.size == 2)

    val limited = LookupPlanner.plan(
      cmp(f1, ComparisonOp.Ge, Literal.IntLit(0)),
      Vector(a, b),
      maxBlocks = Some(1)
    )
    assert(limited.truncated)
    assert(limited.candidates.size == 1)
  }

  test("predicate shape omits literal values for safe telemetry") {
    val first = LookupExpr.Cmp(Comparison(f1, ComparisonOp.Eq, Literal.IntLit(1)))
    val second = LookupExpr.Cmp(Comparison(f1, ComparisonOp.Eq, Literal.IntLit(999)))
    assert(LookupExpr.shape(first) == "f1=int")
    assert(LookupExpr.shape(first) == LookupExpr.shape(second))
    assert(!LookupExpr.shape(first).contains("999"))
    val in = LookupExpr.In(f1, Vector(Literal.IntLit(1), Literal.LongLit(2L)))
    assert(LookupExpr.shape(in) == "f1 in (int,long)")
    val nested = LookupExpr.And(Vector(first, LookupExpr.Or(Vector(second))))
    assert(LookupExpr.shape(nested) == "(f1=int AND (f1=int))")
  }

  test("the lookup cache is bounded and evicts the oldest entry") {
    val cache = new LookupCache(maxEntries = 2)
    val uuid = TableUuid.random()
    val snapshot = SnapshotId(1L)
    def key(expr: String) = LookupCacheKey(uuid, snapshot, expr, Vector.empty, None, None, "sig")
    val result = LookupResult(LookupCoverage(0, 0, 0, 0), Vector.empty, truncated = false)
    cache.put(key("a"), result)
    cache.put(key("b"), result)
    assert(cache.get(key("a")).isDefined) // touch a so b is oldest
    cache.put(key("c"), result)
    assert(cache.size == 2)
    assert(cache.get(key("b")).isEmpty)
    assert(cache.get(key("a")).isDefined)
    assert(cache.get(key("c")).isDefined)
  }
}
