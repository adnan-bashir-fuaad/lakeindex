// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.index._
import lakeindex.model.FieldId
import lakeindex.parquet.RangeValue

/** Conservative evaluation rules (CLAUDE.md §3): false positives allowed, false negatives never.
  */
final class PredicatePruningSpec extends AnyFunSuite {

  private val field = FieldId(1)
  private def intLit(value: Int) = RangeValue.SignedIntegral(value.toLong)
  private def cmp(op: ComparisonOp, value: Int): Comparison =
    Comparison(field, op, Literal.IntLit(value))

  test("missing bounds never prune") {
    for (
      op <- Vector(
        ComparisonOp.Lt,
        ComparisonOp.Le,
        ComparisonOp.Gt,
        ComparisonOp.Ge,
        ComparisonOp.Eq
      )
    )
      assert(PredicateOps.intervalMayMatch(cmp(op, 10), None, None, allNull = false))
  }

  test("integer range pruning is conservative at the boundaries") {
    // interval [10, 20]
    val lower = Some(intLit(10))
    val upper = Some(intLit(20))
    assert(!PredicateOps.intervalMayMatch(cmp(ComparisonOp.Lt, 10), lower, upper, false))
    assert(PredicateOps.intervalMayMatch(cmp(ComparisonOp.Lt, 11), lower, upper, false))
    assert(!PredicateOps.intervalMayMatch(cmp(ComparisonOp.Le, 9), lower, upper, false))
    assert(PredicateOps.intervalMayMatch(cmp(ComparisonOp.Le, 10), lower, upper, false))
    assert(!PredicateOps.intervalMayMatch(cmp(ComparisonOp.Gt, 20), lower, upper, false))
    assert(PredicateOps.intervalMayMatch(cmp(ComparisonOp.Gt, 19), lower, upper, false))
    assert(!PredicateOps.intervalMayMatch(cmp(ComparisonOp.Ge, 21), lower, upper, false))
    assert(PredicateOps.intervalMayMatch(cmp(ComparisonOp.Ge, 20), lower, upper, false))
    assert(!PredicateOps.intervalMayMatch(cmp(ComparisonOp.Eq, 9), lower, upper, false))
    assert(PredicateOps.intervalMayMatch(cmp(ComparisonOp.Eq, 10), lower, upper, false))
    assert(PredicateOps.intervalMayMatch(cmp(ComparisonOp.Eq, 20), lower, upper, false))
    assert(!PredicateOps.intervalMayMatch(cmp(ComparisonOp.Eq, 21), lower, upper, false))
  }

  test("all-null chunks never match a comparison") {
    assert(!PredicateOps.intervalMayMatch(cmp(ComparisonOp.Eq, 10), None, None, allNull = true))
    assert(!PredicateOps.intervalMayMatch(cmp(ComparisonOp.Lt, 10), None, None, allNull = true))
  }

  test("NaN bounds keep the interval (never prune)") {
    val nan = Some(RangeValue.Floating(Double.NaN))
    val comparison = Comparison(field, ComparisonOp.Lt, Literal.DoubleLit(5.0d))
    assert(PredicateOps.intervalMayMatch(comparison, nan, nan, allNull = false))
  }

  test("NaN row values never match a comparison (IEEE semantics)") {
    val comparison = Comparison(field, ComparisonOp.Gt, Literal.DoubleLit(0.0d))
    assert(!PredicateOps.matches(comparison, RangeValue.Floating(Double.NaN)))
    val eq = Comparison(field, ComparisonOp.Eq, Literal.DoubleLit(Double.NaN))
    assert(!PredicateOps.matches(eq, RangeValue.Floating(Double.NaN)))
  }

  test("kind mismatch never matches a row and never prunes an interval") {
    val doubleComparison = Comparison(field, ComparisonOp.Eq, Literal.DoubleLit(1.0d))
    assert(!PredicateOps.matches(doubleComparison, intLit(1)))
    assert(PredicateOps.intervalMayMatch(doubleComparison, Some(intLit(1)), Some(intLit(1)), false))
  }

  test("literal type validation rejects mismatched physical types") {
    import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName._
    assert(PredicateValidation.literalFits(INT32, Literal.DateLit(1000)))
    assert(PredicateValidation.literalFits(INT32, Literal.IntLit(1)))
    assert(PredicateValidation.literalFits(INT64, Literal.LongLit(1L)))
    assert(PredicateValidation.literalFits(DOUBLE, Literal.DoubleLit(1.0d)))
    assert(!PredicateValidation.literalFits(DOUBLE, Literal.IntLit(1)))
    assert(!PredicateValidation.literalFits(INT32, Literal.DoubleLit(1.0d)))
    assert(!PredicateValidation.literalFits(BINARY, Literal.IntLit(1)))
  }
}
