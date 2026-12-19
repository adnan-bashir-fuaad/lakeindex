// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.index._
import lakeindex.model.FieldId

final class IndexLookupEngineSelectionSpec extends AnyFunSuite {

  test("lazy lookup selection includes only fields and index types needed for the expression") {
    val range = LookupExpr.Cmp(
      Comparison(FieldId(1), ComparisonOp.Ge, Literal.IntLit(10))
    )
    val rangeSelection = IndexLookupEngine.requiredArtifacts(range, Vector(FieldId(2)))
    assert(rangeSelection.fields == Set(FieldId(1), FieldId(2)))
    assert(rangeSelection.types == Set(IndexType.RangeBlocks, IndexType.Xray))

    val equality = LookupExpr.Cmp(
      Comparison(FieldId(1), ComparisonOp.Eq, Literal.IntLit(10))
    )
    val equalitySelection = IndexLookupEngine.requiredArtifacts(equality, Vector(FieldId(2)))
    assert(equalitySelection.fields == Set(FieldId(1), FieldId(2)))
    assert(
      equalitySelection.types == Set(IndexType.RangeBlocks, IndexType.BloomBlocks, IndexType.Xray)
    )

    val inList = LookupExpr.In(FieldId(3), Vector(Literal.LongLit(1L), Literal.LongLit(2L)))
    val inSelection = IndexLookupEngine.requiredArtifacts(inList, Vector.empty)
    assert(inSelection.fields == Set(FieldId(3)))
    assert(inSelection.types == Set(IndexType.RangeBlocks, IndexType.BloomBlocks, IndexType.Xray))
    assert(equalitySelection.types != Set(IndexType.Synopsis))
  }

  test("lazy lookup selection propagates through junctions and respects empty projections") {
    val range = LookupExpr.Cmp(
      Comparison(FieldId(1), ComparisonOp.Lt, Literal.DateLit(100))
    )
    val equality = LookupExpr.Cmp(
      Comparison(FieldId(2), ComparisonOp.Eq, Literal.BytesLit(BloomFilter.utf8("x")))
    )
    val both =
      IndexLookupEngine.requiredArtifacts(LookupExpr.Or(Vector(range, equality)), Vector.empty)
    assert(both.fields == Set(FieldId(1), FieldId(2)))
    assert(both.types.contains(IndexType.BloomBlocks))
    assert(both.types.contains(IndexType.RangeBlocks))
    assert(both.types.contains(IndexType.Xray))

    val projectionOnly =
      IndexLookupEngine.requiredArtifacts(LookupExpr.And(Vector.empty), Vector(FieldId(5)))
    assert(projectionOnly.fields == Set(FieldId(5)))
    assert(projectionOnly.types == Set(IndexType.Xray))

    val nothing = IndexLookupEngine.requiredArtifacts(LookupExpr.And(Vector.empty), Vector.empty)
    assert(nothing.fields.isEmpty)
    assert(nothing.types.isEmpty)
  }
}
