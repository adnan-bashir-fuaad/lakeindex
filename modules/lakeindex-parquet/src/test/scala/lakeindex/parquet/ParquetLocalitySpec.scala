// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.model.FieldId

final class ParquetLocalitySpec extends AnyFunSuite {

  private def integralRange(lower: Long, upper: Long): ValueRange =
    ValueRange(RangeValue.SignedIntegral(lower), RangeValue.SignedIntegral(upper))

  private def observation(rowGroup: Int, range: Option[ValueRange], boundsPresent: Boolean = true) =
    FieldRangeObservation(rowGroup, boundsPresent, range)

  private def compute(observations: FieldRangeObservation*): FieldLocality =
    LocalityMetrics.compute(FieldId(1), Vector("field"), observations.toVector)

  test("sorted disjoint ranges have no overlapping pairs and full adjacent disjointness") {
    val locality = compute(
      observation(0, Some(integralRange(1, 2))),
      observation(1, Some(integralRange(3, 4))),
      observation(2, Some(integralRange(5, 6)))
    )

    assert(locality.usableRanges == 3)
    assert(locality.comparablePairs == 3L)
    assert(locality.overlappingPairs == 0L)
    assert(locality.maxConcurrentOverlap == 1)
    assert(locality.adjacentPairs == 2L)
    assert(locality.adjacentDisjointPairs == 2L)
    assert(locality.overlapPairRatio.contains(0.0d))
    assert(locality.adjacentDisjointRatio.contains(1.0d))
  }

  test("fully overlapping ranges count every pair and peak concurrency") {
    val locality = compute(
      observation(0, Some(integralRange(10, 100))),
      observation(1, Some(integralRange(20, 90))),
      observation(2, Some(integralRange(30, 80)))
    )

    assert(locality.comparablePairs == 3L)
    assert(locality.overlappingPairs == 3L)
    assert(locality.maxConcurrentOverlap == 3)
    assert(locality.adjacentDisjointPairs == 0L)
    assert(locality.overlapPairRatio.contains(1.0d))
  }

  test("partial overlap counts only intersecting pairs") {
    val locality = compute(
      observation(0, Some(integralRange(1, 5))),
      observation(1, Some(integralRange(4, 8))),
      observation(2, Some(integralRange(7, 10)))
    )

    assert(locality.comparablePairs == 3L)
    assert(locality.overlappingPairs == 2L)
    assert(locality.maxConcurrentOverlap == 2)
    assert(locality.adjacentDisjointPairs == 0L)
  }

  test("touching inclusive ranges overlap") {
    val locality = compute(
      observation(0, Some(integralRange(1, 2))),
      observation(1, Some(integralRange(2, 3)))
    )

    assert(locality.overlappingPairs == 1L)
    assert(locality.adjacentPairs == 1L)
    assert(locality.adjacentDisjointPairs == 0L)
  }

  test("missing and unusable bounds are counted separately from usable ranges") {
    val locality = compute(
      observation(0, Some(integralRange(1, 2))),
      observation(1, None, boundsPresent = true),
      observation(2, None, boundsPresent = false)
    )

    assert(locality.columnChunks == 3)
    assert(locality.usableRanges == 1)
    assert(locality.unusableBounds == 1)
    assert(locality.missingBounds == 1)
    assert(locality.comparablePairs == 0L)
    assert(locality.overlapPairRatio.isEmpty)
    assert(locality.adjacentDisjointRatio.isEmpty)
  }

  test("mixed value kinds stay incomparable instead of throwing") {
    val locality = compute(
      observation(0, Some(integralRange(1, 2))),
      observation(1, Some(ValueRange(RangeValue.Bytes(Vector(1)), RangeValue.Bytes(Vector(2)))))
    )

    assert(locality.usableRanges == 2)
    assert(locality.comparablePairs == 0L)
    assert(locality.overlappingPairs == 0L)
    assert(locality.maxConcurrentOverlap == 1)
    assert(locality.adjacentPairs == 0L)
  }

  test("byte ordering is unsigned lexicographic") {
    assert(
      RangeValue
        .compare(
          RangeValue.Bytes(Vector(0xff.toByte)),
          RangeValue.Bytes(Vector(0x00.toByte))
        )
        .contains(1)
    )
    assert(
      RangeValue
        .compare(
          RangeValue.Bytes(Vector(1, 0)),
          RangeValue.Bytes(Vector(1))
        )
        .contains(1)
    )
    assert(
      RangeValue
        .compare(
          RangeValue.Bytes(Vector(1, 2)),
          RangeValue.Bytes(Vector(1, 2))
        )
        .contains(0)
    )
  }

  test("unsigned and two's-complement integer ordering is preserved") {
    assert(
      RangeValue
        .compare(
          RangeValue.UnsignedIntegral(-1L),
          RangeValue.UnsignedIntegral(0L)
        )
        .contains(1)
    )
    assert(
      RangeValue
        .compare(
          RangeValue.SignedBigInt(BigInt(-5)),
          RangeValue.SignedBigInt(BigInt(3))
        )
        .contains(-1)
    )
  }

  test("a reversed range is not constructed") {
    assert(ValueRange.between(RangeValue.SignedIntegral(10), RangeValue.SignedIntegral(1)).isEmpty)
    assert(ValueRange.between(RangeValue.SignedIntegral(1), RangeValue.SignedIntegral(1)).isDefined)
  }

  test("a single usable range has no pairs and no ratios") {
    val locality = compute(observation(0, Some(integralRange(1, 2))))
    assert(locality.usableRanges == 1)
    assert(locality.comparablePairs == 0L)
    assert(locality.maxConcurrentOverlap == 1)
    assert(locality.adjacentPairs == 0L)
    assert(locality.overlapPairRatio.isEmpty)
    assert(locality.adjacentDisjointRatio.isEmpty)
  }
}
