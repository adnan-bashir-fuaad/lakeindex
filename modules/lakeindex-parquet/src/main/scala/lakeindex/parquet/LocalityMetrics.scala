// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import lakeindex.model.FieldId

/** What one column chunk contributes to locality arithmetic.
  *
  * `boundsPresent` means the chunk carried at least one bound. `usableRange` is present only when
  * both bounds are exact, decodable and well ordered. The distinction matters: a missing bound and
  * a truncated bound are both unusable, but they are different facts.
  */
final case class FieldRangeObservation(
    rowGroupOrdinal: Int,
    boundsPresent: Boolean,
    usableRange: Option[ValueRange]
)

/** Range-overlap and locality signals for one field in one file.
  *
  * Pair counts are over row groups with usable ranges of the same value kind. Ratios are `None`
  * when there is no comparable pair, never `0.0` by default.
  */
final case class FieldLocality(
    fieldId: FieldId,
    path: Vector[String],
    columnChunks: Int,
    usableRanges: Int,
    missingBounds: Int,
    unusableBounds: Int,
    overlappingPairs: Long,
    comparablePairs: Long,
    maxConcurrentOverlap: Int,
    adjacentDisjointPairs: Long,
    adjacentPairs: Long
) {

  /** Fraction of comparable row-group pairs whose ranges intersect; high means poor locality. */
  def overlapPairRatio: Option[Double] = ratio(overlappingPairs, comparablePairs)

  /** Fraction of consecutive usable row groups whose ranges are strictly disjoint and increasing.
    */
  def adjacentDisjointRatio: Option[Double] = ratio(adjacentDisjointPairs, adjacentPairs)

  private def ratio(numerator: Long, denominator: Long): Option[Double] =
    if (denominator <= 0L) None else Some(numerator.toDouble / denominator.toDouble)
}

object LocalityMetrics {

  def compute(
      fieldId: FieldId,
      path: Vector[String],
      observations: Vector[FieldRangeObservation]
  ): FieldLocality = {
    val sorted = observations.sortBy(_.rowGroupOrdinal)
    val usable = sorted.flatMap(observation =>
      observation.usableRange.map(range => (observation.rowGroupOrdinal, range))
    )
    val byKind = usable.groupBy { case (_, range) => RangeValue.kind(range.lower) }

    val overlappingPairs =
      byKind.valuesIterator.map(group => countOverlappingPairs(group.map(_._2))).sum
    val comparablePairs = byKind.valuesIterator.map { group =>
      val size = group.size.toLong
      size * (size - 1L) / 2L
    }.sum
    val maxConcurrentOverlap =
      if (byKind.isEmpty) 0
      else byKind.valuesIterator.map(group => maxConcurrent(group.map(_._2))).max

    var adjacentPairs = 0L
    var adjacentDisjointPairs = 0L
    var index = 0
    while (index + 1 < sorted.size) {
      val left = sorted(index)
      val right = sorted(index + 1)
      (left.usableRange, right.usableRange) match {
        case (Some(leftRange), Some(rightRange))
            if RangeValue.kind(leftRange.lower) == RangeValue.kind(rightRange.lower) =>
          adjacentPairs += 1L
          val disjoint =
            RangeValue.compare(leftRange.upper, rightRange.lower).exists(_ < 0)
          if (disjoint) adjacentDisjointPairs += 1L
        case _ => ()
      }
      index += 1
    }

    FieldLocality(
      fieldId = fieldId,
      path = path,
      columnChunks = observations.size,
      usableRanges = usable.size,
      missingBounds = observations.count(observation => !observation.boundsPresent),
      unusableBounds = observations.count(observation =>
        observation.boundsPresent && observation.usableRange.isEmpty
      ),
      overlappingPairs = overlappingPairs,
      comparablePairs = comparablePairs,
      maxConcurrentOverlap = maxConcurrentOverlap,
      adjacentDisjointPairs = adjacentDisjointPairs,
      adjacentPairs = adjacentPairs
    )
  }

  /** Count intersecting inclusive pairs in O(n log n).
    *
    * Sort by lower bound; a previous interval is disjoint exactly when its upper bound is strictly
    * below the current lower bound. A Fenwick tree over compressed upper bounds counts those.
    */
  private def countOverlappingPairs(ranges: Vector[ValueRange]): Int = {
    if (ranges.size < 2) 0
    else {
      val ordering = RangeValue.ordering
      val sorted = ranges.sortBy(_.lower)(ordering)
      val upperBounds = sorted.map(_.upper).distinct.sorted(ordering)
      val counts = new Fenwick(upperBounds.size)
      var processed = 0
      var overlapping = 0
      var index = 0
      while (index < sorted.size) {
        val range = sorted(index)
        val firstNotLess = lowerBound(upperBounds, range.lower, ordering)
        val disjoint = counts.prefixSum(firstNotLess)
        overlapping += processed - disjoint
        counts.add(indexOf(upperBounds, range.upper, ordering), 1)
        processed += 1
        index += 1
      }
      overlapping
    }
  }

  /** Maximum number of simultaneously active inclusive intervals. */
  private def maxConcurrent(ranges: Vector[ValueRange]): Int = {
    val ordering = RangeValue.ordering
    val events = ranges.flatMap(range => Vector((range.lower, 1), (range.upper, -1)))
    val sorted = events.sortWith { case ((left, leftDelta), (right, rightDelta)) =>
      val compared = ordering.compare(left, right)
      if (compared != 0) compared < 0 else leftDelta > rightDelta
    }
    var current = 0
    var maximum = 0
    var index = 0
    while (index < sorted.size) {
      current += sorted(index)._2
      if (current > maximum) maximum = current
      index += 1
    }
    maximum
  }

  private def lowerBound(
      values: Vector[RangeValue],
      target: RangeValue,
      ordering: Ordering[RangeValue]
  ): Int = {
    var low = 0
    var high = values.size
    while (low < high) {
      val middle = (low + high) >>> 1
      if (ordering.compare(values(middle), target) < 0) low = middle + 1
      else high = middle
    }
    low
  }

  private def indexOf(
      values: Vector[RangeValue],
      target: RangeValue,
      ordering: Ordering[RangeValue]
  ): Int = {
    val index = lowerBound(values, target, ordering)
    if (index >= values.size || ordering.compare(values(index), target) != 0) {
      throw new IllegalStateException("upper bound disappeared from the compressed coordinate set")
    }
    index
  }

  private final class Fenwick(size: Int) {
    private val tree = new Array[Int](size + 1)

    def add(index: Int, delta: Int): Unit = {
      var cursor = index + 1
      while (cursor < tree.length) {
        tree(cursor) += delta
        cursor += cursor & -cursor
      }
    }

    /** Sum over `[0, endExclusive)`. */
    def prefixSum(endExclusive: Int): Int = {
      var cursor = endExclusive
      var total = 0
      while (cursor > 0) {
        total += tree(cursor)
        cursor -= cursor & -cursor
      }
      total
    }
  }
}
