// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

/** Which footer statistics fields a chunk used.
  *
  * `ValueBounds` is `min_value`/`max_value`; `LegacyBounds` is the deprecated `min`/`max`. Legacy
  * binary bounds were commonly truncated without an exactness flag, so they are never treated as
  * safe bounds.
  */
sealed trait BoundsSource extends Product with Serializable

object BoundsSource {
  case object ValueBounds extends BoundsSource
  case object LegacyBounds extends BoundsSource
  case object Absent extends BoundsSource
}

/** One raw bound plus the conservative determination of whether it is a true bound. */
final case class StatBound(
    rawBytes: Vector[Byte],
    exact: Boolean,
    value: Option[RangeValue]
)

/** Statistics for one column chunk.
  *
  * A missing `nullCount` is not zero. A present statistics struct with no bounds is not an empty
  * range. `usableRange` is `None` unless both bounds are exact and decodable in one order.
  */
final case class ParquetStatistics(
    nullCount: Option[Long],
    distinctCount: Option[Long],
    nanCount: Option[Long],
    lower: Option[StatBound],
    upper: Option[StatBound],
    source: BoundsSource
) {

  def usableRange: Option[ValueRange] =
    for {
      lowerBound <- lower if lowerBound.exact
      upperBound <- upper if upperBound.exact
      lowerValue <- lowerBound.value
      upperValue <- upperBound.value
      range <- ValueRange.between(lowerValue, upperValue)
    } yield range

  def hasAnyBound: Boolean = lower.isDefined || upper.isDefined
}
