// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName

import lakeindex.model.FieldId
import lakeindex.parquet.RangeValue

/** Comparison operators supported by conservative pruning (conjunctive, single-column comparisons).
  * Shared by the measurement driver and the sidecar index layer.
  */
sealed trait ComparisonOp extends Product with Serializable
object ComparisonOp {
  case object Lt extends ComparisonOp
  case object Le extends ComparisonOp
  case object Gt extends ComparisonOp
  case object Ge extends ComparisonOp
  case object Eq extends ComparisonOp
}

/** Predicate literal, typed to the column's Parquet physical domain. */
sealed trait Literal extends Product with Serializable
object Literal {
  final case class IntLit(value: Int) extends Literal
  final case class LongLit(value: Long) extends Literal
  final case class DoubleLit(value: Double) extends Literal

  /** Iceberg DATE as days since the Unix epoch (Parquet INT32). */
  final case class DateLit(epochDay: Int) extends Literal

  /** Iceberg TIMESTAMP (without zone) as microseconds since the epoch (Parquet INT64). */
  final case class TimestampLit(epochMicros: Long) extends Literal

  /** BINARY / UTF-8 string values (Parquet BYTE_ARRAY). Equality is byte equality. */
  final case class BytesLit(value: Vector[Byte]) extends Literal

  /** ISO `yyyy-MM-dd`, the Iceberg expression literal form for DATE columns. */
  def isoDate(epochDay: Int): String = java.time.LocalDate.ofEpochDay(epochDay.toLong).toString

  /** Iceberg literal string `yyyy-MM-dd'T'HH:mm:ss` (UTC) for a TIMESTAMP column. */
  def isoTimestamp(epochMicros: Long): String =
    java.time.LocalDateTime
      .ofEpochSecond(
        math.floorDiv(epochMicros, 1000000L),
        (math.floorMod(epochMicros, 1000000L) * 1000L).toInt,
        java.time.ZoneOffset.UTC
      )
      .format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss"))
}

/** One conjunctive comparison on a top-level primitive column, keyed by Iceberg field ID. */
final case class Comparison(fieldId: FieldId, op: ComparisonOp, literal: Literal) {
  def literalValue: RangeValue = literal match {
    case Literal.IntLit(value)     => RangeValue.SignedIntegral(value.toLong)
    case Literal.LongLit(value)    => RangeValue.SignedIntegral(value)
    case Literal.DateLit(day)      => RangeValue.SignedIntegral(day.toLong)
    case Literal.TimestampLit(mib) => RangeValue.SignedIntegral(mib)
    case Literal.DoubleLit(v)      => RangeValue.Floating(v)
    case Literal.BytesLit(v)       => RangeValue.Bytes(v)
  }

  def opText: String = op match {
    case ComparisonOp.Lt => "<"
    case ComparisonOp.Le => "<="
    case ComparisonOp.Gt => ">"
    case ComparisonOp.Ge => ">="
    case ComparisonOp.Eq => "="
  }

  def text: String = s"f${fieldId.value}$opText$literal"
}

/** A conjunction of comparisons. Every comparison must hold for a row to match. */
final case class Predicate(label: String, comparisons: Vector[Comparison]) {
  require(comparisons.nonEmpty, "predicate needs at least one comparison")

  /** Distinct predicate fields in first-appearance order. */
  def fields: Vector[FieldId] = comparisons.map(_.fieldId).distinct

  def render: String = comparisons.map(_.text).mkString("(", " AND ", ")")
}

object PredicateOps {

  /** Row-level evaluation with IEEE semantics: NaN matches no comparison. */
  def matches(comparison: Comparison, value: RangeValue): Boolean =
    compare(value, comparison.literalValue) match {
      case Some(order) => holds(comparison.op, order)
      case None        => false
    }

  def holds(op: ComparisonOp, order: Int): Boolean = op match {
    case ComparisonOp.Lt => order < 0
    case ComparisonOp.Le => order <= 0
    case ComparisonOp.Gt => order > 0
    case ComparisonOp.Ge => order >= 0
    case ComparisonOp.Eq => order == 0
  }

  /** `None` when the operands are not comparable (kind mismatch or NaN). */
  def compare(left: RangeValue, right: RangeValue): Option[Int] =
    (left, right) match {
      case (RangeValue.Floating(a), RangeValue.Floating(b)) if a.isNaN || b.isNaN => None
      case _ => RangeValue.compare(left, right)
    }

  /** Conservative interval test: true when values in `[lower, upper]` *may* match.
    *
    * Missing or unusable bounds, mismatched kinds and NaN bounds always keep the interval: false
    * positives are allowed, false negatives are correctness bugs (CLAUDE.md §3). An all-null
    * interval cannot match a comparison (SQL three-valued logic: NULL < x is never true).
    */
  def intervalMayMatch(
      comparison: Comparison,
      lower: Option[RangeValue],
      upper: Option[RangeValue],
      allNull: Boolean
  ): Boolean = {
    if (allNull) return false
    val literal = comparison.literalValue
    def boundSatisfies(bound: RangeValue, predicate: Int => Boolean): Boolean =
      compare(bound, literal).forall(predicate)
    comparison.op match {
      case ComparisonOp.Lt => lower.forall(bound => boundSatisfies(bound, _ < 0))
      case ComparisonOp.Le => lower.forall(bound => boundSatisfies(bound, _ <= 0))
      case ComparisonOp.Gt => upper.forall(bound => boundSatisfies(bound, _ > 0))
      case ComparisonOp.Ge => upper.forall(bound => boundSatisfies(bound, _ >= 0))
      case ComparisonOp.Eq =>
        lower.forall(bound => boundSatisfies(bound, _ <= 0)) &&
        upper.forall(bound => boundSatisfies(bound, _ >= 0))
    }
  }
}

object PredicateValidation {

  /** Fails fast when a literal cannot belong to the column's physical type. */
  def literalFits(physical: PrimitiveTypeName, literal: Literal): Boolean =
    (physical, literal) match {
      case (PrimitiveTypeName.INT32, _: Literal.IntLit)                  => true
      case (PrimitiveTypeName.INT32, _: Literal.DateLit)                 => true
      case (PrimitiveTypeName.INT64, _: Literal.LongLit)                 => true
      case (PrimitiveTypeName.INT64, _: Literal.TimestampLit)            => true
      case (PrimitiveTypeName.DOUBLE, _: Literal.DoubleLit)              => true
      case (PrimitiveTypeName.FLOAT, _: Literal.DoubleLit)               => true
      case (PrimitiveTypeName.BINARY, _: Literal.BytesLit)               => true
      case (PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY, _: Literal.BytesLit) => true
      case _                                                             => false
    }

  def requireFits(comparison: Comparison, physical: PrimitiveTypeName, columnName: String): Unit =
    if (!literalFits(physical, comparison.literal)) {
      throw new IllegalArgumentException(
        s"${comparison.text}: literal ${comparison.literal} does not fit column '$columnName' " +
          s"of physical type $physical"
      )
    }
}
