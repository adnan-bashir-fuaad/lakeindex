// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark

import java.math.RoundingMode
import java.nio.charset.StandardCharsets
import java.security.MessageDigest

/** How a result column participates in equivalence checking. */
sealed trait ColumnKind extends Product with Serializable

object ColumnKind {
  case object Exact extends ColumnKind
  case object Floating extends ColumnKind
}

final case class ResultColumn(name: String, kind: ColumnKind) {
  require(name.nonEmpty, "column name must be non-empty")
}

/** A JDBC result value, kept typed so exact and floating comparisons stay distinguishable. */
sealed trait CellValue extends Product with Serializable

object CellValue {
  case object Null extends CellValue
  final case class Bool(value: Boolean) extends CellValue
  final case class Integral(value: Long) extends CellValue
  final case class Decimal(value: BigDecimal) extends CellValue
  final case class Floating(value: Double) extends CellValue
  final case class Text(value: String) extends CellValue
  final case class Bytes(value: Vector[Byte]) extends CellValue
}

final case class ResultSet(columns: Vector[ResultColumn], rows: Vector[Vector[CellValue]])

/** Comparison policy.
  *
  * `hasLimit` plus `orderIsTotal` guard ARCHITECTURE §10.4: a query with LIMIT and without a total
  * ORDER BY has no valid result-equivalence comparison.
  */
final case class ComparisonConfig(
    relativeTolerance: Double = ResultComparator.DefaultRelativeTolerance,
    hasLimit: Boolean = false,
    orderIsTotal: Boolean = true
)

sealed trait InvalidReason extends Product with Serializable

object InvalidReason {
  case object LimitWithoutTotalOrder extends InvalidReason
  final case class InvalidTolerance(value: Double) extends InvalidReason
}

sealed trait ComparisonResult extends Product with Serializable

object ComparisonResult {
  final case class Equivalent(rowCount: Int, digest: String) extends ComparisonResult
  final case class Invalid(reason: InvalidReason) extends ComparisonResult
  final case class RowCountMismatch(expected: Int, actual: Int) extends ComparisonResult
  final case class SchemaMismatch(expected: Vector[ResultColumn], actual: Vector[ResultColumn])
      extends ComparisonResult
  final case class MalformedResult(side: String, message: String) extends ComparisonResult
  final case class ValueMismatch(
      row: Int,
      column: String,
      expected: CellValue,
      actual: CellValue,
      detail: String
  ) extends ComparisonResult
}

/** Deterministic, tolerance-aware result equivalence (ARCHITECTURE §10.4).
  *
  * Rows are compared as an ordered multiset: both sides are sorted with a total order over typed
  * cell values, then paired. Non-floating columns must match exactly. Floating columns use a mixed
  * relative/absolute tolerance anchored at 1.0, so values near zero are not held to bit identity.
  * The recorded digest rounds floating values; it is a convenience, never the authority.
  */
object ResultComparator {

  val DefaultRelativeTolerance: Double = 1e-9

  def compare(
      expected: ResultSet,
      actual: ResultSet,
      config: ComparisonConfig = ComparisonConfig()
  ): ComparisonResult =
    validate(expected, actual, config)
      .getOrElse(compareRows(expected, actual, config, sortRows = true))

  /** Compare rows in the order the engine returned them.
    *
    * This is the determinism check for a `LIMIT` query whose total order has been verified by
    * inspection: [[compare]] sorts rows and therefore cannot notice ties resolving differently
    * between runs.
    */
  def compareInOrder(
      expected: ResultSet,
      actual: ResultSet,
      config: ComparisonConfig = ComparisonConfig()
  ): ComparisonResult =
    validate(expected, actual, config)
      .getOrElse(compareRows(expected, actual, config, sortRows = false))

  private def validate(
      expected: ResultSet,
      actual: ResultSet,
      config: ComparisonConfig
  ): Option[ComparisonResult] = {
    if (config.hasLimit && !config.orderIsTotal)
      Some(ComparisonResult.Invalid(InvalidReason.LimitWithoutTotalOrder))
    else if (!java.lang.Double.isFinite(config.relativeTolerance) || config.relativeTolerance < 0.0)
      Some(ComparisonResult.Invalid(InvalidReason.InvalidTolerance(config.relativeTolerance)))
    else
      validateShape(expected, "expected") match {
        case Some(message) => Some(ComparisonResult.MalformedResult("expected", message))
        case None =>
          validateShape(actual, "actual") match {
            case Some(message) => Some(ComparisonResult.MalformedResult("actual", message))
            case None =>
              if (expected.rows.size != actual.rows.size)
                Some(ComparisonResult.RowCountMismatch(expected.rows.size, actual.rows.size))
              else if (expected.columns != actual.columns)
                Some(ComparisonResult.SchemaMismatch(expected.columns, actual.columns))
              else None
          }
      }
  }

  private def validateShape(result: ResultSet, side: String): Option[String] =
    result.rows.zipWithIndex.collectFirst {
      case (row, index) if row.size != result.columns.size =>
        s"$side row $index has ${row.size} values but ${result.columns.size} columns were declared"
    }

  private def compareRows(
      expected: ResultSet,
      actual: ResultSet,
      config: ComparisonConfig,
      sortRows: Boolean
  ): ComparisonResult = {
    val comparedExpected = if (sortRows) expected.rows.sorted(rowOrdering) else expected.rows
    val comparedActual = if (sortRows) actual.rows.sorted(rowOrdering) else actual.rows

    var rowIndex = 0
    while (rowIndex < comparedExpected.size) {
      val expectedRow = comparedExpected(rowIndex)
      val actualRow = comparedActual(rowIndex)

      var columnIndex = 0
      while (columnIndex < expected.columns.size) {
        val column = expected.columns(columnIndex)
        compareValue(
          expectedRow(columnIndex),
          actualRow(columnIndex),
          column.kind,
          config.relativeTolerance
        ) match {
          case Some(detail) =>
            return ComparisonResult.ValueMismatch(
              row = rowIndex,
              column = column.name,
              expected = expectedRow(columnIndex),
              actual = actualRow(columnIndex),
              detail = detail
            )
          case None => ()
        }
        columnIndex += 1
      }
      rowIndex += 1
    }

    ComparisonResult.Equivalent(
      rowCount = comparedExpected.size,
      digest = digest(comparedExpected, expected.columns, config.relativeTolerance)
    )
  }

  private def compareValue(
      expected: CellValue,
      actual: CellValue,
      kind: ColumnKind,
      tolerance: Double
  ): Option[String] =
    (expected, actual) match {
      case (CellValue.Null, CellValue.Null) => None
      case (CellValue.Null, _)              => Some("expected null but found a value")
      case (_, CellValue.Null)              => Some("found null where a value was expected")
      case (CellValue.Floating(e), CellValue.Floating(a)) if kind == ColumnKind.Floating =>
        if (withinTolerance(e, a, tolerance)) None
        else Some(f"difference ${math.abs(e - a)} exceeds relative tolerance $tolerance%.1e")
      case (CellValue.Floating(_), _) | (_, CellValue.Floating(_)) if kind == ColumnKind.Floating =>
        Some("floating column contains a non-floating value")
      case _ =>
        if (expected == actual) None else Some("values differ")
    }

  private def withinTolerance(expected: Double, actual: Double, tolerance: Double): Boolean =
    if (expected.isNaN || actual.isNaN) expected.isNaN && actual.isNaN
    else if (expected.isInfinite || actual.isInfinite) expected == actual
    else {
      val scale = math.max(1.0, math.max(math.abs(expected), math.abs(actual)))
      math.abs(expected - actual) <= tolerance * scale
    }

  private def digest(
      rows: Vector[Vector[CellValue]],
      columns: Vector[ResultColumn],
      tolerance: Double
  ): String = {
    val messageDigest = MessageDigest.getInstance("SHA-256")

    rows.foreach { row =>
      row.zip(columns).foreach { case (value, column) =>
        val token = canonical(value, column.kind, tolerance)
        messageDigest.update(token.getBytes(StandardCharsets.UTF_8))
        messageDigest.update('\t'.toByte)
      }
      messageDigest.update('\n'.toByte)
    }

    messageDigest.digest().map(byte => f"${byte & 0xff}%02x").mkString
  }

  private def canonical(value: CellValue, kind: ColumnKind, tolerance: Double): String =
    value match {
      case CellValue.Null        => "n"
      case CellValue.Bool(v)     => s"b:$v"
      case CellValue.Integral(v) => s"i:$v"
      case CellValue.Decimal(v)  => s"d:${v.bigDecimal.stripTrailingZeros.toPlainString}"
      case CellValue.Floating(v) if kind == ColumnKind.Floating =>
        s"f:${rounded(v, tolerance)}"
      case CellValue.Floating(v) => s"f:${java.lang.Double.toString(v)}"
      case CellValue.Text(v)     => s"s:$v"
      case CellValue.Bytes(v) =>
        s"x:${v.map(byte => f"${byte & 0xff}%02x").mkString}"
    }

  private def rounded(value: Double, tolerance: Double): String =
    if (value.isNaN) "NaN"
    else if (value.isInfinite) {
      if (value > 0.0) "Infinity" else "-Infinity"
    } else if (tolerance <= 0.0) java.lang.Double.toString(value)
    else {
      val scale = math.min(15, math.max(0, math.ceil(-math.log10(tolerance)).toInt))
      java.math.BigDecimal.valueOf(value).setScale(scale, RoundingMode.HALF_UP).toPlainString
    }

  private val cellOrdering: Ordering[CellValue] = new Ordering[CellValue] {
    override def compare(left: CellValue, right: CellValue): Int = {
      val rank = typeRank(left) - typeRank(right)
      if (rank != 0) rank
      else
        (left, right) match {
          case (CellValue.Null, CellValue.Null)               => 0
          case (CellValue.Bool(a), CellValue.Bool(b))         => java.lang.Boolean.compare(a, b)
          case (CellValue.Integral(a), CellValue.Integral(b)) => java.lang.Long.compare(a, b)
          case (CellValue.Decimal(a), CellValue.Decimal(b))   => a.compare(b)
          case (CellValue.Floating(a), CellValue.Floating(b)) => java.lang.Double.compare(a, b)
          case (CellValue.Text(a), CellValue.Text(b))         => a.compareTo(b)
          case (CellValue.Bytes(a), CellValue.Bytes(b))       => compareBytes(a, b)
          case _                                              => 0
        }
    }
  }

  private def typeRank(value: CellValue): Int =
    value match {
      case CellValue.Null        => 0
      case CellValue.Bool(_)     => 1
      case CellValue.Integral(_) => 2
      case CellValue.Decimal(_)  => 3
      case CellValue.Floating(_) => 4
      case CellValue.Text(_)     => 5
      case CellValue.Bytes(_)    => 6
    }

  private def compareBytes(left: Vector[Byte], right: Vector[Byte]): Int = {
    val limit = math.min(left.size, right.size)
    var index = 0
    while (index < limit) {
      val comparison = java.lang.Integer.compare(left(index) & 0xff, right(index) & 0xff)
      if (comparison != 0) return comparison
      index += 1
    }
    java.lang.Integer.compare(left.size, right.size)
  }

  private val rowOrdering: Ordering[Vector[CellValue]] = new Ordering[Vector[CellValue]] {
    override def compare(left: Vector[CellValue], right: Vector[CellValue]): Int = {
      val limit = math.min(left.size, right.size)
      var index = 0
      while (index < limit) {
        val comparison = cellOrdering.compare(left(index), right(index))
        if (comparison != 0) return comparison
        index += 1
      }
      java.lang.Integer.compare(left.size, right.size)
    }
  }
}
