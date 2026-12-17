// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark

import org.scalatest.funsuite.AnyFunSuite

final class ResultComparatorSpec extends AnyFunSuite {

  import CellValue._

  private val idColumn = ResultColumn("id", ColumnKind.Exact)
  private val labelColumn = ResultColumn("label", ColumnKind.Exact)
  private val sumColumn = ResultColumn("sum", ColumnKind.Floating)

  private def result(
      columns: Vector[ResultColumn],
      rows: Vector[Vector[CellValue]]
  ): ResultSet =
    ResultSet(columns, rows)

  test("exact non-floating results compare equal regardless of row order") {
    val columns = Vector(idColumn, labelColumn)
    val expected = result(
      columns,
      Vector(Vector(Integral(1L), Text("a")), Vector(Integral(2L), Text("b")))
    )
    val actual = result(
      columns,
      Vector(Vector(Integral(2L), Text("b")), Vector(Integral(1L), Text("a")))
    )

    val forward = ResultComparator.compare(expected, actual)
    val reverse = ResultComparator.compare(expected, expected.copy(rows = expected.rows.reverse))

    assert(forward.isInstanceOf[ComparisonResult.Equivalent])
    assert(
      forward.asInstanceOf[ComparisonResult.Equivalent].digest ==
        reverse.asInstanceOf[ComparisonResult.Equivalent].digest
    )
  }

  test("row count mismatch is reported before value comparison") {
    val columns = Vector(idColumn)
    val expected = result(columns, Vector(Vector(Integral(1L)), Vector(Integral(2L))))
    val actual = result(columns, Vector(Vector(Integral(1L))))

    assert(
      ResultComparator.compare(expected, actual) ==
        ComparisonResult.RowCountMismatch(expected = 2, actual = 1)
    )
  }

  test("non-floating values must match exactly") {
    val columns = Vector(idColumn, labelColumn)
    val expected = result(
      columns,
      Vector(Vector(Integral(1L), Text("a")), Vector(Integral(2L), Text("b")))
    )
    val actual = result(
      columns,
      Vector(Vector(Integral(2L), Text("b")), Vector(Integral(1L), Text("A")))
    )

    ResultComparator.compare(expected, actual) match {
      case ComparisonResult.ValueMismatch(row, column, Text(e), Text(a), detail) =>
        assert(row == 0)
        assert(column == "label")
        assert(e == "a")
        assert(a == "A")
        assert(detail == "values differ")
      case other => fail(s"expected a value mismatch, got $other")
    }
  }

  test("floating summation orders differing in the last bits still compare equal") {
    val left = (0.1 + 0.2) + 0.3
    val right = (0.3 + 0.2) + 0.1

    assert(left != right, "the test must exercise two genuinely different doubles")

    val expected = result(Vector(sumColumn), Vector(Vector(Floating(left))))
    val actual = result(Vector(sumColumn), Vector(Vector(Floating(right))))

    val comparison = ResultComparator.compare(expected, actual)

    assert(comparison.isInstanceOf[ComparisonResult.Equivalent])
    assert(
      comparison.asInstanceOf[ComparisonResult.Equivalent].digest ==
        ResultComparator
          .compare(expected, expected)
          .asInstanceOf[ComparisonResult.Equivalent]
          .digest
    )
  }

  test("floating differences beyond the relative tolerance are mismatches") {
    val columns = Vector(sumColumn)
    val expected = result(columns, Vector(Vector(Floating(1.0))))
    val actual = result(columns, Vector(Vector(Floating(1.0001))))

    ResultComparator.compare(expected, actual) match {
      case ComparisonResult.ValueMismatch(0, "sum", Floating(_), Floating(_), detail) =>
        assert(detail.contains("exceeds relative tolerance"))
      case other => fail(s"expected a floating-point mismatch, got $other")
    }
  }

  test("NaN compares equal to NaN") {
    val columns = Vector(sumColumn)
    val expected = result(columns, Vector(Vector(Floating(Double.NaN))))
    val actual = result(columns, Vector(Vector(Floating(Double.NaN))))

    assert(ResultComparator.compare(expected, actual).isInstanceOf[ComparisonResult.Equivalent])
  }

  test("nulls match only nulls") {
    val columns = Vector(ResultColumn("value", ColumnKind.Exact))

    val bothNull = ResultComparator.compare(
      result(columns, Vector(Vector(Null))),
      result(columns, Vector(Vector(Null)))
    )
    assert(bothNull.isInstanceOf[ComparisonResult.Equivalent])

    val nullVersusValue = ResultComparator.compare(
      result(columns, Vector(Vector(Null))),
      result(columns, Vector(Vector(Text("x"))))
    )
    assert(nullVersusValue.isInstanceOf[ComparisonResult.ValueMismatch])
  }

  test("LIMIT without a total order is an invalid comparison") {
    val columns = Vector(idColumn)
    val expected = result(columns, Vector(Vector(Integral(1L))))
    val actual = result(columns, Vector(Vector(Integral(1L))))

    assert(
      ResultComparator.compare(
        expected,
        actual,
        ComparisonConfig(hasLimit = true, orderIsTotal = false)
      ) == ComparisonResult.Invalid(InvalidReason.LimitWithoutTotalOrder)
    )
  }

  test("LIMIT with a total order compares normally") {
    val columns = Vector(idColumn)
    val expected = result(columns, Vector(Vector(Integral(1L))))
    val actual = result(columns, Vector(Vector(Integral(1L))))

    assert(
      ResultComparator
        .compare(expected, actual, ComparisonConfig(hasLimit = true, orderIsTotal = true))
        .isInstanceOf[ComparisonResult.Equivalent]
    )
  }

  test("ordered comparison detects a row-order change that multiset comparison accepts") {
    val columns = Vector(idColumn)
    val expected = result(columns, Vector(Vector(Integral(1L)), Vector(Integral(2L))))
    val actual = result(columns, Vector(Vector(Integral(2L)), Vector(Integral(1L))))

    assert(ResultComparator.compare(expected, actual).isInstanceOf[ComparisonResult.Equivalent])
    ResultComparator.compareInOrder(expected, actual) match {
      case ComparisonResult.ValueMismatch(row, "id", Integral(1L), Integral(2L), _) =>
        assert(row == 0)
      case other => fail(s"expected an ordered value mismatch, got $other")
    }
  }

  test("ordered comparison accepts identical rows with floating tolerance") {
    val left = (0.1 + 0.2) + 0.3
    val right = (0.3 + 0.2) + 0.1
    val expected = result(Vector(sumColumn), Vector(Vector(Floating(left))))
    val actual = result(Vector(sumColumn), Vector(Vector(Floating(right))))

    assert(
      ResultComparator.compareInOrder(expected, actual).isInstanceOf[ComparisonResult.Equivalent]
    )
  }

  test("ordered comparison rejects LIMIT without a total order") {
    val columns = Vector(idColumn)
    val rows = Vector(Vector(Integral(1L)))

    assert(
      ResultComparator.compareInOrder(
        result(columns, rows),
        result(columns, rows),
        ComparisonConfig(hasLimit = true, orderIsTotal = false)
      ) == ComparisonResult.Invalid(InvalidReason.LimitWithoutTotalOrder)
    )
  }

  test("a schema mismatch is reported") {
    val expected = result(Vector(idColumn), Vector(Vector(Integral(1L))))
    val actual =
      result(Vector(ResultColumn("other", ColumnKind.Exact)), Vector(Vector(Integral(1L))))

    assert(
      ResultComparator.compare(expected, actual) ==
        ComparisonResult.SchemaMismatch(expected.columns, actual.columns)
    )
  }

  test("a malformed row is reported") {
    val expected = result(Vector(idColumn, labelColumn), Vector(Vector(Integral(1L))))

    assert(
      ResultComparator.compare(expected, expected) ==
        ComparisonResult.MalformedResult(
          "expected",
          "expected row 0 has 1 values but 2 columns were declared"
        )
    )
  }

  test("an invalid tolerance is rejected") {
    val columns = Vector(idColumn)
    val rows = Vector(Vector(Integral(1L)))

    assert(
      ResultComparator.compare(
        result(columns, rows),
        result(columns, rows),
        ComparisonConfig(relativeTolerance = -1.0)
      ) == ComparisonResult.Invalid(InvalidReason.InvalidTolerance(-1.0))
    )
  }
}
