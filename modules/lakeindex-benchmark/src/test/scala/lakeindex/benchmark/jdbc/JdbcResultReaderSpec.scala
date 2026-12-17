// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.jdbc

import java.sql.Types

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.benchmark.{CellValue, ColumnKind}

final class JdbcResultReaderSpec extends AnyFunSuite {

  test("SQL floating types map to floating columns") {
    assert(JdbcResultReader.kind(Types.DOUBLE) == ColumnKind.Floating)
    assert(JdbcResultReader.kind(Types.REAL) == ColumnKind.Floating)
    assert(JdbcResultReader.kind(Types.FLOAT) == ColumnKind.Floating)
    assert(JdbcResultReader.kind(Types.BIGINT) == ColumnKind.Exact)
    assert(JdbcResultReader.kind(Types.DECIMAL) == ColumnKind.Exact)
  }

  test("JDBC values map to typed cells") {
    assert(JdbcResultReader.cell(null, Types.VARCHAR, "v") == CellValue.Null)
    assert(
      JdbcResultReader.cell(java.lang.Long.valueOf(7L), Types.BIGINT, "n") == CellValue.Integral(7L)
    )
    assert(
      JdbcResultReader.cell(new java.math.BigDecimal("1.25"), Types.DECIMAL, "d") ==
        CellValue.Decimal(BigDecimal("1.25"))
    )
    assert(
      JdbcResultReader.cell(java.lang.Double.valueOf(2.5), Types.DOUBLE, "f") ==
        CellValue.Floating(2.5)
    )
    assert(JdbcResultReader.cell("text", Types.VARCHAR, "s") == CellValue.Text("text"))
    assert(
      JdbcResultReader.cell(java.sql.Date.valueOf("1995-01-01"), Types.DATE, "d") ==
        CellValue.Text("1995-01-01")
    )
  }

  test("an unsupported JDBC type fails instead of comparing toString") {
    val error = intercept[IllegalArgumentException] {
      JdbcResultReader.cell(new Object(), Types.OTHER, "mystery")
    }
    assert(error.getMessage.contains("mystery"))
  }
}
