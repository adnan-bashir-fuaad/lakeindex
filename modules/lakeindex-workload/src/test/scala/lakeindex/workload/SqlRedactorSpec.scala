// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import org.scalatest.funsuite.AnyFunSuite

final class SqlRedactorSpec extends AnyFunSuite {

  private def normalize(sql: String): NormalizedQuery =
    SqlRedactor.normalize(sql) match {
      case Right(value) => value
      case Left(error)  => fail(s"redaction failed: ${error.detail}")
    }

  test("literals of every common kind are replaced before anything is persisted") {
    val normalized = normalize(
      """select "MixedCase", l_shipdate
        |from lineitem -- a comment with 1998-09-02
        |where l_shipdate <= date '1998-09-02'
        |  and l_discount between 0.05 and 0.07
        |  and l_shipmode in ('MAIL', 'SHIP')
        |  and l_quantity = -1
        |  and l_comment like 'secret%'
        |  and l_flag = true
        |  and l_null is null""".stripMargin
    )

    assert(normalized.redactedSql.startsWith("select \"MixedCase\", l_shipdate from lineitem"))
    assert(!normalized.redactedSql.contains("1998"))
    assert(!normalized.redactedSql.contains("MAIL"))
    assert(!normalized.redactedSql.contains("secret"))
    assert(!normalized.redactedSql.contains("0.05"))
    assert(!normalized.redactedSql.contains("-1"))
    assert(!normalized.redactedSql.contains("a comment with"))
    assert(normalized.redactedSql.contains("l_shipdate <= date ?"))
    assert(normalized.redactedSql.contains("l_discount between ? and ?"))
    assert(normalized.redactedSql.contains("l_shipmode in(?)"))
  }

  test("fingerprints ignore literal values but not query shape") {
    val a = normalize("select l_orderkey from lineitem where l_shipdate > date '1995-03-15'")
    val b = normalize("select l_orderkey from lineitem where l_shipdate > date '1994-01-01'")
    val c = normalize("select l_orderkey from lineitem where l_shipdate >= date '1995-03-15'")

    assert(a.fingerprint == b.fingerprint)
    assert(a.fingerprint != c.fingerprint)
  }

  test("unquoted words are case-insensitive while quoted identifiers keep their case") {
    val lower = normalize("SELECT L_SHIPDATE FROM LINEITEM WHERE L_SHIPDATE = DATE '1998-09-02'")
    val upper = normalize("select l_shipdate from lineitem where l_shipdate = date '1999-01-01'")
    val quoted =
      normalize("select \"L_ShipDate\" from lineitem where l_shipdate = date '1999-01-01'")

    assert(lower.fingerprint == upper.fingerprint)
    assert(quoted.fingerprint != upper.fingerprint)
    assert(quoted.redactedSql.contains("\"L_ShipDate\""))
  }

  test("comma-separated placeholder lists collapse so IN-list size is not identity") {
    val small = normalize("select * from t where c in (1, 2)")
    val large = normalize("select * from t where c in (1, 2, 3, 4, 5)")

    assert(small.fingerprint == large.fingerprint)
    assert(small.redactedSql.contains("c in(?)"))
  }

  test("a binary minus stays an operator while a unary sign folds into its literal") {
    val subtraction = normalize("select a - 1 from t where b = 2")
    val negative = normalize("select a - 99 from t where b = -2")

    assert(subtraction.fingerprint == negative.fingerprint)
    assert(subtraction.redactedSql.contains("a - ?"))
  }

  test("comments are removed because they often contain copied literals") {
    val normalized = normalize(
      """select a /* 'hidden' 42 */ from t
        |where b = 'shown' -- trailing 'literal'
        |""".stripMargin
    )

    assert(!normalized.redactedSql.contains("hidden"))
    assert(!normalized.redactedSql.contains("trailing"))
    assert(!normalized.redactedSql.contains("shown"))
    assert(normalized.redactedSql.contains("select a from t where b = ?"))
  }

  test("broken quoting fails with a reason that never echoes the query") {
    val error = SqlRedactor.normalize("select 'secret-literal from t").swap.toOption.get

    assert(error.isInstanceOf[SqlNormalizationError.UnterminatedLiteral])
    assert(!error.detail.contains("secret-literal"))
  }

  test("empty queries are rejected") {
    assert(
      SqlRedactor.normalize("   ").swap.toOption.get.isInstanceOf[SqlNormalizationError.EmptyQuery]
    )
  }
}
