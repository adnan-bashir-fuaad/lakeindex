// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import org.scalatest.funsuite.AnyFunSuite

final class WorkloadAnalysisSpec extends AnyFunSuite {

  private def repoRoot: Path = {
    var current = Paths.get(sys.props("user.dir")).toAbsolutePath.normalize()
    while (current != null && !Files.exists(current.resolve("versions.env"))) {
      current = current.getParent
    }
    assert(current != null, "could not locate the repository root (versions.env)")
    current
  }

  private val workloadDir = repoRoot.resolve("bench/tpch-sf1-quick")

  private def analysis(file: String): QueryAnalysis = {
    val sql = Files.readString(workloadDir.resolve(file), StandardCharsets.UTF_8)
    CalciteQueryParser.analyze(sql) match {
      case Right(value) => value
      case Left(reason) => fail(s"$file was unclassified: $reason")
    }
  }

  private def filterNames(analysis: QueryAnalysis): Set[String] =
    analysis.filters.map(_.column.name).toSet

  test("q01 extracts the ship-date range and the aggregate inputs") {
    val result = analysis("queries/q01.sql")

    assert(result.tables == Vector("lineitem"))
    assert(filterNames(result) == Set("l_shipdate"))
    assert(
      result.filters
        .find(_.column.name == "l_shipdate")
        .exists(filter => filter.operator == "<=" && filter.literalClass == "date")
    )
    assert(result.groupByColumns.map(_.name).toSet == Set("l_returnflag", "l_linestatus"))
    assert(
      Set("l_quantity", "l_extendedprice", "l_discount", "l_tax")
        .subsetOf(result.aggregationColumns.map(_.name).toSet)
    )
  }

  test("q03 extracts all three tables, predicates and join keys") {
    val result = analysis("queries/q03.sql")

    assert(result.tables.toSet == Set("customer", "orders", "lineitem"))
    assert(filterNames(result) == Set("c_mktsegment", "o_orderdate", "l_shipdate"))
    assert(
      result.filters
        .find(_.column.name == "o_orderdate")
        .exists(filter => filter.operator == "<" && filter.literalClass == "date")
    )
    assert(result.filters.find(_.column.name == "c_mktsegment").exists(_.literalClass == "string"))

    val joins = result.joinKeys.map(key => Set(key.left.name, key.right.name))
    assert(joins.contains(Set("c_custkey", "o_custkey")))
    assert(joins.contains(Set("l_orderkey", "o_orderkey")))
  }

  test("q06 extracts BETWEEN and comparison predicates with their literal classes") {
    val result = analysis("queries/q06.sql")

    assert(result.tables == Vector("lineitem"))
    assert(filterNames(result) == Set("l_shipdate", "l_discount", "l_quantity"))
    assert(
      result.filters.exists(filter =>
        filter.column.name == "l_discount" && filter.operator == "BETWEEN" &&
          filter.literalClass == "numeric"
      )
    )
    assert(
      result.filters.exists(filter =>
        filter.column.name == "l_quantity" && filter.literalClass == "numeric"
      )
    )
  }

  test("q12 extracts IN lists and column-to-column join predicates") {
    val result = analysis("queries/q12.sql")

    assert(result.tables.toSet == Set("orders", "lineitem"))
    assert(
      result.filters.exists(filter => filter.column.name == "l_shipmode" && filter.operator == "IN")
    )
    assert(
      result.filters.exists(filter =>
        filter.column.name == "l_receiptdate" && filter.literalClass == "date"
      )
    )
    val joins = result.joinKeys.map(key => Set(key.left.name, key.right.name))
    assert(joins.contains(Set("o_orderkey", "l_orderkey")))
    assert(joins.contains(Set("l_commitdate", "l_receiptdate")))
  }

  test("q14 extracts the ship-date range; a CASE condition is not a data-skipping filter") {
    val result = analysis("queries/q14.sql")

    assert(result.tables.toSet == Set("lineitem", "part"))
    assert(filterNames(result) == Set("l_shipdate"))
  }

  test("q19 extracts every OR branch without multiplying a column's usage") {
    val result = analysis("queries/q19.sql")

    assert(result.tables.toSet == Set("lineitem", "part"))
    assert(
      Set("p_brand", "p_container", "l_quantity", "p_size", "l_shipmode", "l_shipinstruct")
        .subsetOf(filterNames(result))
    )
    // Repeated OR branches collapse to one predicate per (column, operator, literal class), so the
    // three branches do not multiply a column's usage.
    assert(
      result.filters
        .groupBy(_.column.name)
        .forall { case (_, predicates) =>
          predicates.map(predicate => (predicate.operator, predicate.literalClass)).distinct.size ==
            predicates.size
        }
    )
    assert(result.filters.count(_.column.name == "p_brand") == 1)
    assert(result.filters.count(_.column.name == "l_quantity") == 2)
    assert(
      result.joinKeys.exists(key =>
        Set(key.left.name, key.right.name) == Set("p_partkey", "l_partkey")
      )
    )
  }

  test("an unparsable query is unclassified and the reason never echoes the query text") {
    val result = CalciteQueryParser.analyze("select 'do-not-leak' from where")

    assert(result.isLeft)
    val reason = result.swap.toOption.get
    assert(reason.nonEmpty)
    assert(!reason.contains("do-not-leak"))
  }
}
