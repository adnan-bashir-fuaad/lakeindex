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

  private val fixtureDir =
    repoRoot.resolve("modules/lakeindex-workload/src/test/resources/sql")

  private def analysis(file: String): QueryAnalysis = {
    val sql = Files.readString(fixtureDir.resolve(file), StandardCharsets.UTF_8)
    CalciteQueryParser.analyze(sql) match {
      case Right(value) => value
      case Left(reason) => fail(s"$file was unclassified: $reason")
    }
  }

  private def filterNames(analysis: QueryAnalysis): Set[String] =
    analysis.filters.map(_.column.name).toSet

  test("sales_range extracts the event-date range, grouping and aggregate inputs") {
    val result = analysis("sales_range.sql")

    assert(result.tables == Vector("sales"))
    assert(filterNames(result) == Set("event_date"))
    assert(
      result.filters
        .find(_.column.name == "event_date")
        .exists(filter => filter.operator == "<=" && filter.literalClass == "date")
    )
    assert(result.groupByColumns.map(_.name).toSet == Set("region", "category"))
    assert(
      Set("quantity", "price").subsetOf(result.aggregationColumns.map(_.name).toSet)
    )
  }

  test("orders_join extracts all three tables, predicates and join keys") {
    val result = analysis("orders_join.sql")

    assert(result.tables.toSet == Set("customers", "orders", "line_items"))
    assert(filterNames(result) == Set("segment", "order_date", "ship_date", "quantity"))
    assert(
      result.filters
        .find(_.column.name == "order_date")
        .exists(filter => filter.operator == "<" && filter.literalClass == "date")
    )
    assert(result.filters.find(_.column.name == "segment").exists(_.literalClass == "string"))

    val joins = result.joinKeys.map(key => Set(key.left.name, key.right.name))
    assert(joins.contains(Set("customer_id")))
    assert(joins.contains(Set("order_id")))
  }

  test("transfers_between extracts BETWEEN and comparison predicates with literal classes") {
    val result = analysis("transfers_between.sql")

    assert(result.tables == Vector("transfers"))
    assert(filterNames(result) == Set("posted_date", "fee", "units"))
    assert(
      result.filters.exists(filter =>
        filter.column.name == "fee" && filter.operator == "BETWEEN" &&
          filter.literalClass == "numeric"
      )
    )
    assert(
      result.filters.exists(filter =>
        filter.column.name == "units" && filter.literalClass == "numeric"
      )
    )
    assert(result.filters.exists(_.column.name == "posted_date"))
  }

  test("shipments_in extracts IN lists and column-to-column join predicates") {
    val result = analysis("shipments_in.sql")

    assert(result.tables.toSet == Set("shipments", "accounts"))
    assert(
      result.filters.exists(filter => filter.column.name == "status" && filter.operator == "IN")
    )
    assert(
      result.filters.exists(filter =>
        filter.column.name == "ship_date" && filter.literalClass == "date"
      )
    )
    val joins = result.joinKeys.map(key => Set(key.left.name, key.right.name))
    assert(joins.contains(Set("account_id")))
    assert(joins.contains(Set("close_date", "ship_date")))
  }

  test("case_filter extracts the sale-date range; a CASE condition is not a data-skipping filter") {
    val result = analysis("case_filter.sql")

    assert(result.tables.toSet == Set("products", "orders"))
    assert(filterNames(result) == Set("sale_date"))
  }

  test("or_branches extracts every OR branch without multiplying a column's usage") {
    val result = analysis("or_branches.sql")

    assert(result.tables.toSet == Set("items", "catalogs"))
    assert(
      Set("brand", "batch_size", "channel", "priority").subsetOf(filterNames(result))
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
    assert(result.filters.count(_.column.name == "brand") == 1)
    assert(result.filters.count(_.column.name == "batch_size") == 3)
    assert(result.joinKeys.exists(key => Set(key.left.name, key.right.name) == Set("catalog_id")))
  }

  test("an unparsable query is unclassified and the reason never echoes the query text") {
    val result = CalciteQueryParser.analyze("select 'do-not-leak' from where")

    assert(result.isLeft)
    val reason = result.swap.toOption.get
    assert(reason.nonEmpty)
    assert(!reason.contains("do-not-leak"))
  }
}
