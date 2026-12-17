// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import java.nio.charset.StandardCharsets
import java.time.Instant

import org.scalatest.funsuite.AnyFunSuite

final class WorkloadAggregationSpec extends AnyFunSuite {

  private val observedAt = Instant.parse("2026-12-15T00:00:10Z")

  private def observation(
      queryId: String,
      sql: String,
      wallTime: Option[Double],
      physicalBytes: Option[Long]
  ): QueryObservation = {
    val stats = Vector(
      wallTime.map(value => s""""wallTime":$value"""),
      physicalBytes.map(value => s""""physicalInputBytes":$value""")
    ).flatten.mkString(",")
    val bytes =
      s"""{"metadata":{"queryId":"$queryId","query":"${sql.replace("\"", "\\\"")}",
         |"queryState":"FINISHED"},"context":{"serverVersion":"484"},
         |"statistics":{$stats},"endTime":"2026-12-15T00:00:01Z"}""".stripMargin
        .getBytes(StandardCharsets.UTF_8)
    TrinoEventDecoder.decode(bytes, observedAt) match {
      case Right(DecodedEvent.Completed(value)) => value
      case other                                => fail(s"could not decode fixture: $other")
    }
  }

  test("the quick workload surfaces l_shipdate and o_orderdate as high-use filter columns") {
    val observations = Vector(
      observation(
        "q1",
        "select l_returnflag from lineitem where l_shipdate <= date '1998-09-02' group by l_returnflag",
        Some(0.20),
        Some(1000L)
      ),
      observation(
        "q3",
        "select o_orderkey from customer, orders, lineitem where c_custkey = o_custkey " +
          "and l_orderkey = o_orderkey and c_mktsegment = 'BUILDING' " +
          "and o_orderdate < date '1995-03-15' and l_shipdate > date '1995-03-15'",
        Some(0.30),
        Some(2000L)
      ),
      observation(
        "q6",
        "select sum(l_extendedprice) from lineitem where l_shipdate >= date '1994-01-01' " +
          "and l_shipdate < date '1995-01-01' and l_discount between 0.05 and 0.07",
        Some(0.10),
        Some(500L)
      ),
      observation(
        "q6-again",
        "select sum(l_extendedprice) from lineitem where l_shipdate >= date '1994-01-01' " +
          "and l_shipdate < date '1995-01-01' and l_discount between 0.05 and 0.07",
        Some(0.12),
        None
      )
    )

    val summary = WorkloadAggregator.summarize(observations, highUseMinQueries = 1)

    assert(summary.totalExecutions == 4)
    assert(summary.distinctFingerprints == 3)
    assert(summary.classifiedExecutions == 4)
    assert(summary.unclassifiedExecutions == 0)

    val highUse = summary.highUseFilterColumns.map(_.column.name).toSet
    assert(highUse.contains("l_shipdate"))
    assert(highUse.contains("o_orderdate"))

    val shipDate = summary.filterColumns.find(_.column.name == "l_shipdate").get
    assert(shipDate.executions == 4)
    assert(shipDate.literalClasses == Vector("date"))
    assert(shipDate.operators.contains("<") && shipDate.operators.contains("<="))

    val orderDate = summary.filterColumns.find(_.column.name == "o_orderdate").get
    assert(orderDate.executions == 1)
    assert(orderDate.literalClasses == Vector("date"))

    // Engine bytes are summed only from observations that reported them.
    assert(summary.stats.physicalInputBytes.contains(MetricSummary(3500L, 500L, 2000L, 3)))
    assert(summary.stats.elapsedMillis.exists(_.samples == 4))

    val q6 = summary.fingerprints.find(_.executionCount == 2).get
    assert(q6.stats.executions == 2)
    assert(q6.stats.physicalInputBytes.contains(MetricSummary(500L, 500L, 500L, 1)))

    val q3 = summary.fingerprints.find(_.tables.contains("customer")).get
    assert(
      q3.joinKeys.exists(key => Set(key.left.name, key.right.name) == Set("c_custkey", "o_custkey"))
    )
    assert(q3.joinColumns.map(_.column.name).toSet.contains("l_orderkey"))
  }

  test("an unclassified execution counts as an execution but contributes no column evidence") {
    val unclassified = observation("bad", "select 'secret' from where", Some(0.01), Some(10L))
    val summary = WorkloadAggregator.summarize(Vector(unclassified), highUseMinQueries = 1)

    assert(summary.totalExecutions == 1)
    assert(summary.unclassifiedExecutions == 1)
    assert(summary.classifiedExecutions == 0)
    assert(summary.filterColumns.isEmpty)
    assert(summary.stats.physicalInputBytes.contains(MetricSummary(10L, 10L, 10L, 1)))
    assert(!unclassified.redactedSql.contains("secret"))
  }

  test("the high-use threshold is explicit configuration") {
    val observations = Vector(
      observation("q1", "select * from lineitem where l_shipdate = date '1998-09-02'", None, None),
      observation("q3", "select * from orders where o_orderdate = date '1995-03-15'", None, None)
    )
    val strict = WorkloadAggregator.summarize(observations, highUseMinQueries = 2)

    assert(strict.highUseFilterColumns.isEmpty)
    assert(strict.filterColumns.map(_.column.name).toSet == Set("l_shipdate", "o_orderdate"))
  }
}
