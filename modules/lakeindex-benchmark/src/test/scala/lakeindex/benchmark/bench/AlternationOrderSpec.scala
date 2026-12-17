// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.workload.WorkloadQuerySpec

final class AlternationOrderSpec extends AnyFunSuite {

  private val queryIds = Vector("q01", "q03", "q06", "q12", "q14", "q19")

  private val queries = queryIds.map(id =>
    WorkloadQuerySpec(
      id = id,
      file = s"queries/$id.sql",
      hasLimit = id == "q03",
      orderIsTotal = true,
      note = None
    )
  )

  test("starts with one discarded bench_opt warm-up pass in workload order") {
    val schedule = AlternationOrder.schedule(queries, 3)
    val warmup = schedule.take(queryIds.size)
    assert(warmup.forall(_.repetition.isEmpty))
    assert(warmup.forall(_.variant == Variant.Opt))
    assert(warmup.map(_.query) == queryIds)
  }

  test("3 measured repetitions schedule 36 executions (3 x 2 variants x 6 queries)") {
    val schedule = AlternationOrder.schedule(queries, 3)
    assert(schedule.size == 6 + 36)
    val measured = schedule.drop(6)
    assert(measured.forall(_.repetition.isDefined))
    assert(
      measured.groupBy(_.repetition).map { case (rep, rows) => rep -> rows.size } ==
        Map(Some(1) -> 12, Some(2) -> 12, Some(3) -> 12)
    )
  }

  test("the leading variant alternates by repetition") {
    val measured = AlternationOrder.schedule(queries, 3).drop(6)

    val rep1 = measured.filter(_.repetition.contains(1))
    assert(rep1.take(6).forall(_.variant == Variant.Base))
    assert(rep1.drop(6).forall(_.variant == Variant.Opt))

    val rep2 = measured.filter(_.repetition.contains(2))
    assert(rep2.take(6).forall(_.variant == Variant.Opt))
    assert(rep2.drop(6).forall(_.variant == Variant.Base))

    val rep3 = measured.filter(_.repetition.contains(3))
    assert(rep3.take(6).forall(_.variant == Variant.Base))
    assert(rep3.drop(6).forall(_.variant == Variant.Opt))
  }

  test("queries run in workload order within every variant pass") {
    val measured = AlternationOrder.schedule(queries, 4).drop(6)
    measured.groupBy(execution => (execution.repetition, execution.variant)).values.foreach {
      pass =>
        assert(pass.map(_.query) == queryIds)
    }
  }

  test("a single repetition is one warm-up pass plus one base-first repetition") {
    val schedule = AlternationOrder.schedule(queries, 1)
    assert(schedule.size == 6 + 12)
    val measured = schedule.drop(6)
    assert(
      measured
        .take(6)
        .forall(execution => execution.variant == Variant.Base && execution.repetition.contains(1))
    )
    assert(
      measured
        .drop(6)
        .forall(execution => execution.variant == Variant.Opt && execution.repetition.contains(1))
    )
  }

  test("zero repetitions and an empty query list are rejected") {
    intercept[IllegalArgumentException] { AlternationOrder.schedule(queries, 0) }
    intercept[IllegalArgumentException] { AlternationOrder.schedule(Vector.empty, 1) }
  }
}
