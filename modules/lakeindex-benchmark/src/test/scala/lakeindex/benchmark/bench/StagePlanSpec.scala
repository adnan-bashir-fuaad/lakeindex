// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import scala.concurrent.duration._

import org.scalatest.funsuite.AnyFunSuite

final class StagePlanSpec extends AnyFunSuite {

  test(
    "the stage table adds up to 24 planned minutes, a 27-minute deadline and a 30-minute ceiling"
  ) {
    assert(StagePlan.plannedTotal == 24.minutes)
    assert(StagePlan.plannedTotal + StagePlan.contingency == StagePlan.hardDeadline)
    assert(StagePlan.contingency == 3.minutes)
    assert(StagePlan.hardDeadline == 27.minutes)
    assert(StagePlan.ceiling == 30.minutes)
  }

  test("the seven stages are ordered and named per ARCHITECTURE §10.6") {
    assert(
      StagePlan.stages.map(_.name) ==
        Vector("preflight", "profiling", "plan", "copy", "rewrite", "measure", "report")
    )
    assert(
      StagePlan.stages.map(_.planned) ==
        Vector(90.seconds, 90.seconds, 2.minutes, 3.minutes, 6.minutes, 8.minutes, 2.minutes)
    )
    assert(StagePlan.stages.map(_.name).distinct.size == StagePlan.stages.size)
  }

  test("stage budgets carry the contingency left by earlier stages") {
    val first = StagePlan.budgetFor(StagePlan.preflight, StagePlan.contingency)
    assert(first.planned == 90.seconds)
    assert(first.contingencyRemaining == 3.minutes)

    val overrun = first.complete(150.seconds) // 60 s over its 90 s allocation
    assert(overrun.overrun == 60.seconds)
    assert(overrun.contingencyConsumed == 60.seconds)
    assert(overrun.contingencyRemaining == 2.minutes)
    assert(!overrun.exceededContingency)

    val next = StagePlan.budgetFor(StagePlan.profiling, overrun.contingencyRemaining)
    assert(next.planned == 90.seconds)
    assert(next.contingencyRemaining == 2.minutes)
  }

  test("a stage within its allocation consumes no contingency") {
    val budget = StagePlan.budgetFor(StagePlan.rewrite, 2.minutes)
    val outcome = budget.complete(5.minutes)
    assert(outcome.overrun == Duration.Zero)
    assert(outcome.contingencyConsumed == Duration.Zero)
    assert(outcome.contingencyRemaining == 2.minutes)
    assert(!outcome.exceededContingency)
  }

  test("an overrun larger than the remaining contingency is flagged and clamps at zero") {
    val budget = StagePlan.budgetFor(StagePlan.measure, 30.seconds)
    val outcome = budget.complete(8.minutes + 90.seconds)
    assert(outcome.overrun == 90.seconds)
    assert(outcome.contingencyConsumed == 30.seconds)
    assert(outcome.contingencyRemaining == Duration.Zero)
    assert(outcome.exceededContingency)
  }

  test("an unknown stage name falls back to a zero allocation") {
    val budget = StagePlan.budgetFor("custom", 1.minute)
    assert(budget.planned == Duration.Zero)
    assert(budget.contingencyRemaining == 1.minute)
  }
}
