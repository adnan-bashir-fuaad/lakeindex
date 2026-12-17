// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark

import scala.concurrent.duration.{Deadline => _, _}

import lakeindex.model.Clock

final case class RepetitionDecision(configured: Int, selected: Int, reduced: Boolean) {
  require(configured >= 1, "configured repetitions must be at least 1")
  require(selected >= 1, "selected repetitions must be at least 1")
  require(selected <= configured, "selected repetitions must never exceed the configured count")
}

/** Deadline-driven repetition reduction (ARCHITECTURE §10.7).
  *
  * Repetitions may only be reduced, to a minimum of one. They are never increased, even when plenty
  * of time remains. If the hard deadline has already passed, the caller cancels the stage; this
  * policy still reports the minimum of one so the rule has a single, testable definition.
  */
object RepetitionPolicy {

  def plan(
      configured: Int,
      perRepetition: FiniteDuration,
      remaining: FiniteDuration
  ): RepetitionDecision = {
    require(configured >= 1, "configured repetitions must be at least 1")
    require(perRepetition.toNanos > 0L, "per-repetition time must be positive")

    val fitting =
      if (remaining.toNanos <= 0L) 0
      else {
        val fits = remaining.toNanos / perRepetition.toNanos
        if (fits > Int.MaxValue.toLong) Int.MaxValue else fits.toInt
      }

    val selected = math.max(1, math.min(configured, fitting))
    RepetitionDecision(configured, selected, selected < configured)
  }

  def plan(
      configured: Int,
      perRepetition: FiniteDuration,
      deadline: Deadline,
      clock: Clock
  ): RepetitionDecision =
    plan(configured, perRepetition, deadline.remaining(clock))
}
