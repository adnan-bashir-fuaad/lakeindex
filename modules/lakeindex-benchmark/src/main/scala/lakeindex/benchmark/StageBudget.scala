// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark

import scala.concurrent.duration.{Deadline => _, _}

/** Budget for one pipeline stage, carrying the contingency left by earlier stages.
  *
  * Completing a stage consumes contingency only for the part of its elapsed time that exceeds its
  * planned allocation. Contingency can never go below zero; an overrun larger than the remaining
  * contingency is reported explicitly.
  */
final case class StageBudget(
    stage: String,
    planned: FiniteDuration,
    contingencyRemaining: FiniteDuration
) {

  require(stage.nonEmpty, "stage name must be non-empty")
  require(planned.toNanos >= 0L, "planned budget must be non-negative")
  require(contingencyRemaining.toNanos >= 0L, "remaining contingency must be non-negative")

  def complete(elapsed: FiniteDuration): StageOutcome = {
    require(elapsed.toNanos >= 0L, "elapsed time must be non-negative")

    val overrunNanos = math.max(0L, elapsed.toNanos - planned.toNanos)
    val consumedNanos = math.min(overrunNanos, contingencyRemaining.toNanos)
    val remainingNanos = contingencyRemaining.toNanos - consumedNanos

    StageOutcome(
      stage = stage,
      planned = planned,
      elapsed = elapsed,
      overrun = FiniteDuration(overrunNanos, NANOSECONDS),
      contingencyConsumed = FiniteDuration(consumedNanos, NANOSECONDS),
      contingencyRemaining = FiniteDuration(remainingNanos, NANOSECONDS),
      exceededContingency = overrunNanos > contingencyRemaining.toNanos
    )
  }
}

final case class StageOutcome(
    stage: String,
    planned: FiniteDuration,
    elapsed: FiniteDuration,
    overrun: FiniteDuration,
    contingencyConsumed: FiniteDuration,
    contingencyRemaining: FiniteDuration,
    exceededContingency: Boolean
) {

  /** Start the next stage with the contingency left after this one. */
  def nextStage(nextStage: String, nextPlanned: FiniteDuration): StageBudget =
    StageBudget(nextStage, nextPlanned, contingencyRemaining)
}
