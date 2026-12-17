// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark

import scala.concurrent.duration.{Deadline => _, _}

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.model.Clock

final class DeadlineSpec extends AnyFunSuite {

  private final class ManualClock(private var currentNanos: Long) extends Clock {
    override def nanoTime: Long = currentNanos

    def advance(duration: FiniteDuration): Unit =
      currentNanos += duration.toNanos
  }

  test("a deadline reports elapsed time, remaining time and status") {
    val clock = new ManualClock(1_000L)
    val deadline = Deadline(clock.nanoTime, 27.minutes)

    assert(deadline.elapsed(clock) == Duration.Zero)
    assert(deadline.remaining(clock) == 27.minutes)
    assert(deadline.status(clock) == DeadlineStatus.Open)
    assert(!deadline.isExpired(clock))

    clock.advance(24.minutes)
    assert(deadline.elapsed(clock) == 24.minutes)
    assert(deadline.remaining(clock) == 3.minutes)
    assert(deadline.status(clock) == DeadlineStatus.Open)

    clock.advance(3.minutes)
    assert(deadline.remaining(clock) == Duration.Zero)
    assert(deadline.status(clock) == DeadlineStatus.Expired(Duration.Zero))
    assert(deadline.isExpired(clock))

    clock.advance(2.minutes)
    assert(deadline.status(clock) == DeadlineStatus.Expired(2.minutes))
  }

  test("an on-time stage leaves contingency untouched") {
    val outcome = StageBudget("profiling", 6.minutes, 3.minutes).complete(5.minutes)

    assert(outcome.overrun == Duration.Zero)
    assert(outcome.contingencyConsumed == Duration.Zero)
    assert(outcome.contingencyRemaining == 3.minutes)
    assert(!outcome.exceededContingency)
  }

  test("a stage overrun consumes exactly the overrun from contingency") {
    val outcome =
      StageBudget("rewrite", 6.minutes, 3.minutes).complete(7.minutes + 30.seconds)

    assert(outcome.overrun == 90.seconds)
    assert(outcome.contingencyConsumed == 90.seconds)
    assert(outcome.contingencyRemaining == 90.seconds)
    assert(!outcome.exceededContingency)
  }

  test("an overrun beyond contingency is capped at zero and flagged") {
    val outcome = StageBudget("rewrite", 6.minutes, 3.minutes).complete(10.minutes)

    assert(outcome.overrun == 4.minutes)
    assert(outcome.contingencyConsumed == 3.minutes)
    assert(outcome.contingencyRemaining == Duration.Zero)
    assert(outcome.exceededContingency)
  }

  test("sequential stage overruns draw down the remaining contingency") {
    val first = StageBudget("sync", 2.minutes, 3.minutes).complete(4.minutes)
    assert(first.contingencyRemaining == 1.minute)

    val second = first.nextStage("rewrite", 6.minutes).complete(7.minutes + 30.seconds)

    assert(second.overrun == 90.seconds)
    assert(second.contingencyConsumed == 1.minute)
    assert(second.contingencyRemaining == Duration.Zero)
    assert(second.exceededContingency)
  }

  test("repetitions are never increased when time remains") {
    val decision = RepetitionPolicy.plan(3, 1.minute, 10.minutes)

    assert(decision == RepetitionDecision(3, 3, reduced = false))
  }

  test("repetitions are reduced to fit remaining time, never below one") {
    assert(
      RepetitionPolicy.plan(3, 1.minute, 2.minutes + 30.seconds) ==
        RepetitionDecision(3, 2, reduced = true)
    )
    assert(
      RepetitionPolicy.plan(3, 1.minute, 30.seconds) ==
        RepetitionDecision(3, 1, reduced = true)
    )
    assert(
      RepetitionPolicy.plan(3, 1.minute, Duration.Zero) ==
        RepetitionDecision(3, 1, reduced = true)
    )
  }

  test("a configured single repetition is not marked reduced") {
    assert(
      RepetitionPolicy.plan(1, 1.minute, Duration.Zero) ==
        RepetitionDecision(1, 1, reduced = false)
    )
  }

  test("repetition planning can use the deadline and an injected clock") {
    val clock = new ManualClock(0L)
    val deadline = Deadline(clock.nanoTime, 10.minutes)
    clock.advance(7.minutes + 30.seconds)

    assert(
      RepetitionPolicy.plan(3, 1.minute, deadline, clock) ==
        RepetitionDecision(3, 2, reduced = true)
    )
  }
}
