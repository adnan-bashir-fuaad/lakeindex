// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark

import scala.concurrent.duration.{Deadline => _, _}

import lakeindex.model.Clock

sealed trait DeadlineStatus extends Product with Serializable

object DeadlineStatus {
  case object Open extends DeadlineStatus
  final case class Expired(overrun: FiniteDuration) extends DeadlineStatus
}

/** A hard wall-clock limit measured on a monotonic clock.
  *
  * `startNanos` and the clock's readings must come from the same monotonic source. The final
  * process margin beyond the hard deadline is not modelled here; callers cancel at `Expired`.
  */
final case class Deadline(startNanos: Long, limit: FiniteDuration) {

  require(limit.toNanos > 0L, "deadline limit must be positive")

  private def elapsedNanos(nowNanos: Long): Long = {
    val elapsed = nowNanos - startNanos
    if (elapsed < 0L) 0L else elapsed
  }

  def elapsed(nowNanos: Long): FiniteDuration =
    FiniteDuration(elapsedNanos(nowNanos), NANOSECONDS)

  def remaining(nowNanos: Long): FiniteDuration = {
    val left = limit.toNanos - elapsedNanos(nowNanos)
    FiniteDuration(if (left < 0L) 0L else left, NANOSECONDS)
  }

  def isExpired(nowNanos: Long): Boolean = elapsedNanos(nowNanos) >= limit.toNanos

  def status(nowNanos: Long): DeadlineStatus =
    if (isExpired(nowNanos))
      DeadlineStatus.Expired(
        FiniteDuration(elapsedNanos(nowNanos) - limit.toNanos, NANOSECONDS)
      )
    else DeadlineStatus.Open

  def elapsed(clock: Clock): FiniteDuration = elapsed(clock.nanoTime)

  def remaining(clock: Clock): FiniteDuration = remaining(clock.nanoTime)

  def isExpired(clock: Clock): Boolean = isExpired(clock.nanoTime)

  def status(clock: Clock): DeadlineStatus = status(clock.nanoTime)
}
