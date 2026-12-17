// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import java.util.concurrent.atomic.AtomicBoolean

import scala.concurrent.duration.{Deadline => _, _}

import lakeindex.benchmark.Deadline
import lakeindex.model.Clock

/** Watches the single run-wide deadline (ARCHITECTURE §10.7).
  *
  * `tick` is the whole state machine so tests can drive it with synthetic monotonic readings:
  *   - the first tick at or after expiry invokes `onDeadline` exactly once (the caller cancels the
  *     shared token, which cooperatively stops Spark and cancels the active Trino statement);
  *   - the run then has `grace` to unwind and write its report; if it is still not complete when
  *     the grace expires, `onGraceExpired` runs exactly once and the watcher stops;
  *   - a completed run always stops the watcher without invoking the grace callback.
  */
final class DeadlineWatcher(
    deadline: Deadline,
    grace: FiniteDuration,
    onDeadline: () => Unit,
    onGraceExpired: () => Unit
) {
  require(grace.toNanos >= 0L, "grace period must be non-negative")

  private var firedAt: Option[Long] = None
  private var graceRan = false

  /** Advance at `nowNanos`; returns true while the watcher should keep polling. */
  def tick(nowNanos: Long, runComplete: Boolean): Boolean = synchronized {
    if (runComplete || graceRan) false
    else if (firedAt.isEmpty && deadline.isExpired(nowNanos)) {
      firedAt = Some(nowNanos)
      onDeadline()
      true
    } else if (firedAt.exists(fired => nowNanos - fired >= grace.toNanos)) {
      graceRan = true
      onGraceExpired()
      false
    } else true
  }
}

object DeadlineWatcher {

  /** Start the polling daemon. The thread stops when `runComplete` turns true or after the grace
    * callback, whichever happens first.
    */
  def start(
      deadline: Deadline,
      grace: FiniteDuration,
      clock: Clock,
      pollInterval: FiniteDuration,
      runComplete: AtomicBoolean,
      onDeadline: () => Unit,
      onGraceExpired: () => Unit
  ): DeadlineWatcher = {
    val watcher = new DeadlineWatcher(deadline, grace, onDeadline, onGraceExpired)
    val thread = new Thread(
      new Runnable {
        override def run(): Unit = {
          var keep = true
          while (keep) {
            keep =
              try watcher.tick(clock.nanoTime, runComplete.get())
              catch { case _: Throwable => false }
            if (keep) {
              try Thread.sleep(math.max(1L, pollInterval.toMillis))
              catch { case _: InterruptedException => keep = false }
            }
          }
        }
      },
      "lakeindex-deadline-watcher"
    )
    thread.setDaemon(true)
    thread.start()
    watcher
  }
}
