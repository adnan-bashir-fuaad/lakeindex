// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import scala.concurrent.duration._

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.benchmark.Deadline

final class DeadlineWatcherSpec extends AnyFunSuite {

  private def seconds(value: Long): Long = value * 1000L * 1000L * 1000L

  private val deadline = Deadline(startNanos = 0L, limit = 60.seconds)

  private final class Recorder {
    var deadlineCalls = 0
    var graceCalls = 0
    val watcher =
      new DeadlineWatcher(deadline, 90.seconds, () => deadlineCalls += 1, () => graceCalls += 1)
  }

  test("the deadline callback fires once at expiry and the watcher keeps polling during grace") {
    val recorder = new Recorder
    assert(recorder.watcher.tick(seconds(59), runComplete = false))
    assert(recorder.deadlineCalls == 0)

    assert(recorder.watcher.tick(seconds(60), runComplete = false))
    assert(recorder.deadlineCalls == 1)
    assert(recorder.graceCalls == 0)

    assert(recorder.watcher.tick(seconds(61), runComplete = false))
    assert(recorder.deadlineCalls == 1, "the deadline must not fire twice")
    assert(recorder.graceCalls == 0)
  }

  test("the grace callback fires once after the grace period and stops the watcher") {
    val recorder = new Recorder
    recorder.watcher.tick(seconds(60), runComplete = false)
    assert(recorder.watcher.tick(seconds(149), runComplete = false))
    assert(recorder.graceCalls == 0)
    assert(!recorder.watcher.tick(seconds(150), runComplete = false))
    assert(recorder.graceCalls == 1)
    assert(!recorder.watcher.tick(seconds(500), runComplete = false))
    assert(recorder.graceCalls == 1)
  }

  test("the grace period is measured from the first observed expiry") {
    val recorder = new Recorder
    // First tick observes expiry late, at 70 s; grace then expires at 160 s, not 150 s.
    assert(recorder.watcher.tick(seconds(70), runComplete = false))
    assert(recorder.deadlineCalls == 1)
    assert(recorder.watcher.tick(seconds(159), runComplete = false))
    assert(recorder.graceCalls == 0)
    assert(!recorder.watcher.tick(seconds(160), runComplete = false))
    assert(recorder.graceCalls == 1)
  }

  test("a completed run stops the watcher without firing anything") {
    val recorder = new Recorder
    assert(!recorder.watcher.tick(seconds(10), runComplete = true))
    assert(recorder.deadlineCalls == 0)
    assert(recorder.graceCalls == 0)
  }

  test("a run that completes inside the grace period stops without the forced report") {
    val recorder = new Recorder
    recorder.watcher.tick(seconds(60), runComplete = false)
    assert(recorder.deadlineCalls == 1)
    assert(!recorder.watcher.tick(seconds(90), runComplete = true))
    assert(recorder.graceCalls == 0)
  }

  test("a zero grace period fires the grace callback on the next tick after the deadline") {
    var deadlineCalls = 0
    var graceCalls = 0
    val watcher =
      new DeadlineWatcher(deadline, Duration.Zero, () => deadlineCalls += 1, () => graceCalls += 1)
    assert(watcher.tick(seconds(60), runComplete = false))
    assert(deadlineCalls == 1 && graceCalls == 0)
    // Same instant: the first expiry was just observed, so the grace boundary is now.
    assert(!watcher.tick(seconds(60), runComplete = false))
    assert(deadlineCalls == 1 && graceCalls == 1)
  }
}
