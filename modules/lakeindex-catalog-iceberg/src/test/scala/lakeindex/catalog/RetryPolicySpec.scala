// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.catalog

import scala.collection.mutable
import scala.concurrent.duration._

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.model.Clock

final class RetryPolicySpec extends AnyFunSuite {

  private final class ManualClock(private var nanos: Long) extends Clock {
    override def nanoTime: Long = nanos
    def advance(n: Long): Unit = nanos += n
  }

  private final class RecordingSleeper(clock: ManualClock) extends Sleeper {
    val slept: mutable.ListBuffer[Long] = mutable.ListBuffer.empty
    override def sleep(duration: FiniteDuration): Unit = {
      slept += duration.toNanos
      clock.advance(duration.toNanos)
    }
  }

  private val policy = RetryPolicy(
    maxAttempts = 3,
    initialBackoff = 100.millis,
    maxBackoff = 1.second,
    multiplier = 2.0,
    jitterFraction = 0.0
  )

  test("a transient read failure is retried and can succeed") {
    val clock = new ManualClock(0L)
    val sleeper = new RecordingSleeper(clock)
    var attempts = 0

    val result = RetryPolicy.run(policy, clock, sleeper, None, () => 0.0) { attempt =>
      attempts = attempt
      if (attempt < 3) Left(CatalogError.TransientFailure("read", "503"))
      else Right("ok")
    }

    assert(result == Right("ok"))
    assert(attempts == 3)
    assert(sleeper.slept == List(100000000L, 200000000L))
  }

  test("a permanent failure is not retried") {
    val clock = new ManualClock(0L)
    val sleeper = new RecordingSleeper(clock)
    var calls = 0

    val result = RetryPolicy.run(policy, clock, sleeper, None, () => 0.0) { _ =>
      calls += 1
      Left(CatalogError.TableNotFound("load", "missing"))
    }

    assert(result.left.exists(_.isInstanceOf[CatalogError.TableNotFound]))
    assert(calls == 1)
    assert(sleeper.slept.isEmpty)
  }

  test("retries stop after maxAttempts and return the last failure") {
    val clock = new ManualClock(0L)
    val sleeper = new RecordingSleeper(clock)
    var calls = 0

    val result = RetryPolicy.run(policy, clock, sleeper, None, () => 0.0) { _ =>
      calls += 1
      Left(CatalogError.Unreachable("read", s"attempt $calls"))
    }

    assert(result.left.exists(_.detail == "attempt 3"))
    assert(calls == 3)
    assert(sleeper.slept.size == 2)
  }

  test("an expired deadline stops retrying") {
    val clock = new ManualClock(0L)
    val sleeper = new RecordingSleeper(clock)
    var calls = 0
    val deadline = Some(150000000L) // 150 ms

    val result = RetryPolicy.run(policy, clock, sleeper, deadline, () => 0.0) { _ =>
      calls += 1
      Left(CatalogError.TransientFailure("read", "still down"))
    }

    assert(result.isLeft)
    // 100 ms backoff, then attempt two fails; the remaining 50 ms is all the budget allows, and
    // the next attempt is never started.
    assert(calls == 2)
    assert(sleeper.slept == List(100000000L, 50000000L))
  }

  test("a sleep is capped at the remaining deadline") {
    val clock = new ManualClock(0L)
    val sleeper = new RecordingSleeper(clock)
    var calls = 0
    val deadline = Some(40000000L) // 40 ms, less than the 100 ms backoff

    val result = RetryPolicy.run(policy, clock, sleeper, deadline, () => 0.0) { _ =>
      calls += 1
      Left(CatalogError.TransientFailure("read", "still down"))
    }

    assert(result.isLeft)
    assert(calls == 1)
  }

  test("backoff grows exponentially and is capped") {
    assert(policy.backoffAfter(1, 0.0).toMillis == 100L)
    assert(policy.backoffAfter(2, 0.0).toMillis == 200L)
    assert(policy.backoffAfter(4, 0.0).toMillis == 800L)
    assert(policy.backoffAfter(5, 0.0).toMillis == 1000L)
    assert(policy.backoffAfter(9, 0.0).toMillis == 1000L)
  }

  test("jitter stays within the configured fraction below the base delay") {
    val jittered = policy.copy(jitterFraction = 0.5)
    assert(jittered.backoffAfter(1, 0.0).toMillis == 50L)
    assert(jittered.backoffAfter(1, 1.0).toMillis == 100L)
  }
}
