// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.catalog

import scala.concurrent.duration._

import lakeindex.model.Clock

/** Sleep boundary, injectable so retry tests never wait on a real clock. */
trait Sleeper {
  def sleep(duration: FiniteDuration): Unit
}

object Sleeper {

  val system: Sleeper = new Sleeper {
    override def sleep(duration: FiniteDuration): Unit = {
      val millis = duration.toMillis
      if (millis > 0L) Thread.sleep(millis)
    }
  }
}

/** Bounded exponential backoff for **reads only**.
  *
  * Commits and other writes must never go through this policy: retrying a non-idempotent write can
  * duplicate effects. The jittered delay is `base * (1 - jitterFraction + jitterFraction * u)` for
  * a uniform `u`, which keeps a retry storm from synchronizing.
  */
final case class RetryPolicy(
    maxAttempts: Int,
    initialBackoff: FiniteDuration,
    maxBackoff: FiniteDuration,
    multiplier: Double,
    jitterFraction: Double
) {

  require(maxAttempts >= 1, "maxAttempts must be at least 1")
  require(initialBackoff.toNanos >= 0L, "initial backoff must be non-negative")
  require(
    maxBackoff.toNanos >= initialBackoff.toNanos,
    "max backoff must cover the initial backoff"
  )
  require(multiplier >= 1.0, "multiplier must be at least 1.0")
  require(jitterFraction >= 0.0 && jitterFraction <= 1.0, "jitter must be within [0, 1]")

  /** Delay before attempt `attempt + 1`, where `attempt` is 1-based and has just failed. */
  def backoffAfter(attempt: Int, random: Double): FiniteDuration = {
    require(attempt >= 1, "attempt must be at least 1")
    require(random >= 0.0 && random <= 1.0, "random must be within [0, 1]")

    val exponential = initialBackoff.toNanos.toDouble * math.pow(multiplier, (attempt - 1).toDouble)
    val capped = math.min(exponential, maxBackoff.toNanos.toDouble)
    val jittered = capped * (1.0 - jitterFraction + jitterFraction * random)
    FiniteDuration(math.round(jittered), NANOSECONDS)
  }
}

object RetryPolicy {

  val default: RetryPolicy = RetryPolicy(
    maxAttempts = 3,
    initialBackoff = 200.millis,
    maxBackoff = 2.seconds,
    multiplier = 2.0,
    jitterFraction = 0.2
  )

  private val interruptedError =
    CatalogError.Unreachable("read", "interrupted while waiting to retry")

  /** Run a read attempt up to `maxAttempts` times, retrying only retryable typed failures.
    *
    * `deadlineNanos` is an absolute monotonic instant (same source as `clock`). Once it passes, no
    * further attempt starts and the last failure is returned. A non-retryable failure returns
    * immediately, as does success. An interrupt stops retrying for good.
    */
  def run[A](
      policy: RetryPolicy,
      clock: Clock,
      sleeper: Sleeper,
      deadlineNanos: Option[Long],
      random: () => Double
  )(attempt: Int => Either[CatalogError, A]): Either[CatalogError, A] = {

    def expired: Boolean = deadlineNanos.exists(now => clock.nanoTime >= now)

    var attemptNumber = 1
    var interrupted = false
    var result: Either[CatalogError, A] =
      try attempt(attemptNumber)
      catch {
        case _: InterruptedException =>
          Thread.currentThread().interrupt()
          interrupted = true
          Left(interruptedError)
      }

    while (
      !interrupted &&
      result.isLeft &&
      result.swap.exists(_.isRetryable) &&
      attemptNumber < policy.maxAttempts &&
      !expired
    ) {
      val delay = policy.backoffAfter(attemptNumber, random())
      val sleepFor = deadlineNanos match {
        case Some(deadline) =>
          val remaining = deadline - clock.nanoTime
          if (remaining > 0L) FiniteDuration(math.min(delay.toNanos, remaining), NANOSECONDS)
          else Duration.Zero
        case None => delay
      }

      try sleeper.sleep(sleepFor)
      catch {
        case _: InterruptedException =>
          Thread.currentThread().interrupt()
          interrupted = true
      }

      // The sleep may have consumed the whole budget; do not start an attempt past the deadline.
      if (!interrupted && !expired) {
        attemptNumber += 1
        result =
          try attempt(attemptNumber)
          catch {
            case _: InterruptedException =>
              Thread.currentThread().interrupt()
              interrupted = true
              Left(interruptedError)
          }
      }
    }

    result
  }
}
