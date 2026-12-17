// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.scan

import java.util.concurrent.Callable
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._

import org.scalatest.funsuite.AnyFunSuite

final class BoundedScanRunnerSpec extends AnyFunSuite {

  private def task[A](body: => A): Callable[A] =
    new Callable[A] { override def call(): A = body }

  test("results preserve input order") {
    val tasks = Vector(1, 2, 3).map(value => task { Thread.sleep(10); value * 10 })
    val results = BoundedScanRunner.run(tasks, parallelism = 3, 5.seconds, "test")

    assert(results == Vector(Right(10), Right(20), Right(30)))
  }

  test("a failing task does not cancel the others") {
    val tasks = Vector(
      task[Int](1),
      task[Int](throw new IllegalStateException("boom")),
      task[Int](3)
    )
    val results = BoundedScanRunner.run(tasks, parallelism = 2, 5.seconds, "test")

    assert(results(0) == Right(1))
    assert(results(1).left.exists(_.getMessage == "boom"))
    assert(results(2) == Right(3))
  }

  test("unfinished tasks are cancelled at the timeout and reported as such") {
    val tasks = (1 to 4).toVector.map(_ => task { Thread.sleep(2000); 1 })
    val started = System.nanoTime()
    val results = BoundedScanRunner.run(tasks, parallelism = 4, 100.millis, "test")
    val elapsedMillis = (System.nanoTime() - started) / 1000000L

    assert(results.forall(_.left.exists(_.isInstanceOf[java.util.concurrent.TimeoutException])))
    assert(elapsedMillis < 1500L, s"runner waited $elapsedMillis ms despite a 100 ms timeout")
  }

  test("no more than the configured parallelism runs at once") {
    val inFlight = new AtomicInteger(0)
    val maxInFlight = new AtomicInteger(0)
    val tasks = (1 to 8).toVector.map { _ =>
      task {
        val current = inFlight.incrementAndGet()
        maxInFlight.updateAndGet(previous => math.max(previous, current))
        Thread.sleep(50)
        inFlight.decrementAndGet()
        1
      }
    }

    BoundedScanRunner.run(tasks, parallelism = 2, 10.seconds, "test")

    assert(maxInFlight.get() <= 2, s"observed ${maxInFlight.get()} concurrent tasks")
  }

  test("an empty task list does not start a pool") {
    assert(BoundedScanRunner.run(Vector.empty, parallelism = 4, 1.second, "test").isEmpty)
  }
}
