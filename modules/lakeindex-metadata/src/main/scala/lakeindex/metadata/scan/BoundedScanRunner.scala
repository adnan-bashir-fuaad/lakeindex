// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.scan

import java.util.concurrent.{
  Callable,
  CancellationException,
  ExecutionException,
  Executors,
  TimeUnit,
  TimeoutException
}

import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters._

/** Runs tasks on a fixed-size pool with one overall timeout.
  *
  * Bounded on purpose: at most `parallelism` tables are in flight, so catalog and object-store
  * calls cannot fan out without limit. When the timeout expires, unfinished tasks are cancelled and
  * reported as `Left(TimeoutException)`; a task failure is isolated to that task's slot.
  */
object BoundedScanRunner {

  def run[A](
      tasks: Vector[Callable[A]],
      parallelism: Int,
      timeout: FiniteDuration,
      threadName: String
  ): Vector[Either[Throwable, A]] = {
    require(parallelism >= 1, "parallelism must be at least 1")
    if (tasks.isEmpty) Vector.empty
    else {
      val executor = Executors.newFixedThreadPool(
        math.min(parallelism, tasks.size),
        runnable => {
          val thread = new Thread(runnable, threadName)
          thread.setDaemon(true)
          thread
        }
      )
      try {
        val futures =
          executor.invokeAll(tasks.asJava, timeout.toMillis, TimeUnit.MILLISECONDS)
        futures.asScala.toVector.map { future =>
          if (future.isCancelled) Left(new TimeoutException(s"timed out after $timeout"))
          else
            try Right(future.get())
            catch {
              case _: CancellationException =>
                Left(new TimeoutException(s"cancelled after $timeout"))
              case exception: ExecutionException =>
                Left(Option(exception.getCause).getOrElse(exception))
            }
        }
      } finally {
        executor.shutdownNow()
        executor.awaitTermination(5, TimeUnit.SECONDS)
      }
    }
  }
}
