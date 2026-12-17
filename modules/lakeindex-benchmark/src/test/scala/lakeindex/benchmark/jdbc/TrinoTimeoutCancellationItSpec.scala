// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.jdbc

import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager}
import java.util.Properties
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

import scala.concurrent.duration._
import scala.util.control.NonFatal

import org.scalatest.Tag
import org.scalatest.funsuite.AnyFunSuite

import lakeindex.benchmark.Deadline
import lakeindex.benchmark.bench.{BenchConfig, BenchEnvironment, DeadlineWatcher}
import lakeindex.maintenance.CancellationToken
import lakeindex.model.Clock

/** Forced-timeout regression drill against the live Trino coordinator.
  *
  * Uses the same shrink-only `LAKEINDEX_BENCH_DEADLINE` override and `DeadlineWatcher` as the
  * benchmark runner, but drives a deliberately long-running statement so the deadline lands while
  * Trino is executing. The statement must be cancelled through the JDBC statement, Trino must
  * record `USER_CANCELED` (state `CANCELLED` or `FAILED`), and the watcher must not reach its
  * forced-report grace path.
  */
final class TrinoTimeoutCancellationItSpec extends AnyFunSuite {

  private val Integration = Tag("lakeindex.tags.Integration")
  private val DeadlineOverride = "4s"

  private def repoRoot: Path = {
    var current = Paths.get(sys.props("user.dir")).toAbsolutePath.normalize()
    while (current != null && !Files.exists(current.resolve("versions.env"))) {
      current = current.getParent
    }
    assert(current != null, "could not locate the repository root (versions.env)")
    current
  }

  private def jdbcBase: String = {
    val env = BenchEnvironment.load(sys.env, repoRoot.resolve(".env"))
    val httpUrl = env.getOrElse("TRINO_URL", "http://localhost:8080")
    "jdbc:trino://" + httpUrl.stripPrefix("http://").stripPrefix("https://")
  }

  private def connect(schemaPath: String, user: String): Connection = {
    try
      Class.forName("io.trino.jdbc.TrinoDriver", true, Thread.currentThread().getContextClassLoader)
    catch { case _: ClassNotFoundException => () }
    val properties = new Properties()
    properties.setProperty("user", user)
    properties.setProperty("source", "lakeindex-timeout-itest")
    DriverManager.setLoginTimeout(10)
    DriverManager.getConnection(s"$jdbcBase/$schemaPath", properties)
  }

  private def states(observer: Connection, user: String): Vector[QueryState] = {
    val statement = observer.prepareStatement(
      """SELECT query_id, state, error_code FROM system.runtime.queries
        |WHERE "user" = ? ORDER BY created DESC""".stripMargin
    )
    try {
      statement.setString(1, user)
      val result = statement.executeQuery()
      try {
        val rows = Vector.newBuilder[QueryState]
        while (result.next())
          rows += QueryState(
            result.getString(1),
            result.getString(2),
            Option(result.getString(3))
          )
        rows.result()
      } finally result.close()
    } finally statement.close()
  }

  private def await(
      observer: Connection,
      user: String,
      description: String,
      timeoutMillis: Long
  )(predicate: QueryState => Boolean): QueryState = {
    val stopAt = System.nanoTime() + timeoutMillis * 1000000L
    var found: Option[QueryState] = None
    var last: Vector[QueryState] = Vector.empty
    while (found.isEmpty && System.nanoTime() < stopAt) {
      last = states(observer, user)
      found = last.find(predicate)
      if (found.isEmpty) Thread.sleep(100L)
    }
    found.getOrElse(
      fail(
        s"no query for user $user reached $description within ${timeoutMillis}ms; observed: $last"
      )
    )
  }

  test("a shrunk deadline cancels the active Trino statement before the grace path", Integration) {
    val configured = BenchConfig(deadline = 27.minutes)
    val shortened = BenchConfig.applyEnvironmentOverrides(
      configured,
      Map(BenchConfig.DeadlineEnv -> DeadlineOverride)
    ) match {
      case Right(value)  => value
      case Left(message) => fail(message)
    }
    assert(shortened.deadline == 4.seconds)

    val suffix = UUID.randomUUID().toString.replace("-", "").take(10)
    val driverUser = s"lakeindex_drill_$suffix"
    val observerUser = s"lakeindex_observer_$suffix"
    val executorConnection = connect("tpch/sf1", driverUser)
    val observer = connect("system/runtime", observerUser)
    val token = CancellationToken()
    val clock = Clock.system
    val failure = new AtomicReference[Throwable](null)
    val finished = new CountDownLatch(1)
    val worker = new Thread(
      new Runnable {
        override def run(): Unit =
          try {
            val executor = new TrinoJdbcExecutor(executorConnection, clock, 600, Some(token))
            executor.execute(
              "SELECT count(*) FROM tpch.sf1.lineitem a CROSS JOIN tpch.sf1.orders b"
            )
            ()
          } catch { case error: Throwable => failure.set(error) }
          finally finished.countDown()
      },
      "timeout-drill-query"
    )
    val runComplete = new AtomicBoolean(false)
    val graceFired = new AtomicBoolean(false)
    try {
      worker.start()
      await(observer, driverUser, "RUNNING", timeoutMillis = 10000L)(_.state == "RUNNING")

      val deadline = Deadline(clock.nanoTime, shortened.deadline)
      val started = System.nanoTime()
      DeadlineWatcher.start(
        deadline = deadline,
        grace = 10.seconds,
        clock = clock,
        pollInterval = 50.millis,
        runComplete = runComplete,
        onDeadline = () => token.cancel("hard deadline reached"),
        onGraceExpired = () => {
          graceFired.set(true)
          ()
        }
      )

      assert(
        finished.await(shortened.deadline.toMillis + 10000L, TimeUnit.MILLISECONDS),
        "the executor did not return after the deadline fired"
      )
      val elapsedMs = (System.nanoTime() - started) / 1000000L
      assert(token.isCancelled)
      assert(finished.getCount == 0L)
      assert(failure.get() != null, "the cancelled query returned a result instead of failing")
      assert(!graceFired.get(), "the run did not unwind inside the grace period")
      assert(
        elapsedMs >= shortened.deadline.toMillis - 500L,
        s"the deadline fired early after ${elapsedMs}ms"
      )
      info(s"query cancelled ${elapsedMs}ms after the watcher started")

      // JDBC cancellation reaches Trino: the query ends with Trino's user-cancel marker
      // (state CANCELLED, or FAILED with error_code USER_CANCELED).
      val cancelled = await(observer, driverUser, "USER_CANCELED", timeoutMillis = 10000L)(
        _.cancelled
      )
      info(s"Trino query state observed: $cancelled")
    } finally {
      runComplete.set(true)
      if (worker.isAlive) {
        token.cancel("test cleanup")
        worker.join(5000L)
      }
      if (worker.isAlive) {
        try executorConnection.close()
        catch { case NonFatal(_) => () }
        worker.join(5000L)
      }
      try executorConnection.close()
      catch { case NonFatal(_) => () }
      try observer.close()
      catch { case NonFatal(_) => () }
    }
  }
}

private final case class QueryState(queryId: String, state: String, errorCode: Option[String]) {
  def cancelled: Boolean = state == "CANCELLED" || errorCode.contains("USER_CANCELED")
}
