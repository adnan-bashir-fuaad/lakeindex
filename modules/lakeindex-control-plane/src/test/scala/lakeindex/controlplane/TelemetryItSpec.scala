// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.sql.Timestamp
import java.time.Instant

import scala.concurrent.duration._

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.metadata.it.{IntegrationEnv, IntegrationTag, TrinoClient}
import lakeindex.workload._

/** Phase 4 telemetry suite against the live local stack.
  *
  * The live test owns the receiver port in `infra/trino/event-listener.properties` (8091) and
  * executes six first-party fixture queries through Trino JDBC. Trino's HTTP event listener
  * delivers the completed events to this receiver, which persists them in the dedicated integration
  * database.
  */
final class TelemetryItSpec extends AnyFunSuite {

  private val receiverPort =
    sys.env.get("LAKEINDEX_TELEMETRY_TEST_PORT").flatMap(_.toIntOption).getOrElse(8091)

  private val observedAt = Instant.parse("2026-12-15T00:00:10Z")

  private def repoRoot: Path = {
    var current = Paths.get(sys.props("user.dir")).toAbsolutePath.normalize()
    while (current != null && !Files.exists(current.resolve("versions.env"))) {
      current = current.getParent
    }
    assert(current != null, "could not locate the repository root (versions.env)")
    current
  }

  private val sqlDir =
    repoRoot.resolve("modules/lakeindex-control-plane/src/test/resources/sql")

  private def sqlOf(file: String): String =
    Files.readString(sqlDir.resolve(file), StandardCharsets.UTF_8)

  private def eventJson(queryId: String, sql: String, receivedAt: Instant): String =
    s"""{"metadata":{"queryId":"$queryId","query":"${escape(sql)}",
       |"queryState":"FINISHED"},"context":{"serverVersion":"484"},
       |"statistics":{"wallTime":0.10,"cpuTime":0.01,"physicalInputBytes":1024,
       |"physicalInputRows":10,"processedInputBytes":1024,"processedInputRows":10},
       |"endTime":"${receivedAt.toString}"}""".stripMargin

  private def escape(value: String): String =
    value
      .replace("\\", "\\\\")
      .replace("\"", "\\\"")
      .replace("\n", "\\n")
      .replace("\r", "\\r")

  private def post(port: Int, body: String): Int = {
    val client = HttpClient.newHttpClient()
    val request = HttpRequest
      .newBuilder(URI.create(s"http://127.0.0.1:$port/api/events"))
      .header("Content-Type", "application/json")
      .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
      .build()
    client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode()
  }

  private def settings(port: Int): TelemetrySettings =
    TelemetrySettings(
      host = "0.0.0.0",
      port = port,
      path = "/api/events",
      queueCapacity = 10000,
      httpThreads = 4,
      batchSize = 50,
      maxEventBytes = 16 * 1024 * 1024,
      dedupCapacity = 100000,
      retention = 30.days,
      retentionSweepInterval = 1.hour
    )

  private def cleanTelemetry(env: IntegrationEnv): Unit =
    env.execute("DELETE FROM workload_query_events")

  private def await(condition: => Boolean, timeoutMillis: Long = 60000L): Unit = {
    val deadline = System.nanoTime() + timeoutMillis * 1000000L
    while (!condition && System.nanoTime() < deadline) Thread.sleep(100L)
    assert(condition, "condition was not met before the timeout")
  }

  test(
    "the receiver persists redacted events idempotently and survives malformed input",
    IntegrationTag
  ) {
    val env = IntegrationEnv.open()
    cleanTelemetry(env)
    val receiver = new TrinoEventReceiver(settings(port = 0), new DbTelemetrySink(env.telemetryDao))
    try {
      val port = receiver.start() match {
        case Right(address) => address.getPort
        case Left(error)    => fail(s"receiver failed to start: ${error.detail}")
      }
      val sql = sqlOf("ship_date.sql")
      val body = eventJson("itest-q01", sql, observedAt)
      assert(post(port, body) == 204)
      await(env.telemetryDao.countEvents.toOption.contains(1L))

      val stored = env.telemetryDao.loadObservations(None, None, 10).toOption.get
      assert(stored.size == 1)
      assert(stored.head.fingerprint == SqlRedactor.normalize(sql).toOption.get.fingerprint)
      assert(!stored.head.redactedSql.contains("1997-01-01"))
      stored.head.classification match {
        case QueryClassification.Classified(analysis) =>
          assert(analysis.filters.exists(_.column.name == "l_shipdate"))
        case QueryClassification.Unclassified(reason) => fail(s"unexpectedly unclassified: $reason")
      }

      // A retry of the same event is acknowledged and is a database no-op.
      assert(post(port, body) == 204)
      Thread.sleep(300L)
      assert(env.telemetryDao.countEvents.toOption.contains(1L))

      // Malformed input does not stop the receiver.
      assert(post(port, "{not-json") == 400)
      assert(post(port, eventJson("itest-q03", sqlOf("order_date.sql"), observedAt)) == 204)
      await(env.telemetryDao.countEvents.toOption.contains(2L))
    } finally {
      receiver.stop()
      cleanTelemetry(env)
      env.close()
    }
  }

  test("retention deletes observations older than the cutoff only", IntegrationTag) {
    val env = IntegrationEnv.open()
    cleanTelemetry(env)
    try {
      val now = Instant.now()
      val old = decodeEvent("itest-old", "select 1", now.minus(java.time.Duration.ofDays(40)))
      val recent = decodeEvent("itest-recent", "select 2", now)
      assert(env.telemetryDao.insertBatch(Vector(old, recent)).isRight)
      assert(env.telemetryDao.countEvents.toOption.contains(2L))

      val deleted =
        env.telemetryDao.deleteOlderThan(now.minus(java.time.Duration.ofDays(30))).toOption.get
      assert(deleted == 1)
      val remaining = env.telemetryDao.loadObservations(None, None, 10).toOption.get
      assert(remaining.map(_.queryId) == Vector("itest-recent"))
    } finally {
      cleanTelemetry(env)
      env.close()
    }
  }

  test("live Trino events surface l_shipdate and o_orderdate as high-use filters", IntegrationTag) {
    val env = IntegrationEnv.open()
    cleanTelemetry(env)
    val trino = TrinoClient.fromEnvironment("iceberg", "bench_base")
    val windowStart = Instant.now().minusSeconds(30)
    var receiver: TrinoEventReceiver = null
    try {
      receiver = new TrinoEventReceiver(
        settings(receiverPort),
        new DbTelemetrySink(env.telemetryDao)
      )
      receiver.start() match {
        case Right(_) => ()
        case Left(error) =>
          fail(
            s"receiver failed to bind port $receiverPort: ${error.detail}. " +
              "Stop any running `lakeindex workload ingest` before running this suite."
          )
      }

      val files = Vector(
        "ship_date.sql",
        "order_date.sql",
        "lineitem_between.sql",
        "orders_between.sql",
        "customer_segment.sql",
        "part_brand.sql"
      )
      val expected = files.map { file =>
        val sql = sqlOf(file)
        val fingerprint = SqlRedactor.normalize(sql).toOption.get.fingerprint
        trino.execute(sql)
        fingerprint
      }

      await({
        val observations = env.telemetryDao
          .loadObservations(Some(windowStart), None, 10000)
          .toOption
          .getOrElse(Vector.empty)
        val seen = observations.map(_.fingerprint).toSet
        expected.forall(seen.contains)
      })

      val observations = env.telemetryDao
        .loadObservations(Some(windowStart), None, 10000)
        .toOption
        .get
      val benchmark = observations.filter(observation => expected.contains(observation.fingerprint))
      assert(benchmark.size >= 6)
      assert(
        benchmark.forall(observation =>
          !Vector("1997-01-01", "1995-01-01", "1994-01-01", "1994-01-31", "BUILDING", "Brand#12")
            .exists(observation.redactedSql.contains)
        ),
        "a persisted query still contains a literal"
      )

      val summary = WorkloadAggregator.summarize(benchmark, highUseMinQueries = 1)
      val highUse = summary.highUseFilterColumns.map(_.column.name).toSet
      assert(highUse.contains("l_shipdate"), summary.toString)
      assert(highUse.contains("o_orderdate"), summary.toString)
      assert(summary.filterColumns.exists(column => column.column.name == "l_shipdate"))
      assert(
        summary.filterColumns
          .find(_.column.name == "l_shipdate")
          .exists(_.literalClasses == Vector("date"))
      )
    } finally {
      if (receiver != null) receiver.stop()
      try
        env.executeBound("DELETE FROM workload_query_events WHERE observed_at >= ?")(
          _.setTimestamp(1, Timestamp.from(windowStart))
        )
      finally env.close()
    }
  }

  private def decodeEvent(
      queryId: String,
      sql: String,
      receivedAt: Instant
  ): QueryObservation =
    TrinoEventDecoder.decode(
      eventJson(queryId, sql, receivedAt).getBytes(StandardCharsets.UTF_8),
      receivedAt
    ) match {
      case Right(DecodedEvent.Completed(observation)) => observation
      case other                                      => fail(s"could not decode fixture: $other")
    }
}
