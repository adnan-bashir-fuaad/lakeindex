// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.concurrent.{CopyOnWriteArrayList, CountDownLatch, TimeUnit}

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

object TelemetryTestSupport {

  def eventJson(queryId: String, sql: String = "select 1"): String =
    s"""{"metadata":{"queryId":"$queryId","query":"${sql.replace("\"", "\\\"")}",
       |"queryState":"FINISHED"},"context":{"serverVersion":"484"},
       |"statistics":{"wallTime":0.01,"cpuTime":0.001,"physicalInputBytes":0,
       |"physicalInputRows":0},"endTime":"2026-12-15T00:00:01Z"}""".stripMargin

  def settings(
      queueCapacity: Int = 100,
      batchSize: Int = 10,
      dedupCapacity: Int = 1000
  ): TelemetrySettings =
    TelemetrySettings(
      host = "127.0.0.1",
      port = 0,
      path = "/api/events",
      queueCapacity = queueCapacity,
      httpThreads = 2,
      batchSize = batchSize,
      maxEventBytes = 1024 * 1024,
      dedupCapacity = dedupCapacity,
      retention = 30.days,
      retentionSweepInterval = 1.hour
    )

  def post(port: Int, path: String, body: String): Int = {
    val client = HttpClient.newHttpClient()
    val request = HttpRequest
      .newBuilder(URI.create(s"http://127.0.0.1:$port$path"))
      .header("Content-Type", "application/json")
      .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
      .build()
    client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode()
  }

  def get(port: Int, path: String): (Int, String) = {
    val client = HttpClient.newHttpClient()
    val request = HttpRequest.newBuilder(URI.create(s"http://127.0.0.1:$port$path")).GET().build()
    val response = client.send(request, HttpResponse.BodyHandlers.ofString())
    (response.statusCode(), response.body())
  }
}

final class InMemorySink(blockUntilReleased: Option[CountDownLatch] = None) extends TelemetrySink {

  val persisted = new CopyOnWriteArrayList[QueryObservation]()
  val cutoffs = new CopyOnWriteArrayList[Instant]()
  val started = new CountDownLatch(if (blockUntilReleased.isDefined) 1 else 0)

  override def persist(
      observations: Vector[QueryObservation]
  ): Either[TelemetryError, Int] = {
    blockUntilReleased.foreach { release =>
      started.countDown()
      release.await(5, TimeUnit.SECONDS)
    }
    persisted.addAll(observations.asJava)
    Right(observations.size)
  }

  override def deleteOlderThan(cutoff: Instant): Either[TelemetryError, Int] = {
    cutoffs.add(cutoff)
    Right(0)
  }
}
