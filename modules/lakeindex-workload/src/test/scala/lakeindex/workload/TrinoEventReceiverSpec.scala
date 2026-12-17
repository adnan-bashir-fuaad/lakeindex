// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import java.util.concurrent.{CountDownLatch, TimeUnit}

import org.scalatest.funsuite.AnyFunSuite

final class TrinoEventReceiverSpec extends AnyFunSuite {

  test("a valid event is acknowledged before persistence completes") {
    val sink = new InMemorySink()
    val receiver = new TrinoEventReceiver(TelemetryTestSupport.settings(), sink)
    val address = receiver.start() match {
      case Right(value) => value
      case Left(error)  => fail(s"receiver failed to start: ${error.detail}")
    }
    try {
      val status = TelemetryTestSupport.post(
        address.getPort,
        "/api/events",
        TelemetryTestSupport.eventJson("q1")
      )
      assert(status == 204)
      await(receiver.stats.persisted == 1L)
      assert(sink.persisted.size() == 1)
      assert(sink.persisted.get(0).queryId == "q1")
      assert(receiver.stats.accepted == 1L)
      assert(receiver.stats.malformed == 0L)
    } finally receiver.stop()
  }

  test("a duplicate event is acknowledged and persisted once") {
    val sink = new InMemorySink()
    val receiver = new TrinoEventReceiver(TelemetryTestSupport.settings(), sink)
    val address = receiver.start().toOption.get
    try {
      val body = TelemetryTestSupport.eventJson("q1")
      assert(TelemetryTestSupport.post(address.getPort, "/api/events", body) == 204)
      assert(TelemetryTestSupport.post(address.getPort, "/api/events", body) == 204)
      await(receiver.stats.persisted == 1L)
      await(receiver.stats.duplicates == 1L)
      assert(sink.persisted.size() == 1)
    } finally receiver.stop()
  }

  test("a malformed event is rejected without stopping the receiver") {
    val sink = new InMemorySink()
    val receiver = new TrinoEventReceiver(TelemetryTestSupport.settings(), sink)
    val address = receiver.start().toOption.get
    try {
      assert(TelemetryTestSupport.post(address.getPort, "/api/events", "{not-json") == 400)
      assert(
        TelemetryTestSupport.post(
          address.getPort,
          "/api/events",
          TelemetryTestSupport.eventJson("q2")
        ) == 204
      )
      await(receiver.stats.persisted == 1L)
      assert(receiver.stats.malformed == 1L)
      assert(sink.persisted.size() == 1)
    } finally receiver.stop()
  }

  test("a full bounded queue returns 429 so Trino retries instead of losing the event") {
    val release = new CountDownLatch(1)
    val sink = new InMemorySink(Some(release))
    val receiver = new TrinoEventReceiver(
      TelemetryTestSupport.settings(queueCapacity = 1, batchSize = 1),
      sink
    )
    val address = receiver.start().toOption.get
    try {
      assert(
        TelemetryTestSupport.post(
          address.getPort,
          "/api/events",
          TelemetryTestSupport.eventJson("q1")
        ) == 204
      )
      assert(sink.started.await(5, TimeUnit.SECONDS), "worker never reached the sink")

      assert(
        TelemetryTestSupport.post(
          address.getPort,
          "/api/events",
          TelemetryTestSupport.eventJson("q2")
        ) == 204
      )
      assert(
        TelemetryTestSupport.post(
          address.getPort,
          "/api/events",
          TelemetryTestSupport.eventJson("q3")
        ) == 429
      )
      assert(receiver.stats.queueFull == 1L)

      release.countDown()
      await(receiver.stats.persisted == 2L)
    } finally {
      release.countDown()
      receiver.stop()
    }
  }

  test("health reports the queue depth and counters") {
    val sink = new InMemorySink()
    val receiver = new TrinoEventReceiver(TelemetryTestSupport.settings(), sink)
    val address = receiver.start().toOption.get
    try {
      val (status, body) = TelemetryTestSupport.get(address.getPort, "/health")
      assert(status == 200)
      assert(body.contains("\"status\":\"ok\""))
      assert(body.contains("\"queueDepth\""))
    } finally receiver.stop()
  }

  private def await(condition: => Boolean, timeoutMillis: Long = 5000L): Unit = {
    val deadline = System.nanoTime() + timeoutMillis * 1000000L
    while (!condition && System.nanoTime() < deadline) Thread.sleep(10L)
    assert(condition, "condition was not met before the timeout")
  }
}
