// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import java.time.Instant

import org.scalatest.funsuite.AnyFunSuite

final class TrinoEventDecoderSpec extends AnyFunSuite {

  private val observedAt = Instant.parse("2026-12-15T00:00:10Z")

  private def event(
      queryId: String,
      sql: String,
      state: String = "FINISHED",
      statistics: String =
        """"wallTime":0.25,"cpuTime":0.003,"physicalInputBytes":100,"physicalInputRows":10,
          |"processedInputBytes":100,"processedInputRows":10,"outputBytes":5,"outputRows":1,
          |"peakUserMemoryBytes":120""".stripMargin,
      extra: String = ""
  ): Array[Byte] =
    s"""{
       |  "metadata": {
       |    "queryId": "$queryId",
       |    "query": ${jsonString(sql)},
       |    "queryState": "$state",
       |    "tables": [{"catalogName":"iceberg","schemaName":"bench_base","tableName":"lineitem"}]
       |  },
       |  "context": {"serverVersion": "484", "serverAddress": "trino"},
       |  "statistics": {$statistics},
       |  "failureInfo": ${extra match {
        case ""    => "null"
        case value => value
      }},
       |  "endTime": "2026-12-15T00:00:01Z"
       |}""".stripMargin.getBytes(java.nio.charset.StandardCharsets.UTF_8)

  private def jsonString(value: String): String =
    "\"" + value
      .replace("\\", "\\\\")
      .replace("\"", "\\\"")
      .replace("\n", "\\n")
      .replace("\r", "\\r") + "\""

  private def completed(bytes: Array[Byte]): QueryObservation =
    TrinoEventDecoder.decode(bytes, observedAt) match {
      case Right(DecodedEvent.Completed(observation)) => observation
      case other => fail(s"expected a completed event, got $other")
    }

  test("a completed event is redacted and decoded with engine statistics") {
    val observation = completed(
      event(
        "q1",
        "select l_shipdate from lineitem where l_shipdate <= date '1998-09-02'"
      )
    )

    assert(observation.queryId == "q1")
    assert(observation.engine == "trino")
    assert(observation.engineVersion == "484")
    assert(observation.success)
    assert(observation.queryState == "FINISHED")
    assert(observation.eventId == WorkloadEventId.completed("trino", "q1"))
    assert(!observation.redactedSql.contains("1998-09-02"))
    assert(observation.redactedSql.contains("date ?"))
    assert(observation.stats.elapsedMillis.contains(250L))
    assert(observation.stats.cpuMillis.contains(3L))
    assert(observation.stats.physicalInputBytes.contains(100L))
    assert(observation.stats.peakMemoryBytes.contains(120L))
    observation.classification match {
      case QueryClassification.Classified(analysis) =>
        assert(analysis.tables == Vector("lineitem"))
        assert(analysis.filters.exists(_.column.name == "l_shipdate"))
      case QueryClassification.Unclassified(reason) => fail(s"unexpectedly unclassified: $reason")
    }
  }

  test("literal variants of one query share a fingerprint but keep distinct event IDs") {
    val first =
      completed(event("q1", "select * from lineitem where l_shipdate = date '1998-09-02'"))
    val second =
      completed(event("q2", "select * from lineitem where l_shipdate = date '1999-01-01'"))

    assert(first.fingerprint == second.fingerprint)
    assert(first.eventId != second.eventId)
  }

  test("created events are acknowledged but not turned into observations") {
    val bytes =
      """{"metadata":{"queryId":"q1","query":"select 1"},"context":{},"createTime":"2026-12-15T00:00:00Z"}"""
        .getBytes(java.nio.charset.StandardCharsets.UTF_8)

    assert(TrinoEventDecoder.decode(bytes, observedAt) == Right(DecodedEvent.Created("q1")))
  }

  test("optional probe/session annotations decode and invalid labels are rejected") {
    val base = new String(
      event("q-probe", "select l_shipdate from lineitem where l_shipdate <= date '1998-09-02'"),
      java.nio.charset.StandardCharsets.UTF_8
    )
    val annotated = base.replace(
      "\"statistics\"",
      "\"probePhase\":\"metadata_exploration\",\"probeIntent\":\"intent_a\"," +
        "\"probeId\":\"probe-1\",\"sessionId\":\"session:1\",\"statistics\""
    )
    val observation = completed(annotated.getBytes(java.nio.charset.StandardCharsets.UTF_8))
    assert(observation.probePhase.contains(ProbePhase.MetadataExploration))
    assert(observation.probeIntent.contains("intent_a"))
    assert(observation.probeId.contains("probe-1"))
    assert(observation.sessionId.contains("session:1"))

    val invalid = annotated.replace("probe-1", "bad probe id")
    TrinoEventDecoder.decode(
      invalid.getBytes(java.nio.charset.StandardCharsets.UTF_8),
      observedAt
    ) match {
      case Left(TelemetryError.MalformedEvent(detail)) => assert(detail == "invalid probeId")
      case other => fail(s"expected malformed event, got $other")
    }
  }

  test("malformed JSON is rejected with a position and never echoes the body") {
    val bytes =
      """{"metadata":{"queryId":"q1","query":"select 'secret-literal' from"}"""
        .getBytes(java.nio.charset.StandardCharsets.UTF_8)

    val error = TrinoEventDecoder.decode(bytes, observedAt).swap.toOption.get
    assert(error.isInstanceOf[TelemetryError.MalformedEvent])
    assert(!error.detail.contains("secret-literal"))
    assert(error.detail.contains("line"))
  }

  test("missing required fields and invalid timestamps are malformed") {
    val missing =
      """{"metadata":{"queryId":"q1"},"statistics":{}}"""
        .getBytes(java.nio.charset.StandardCharsets.UTF_8)
    assert(TrinoEventDecoder.decode(missing, observedAt).isLeft)

    val invalidTime = new String(
      event("q1", "select 1"),
      java.nio.charset.StandardCharsets.UTF_8
    ).replace("2026-12-15T00:00:01Z", "not-a-time")
    assert(
      TrinoEventDecoder
        .decode(invalidTime.getBytes(java.nio.charset.StandardCharsets.UTF_8), observedAt)
        .isLeft
    )
  }

  test("a failed query records only a sanitized failure type, never the failure message") {
    val observation = completed(
      event(
        "q1",
        "select * from lineitem where l_comment = 'secret-literal'",
        state = "FAILED",
        extra = """{"errorCode":{"code":1,"name":"USER_ERROR"},"failureType":"USER_ERROR",
            |"failureMessage":"secret-literal was not found","failureTask":"task-1",
            |"failureHost":"trino"}""".stripMargin
      )
    )

    assert(!observation.success)
    assert(observation.failureType.contains("USER_ERROR"))
  }

  test("duration strings are accepted alongside numeric seconds") {
    val observation = completed(
      event(
        "q1",
        "select 1",
        statistics =
          """"elapsedTime":"1.50s","cpuTime":"250ms","physicalInputBytes":0,"physicalInputRows":0"""
      )
    )

    assert(observation.stats.elapsedMillis.contains(1500L))
    assert(observation.stats.cpuMillis.contains(250L))
    assert(observation.stats.processedInputBytes.isEmpty)
  }

  test("a syntactically invalid query is unclassified without leaking its literals") {
    val observation = completed(event("q1", "select 'secret-literal' from where"))

    observation.classification match {
      case QueryClassification.Unclassified(reason) =>
        assert(reason.nonEmpty)
        assert(!reason.contains("secret-literal"))
      case _: QueryClassification.Classified => fail("expected an unclassified query")
    }
  }
}
