// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import java.nio.charset.StandardCharsets

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.catalog.TableRef
import lakeindex.index._
import lakeindex.metadata.persistence.IndexStatusRow
import lakeindex.model.{DataFileId, FieldId, SnapshotId, TableUuid}
import lakeindex.parquet.RangeValue

final class LookupJsonSpec extends AnyFunSuite {

  private def parse(json: String) =
    LookupJson.parseLookupRequest(json.getBytes(StandardCharsets.UTF_8))

  test("a full lookup request parses into a typed request") {
    val parsed = parse(
      """{
        |  "table": "ns.tbl",
        |  "tableUuid": "00000000-0000-0000-0000-0000000000a1",
        |  "snapshotId": 42,
        |  "predicate": {
        |    "and": [
        |      {"fieldId": 1, "op": "ge", "literal": {"type": "date", "value": 10}},
        |      {"fieldId": 1, "op": "le", "literal": {"type": "date", "value": "1995-06-15"}},
        |      {"fieldId": 2, "op": "in", "literals": [{"type": "long", "value": 1}, {"type": "string", "value": "x"}]}
        |    ]
        |  },
        |  "fields": [1, 2],
        |  "maxBlocks": 100,
        |  "maxBytes": 4096,
        |  "phase": "metadata_exploration",
        |  "intent": "filter_lookup",
        |  "probeId": "probe-0001",
        |  "sessionId": "session:agent-1"
        |}""".stripMargin
    ).fold(error => fail(error.message), identity)

    assert(parsed.request.table == TableRef("ns", "tbl"))
    assert(parsed.request.probeId.contains("probe-0001"))
    assert(parsed.request.sessionId.contains("session:agent-1"))
    assert(parsed.request.phase.contains("metadata_exploration"))
    assert(parsed.request.intent.contains("filter_lookup"))
    assert(
      parsed.request.tableUuid.contains(
        TableUuid.parse("00000000-0000-0000-0000-0000000000a1").toOption.get
      )
    )
    assert(parsed.request.snapshotId == SnapshotId(42L))
    assert(parsed.request.fields == Vector(FieldId(1), FieldId(2)))
    assert(parsed.request.maxBlocks.contains(100))
    assert(parsed.request.maxBytes.contains(4096L))
    assert(parsed.phase.contains("metadata_exploration"))
    assert(parsed.intent.contains("filter_lookup"))
    parsed.request.expression match {
      case LookupExpr.And(terms) =>
        assert(terms.size == 3)
        assert(
          terms.head == LookupExpr.Cmp(Comparison(FieldId(1), ComparisonOp.Ge, Literal.DateLit(10)))
        )
        terms(1) match {
          case LookupExpr.Cmp(Comparison(_, ComparisonOp.Le, Literal.DateLit(day))) =>
            assert(day == java.time.LocalDate.parse("1995-06-15").toEpochDay.toInt)
          case other => fail(s"unexpected term $other")
        }
        terms(2) match {
          case LookupExpr.In(FieldId(2), literals) =>
            assert(literals == Vector(Literal.LongLit(1L), Literal.BytesLit(BloomFilter.utf8("x"))))
          case other => fail(s"unexpected term $other")
        }
      case other => fail(s"unexpected expression $other")
    }
  }

  test("or predicates and an absent predicate are handled") {
    val orRequest = parse(
      """{"table":"ns.t","snapshotId":1,"predicate":{"or":[
        | {"fieldId":1,"op":"eq","literal":{"type":"int","value":5}},
        | {"fieldId":2,"op":"gt","literal":{"type":"double","value":1.5}}]}}""".stripMargin
    ).toOption.get
    orRequest.request.expression match {
      case LookupExpr.Or(terms) => assert(terms.size == 2)
      case other                => fail(s"unexpected expression $other")
    }
    val absent = parse("""{"table":"ns.t","snapshotId":1}""").toOption.get
    assert(absent.request.expression == LookupExpr.And(Vector.empty))
  }

  test("invalid requests are rejected without echoing literal values or raw body") {
    val cases = Vector(
      """{"snapshotId":1}""",
      """{"table":"bad","snapshotId":1}""",
      """{"table":"ns.t","snapshotId":"x"}""",
      """{"table":"ns.t","snapshotId":1,"predicate":{"fieldId":1,"op":"eq","literal":{"type":"nope","value":"SECRET_LITERAL_99999"}}}""",
      """{"table":"ns.t","snapshotId":1,"predicate":{"fieldId":1,"op":"eq","literal":{"type":"double","value":NaN}}}""",
      """{"table":"ns.t","snapshotId":1,"predicate":{"fieldId":1,"op":"eq","literal":{"type":"int","value":99999999999999999999}}}""",
      """{"table":"ns.t","snapshotId":1,"predicate":{"fieldId":1,"op":"in","literals":[]}}""",
      """{"table":"ns.t","snapshotId":1,"phase":"guess"}""",
      """{"table":"ns.t","snapshotId":1,"intent":"bad intent with spaces"}""",
      """{"table":"ns.t","snapshotId":1,"probeId":"bad probe id"}""",
      """{"table":"ns.t","snapshotId":1,"sessionId":"bad session id"}""",
      """{"table":"ns.t","snapshotId":1,"maxBlocks":0}""",
      """{"table":"ns.t","snapshotId":1,"fields":[1,-2]}""",
      """not json at all"""
    )
    cases.foreach { body =>
      val result = parse(body)
      assert(result.isLeft, s"expected rejection for $body")
      result.left.foreach { error =>
        assert(error.statusCode == 400)
        assert(!error.message.contains("SECRET_LITERAL_99999"))
        assert(!error.message.contains("NaN"))
        assert(!error.message.contains("not json at all"))
      }
    }
  }

  test("lookup and synopsis responses render deterministic JSON") {
    val tableUuid = TableUuid.random()
    val result = LookupResult(
      LookupCoverage(totalFiles = 3, indexedFiles = 2, fallbackFiles = 1, prunedFiles = 1),
      Vector(
        FileCandidate(
          DataFileId("s3://w/a.parquet"),
          1000L,
          fallback = false,
          Vector(RowRange(0L, 10L)),
          Vector(ByteSpan(64L, 32L)),
          10L
        ),
        FileCandidate(
          DataFileId("s3://w/b.parquet"),
          2000L,
          fallback = true,
          Vector(RowRange(0L, 50L)),
          Vector.empty,
          50L
        )
      ),
      truncated = false
    )
    val json = LookupJson.renderLookup(LookupServiceResponse(tableUuid, SnapshotId(7L), result))
    assert(json.contains("\"protocolVersion\":1"))
    assert(json.contains("\"fallback\":true"))
    assert(json.contains("\"coverage\""))
    assert(json.contains("\"complete\":false"))
    assert(json.contains("\"truncated\":false"))
    assert(json.contains("\"startRow\":0"))

    val synopsis = SynopsisResponse(
      tableUuid,
      SnapshotId(7L),
      totalFiles = 1,
      Vector(
        SynopsisFile(
          DataFileId("s3://w/a.parquet"),
          1000L,
          Vector(
            SynopsisEntry(
              FieldId(1),
              SynopsisPayload(
                100L,
                2,
                hasPageIndex = true,
                Some(0L),
                Some(10L),
                Some(RangeValue.SignedIntegral(1L)),
                Some(RangeValue.Bytes(Vector(65)))
              )
            )
          )
        )
      )
    )
    val synopsisJson = LookupJson.renderSynopsis(synopsis)
    assert(synopsisJson.contains("\"hasPageIndex\":true"))
    assert(synopsisJson.contains("\"signed-integral\""))
    assert(synopsisJson.contains("\"bytes\""))
    assert(synopsisJson.contains("\"base64\":\"QQ==\""))
  }

  test("status and error JSON render the stable protocol envelope") {
    val status = LookupJson.renderStatus(
      Vector(IndexStatusRow("ns", "tbl", "range-blocks", 4L, 1024L)),
      Vector(
        lakeindex.metadata.persistence.IndexIngestSummary(
          tableUuid = TableUuid.random(),
          namespace = "ns",
          tableName = "tbl",
          lastSnapshotId = Some(SnapshotId(7L)),
          lastIngestedAt = java.time.Instant.parse("2026-12-19T00:00:00Z"),
          filesConsidered = 2L,
          filesIndexed = 2L,
          filesFailed = 0L,
          artifactsWritten = 8L,
          bytesRead = 2048L
        )
      )
    )
    assert(status.contains("\"indexType\":\"range-blocks\""))
    assert(status.contains("\"artifactBytes\":1024"))
    assert(status.contains("\"ingest\""))
    assert(status.contains("\"lastSnapshotId\":7"))
    val error = LookupJson.renderError("unknown_snapshot", "no such snapshot")
    assert(error.contains("\"code\":\"unknown_snapshot\""))
    assert(error.contains("\"message\":\"no such snapshot\""))
  }

  test("synopsis query parameters are parsed and validated") {
    val parsed = LookupJson.parseSynopsisQuery(
      "table=ns.tbl&snapshotId=9&fields=1,2&tableUuid=00000000-0000-0000-0000-0000000000a1"
    )
    assert(parsed.isRight)
    assert(parsed.toOption.get._1 == TableRef("ns", "tbl"))
    assert(parsed.toOption.get._3 == SnapshotId(9L))
    assert(parsed.toOption.get._4 == Vector(FieldId(1), FieldId(2)))
    assert(LookupJson.parseSynopsisQuery("table=ns.tbl").isLeft)
    assert(LookupJson.parseSynopsisQuery("table=ns.tbl&snapshotId=1&fields=0").isLeft)
  }
}
