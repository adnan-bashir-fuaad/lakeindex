// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.catalog.TableRef
import lakeindex.index._
import lakeindex.metadata.persistence.{IndexStatusRow, MetadataError}
import lakeindex.model.{DataFileId, FieldId, SnapshotId, TableUuid}

final class LookupHttpServerSpec extends AnyFunSuite {

  private val tableUuid = TableUuid.random()

  private final class StubService extends LookupService {
    override def lookup(
        request: LookupServiceRequest
    ): Either[LookupServiceError, LookupServiceResponse] =
      if (request.snapshotId.value == 404L)
        Left(LookupServiceError.UnknownSnapshot(request.snapshotId))
      else
        Right(
          LookupServiceResponse(
            tableUuid,
            request.snapshotId,
            LookupResult(
              LookupCoverage(1, 0, 1, 0),
              Vector(
                FileCandidate(
                  DataFileId("s3://w/a.parquet"),
                  1000L,
                  fallback = true,
                  Vector(RowRange(0L, 10L)),
                  Vector.empty,
                  10L
                )
              ),
              truncated = false
            )
          )
        )

    override def synopsis(
        table: TableRef,
        tableUuid: Option[TableUuid],
        snapshotId: SnapshotId,
        fields: Vector[FieldId]
    ): Either[LookupServiceError, SynopsisResponse] =
      Right(
        SynopsisResponse(
          tableUuid.getOrElse(LookupHttpServerSpec.this.tableUuid),
          snapshotId,
          1,
          Vector.empty
        )
      )
  }

  private final class StubStatus extends lakeindex.metadata.persistence.IndexStatusSource {
    override def status(
        namespace: Option[String]
    ): Either[MetadataError, Vector[IndexStatusRow]] =
      Right(Vector(IndexStatusRow("ns", "tbl", "range-blocks", 2L, 512L)))
  }

  test("the HTTP service serves lookup, synopsis and status with typed errors") {
    val server = new LookupHttpServer(
      new StubService,
      new StubStatus,
      LookupServerSettings("127.0.0.1", 0, httpThreads = 2),
      log = _ => ()
    )
    val address = server.start().fold(error => fail(error.message), identity)
    val client = HttpClient.newHttpClient()
    val base = s"http://127.0.0.1:${address.getPort}"
    try {
      def post(path: String, body: String): HttpResponse[String] =
        client.send(
          HttpRequest
            .newBuilder(URI.create(base + path))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
            .build(),
          HttpResponse.BodyHandlers.ofString()
        )
      def get(path: String): HttpResponse[String] =
        client.send(
          HttpRequest.newBuilder(URI.create(base + path)).GET().build(),
          HttpResponse.BodyHandlers.ofString()
        )

      val ok = post(
        "/v1/lookup",
        """{"table":"ns.tbl","snapshotId":7,"predicate":{"fieldId":1,"op":"eq","literal":{"type":"int","value":3}}}"""
      )
      assert(ok.statusCode() == 200)
      assert(ok.body().contains("\"fallback\":true"))
      assert(ok.body().contains("\"fallbackFiles\":1"))

      val missing = post(
        "/v1/lookup",
        """{"table":"ns.tbl","snapshotId":404}"""
      )
      assert(missing.statusCode() == 404)
      assert(missing.body().contains("unknown_snapshot"))

      val bad = post("/v1/lookup", """{"table":"ns.tbl"}""")
      assert(bad.statusCode() == 400)
      assert(bad.body().contains("invalid_request"))

      val wrongMethod = get("/v1/lookup")
      assert(wrongMethod.statusCode() == 405)

      val synopsis = get("/v1/synopsis?table=ns.tbl&snapshotId=7&fields=1")
      assert(synopsis.statusCode() == 200)
      assert(synopsis.body().contains("\"protocolVersion\":1"))

      val status = get("/v1/status?namespace=ns")
      assert(status.statusCode() == 200)
      assert(status.body().contains("\"range-blocks\""))
    } finally server.close()
  }

  test("optional bearer auth rejects missing or wrong tokens before handling requests") {
    val server = new LookupHttpServer(
      new StubService,
      new StubStatus,
      LookupServerSettings(
        "127.0.0.1",
        0,
        httpThreads = 2,
        authToken = Some("test-agent-token")
      ),
      log = _ => ()
    )
    val address = server.start().fold(error => fail(error.message), identity)
    val client = HttpClient.newHttpClient()
    val url = s"http://127.0.0.1:${address.getPort}/v1/lookup"
    val body =
      """{"table":"ns.tbl","snapshotId":7,"predicate":{"fieldId":1,"op":"eq","literal":{"type":"int","value":3}}}"""
    def post(auth: Option[String]): HttpResponse[String] = {
      val builder = HttpRequest
        .newBuilder(URI.create(url))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
      auth.foreach(token => builder.header("Authorization", s"Bearer $token"))
      client.send(builder.build(), HttpResponse.BodyHandlers.ofString())
    }
    try {
      val missing = post(None)
      assert(missing.statusCode() == 401)
      assert(missing.body().contains("unauthorized"))
      assert(!missing.body().contains("test-agent-token"))
      assert(post(Some("wrong-token")).statusCode() == 401)
      assert(post(Some("test-agent-token")).statusCode() == 200)
      assert(!server.toString.contains("test-agent-token"))
    } finally server.close()
  }
}
