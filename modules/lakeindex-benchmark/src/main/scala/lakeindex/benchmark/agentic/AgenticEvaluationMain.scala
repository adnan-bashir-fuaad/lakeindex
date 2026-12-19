// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.agentic

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.Duration
import java.util.UUID
import java.util.concurrent.{Callable, Executors}

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.ObjectMapper

import lakeindex.controlplane.{LookupServerSettings, LookupHttpServer, LookupServiceRequest}
import lakeindex.index._
import lakeindex.metadata.persistence.{IndexStatusRow, IndexStatusSource}
import lakeindex.model.{SnapshotId, TableUuid}

/** Separate agentic evaluation profile (`make bench-agentic`).
  *
  * Runs a deterministic agentic probe trace against the real HTTP lookup/synopsis protocol and
  * conservative planner on a local fixture. It checks HTTP, auth, cache/redundancy, snapshot
  * isolation, fallback, satisficing/truncation and exact-row no-false-negative gates, and reports
  * latency and concurrency throughput. It is independent of the 30-minute `bench-quick` contract;
  * object-store RTT and engine-adapter scan reduction are reported as unavailable/not measured.
  */
object AgenticEvaluationMain {

  final case class Config(
      workload: Path,
      out: Option[Path],
      concurrency: Int,
      requestsPerThread: Int
  )

  private val mapper = new ObjectMapper()

  private val fixtureTableUuid =
    TableUuid.parse("00000000-0000-0000-0000-0000000000f1").toOption.get

  private def parse(args: List[String]): Either[String, Config] = {
    def loop(
        remaining: List[String],
        workload: Path,
        out: Option[Path],
        concurrency: Int,
        perThread: Int
    ): Either[String, Config] =
      remaining match {
        case Nil =>
          if (concurrency <= 0) Left("--concurrency must be positive")
          else if (perThread <= 0) Left("--requests-per-thread must be positive")
          else Right(Config(workload, out, concurrency, perThread))
        case "--workload" :: value :: tail =>
          loop(tail, Paths.get(value), out, concurrency, perThread)
        case "--out" :: value :: tail =>
          loop(tail, workload, Some(Paths.get(value)), concurrency, perThread)
        case "--concurrency" :: value :: tail =>
          value.toIntOption match {
            case Some(parsed) => loop(tail, workload, out, parsed, perThread)
            case None         => Left("--concurrency must be a positive integer")
          }
        case "--requests-per-thread" :: value :: tail =>
          value.toIntOption match {
            case Some(parsed) => loop(tail, workload, out, concurrency, parsed)
            case None         => Left("--requests-per-thread must be a positive integer")
          }
        case "--workload" :: Nil            => Left("--workload needs a path")
        case "--out" :: Nil                 => Left("--out needs a path")
        case "--concurrency" :: Nil         => Left("--concurrency needs a value")
        case "--requests-per-thread" :: Nil => Left("--requests-per-thread needs a value")
        case option :: _                    => Left(s"unexpected argument '$option'")
      }
    loop(
      args,
      Paths.get("bench/agentic/agentic-workload.json"),
      None,
      concurrency = 4,
      perThread = 25
    )
  }

  def main(args: Array[String]): Unit = {
    val config = parse(args.toList) match {
      case Left(error)  => Console.err.println(s"bench-agentic: $error"); sys.exit(2)
      case Right(value) => value
    }
    val workload = AgenticWorkload.load(config.workload) match {
      case Left(error)  => Console.err.println(s"bench-agentic: $error"); sys.exit(2)
      case Right(value) => value
    }
    val dir = Files.createTempDirectory("lakeindex-agentic-eval")
    try {
      AgenticFixture.build(workload, dir) match {
        case Left(error) =>
          Console.err.println(s"bench-agentic: $error")
          sys.exit(1)
        case Right(fixture) =>
          val (rows, passed) = runEvaluation(config, workload, fixture)
          val rendered = "section,key,value\n" + rows
            .map { case (section, key, value) => s"$section,$key,$value" }
            .mkString("\n") + "\n"
          config.out match {
            case Some(out) =>
              Option(out.toAbsolutePath.getParent).foreach(parent =>
                Files.createDirectories(parent)
              )
              Files.writeString(out, rendered, StandardCharsets.UTF_8)
              println(s"bench-agentic: wrote $out gates_passed=$passed")
            case None => print(rendered)
          }
          if (!passed) sys.exit(1)
      }
    } finally {
      Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete)
    }
  }

  private def runEvaluation(
      config: Config,
      workload: AgenticWorkload,
      fixture: AgenticFixture
  ): (Vector[(String, String, String)], Boolean) = {
    val report = Vector.newBuilder[(String, String, String)]
    val service = new FixtureLookupService(
      fixtureTableUuid,
      Set(SnapshotId(1L), SnapshotId(2L)),
      fixture
    )
    val statusSource = new IndexStatusSource {
      override def status(
          namespace: Option[String]
      ): Either[lakeindex.metadata.persistence.MetadataError, Vector[IndexStatusRow]] =
        Right(Vector.empty)
    }
    val token = UUID.randomUUID().toString
    val server = new LookupHttpServer(
      service,
      statusSource,
      LookupServerSettings(
        host = "127.0.0.1",
        port = 0,
        httpThreads = 4,
        maxConcurrentRequests = 8,
        authToken = Some(token)
      ),
      log = _ => ()
    )
    val address = server.start() match {
      case Left(error) =>
        Console.err.println(s"bench-agentic: ${error.message}")
        sys.exit(1)
      case Right(value) => value
    }
    val base = s"http://127.0.0.1:${address.getPort}"
    val http = HttpClient
      .newBuilder()
      .connectTimeout(Duration.ofSeconds(5))
      .build()
    try {
      // Build metrics (fixture, local filesystem).
      report += (("report", "workload", workload.name))
      report += (("report", "http_service", "in_process"))
      report += (("report", "object_store_rtt_ms", "unavailable (local fixture filesystem)"))
      report += (("report", "engine_adapter", "none (planner/http-level evaluation only)"))
      report += (("build", "rows", fixture.rows.size.toString))
      report += (("build", "file_bytes", fixture.lookupFile.sizeBytes.toString))
      report += (("build", "artifacts", fixture.artifactCount.toString))
      report += ((
        "build",
        "metadata_bytes_read_estimate",
        fixture.metadataBytesReadEstimate.toString
      ))
      report += (("build", "bloom_data_bytes_read", fixture.bloomDataBytesRead.toString))
      report += (("build", "metadata_build_millis", fixture.metadataBuildMillis.toString))
      report += (("build", "bloom_build_millis", fixture.bloomBuildMillis.toString))
      report += (("build", "sidecar_total_bytes", fixture.sidecarTotalBytes.toString))
      fixture.sidecarBytesByType.toVector.sortBy(_._1).foreach { case (kind, bytes) =>
        report += (("build", s"sidecar_bytes_$kind", bytes.toString))
      }

      var authGate = true
      val firstLookup = workload.probes.find(_.kind == "lookup")
      firstLookup.foreach { probe =>
        val response =
          send(http, base, token, "POST", "/v1/lookup", probe.lookupRequestJson, withAuth = false)
        authGate = response._1 == 401
      }

      var allHttpOk = true
      var allNoFalseNegatives = true
      var fallbackGate = true
      var truncationGate = true
      var snapshotIsolationGate = true
      var lookupProbeCount = 0

      workload.probes.foreach { probe =>
        val hitsBefore = service.hits
        val missesBefore = service.misses
        val latencies = Vector.newBuilder[Long]
        var failures = 0
        var lastBody = Array.emptyByteArray
        var lastStatus = 0
        var iteration = 0
        while (iteration < probe.repeats) {
          val (status, body, nanos) =
            if (probe.kind == "lookup")
              send(
                http,
                base,
                token,
                "POST",
                "/v1/lookup",
                probe.lookupRequestJson,
                withAuth = true
              )
            else
              send(http, base, token, "GET", probe.synopsisPath.get, None, withAuth = true)
          if (status != 200) failures += 1
          lastBody = body
          lastStatus = status
          latencies += (nanos / 1000L)
          iteration += 1
        }
        val hitsDelta = service.hits - hitsBefore
        val missesDelta = service.misses - missesBefore
        val latencyValues = latencies.result().sorted
        val prefix = s"${probe.label}"
        report += (("probe", s"${prefix}_kind", probe.kind))
        report += (("probe", s"${prefix}_phase", probe.phase.getOrElse("none")))
        report += (("probe", s"${prefix}_intent", probe.intent.getOrElse("none")))
        report += (("probe", s"${prefix}_repeats", probe.repeats.toString))
        report += (("probe", s"${prefix}_http_failures", failures.toString))
        report += (("probe", s"${prefix}_cache_hits", hitsDelta.toString))
        report += (("probe", s"${prefix}_cache_misses", missesDelta.toString))
        report += ((
          "probe",
          s"${prefix}_latency_p50_micros",
          format(percentile(latencyValues, 0.50))
        ))
        report += ((
          "probe",
          s"${prefix}_latency_p95_micros",
          format(percentile(latencyValues, 0.95))
        ))
        report += ((
          "probe",
          s"${prefix}_latency_p99_micros",
          format(percentile(latencyValues, 0.99))
        ))
        allHttpOk = allHttpOk && failures == 0 && lastStatus == 200

        if (probe.kind == "lookup") {
          lookupProbeCount += 1
          val parsed = parseLookupResponse(lastBody)
          val noFalseNegatives =
            if (probe.expectedTruncated) true
            else
              probe.lookupRequest.exists(request =>
                checkNoFalseNegatives(request, fixture.rows, parsed)
              )
          val fallbackOk =
            if (probe.expectedFallback)
              parsed.fallbackFiles > 0 && !parsed.coverageComplete && parsed.candidateFallbackCount > 0
            else true
          val truncationOk = if (probe.expectedTruncated) parsed.truncated else true
          val snapshotIsolationOk =
            if (probe.label == "other-snapshot-isolation") missesDelta >= 1 else true
          allNoFalseNegatives = allNoFalseNegatives && noFalseNegatives
          fallbackGate = fallbackGate && fallbackOk
          truncationGate = truncationGate && truncationOk
          snapshotIsolationGate = snapshotIsolationGate && snapshotIsolationOk
          report += (("probe", s"${prefix}_candidate_rows", parsed.candidateRows.toString))
          report += (("probe", s"${prefix}_candidate_bytes", parsed.candidateBytes.toString))
          report += ((
            "probe",
            s"${prefix}_candidate_fallback_count",
            parsed.candidateFallbackCount.toString
          ))
          report += (("probe", s"${prefix}_coverage_total_files", parsed.totalFiles.toString))
          report += (("probe", s"${prefix}_coverage_indexed_files", parsed.indexedFiles.toString))
          report += (("probe", s"${prefix}_coverage_fallback_files", parsed.fallbackFiles.toString))
          report += (("probe", s"${prefix}_coverage_pruned_files", parsed.prunedFiles.toString))
          report += (("probe", s"${prefix}_coverage_complete", parsed.coverageComplete.toString))
          report += (("probe", s"${prefix}_truncated", parsed.truncated.toString))
          report += (("probe", s"${prefix}_no_false_negatives", noFalseNegatives.toString))
          report += (("probe", s"${prefix}_expected_fallback_ok", fallbackOk.toString))
          report += (("probe", s"${prefix}_expected_truncated_ok", truncationOk.toString))
          report += (("probe", s"${prefix}_snapshot_isolation_ok", snapshotIsolationOk.toString))
        } else {
          val entries = synopsisEntryCount(lastBody)
          report += (("probe", s"${prefix}_synopsis_entries", entries.toString))
          report += (("probe", s"${prefix}_response_bytes", lastBody.length.toString))
          report += (("probe", s"${prefix}_fields_requested", probe.fields.size.toString))
        }
      }

      var concurrencyGate = true
      val lookupProbes = workload.probes.filter(_.kind == "lookup")
      if (lookupProbes.nonEmpty) {
        val pool = Executors.newFixedThreadPool(config.concurrency)
        val hitsBefore = service.hits
        val missesBefore = service.misses
        try {
          val tasks = (0 until config.concurrency).map { threadIndex =>
            new Callable[Int] {
              override def call(): Int = {
                var failures = 0
                var index = 0
                while (index < config.requestsPerThread) {
                  val probe = lookupProbes((threadIndex + index) % lookupProbes.size)
                  val (status, _, _) = send(
                    http,
                    base,
                    token,
                    "POST",
                    "/v1/lookup",
                    probe.lookupRequestJson,
                    withAuth = true
                  )
                  if (status != 200) failures += 1
                  index += 1
                }
                failures
              }
            }
          }
          val started = System.nanoTime()
          val futures = pool.invokeAll(tasks.asJava)
          val failures = futures.asScala.map(_.get()).sum
          val wallNanos = System.nanoTime() - started
          val total = config.concurrency * config.requestsPerThread
          val qps = total.toDouble / math.max(1e-6, wallNanos.toDouble / 1e9d)
          concurrencyGate = failures == 0
          report += (("concurrency", "requests", total.toString))
          report += (("concurrency", "http_failures", failures.toString))
          report += (("concurrency", "wall_millis", (wallNanos / 1000000L).toString))
          report += (("concurrency", "qps", format(qps)))
          report += (("concurrency", "cache_hits", (service.hits - hitsBefore).toString))
          report += (("concurrency", "cache_misses", (service.misses - missesBefore).toString))
        } finally {
          pool.shutdownNow()
        }
      }

      val passed = authGate && allHttpOk && allNoFalseNegatives && fallbackGate &&
        truncationGate && snapshotIsolationGate && concurrencyGate && lookupProbeCount > 0
      report += (("gate", "auth_required_ok", authGate.toString))
      report += (("gate", "all_probes_http_200", allHttpOk.toString))
      report += (("gate", "all_no_false_negatives", allNoFalseNegatives.toString))
      report += (("gate", "fallback_probe_ok", fallbackGate.toString))
      report += (("gate", "truncation_probe_ok", truncationGate.toString))
      report += (("gate", "snapshot_isolation_ok", snapshotIsolationGate.toString))
      report += (("gate", "concurrency_http_ok", concurrencyGate.toString))
      report += (("summary", "lookup_probe_count", lookupProbeCount.toString))
      report += (("summary", "all_gates_passed", passed.toString))
      (report.result(), passed)
    } finally server.close()
  }

  private final case class ParsedLookupResponse(
      totalFiles: Int,
      indexedFiles: Int,
      fallbackFiles: Int,
      prunedFiles: Int,
      coverageComplete: Boolean,
      truncated: Boolean,
      candidateRows: Long,
      candidateBytes: Long,
      candidateFallbackCount: Int,
      rowRanges: Vector[RowRange]
  )

  private def parseLookupResponse(body: Array[Byte]): ParsedLookupResponse = {
    val root = mapper.readTree(body)
    val coverage = root.path("coverage")
    val candidates = root.path("candidates")
    val rowRanges = Vector.newBuilder[RowRange]
    var candidateRows = 0L
    var candidateBytes = 0L
    var fallbackCount = 0
    if (candidates.isArray) {
      candidates.elements().asScala.foreach { candidate =>
        if (candidate.path("fallback").asBoolean(false)) fallbackCount += 1
        val ranges = candidate.path("rowRanges")
        if (ranges.isArray) {
          ranges.elements().asScala.foreach { range =>
            val start = range.path("startRow").asLong(0L)
            val count = range.path("rowCount").asLong(0L)
            candidateRows += count
            rowRanges += RowRange(start, count)
          }
        }
        val byteRanges = candidate.path("byteRanges")
        if (byteRanges.isArray) {
          byteRanges.elements().asScala.foreach { range =>
            candidateBytes += range.path("length").asLong(0L)
          }
        }
      }
    }
    ParsedLookupResponse(
      totalFiles = coverage.path("totalFiles").asInt(0),
      indexedFiles = coverage.path("indexedFiles").asInt(0),
      fallbackFiles = coverage.path("fallbackFiles").asInt(0),
      prunedFiles = coverage.path("prunedFiles").asInt(0),
      coverageComplete = coverage.path("complete").asBoolean(false),
      truncated = root.path("truncated").asBoolean(false),
      candidateRows = candidateRows,
      candidateBytes = candidateBytes,
      candidateFallbackCount = fallbackCount,
      rowRanges = rowRanges.result()
    )
  }

  private def synopsisEntryCount(body: Array[Byte]): Int = {
    val root = mapper.readTree(body)
    val files = root.path("files")
    if (!files.isArray) 0
    else
      files
        .elements()
        .asScala
        .map { file =>
          val synopses = file.path("synopses")
          if (synopses.isArray) synopses.size() else 0
        }
        .sum
  }

  private def checkNoFalseNegatives(
      request: LookupServiceRequest,
      rows: Vector[FixtureRow],
      parsed: ParsedLookupResponse
  ): Boolean = {
    val matched = rows.zipWithIndex.collect {
      case (row, index) if evaluate(request.expression, row) => index.toLong
    }
    matched.forall { rowIndex =>
      parsed.rowRanges.exists(range => range.startRow <= rowIndex && range.endRow > rowIndex)
    }
  }

  private def evaluate(expr: LookupExpr, row: FixtureRow): Boolean = {
    def eval(node: LookupExpr): Boolean = node match {
      case LookupExpr.Cmp(comparison) =>
        AgenticFixture
          .valueOf(row, comparison.fieldId)
          .exists(value => PredicateOps.matches(comparison, value))
      case LookupExpr.In(fieldId, literals) =>
        AgenticFixture.valueOf(row, fieldId).exists { value =>
          literals.exists(literal =>
            PredicateOps.matches(Comparison(fieldId, ComparisonOp.Eq, literal), value)
          )
        }
      case LookupExpr.And(terms) => terms.forall(eval)
      case LookupExpr.Or(terms)  => terms.exists(eval)
    }
    eval(expr)
  }

  private def send(
      http: HttpClient,
      base: String,
      token: String,
      method: String,
      path: String,
      body: Option[Array[Byte]],
      withAuth: Boolean
  ): (Int, Array[Byte], Long) = {
    val builder = HttpRequest
      .newBuilder(URI.create(base + path))
      .timeout(Duration.ofSeconds(10))
    if (withAuth) builder.header("Authorization", s"Bearer $token")
    val request = method match {
      case "POST" =>
        builder
          .header("Content-Type", "application/json")
          .POST(HttpRequest.BodyPublishers.ofByteArray(body.getOrElse(Array.emptyByteArray)))
          .build()
      case _ => builder.GET().build()
    }
    val started = System.nanoTime()
    val response = http.send(request, HttpResponse.BodyHandlers.ofByteArray())
    val nanos = System.nanoTime() - started
    (response.statusCode(), response.body(), nanos)
  }

  private def percentile(sorted: Vector[Long], fraction: Double): Double =
    if (sorted.isEmpty) 0.0d
    else {
      val index =
        math.min(sorted.length - 1, math.max(0, math.ceil(fraction * sorted.length).toInt - 1))
      sorted(index).toDouble
    }

  private def format(value: Double): String =
    if (value.isNaN || value.isInfinite) "unavailable"
    else String.format(java.util.Locale.ROOT, "%.3f", Double.box(value))
}
