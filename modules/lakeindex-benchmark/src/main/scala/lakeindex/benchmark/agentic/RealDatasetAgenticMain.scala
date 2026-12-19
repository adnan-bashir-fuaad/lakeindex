// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.agentic

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.{Duration, Instant}
import java.util.UUID
import java.util.concurrent.{Callable, Executors}
import java.util.concurrent.atomic.AtomicLong

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode

import org.apache.iceberg.io.FileIO

import lakeindex.catalog.{
  CatalogAdapter,
  PolarisIcebergCatalogAdapter,
  SidecarStorageFileIO,
  TableInfo,
  TableRef
}
import lakeindex.controlplane.{
  IndexLookupEngine,
  LookupHttpServer,
  LookupJson,
  LookupServerSettings,
  LookupServiceRequest
}
import lakeindex.index._
import lakeindex.metadata.config.SyncConfig
import lakeindex.metadata.index.{IndexIngestConfig, IndexIngester}
import lakeindex.metadata.persistence.{
  BoundedConnectionPool,
  IndexRegistryDao,
  LookupProbeEvent,
  LookupTelemetrySink,
  MetadataError,
  Migrations
}
import lakeindex.model.{FieldId, IndexFormatVersion, SnapshotId}
import lakeindex.parquet.RangeValue
import lakeindex.workload.ProbeAnnotation

/** Real-dataset agentic evaluation profile (Phase 8.8; separate from the 30-minute `bench-quick`
  * contract and from the local fixture `make bench-agentic` profile).
  *
  * For configured live Iceberg tables this profile:
  *   1. resolves column names to authoritative Iceberg field IDs and the current snapshot; 2.
  *      builds metadata-tier and bloom-tier sidecars through the product `IndexIngester`, asserting
  *      that the Iceberg snapshot and file membership are unchanged; 3. exercises the real HTTP
  *      lookup/synopsis service (`IndexLookupEngine` + `LookupHttpServer`) with a deterministic
  *      agentic probe trace, capturing coverage, candidate rows/bytes, cache hits/misses, and
  *      latency percentiles; 4. verifies conservative lookup candidates against exact row-level
  *      evaluation over the real Parquet data (no-false-negative gate) for every non-truncated,
  *      indexed probe; and 5. runs a bounded concurrency burst and writes a CSV report.
  *
  * The local RustFS object store has no injected network RTT, so object-store latency is reported
  * as `unavailable`, never as measured.
  */
object RealDatasetAgenticMain {

  final case class Config(
      workload: Path,
      out: Option[Path],
      concurrency: Int,
      requestsPerThread: Int,
      datasets: Option[Set[String]],
      injectedRttMs: Int
  )

  private final case class ReportRow(dataset: String, section: String, key: String, value: String)

  private final case class DatasetRunResult(
      rows: Vector[ReportRow],
      gatesPassed: Boolean
  )

  private final case class ResolvedProbe(
      spec: RealProbeSpec,
      request: Option[LookupServiceRequest],
      requestBytes: Option[Array[Byte]],
      synopsisPath: Option[String]
  )

  private final case class ParsedCandidate(fallback: Boolean, rowRanges: Vector[RowRange])

  private final case class ParsedLookup(
      totalFiles: Int,
      indexedFiles: Int,
      fallbackFiles: Int,
      prunedFiles: Int,
      coverageComplete: Boolean,
      truncated: Boolean,
      candidateRows: Long,
      candidateBytes: Long,
      candidateFallbackCount: Int,
      candidatesByFile: Map[String, ParsedCandidate]
  )

  private final case class ProbeRun(
      spec: RealProbeSpec,
      resolved: ResolvedProbe,
      httpFailures: Int,
      lastStatus: Int,
      lastBody: Array[Byte],
      latenciesMicros: Vector[Long],
      firstLatencyMicros: Long,
      ioCounts: FileIOCounts,
      cacheHits: Long,
      cacheMisses: Long,
      parsedLookup: Option[ParsedLookup],
      synopsisEntries: Option[Int]
  )

  private final case class ExactResult(matchedRows: Long, missedRows: Long, evaluated: Boolean)

  private final class RecordingSink extends LookupTelemetrySink {
    private val total = new AtomicLong(0L)
    private val hits = new AtomicLong(0L)

    override def record(event: LookupProbeEvent): Either[MetadataError, Unit] = {
      total.incrementAndGet()
      if (event.cacheHit) hits.incrementAndGet()
      Right(())
    }

    def hitsCount: Long = hits.get()
    def missesCount: Long = total.get() - hits.get()
  }

  private val mapper = new ObjectMapper()

  private def parse(args: List[String]): Either[String, Config] = {
    def loop(
        remaining: List[String],
        workload: Path,
        out: Option[Path],
        concurrency: Int,
        perThread: Int,
        datasets: Option[Set[String]],
        injectedRttMs: Int
    ): Either[String, Config] =
      remaining match {
        case Nil =>
          if (concurrency <= 0) Left("--concurrency must be positive")
          else if (perThread <= 0) Left("--requests-per-thread must be positive")
          else if (injectedRttMs < 0) Left("--injected-rtt-ms must be non-negative")
          else Right(Config(workload, out, concurrency, perThread, datasets, injectedRttMs))
        case "--workload" :: value :: tail =>
          loop(tail, Paths.get(value), out, concurrency, perThread, datasets, injectedRttMs)
        case "--out" :: value :: tail =>
          loop(
            tail,
            workload,
            Some(Paths.get(value)),
            concurrency,
            perThread,
            datasets,
            injectedRttMs
          )
        case "--concurrency" :: value :: tail =>
          value.toIntOption match {
            case Some(parsed) =>
              loop(tail, workload, out, parsed, perThread, datasets, injectedRttMs)
            case None => Left("--concurrency must be a positive integer")
          }
        case "--requests-per-thread" :: value :: tail =>
          value.toIntOption match {
            case Some(parsed) =>
              loop(tail, workload, out, concurrency, parsed, datasets, injectedRttMs)
            case None => Left("--requests-per-thread must be a positive integer")
          }
        case "--injected-rtt-ms" :: value :: tail =>
          value.toIntOption match {
            case Some(parsed) if parsed >= 0 =>
              loop(tail, workload, out, concurrency, perThread, datasets, parsed)
            case _ => Left("--injected-rtt-ms must be a non-negative integer")
          }
        case "--datasets" :: value :: tail =>
          val labels = value.split(',').toVector.map(_.trim).filter(_.nonEmpty).toSet
          if (labels.isEmpty) Left("--datasets needs a comma-separated label list")
          else loop(tail, workload, out, concurrency, perThread, Some(labels), injectedRttMs)
        case "--workload" :: Nil            => Left("--workload needs a path")
        case "--out" :: Nil                 => Left("--out needs a path")
        case "--concurrency" :: Nil         => Left("--concurrency needs a value")
        case "--requests-per-thread" :: Nil => Left("--requests-per-thread needs a value")
        case "--injected-rtt-ms" :: Nil     => Left("--injected-rtt-ms needs a value")
        case "--datasets" :: Nil            => Left("--datasets needs a comma-separated label list")
        case option :: _                    => Left(s"unexpected argument '$option'")
      }
    loop(
      args,
      Paths.get("bench/agentic/real-datasets.json"),
      None,
      concurrency = 4,
      perThread = 25,
      datasets = None,
      injectedRttMs = 0
    )
  }

  def main(args: Array[String]): Unit = {
    val config = parse(args.toList) match {
      case Left(error)  => Console.err.println(s"bench-agentic-real: $error"); sys.exit(2)
      case Right(value) => value
    }
    val workload = RealDatasetWorkload.load(config.workload) match {
      case Left(error)  => Console.err.println(s"bench-agentic-real: $error"); sys.exit(2)
      case Right(value) => value
    }
    val selected = config.datasets match {
      case None => workload.datasets
      case Some(labels) =>
        workload.datasets.filter(dataset => labels.contains(dataset.label))
    }
    if (selected.isEmpty) {
      Console.err.println("bench-agentic-real: no datasets selected")
      sys.exit(2)
    }
    val settings = SyncConfig.fromEnv(key => sys.env.get(key), "polaris") match {
      case Left(error) =>
        Console.err.println(s"bench-agentic-real: configuration error: ${error.render}")
        sys.exit(2)
      case Right(value) => value
    }
    val pool = new BoundedConnectionPool(settings.postgres)
    val adapter = new PolarisIcebergCatalogAdapter(settings.polaris)
    try {
      Migrations.apply(pool) match {
        case Left(error) =>
          Console.err.println(s"bench-agentic-real: migration failed: ${error.toString}")
          sys.exit(1)
        case Right(_) => ()
      }
      val dao = new IndexRegistryDao(pool)
      val sidecar = SidecarStorageFileIO.create(settings.polaris.s3, settings.index) match {
        case Left(error) =>
          Console.err.println(s"bench-agentic-real: sidecar storage configuration error: $error")
          sys.exit(2)
        case Right(io) => io
      }
      val rows = Vector.newBuilder[ReportRow]
      rows += ReportRow("all", "report", "workload", workload.name)
      rows += ReportRow("all", "report", "http_service", "in_process_per_dataset_ephemeral_port")
      rows += ReportRow("all", "report", "object_store", "local RustFS via S3FileIO")
      val rttDescription =
        if (config.injectedRttMs > 0)
          s"controlled injected ${config.injectedRttMs} ms per sidecar FileIO call (not measured network RTT)"
        else "unavailable (local RustFS has no injected network RTT)"
      rows += ReportRow("all", "report", "object_store_rtt_ms", rttDescription)
      rows += ReportRow(
        "all",
        "report",
        "engine_adapter",
        "none (planner/HTTP-level evaluation only)"
      )
      rows += ReportRow(
        "all",
        "report",
        "object_store_sensitivity_model",
        "modeled from measured sidecar FileIO call counts (not measured network RTT)"
      )
      rows += ReportRow("all", "report", "generated_at", Instant.now().toString)
      rows += ReportRow("all", "report", "datasets", selected.map(_.label).mkString(";"))
      var allGates = true
      selected.foreach { dataset =>
        runDataset(config, dataset, settings.index.prefix, adapter, dao, sidecar) match {
          case Left(error) =>
            rows += ReportRow(dataset.label, "error", "message", error)
            allGates = false
          case Right(result) =>
            rows ++= result.rows
            allGates = allGates && result.gatesPassed
        }
      }
      rows += ReportRow("all", "summary", "all_gates_passed", allGates.toString)
      val rendered =
        "dataset,section,key,value\n" + rows.result().map(renderCsvRow).mkString("\n") + "\n"
      config.out match {
        case Some(out) =>
          Option(out.toAbsolutePath.getParent).foreach(parent => Files.createDirectories(parent))
          Files.writeString(out, rendered, StandardCharsets.UTF_8)
          println(s"bench-agentic-real: wrote $out gates_passed=$allGates")
        case None => print(rendered)
      }
      if (!allGates) sys.exit(1)
    } finally {
      try adapter.close()
      finally pool.close()
    }
  }

  private def renderCsvRow(row: ReportRow): String = {
    val values = Vector(row.dataset, row.section, row.key, row.value)
    values.map(csvValue).mkString(",")
  }

  private def csvValue(value: String): String =
    if (value.exists(ch => ch == ',' || ch == '"' || ch == '\n' || ch == '\r'))
      "\"" + value.replace("\"", "\"\"") + "\""
    else value

  private def runDataset(
      config: Config,
      dataset: RealDatasetSpec,
      indexPrefix: Option[String],
      adapter: CatalogAdapter,
      dao: IndexRegistryDao,
      sidecar: FileIO
  ): Either[String, DatasetRunResult] = {
    val ref = parseTableRef(dataset.table)
    for {
      info <- adapter
        .loadTableInfo(ref)
        .left
        .map(error => s"loadTableInfo ${ref.qualified}: ${error.operation}: ${error.detail}")
      schemaFields = info.schemas
        .find(_.schemaId == info.currentSchemaId)
        .map(_.fields)
        .getOrElse(Vector.empty)
      currentBefore <- adapter
        .loadCurrentSnapshot(info)
        .left
        .map(error => s"loadCurrentSnapshot ${ref.qualified}: ${error.operation}: ${error.detail}")
        .flatMap(
          _.toRight(s"${ref.qualified} has no current snapshot to index")
        )
      snapshotId = currentBefore.snapshot.snapshotId
      membershipBefore = currentBefore.membership
      _ <-
        if (membershipBefore.dataFiles.nonEmpty) Right(())
        else Left(s"${ref.qualified} has no data files")
      indexFields <- resolveColumns(dataset.indexFields, schemaFields, ref)
      bloomFields <- dataset.bloomFields match {
        case None => Right(None)
        case Some(columns) =>
          resolveColumns(columns, schemaFields, ref).flatMap { resolved =>
            val unknown = resolved.filterNot(indexFields.contains)
            if (unknown.nonEmpty)
              Left(
                s"bloomFields are not in indexFields: ${unknown.map(_.value).mkString(",")}"
              )
            else Right(Some(resolved))
          }
      }
      resolvedProbes <- resolveProbes(dataset, schemaFields, ref, snapshotId)
      result <- executeDataset(
        config,
        dataset,
        info,
        schemaFields,
        ref,
        snapshotId,
        membershipBefore,
        indexFields,
        bloomFields,
        resolvedProbes,
        indexPrefix,
        adapter,
        dao,
        sidecar
      )
    } yield result
  }

  private def executeDataset(
      config: Config,
      dataset: RealDatasetSpec,
      info: TableInfo,
      schemaFields: Vector[lakeindex.catalog.FieldInfo],
      ref: TableRef,
      snapshotId: SnapshotId,
      membershipBefore: lakeindex.catalog.FileMembership,
      indexFields: Vector[FieldId],
      bloomFields: Option[Vector[FieldId]],
      resolvedProbes: Vector[ResolvedProbe],
      indexPrefix: Option[String],
      adapter: CatalogAdapter,
      dao: IndexRegistryDao,
      sidecar: FileIO
  ): Either[String, DatasetRunResult] = {
    val rows = Vector.newBuilder[ReportRow]
    def row(section: String, key: String, value: String): Unit =
      rows += ReportRow(dataset.label, section, key, value)
    val effectiveTypes = IndexType.metadataTier :+ IndexType.BloomBlocks
    val ingestConfig = IndexIngestConfig(
      indexTypes = effectiveTypes,
      fieldsOverride = Some(indexFields),
      parallelism = dataset.parallelism,
      perFileTimeout = dataset.perFileTimeoutSeconds.seconds,
      indexPrefix = indexPrefix,
      bloomFields = bloomFields
    )
    val ingester = new IndexIngester(adapter, dao, ingestConfig, sidecarIO = Some(sidecar))
    val buildStarted = System.nanoTime()
    val buildResult = ingester.ingest(info).left.map(error => s"index ingest: ${error.detail}")
    val buildMillis = (System.nanoTime() - buildStarted) / 1000000L
    buildResult.flatMap { report =>
      for {
        currentAfter <- adapter
          .loadCurrentSnapshot(info)
          .left
          .map(error => s"loadCurrentSnapshot after ingest: ${error.operation}: ${error.detail}")
          .flatMap(_.toRight("current snapshot disappeared during ingest"))
        artifacts <- dao
          .listArtifacts(info.tableUuid)
          .left
          .map(error => s"listArtifacts: ${error.detail}")
      } yield {
        val snapshotUnchanged =
          currentAfter.snapshot.snapshotId == snapshotId &&
            membershipDigest(membershipBefore.files) == membershipDigest(
              currentAfter.membership.files
            )
        val fieldsSet = indexFields.toSet
        val typesSet = effectiveTypes.toSet
        val relevantArtifacts = artifacts.filter(record =>
          fieldsSet.contains(record.fieldId) &&
            typesSet.contains(record.indexType) &&
            record.formatVersion == IndexFormatVersion.Current.value &&
            record.builderVersion == IndexBuilderVersion.Current
        )
        val sidecarBytesByType = relevantArtifacts
          .groupBy(_.indexType.name)
          .map { case (name, records) => name -> records.map(_.artifactBytes).sum }
        val sidecarBytesTotal = relevantArtifacts.map(_.artifactBytes).sum
        val totalRows = membershipBefore.dataFiles.map(_.recordCount).sum
        val totalBytes = membershipBefore.dataFiles.map(_.sizeBytes).sum

        row("table", "snapshot_id", snapshotId.value.toString)
        row("table", "table_uuid", info.tableUuid.value.toString)
        row("table", "data_files", membershipBefore.dataFiles.size.toString)
        row("table", "delete_files", membershipBefore.deleteFiles.size.toString)
        row("table", "rows", totalRows.toString)
        row("table", "data_bytes", totalBytes.toString)
        row("table", "snapshot_unchanged", snapshotUnchanged.toString)

        row("build", "index_fields", indexFields.map(_.value).mkString(";"))
        row(
          "build",
          "bloom_fields",
          bloomFields.map(_.map(_.value).mkString(";")).getOrElse("all")
        )
        row("build", "index_types", effectiveTypes.map(_.name).mkString(";"))
        row("build", "files_considered", report.filesConsidered.toString)
        row("build", "files_indexed", report.filesIndexed.toString)
        row("build", "files_skipped", report.filesSkipped.toString)
        row("build", "files_failed", report.filesFailed.toString)
        row("build", "artifacts_built", report.artifactsWritten.toString)
        report.outcomes
          .flatMap(_.error)
          .headOption
          .foreach(error => row("build", "first_failure", error))
        row("build", "bytes_read_estimate", report.bytesRead.toString)
        row("build", "build_millis", buildMillis.toString)
        row("build", "sidecar_artifacts_total", relevantArtifacts.size.toString)
        row("build", "sidecar_bytes_total", sidecarBytesTotal.toString)
        sidecarBytesByType.toVector.sortBy(_._1).foreach { case (kind, bytes) =>
          row("build", s"sidecar_bytes_$kind", bytes.toString)
        }

        val sink = new RecordingSink
        val lookupSidecarIO = new CountingFileIO(
          sidecar,
          injectedRttNanos = config.injectedRttMs.toLong * 1000000L
        )
        val engine = new IndexLookupEngine(
          adapter,
          dao,
          new LookupCache(512),
          sidecarIO = Some(lookupSidecarIO),
          telemetry = Some(sink)
        )
        val token = UUID.randomUUID().toString
        val server = new LookupHttpServer(
          engine,
          dao,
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
          case Left(error)  => throw new IllegalStateException(error.message)
          case Right(value) => value
        }
        val base = s"http://127.0.0.1:${address.getPort}"
        val http = HttpClient
          .newBuilder()
          .connectTimeout(Duration.ofSeconds(5))
          .build()
        try {
          val firstLookup = resolvedProbes.find(_.spec.kind == "lookup")
          val authGate = firstLookup.forall { probe =>
            send(
              http,
              base,
              token,
              "POST",
              "/v1/lookup",
              probe.requestBytes,
              withAuth = false
            )._1 == 401
          }
          val probeRuns =
            resolvedProbes.map(probe => runProbe(http, base, token, probe, sink, lookupSidecarIO))
          val exactResults = verifyExact(adapter, info, membershipBefore, probeRuns, dataset)
          exactResults match {
            case Left(error) => throw new IllegalStateException(error)
            case Right(exactMap) =>
              probeRuns.foreach { run =>
                val exact =
                  exactMap.getOrElse(run.spec.label, ExactResult(0L, 0L, evaluated = false))
                emitProbeRows(run, exact, row)
              }
              val lookupRuns = probeRuns.filter(_.spec.kind == "lookup")
              emitObjectStoreSensitivity(lookupRuns, config.injectedRttMs, row)
              val expectedFallback = lookupRuns.filter(_.spec.expectedFallback)
              val expectedTruncated = lookupRuns.filter(_.spec.expectedTruncated)
              val fallbackGate = expectedFallback.forall { run =>
                run.parsedLookup.exists(parsed =>
                  parsed.fallbackFiles > 0 && !parsed.coverageComplete &&
                    parsed.candidateFallbackCount > 0
                )
              }
              val truncationGate =
                expectedTruncated.forall(run => run.parsedLookup.exists(_.truncated))
              val unexpectedTruncationGate = lookupRuns
                .filterNot(_.spec.expectedTruncated)
                .forall(run => run.parsedLookup.exists(parsed => !parsed.truncated))
              val verifiable = lookupRuns.filter { run =>
                !run.spec.expectedTruncated &&
                !run.spec.expectedFallback &&
                run.parsedLookup.exists(parsed => !parsed.truncated)
              }
              val noFalseNegativesGate = verifiable.forall { run =>
                exactMap
                  .get(run.spec.label)
                  .exists(exact => exact.evaluated && exact.missedRows == 0L)
              }
              val allHttpGate =
                probeRuns.forall(run => run.httpFailures == 0 && run.lastStatus == 200)
              val concurrency = runConcurrency(config, http, base, token, lookupRuns, sink)
              concurrency.foreach { case (requests, failures, wallMillis, qps, hits, misses) =>
                row("concurrency", "requests", requests.toString)
                row("concurrency", "http_failures", failures.toString)
                row("concurrency", "wall_millis", wallMillis.toString)
                row("concurrency", "qps", format(qps))
                row("concurrency", "cache_hits", hits.toString)
                row("concurrency", "cache_misses", misses.toString)
              }
              val concurrencyGate = concurrency.forall(_._2 == 0)
              val buildGate =
                report.filesFailed == 0 && report.filesConsidered > 0 && relevantArtifacts.nonEmpty
              val gates = Vector(
                ("auth_required_ok", authGate),
                ("build_ok", buildGate),
                ("snapshot_unchanged", snapshotUnchanged),
                ("all_probes_http_200", allHttpGate),
                ("fallback_probe_ok", fallbackGate),
                ("truncation_probe_ok", truncationGate),
                ("unexpected_truncation_ok", unexpectedTruncationGate),
                ("all_no_false_negatives", noFalseNegativesGate),
                ("concurrency_http_ok", concurrencyGate)
              )
              gates.foreach { case (name, value) => row("gate", name, value.toString) }
              val passed = gates.forall(_._2)
              row("summary", "exact_verified_probes", verifiable.size.toString)
              row("summary", "all_gates_passed", passed.toString)
              DatasetRunResult(rows.result(), passed)
          }
        } finally server.close()
      }
    }
  }

  private def runProbe(
      http: HttpClient,
      base: String,
      token: String,
      probe: ResolvedProbe,
      sink: RecordingSink,
      countingIO: CountingFileIO
  ): ProbeRun = {
    val hitsBefore = sink.hitsCount
    val missesBefore = sink.missesCount
    val ioBefore = countingIO.counts
    val latencies = Vector.newBuilder[Long]
    var firstLatencyMicros = 0L
    var failures = 0
    var lastStatus = 0
    var lastBody = Array.emptyByteArray
    var iteration = 0
    while (iteration < probe.spec.repeats) {
      val result =
        if (probe.spec.kind == "lookup")
          send(http, base, token, "POST", "/v1/lookup", probe.requestBytes, withAuth = true)
        else
          send(
            http,
            base,
            token,
            "GET",
            probe.synopsisPath.get,
            None,
            withAuth = true
          )
      if (result._1 != 200) failures += 1
      lastStatus = result._1
      lastBody = result._2
      val micros = result._3 / 1000L
      if (iteration == 0) firstLatencyMicros = micros
      latencies += micros
      iteration += 1
    }
    val ioAfter = countingIO.counts
    val ioDelta = FileIOCounts(
      fileCalls = ioAfter.fileCalls - ioBefore.fileCalls,
      lengthCalls = ioAfter.lengthCalls - ioBefore.lengthCalls,
      streamOpens = ioAfter.streamOpens - ioBefore.streamOpens,
      bytesRead = ioAfter.bytesRead - ioBefore.bytesRead
    )
    val sortedLatencies = latencies.result().sorted
    val parsedLookup =
      if (probe.spec.kind == "lookup" && lastStatus == 200 && lastBody.nonEmpty)
        Some(parseLookup(lastBody))
      else None
    val synopsisEntries =
      if (probe.spec.kind == "synopsis" && lastStatus == 200 && lastBody.nonEmpty)
        Some(synopsisEntryCount(lastBody))
      else None
    ProbeRun(
      probe.spec,
      probe,
      failures,
      lastStatus,
      lastBody,
      sortedLatencies,
      firstLatencyMicros,
      ioDelta,
      sink.hitsCount - hitsBefore,
      sink.missesCount - missesBefore,
      parsedLookup,
      synopsisEntries
    )
  }

  private def emitProbeRows(
      run: ProbeRun,
      exact: ExactResult,
      row: (String, String, String) => Unit
  ): Unit = {
    val prefix = run.spec.label
    row("probe", s"${prefix}_kind", run.spec.kind)
    row("probe", s"${prefix}_phase", run.spec.phase.getOrElse("none"))
    row("probe", s"${prefix}_intent", run.spec.intent.getOrElse("none"))
    row("probe", s"${prefix}_repeats", run.spec.repeats.toString)
    row("probe", s"${prefix}_http_failures", run.httpFailures.toString)
    row("probe", s"${prefix}_last_status", run.lastStatus.toString)
    val latency = run.latenciesMicros.sorted
    row("probe", s"${prefix}_latency_p50_micros", format(percentile(latency, 0.50)))
    row("probe", s"${prefix}_latency_p95_micros", format(percentile(latency, 0.95)))
    row("probe", s"${prefix}_latency_p99_micros", format(percentile(latency, 0.99)))
    row("probe", s"${prefix}_first_latency_micros", run.firstLatencyMicros.toString)
    row("probe", s"${prefix}_sidecar_file_calls", run.ioCounts.fileCalls.toString)
    row("probe", s"${prefix}_sidecar_length_calls", run.ioCounts.lengthCalls.toString)
    row("probe", s"${prefix}_sidecar_stream_opens", run.ioCounts.streamOpens.toString)
    row("probe", s"${prefix}_sidecar_bytes_read", run.ioCounts.bytesRead.toString)
    if (run.spec.kind == "lookup") {
      row("probe", s"${prefix}_cache_hits", run.cacheHits.toString)
      row("probe", s"${prefix}_cache_misses", run.cacheMisses.toString)
      run.parsedLookup.foreach { parsed =>
        row("probe", s"${prefix}_candidate_rows", parsed.candidateRows.toString)
        row("probe", s"${prefix}_candidate_bytes", parsed.candidateBytes.toString)
        row(
          "probe",
          s"${prefix}_candidate_fallback_count",
          parsed.candidateFallbackCount.toString
        )
        row("probe", s"${prefix}_coverage_total_files", parsed.totalFiles.toString)
        row("probe", s"${prefix}_coverage_indexed_files", parsed.indexedFiles.toString)
        row("probe", s"${prefix}_coverage_fallback_files", parsed.fallbackFiles.toString)
        row("probe", s"${prefix}_coverage_pruned_files", parsed.prunedFiles.toString)
        row("probe", s"${prefix}_coverage_complete", parsed.coverageComplete.toString)
        row("probe", s"${prefix}_truncated", parsed.truncated.toString)
      }
      row("probe", s"${prefix}_exact_evaluated", exact.evaluated.toString)
      row("probe", s"${prefix}_exact_match_rows", exact.matchedRows.toString)
      row("probe", s"${prefix}_false_negative_rows", exact.missedRows.toString)
      val noFalseNegatives = !exact.evaluated || exact.missedRows == 0L
      row("probe", s"${prefix}_no_false_negatives", noFalseNegatives.toString)
      val fallbackOk = if (run.spec.expectedFallback) {
        run.parsedLookup.exists(parsed =>
          parsed.fallbackFiles > 0 && !parsed.coverageComplete &&
            parsed.candidateFallbackCount > 0
        )
      } else true
      val truncatedOk = if (run.spec.expectedTruncated) {
        run.parsedLookup.exists(_.truncated)
      } else run.parsedLookup.exists(parsed => !parsed.truncated)
      row("probe", s"${prefix}_expected_fallback_ok", fallbackOk.toString)
      row("probe", s"${prefix}_expected_truncated_ok", truncatedOk.toString)
    } else {
      row("probe", s"${prefix}_synopsis_entries", run.synopsisEntries.getOrElse(0).toString)
      row("probe", s"${prefix}_response_bytes", run.lastBody.length.toString)
      row("probe", s"${prefix}_fields_requested", run.spec.columns.size.toString)
    }
  }

  /** Explicit object-store latency sensitivity model for the evaluator.
    *
    * Without injection, the local RustFS measurement has no network RTT. We use the first cold
    * lookup's measured local latency plus its measured sidecar FileIO call counts and add assumed
    * per-call RTTs. Stream opens are a lower bound on GETs; stream opens plus length checks are an
    * upper bound on object-store calls. With `--injected-rtt-ms N`, each sidecar FileIO
    * length/stream call is delayed by N ms as a controlled experiment; the measured latency
    * includes those delays, and the modeled rows use the inferred uninjected base so measured and
    * modeled values can be compared. These are never real network RTT measurements.
    */
  private def emitObjectStoreSensitivity(
      lookupRuns: Vector[ProbeRun],
      injectedRttMs: Int,
      row: (String, String, String) => Unit
  ): Unit =
    lookupRuns
      .find(run => run.cacheMisses > 0L && run.ioCounts.streamOpens > 0L)
      .foreach { run =>
        val localMs = run.firstLatencyMicros.toDouble / 1000.0d
        val lowerCalls = run.ioCounts.requestsLowerBound.toDouble
        val upperCalls = run.ioCounts.requestsUpperBound.toDouble
        val injectedMs = injectedRttMs.toDouble
        val baseLocalMs =
          if (injectedRttMs > 0) math.max(0.0d, localMs - upperCalls * injectedMs) else localMs
        val basis =
          if (injectedRttMs > 0)
            s"controlled: measured local latency with $injectedRttMs ms injected per sidecar FileIO call (not real network RTT); modeled rows use inferred base latency"
          else
            "modeled: local measured latency + assumed per-FileIO-call RTT (not measured network RTT)"
        if (injectedRttMs > 0) {
          row("object_store_sensitivity", "controlled_injected_rtt_ms", injectedRttMs.toString)
          row("object_store_sensitivity", "inferred_base_local_ms", format(baseLocalMs))
        }
        row("object_store_sensitivity", "basis", basis)
        row("object_store_sensitivity", "cold_probe", run.spec.label)
        row("object_store_sensitivity", "cold_lookup_local_ms", format(localMs))
        row(
          "object_store_sensitivity",
          "cold_sidecar_file_calls",
          run.ioCounts.fileCalls.toString
        )
        row(
          "object_store_sensitivity",
          "cold_sidecar_length_calls",
          run.ioCounts.lengthCalls.toString
        )
        row(
          "object_store_sensitivity",
          "cold_sidecar_stream_opens",
          run.ioCounts.streamOpens.toString
        )
        row(
          "object_store_sensitivity",
          "cold_sidecar_bytes_read",
          run.ioCounts.bytesRead.toString
        )
        Vector(1, 5, 10, 20, 50).foreach { rttMs =>
          val rtt = rttMs.toDouble
          row(
            "object_store_sensitivity",
            s"modeled_rtt_${rttMs}ms_streams_only_ms",
            format(baseLocalMs + lowerCalls * rtt)
          )
          row(
            "object_store_sensitivity",
            s"modeled_rtt_${rttMs}ms_with_length_calls_ms",
            format(baseLocalMs + upperCalls * rtt)
          )
        }
      }

  private def runConcurrency(
      config: Config,
      http: HttpClient,
      base: String,
      token: String,
      lookupRuns: Vector[ProbeRun],
      sink: RecordingSink
  ): Option[(Int, Int, Long, Double, Long, Long)] =
    if (lookupRuns.isEmpty) None
    else {
      val pool = Executors.newFixedThreadPool(config.concurrency)
      val hitsBefore = sink.hitsCount
      val missesBefore = sink.missesCount
      try {
        val tasks = (0 until config.concurrency).map { threadIndex =>
          new Callable[Int] {
            override def call(): Int = {
              var failures = 0
              var index = 0
              while (index < config.requestsPerThread) {
                val probe = lookupRuns((threadIndex + index) % lookupRuns.size)
                val status = send(
                  http,
                  base,
                  token,
                  "POST",
                  "/v1/lookup",
                  probe.resolved.requestBytes,
                  withAuth = true
                )._1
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
        Some(
          (
            total,
            failures,
            wallNanos / 1000000L,
            qps,
            sink.hitsCount - hitsBefore,
            sink.missesCount - missesBefore
          )
        )
      } catch {
        case NonFatal(_) =>
          Some((config.concurrency * config.requestsPerThread, 1, 0L, 0.0d, 0L, 0L))
      } finally pool.shutdownNow()
    }

  private def verifyExact(
      adapter: CatalogAdapter,
      info: TableInfo,
      membershipBefore: lakeindex.catalog.FileMembership,
      probeRuns: Vector[ProbeRun],
      dataset: RealDatasetSpec
  ): Either[String, Map[String, ExactResult]] = {
    val verifiable = probeRuns.filter { run =>
      run.spec.kind == "lookup" &&
      !run.spec.expectedTruncated &&
      !run.spec.expectedFallback &&
      run.lastStatus == 200 &&
      run.parsedLookup.exists(parsed => !parsed.truncated)
    }
    if (verifiable.isEmpty) Right(Map.empty)
    else
      for {
        io <- adapter
          .tableIO(info)
          .left
          .map(error => s"tableIO ${info.ref.qualified}: ${error.operation}: ${error.detail}")
        fields = verifiable
          .flatMap(run =>
            run.resolved.request.toVector.flatMap(req => LookupExpr.fields(req.expression))
          )
          .distinct
        results <- {
          val matched = scala.collection.mutable.Map.empty[String, Long].withDefaultValue(0L)
          val missed = scala.collection.mutable.Map.empty[String, Long].withDefaultValue(0L)
          var failure: Option[String] = None
          val files = membershipBefore.dataFiles.sortBy(_.path)
          var fileIndex = 0
          while (fileIndex < files.length && failure.isEmpty) {
            val file = files(fileIndex)
            if (file.recordCount > Int.MaxValue.toLong)
              failure = Some(
                s"${file.path} has ${file.recordCount} rows, exceeding exact verification limit"
              )
            else {
              loadFieldValues(io, file.path, fields, file.recordCount) match {
                case Left(error) => failure = Some(error)
                case Right(values) =>
                  var probeIndex = 0
                  while (probeIndex < verifiable.length && failure.isEmpty) {
                    val run = verifiable(probeIndex)
                    val request = run.resolved.request.getOrElse {
                      failure = Some(s"probe ${run.spec.label} has no request")
                      null
                    }
                    if (request != null) {
                      val parsed = run.parsedLookup.get
                      val candidate = parsed.candidatesByFile.get(file.path)
                      val rowCount = file.recordCount.toInt
                      var rowIndex = 0
                      while (rowIndex < rowCount) {
                        if (evalExpression(request.expression, rowIndex, values)) {
                          matched(run.spec.label) = matched(run.spec.label) + 1L
                          val covered = candidate match {
                            case None                  => false
                            case Some(c) if c.fallback => true
                            case Some(c) =>
                              c.rowRanges.exists(range =>
                                range.startRow <= rowIndex.toLong && rowIndex.toLong < range.endRow
                              )
                          }
                          if (!covered) missed(run.spec.label) = missed(run.spec.label) + 1L
                        }
                        rowIndex += 1
                      }
                    }
                    probeIndex += 1
                  }
              }
            }
            fileIndex += 1
          }
          failure.toLeft(
            verifiable.map { run =>
              run.spec.label -> ExactResult(
                matched(run.spec.label),
                missed(run.spec.label),
                evaluated = true
              )
            }.toMap
          )
        }
      } yield results
  }

  private def loadFieldValues(
      io: FileIO,
      path: String,
      fields: Vector[FieldId],
      expectedRows: Long
  ): Either[String, Map[FieldId, Vector[Option[RangeValue]]]] = {
    val loaded = fields.map { fieldId =>
      try {
        ParquetValueReader.readAll(
          ParquetInputAdapter.adapt(io.newInputFile(path)),
          fieldId
        ) match {
          case Left(error) => Left(s"read field ${fieldId.value} from $path: ${error.detail}")
          case Right(result) if result.values.length.toLong != expectedRows =>
            Left(
              s"field ${fieldId.value} in $path has ${result.values.length} values, expected $expectedRows"
            )
          case Right(result) => Right(fieldId -> result.values)
        }
      } catch {
        case NonFatal(error) =>
          Left(
            s"read field ${fieldId.value} from $path: " +
              Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)
          )
      }
    }
    loaded.collectFirst { case Left(error) => error } match {
      case Some(error) => Left(error)
      case None        => Right(loaded.collect { case Right(pair) => pair }.toMap)
    }
  }

  private def evalExpression(
      expr: LookupExpr,
      rowIndex: Int,
      values: Map[FieldId, Vector[Option[RangeValue]]]
  ): Boolean = expr match {
    case LookupExpr.Cmp(comparison) =>
      values
        .get(comparison.fieldId)
        .exists(vec => vec(rowIndex).exists(value => PredicateOps.matches(comparison, value)))
    case LookupExpr.In(fieldId, literals) =>
      values
        .get(fieldId)
        .exists(vec =>
          vec(rowIndex).exists(value =>
            literals.exists(literal =>
              PredicateOps.matches(Comparison(fieldId, ComparisonOp.Eq, literal), value)
            )
          )
        )
    case LookupExpr.And(terms) => terms.forall(term => evalExpression(term, rowIndex, values))
    case LookupExpr.Or(terms)  => terms.exists(term => evalExpression(term, rowIndex, values))
  }

  private def parseLookup(body: Array[Byte]): ParsedLookup = {
    val root = mapper.readTree(body)
    val coverage = root.path("coverage")
    val candidates = root.path("candidates")
    var candidateRows = 0L
    var candidateBytes = 0L
    var candidateFallbackCount = 0
    val byFile = Map.newBuilder[String, ParsedCandidate]
    if (candidates.isArray) {
      candidates.elements().asScala.foreach { candidate =>
        val file = candidate.path("file").asText("")
        val fallback = candidate.path("fallback").asBoolean(false)
        if (fallback) candidateFallbackCount += 1
        val ranges = Vector.newBuilder[RowRange]
        val rowRangesNode = candidate.path("rowRanges")
        if (rowRangesNode.isArray) {
          rowRangesNode.elements().asScala.foreach { range =>
            val start = range.path("startRow").asLong(0L)
            val count = range.path("rowCount").asLong(0L)
            candidateRows += count
            ranges += RowRange(start, count)
          }
        }
        val byteRangesNode = candidate.path("byteRanges")
        if (byteRangesNode.isArray) {
          byteRangesNode.elements().asScala.foreach { range =>
            candidateBytes += range.path("length").asLong(0L)
          }
        }
        if (file.nonEmpty) byFile += (file -> ParsedCandidate(fallback, ranges.result()))
      }
    }
    ParsedLookup(
      totalFiles = coverage.path("totalFiles").asInt(0),
      indexedFiles = coverage.path("indexedFiles").asInt(0),
      fallbackFiles = coverage.path("fallbackFiles").asInt(0),
      prunedFiles = coverage.path("prunedFiles").asInt(0),
      coverageComplete = coverage.path("complete").asBoolean(false),
      truncated = root.path("truncated").asBoolean(false),
      candidateRows = candidateRows,
      candidateBytes = candidateBytes,
      candidateFallbackCount = candidateFallbackCount,
      candidatesByFile = byFile.result()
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

  private def resolveColumns(
      columns: Vector[String],
      schemaFields: Vector[lakeindex.catalog.FieldInfo],
      ref: TableRef
  ): Either[String, Vector[FieldId]] = {
    val resolved = columns.map { name =>
      schemaFields.filter(_.name == name) match {
        case Vector(one) => Right(one.fieldId)
        case Vector()    => Left(s"column '$name' is not in ${ref.qualified}")
        case _           => Left(s"column '$name' is ambiguous in ${ref.qualified}")
      }
    }
    resolved.collectFirst { case Left(error) => error } match {
      case Some(error) => Left(error)
      case None        => Right(resolved.collect { case Right(value) => value }.distinct)
    }
  }

  private def resolveProbes(
      dataset: RealDatasetSpec,
      schemaFields: Vector[lakeindex.catalog.FieldInfo],
      ref: TableRef,
      snapshotId: SnapshotId
  ): Either[String, Vector[ResolvedProbe]] = {
    def resolve(probe: RealProbeSpec): Either[String, ResolvedProbe] =
      probe.kind match {
        case "lookup" =>
          for {
            predicate <- probe.predicate.toRight(s"probe ${probe.label}: missing predicate")
            expr <- PredicateSpec
              .resolve(
                predicate,
                name => resolveColumns(Vector(name), schemaFields, ref).map(_.head)
              )
              .left
              .map(error => s"probe ${probe.label}: $error")
            columns <- resolveColumns(probe.columns, schemaFields, ref).left
              .map(error => s"probe ${probe.label}: $error")
            bytes <- renderLookupRequest(dataset, probe, snapshotId, expr, columns)
            parsed <- LookupJson
              .parseLookupRequest(bytes)
              .left
              .map(error => s"probe ${probe.label}: generated request rejected: ${error.message}")
          } yield ResolvedProbe(probe, Some(parsed.request), Some(bytes), None)
        case _ =>
          for {
            columns <- resolveColumns(probe.columns, schemaFields, ref).left
              .map(error => s"probe ${probe.label}: $error")
          } yield {
            val query =
              s"table=${encode(dataset.table)}&snapshotId=${snapshotId.value}&fields=${columns
                  .map(_.value)
                  .mkString(",")}"
            ResolvedProbe(probe, None, None, Some(s"/v1/synopsis?$query"))
          }
      }
    val resolved = dataset.probes.map(resolve)
    resolved.collectFirst { case Left(error) => error } match {
      case Some(error) => Left(error)
      case None        => Right(resolved.collect { case Right(value) => value })
    }
  }

  private def renderLookupRequest(
      dataset: RealDatasetSpec,
      probe: RealProbeSpec,
      snapshotId: SnapshotId,
      expr: LookupExpr,
      fields: Vector[FieldId]
  ): Either[String, Array[Byte]] = {
    val probeId = s"p-${dataset.label}-${probe.label}".take(128)
    val sessionId = s"s-${dataset.label}".take(128)
    if (!ProbeAnnotation.validIdentifier(probeId))
      Left(s"probe ${probe.label}: probeId is not a valid bounded identifier")
    else if (!ProbeAnnotation.validIdentifier(sessionId))
      Left(s"probe ${probe.label}: sessionId is not a valid bounded identifier")
    else {
      val root = mapper.createObjectNode()
      root.put("table", dataset.table)
      root.put("snapshotId", snapshotId.value)
      root.set[ObjectNode]("predicate", renderExpr(expr))
      val fieldArray = root.putArray("fields")
      fields.foreach(field => fieldArray.add(field.value))
      probe.maxBlocks.foreach(limit => root.put("maxBlocks", limit))
      probe.maxBytes.foreach(limit => root.put("maxBytes", limit))
      probe.phase.foreach(value => root.put("phase", value))
      probe.intent.foreach(value => root.put("intent", value))
      root.put("probeId", probeId)
      root.put("sessionId", sessionId)
      Right(mapper.writeValueAsString(root).getBytes(StandardCharsets.UTF_8))
    }
  }

  private def renderExpr(expr: LookupExpr): ObjectNode = {
    val node = mapper.createObjectNode()
    expr match {
      case LookupExpr.Cmp(comparison) =>
        node.put("fieldId", comparison.fieldId.value)
        node.put("op", opName(comparison.op))
        node.set[ObjectNode]("literal", renderLiteral(comparison.literal))
      case LookupExpr.In(fieldId, literals) =>
        node.put("fieldId", fieldId.value)
        node.put("op", "in")
        val array = node.putArray("literals")
        literals.foreach(literal => array.add(renderLiteral(literal)))
      case LookupExpr.And(terms) =>
        val array = node.putArray("and")
        terms.foreach(term => array.add(renderExpr(term)))
      case LookupExpr.Or(terms) =>
        val array = node.putArray("or")
        terms.foreach(term => array.add(renderExpr(term)))
    }
    node
  }

  private def renderLiteral(literal: Literal): ObjectNode = {
    val node = mapper.createObjectNode()
    literal match {
      case Literal.IntLit(value) =>
        node.put("type", "int")
        node.put("value", value)
      case Literal.LongLit(value) =>
        node.put("type", "long")
        node.put("value", value)
      case Literal.DoubleLit(value) =>
        node.put("type", "double")
        node.put("value", value)
      case Literal.DateLit(day) =>
        node.put("type", "date")
        node.put("value", Literal.isoDate(day))
      case Literal.TimestampLit(micros) =>
        node.put("type", "timestamp")
        node.put("value", micros)
      case Literal.BytesLit(bytes) =>
        node.put("type", "string")
        node.put("value", new String(bytes.toArray, StandardCharsets.UTF_8))
    }
    node
  }

  private def opName(op: ComparisonOp): String = op match {
    case ComparisonOp.Lt => "lt"
    case ComparisonOp.Le => "le"
    case ComparisonOp.Gt => "gt"
    case ComparisonOp.Ge => "ge"
    case ComparisonOp.Eq => "eq"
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
    val started = System.nanoTime()
    try {
      val builder = HttpRequest
        .newBuilder(URI.create(base + path))
        .timeout(Duration.ofSeconds(120))
      if (withAuth) builder.header("Authorization", s"Bearer $token")
      val request = method match {
        case "POST" =>
          builder
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofByteArray(body.getOrElse(Array.emptyByteArray)))
            .build()
        case _ => builder.GET().build()
      }
      val response = http.send(request, HttpResponse.BodyHandlers.ofByteArray())
      (response.statusCode(), response.body(), System.nanoTime() - started)
    } catch {
      case NonFatal(_) =>
        (0, Array.emptyByteArray, System.nanoTime() - started)
    }
  }

  private def parseTableRef(text: String): TableRef = {
    val dot = text.lastIndexOf('.')
    require(dot > 0 && dot < text.length - 1, s"invalid table reference '$text'")
    TableRef(text.substring(0, dot), text.substring(dot + 1))
  }

  private def membershipDigest(files: Vector[lakeindex.model.DataFileRecord]): String =
    SidecarPaths.sha256Hex(
      files
        .sortBy(_.path)
        .map(file => s"${file.path}|${file.sizeBytes}|${file.recordCount}")
        .mkString("\n")
    )

  private def encode(value: String): String =
    java.net.URLEncoder.encode(value, StandardCharsets.UTF_8.name())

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
