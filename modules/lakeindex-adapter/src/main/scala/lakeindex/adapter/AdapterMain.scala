// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.adapter

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.{Duration, Instant}

import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode

import lakeindex.catalog.PolarisIcebergCatalogAdapter
import lakeindex.index.RowRange
import lakeindex.metadata.config.SyncConfig

/** Reference engine adapter CLI (`./lakeindex-adapter query`).
  *
  * It calls the HTTP lookup protocol, reads only the candidate Iceberg data files and row ranges
  * through the catalog's FileIO and parquet-mr's row-range filtered reader, evaluates the predicate
  * locally, and compares the result against a full scan of the same snapshot by row count and
  * SHA-256 digest. It is a first-party reference scan adapter, not a Trino/DuckDB plugin.
  */
object AdapterMain {

  final case class Config(
      lookupUrl: String,
      requestPath: Path,
      out: Option[Path],
      skipBaseline: Boolean,
      timeoutSeconds: Int
  )

  private val mapper = new ObjectMapper()

  private def parse(args: List[String]): Either[String, Config] = {
    val withoutCommand = args match {
      case "query" :: tail => tail
      case other           => other
    }
    def loop(
        remaining: List[String],
        lookupUrl: String,
        request: Option[Path],
        out: Option[Path],
        skipBaseline: Boolean,
        timeoutSeconds: Int
    ): Either[String, Config] =
      remaining match {
        case Nil =>
          request match {
            case None                              => Left("--request <json-file> is required")
            case Some(path) if timeoutSeconds <= 0 => Left("--timeout-seconds must be positive")
            case Some(path) =>
              Right(Config(lookupUrl, path, out, skipBaseline, timeoutSeconds))
          }
        case "--lookup-url" :: value :: tail =>
          loop(tail, value, request, out, skipBaseline, timeoutSeconds)
        case "--request" :: value :: tail =>
          loop(tail, lookupUrl, Some(Paths.get(value)), out, skipBaseline, timeoutSeconds)
        case "--out" :: value :: tail =>
          loop(tail, lookupUrl, request, Some(Paths.get(value)), skipBaseline, timeoutSeconds)
        case "--timeout-seconds" :: value :: tail =>
          value.toIntOption.filter(_ > 0) match {
            case Some(parsed) =>
              loop(tail, lookupUrl, request, out, skipBaseline, parsed)
            case None => Left("--timeout-seconds must be a positive integer")
          }
        case "--skip-baseline" :: tail =>
          loop(tail, lookupUrl, request, out, skipBaseline = true, timeoutSeconds)
        case flag :: Nil if flag.startsWith("--") => Left(s"$flag needs a value")
        case option :: _                          => Left(s"unexpected argument '$option'")
      }
    loop(
      withoutCommand,
      sys.env.getOrElse("LAKEINDEX_LOOKUP_URL", "http://127.0.0.1:8092"),
      None,
      None,
      skipBaseline = false,
      timeoutSeconds = 120
    )
  }

  def main(args: Array[String]): Unit = {
    val config = parse(args.toList) match {
      case Left(error)  => Console.err.println(s"lakeindex-adapter: $error"); sys.exit(2)
      case Right(value) => value
    }
    val requestBytes =
      try Files.readAllBytes(config.requestPath)
      catch {
        case NonFatal(error) =>
          Console.err.println(
            s"lakeindex-adapter: cannot read request: ${error.getClass.getSimpleName}"
          )
          sys.exit(2)
      }
    val request = AdapterProtocol.parseRequest(requestBytes) match {
      case Left(error)  => Console.err.println(s"lakeindex-adapter: $error"); sys.exit(2)
      case Right(value) => value
    }
    val token = sys.env.get("LAKEINDEX_LOOKUP_TOKEN").map(_.trim).filter(_.nonEmpty)
    val lookupClient = new LookupHttpClient(
      config.lookupUrl,
      token,
      Duration.ofSeconds(config.timeoutSeconds.toLong)
    )
    val settings = SyncConfig.fromEnv(key => sys.env.get(key), "polaris") match {
      case Left(error) =>
        Console.err.println(s"lakeindex-adapter: configuration error: ${error.render}")
        sys.exit(2)
      case Right(value) => value
    }
    val catalog = new PolarisIcebergCatalogAdapter(settings.polaris)
    try {
      val result = for {
        info <- catalog
          .loadTableInfo(request.table)
          .left
          .map(error => s"loadTableInfo: ${error.operation}: ${error.detail}")
        membership <- catalog
          .loadSnapshotMembership(info, request.snapshotId)
          .left
          .map(error => s"loadSnapshotMembership: ${error.operation}: ${error.detail}")
          .flatMap(
            _.toRight(s"snapshot ${request.snapshotId.value} was not found in the catalog")
          )
        _ <-
          if (membership.deleteFiles.isEmpty) Right(())
          else Left("tables with delete files are not supported by this reference adapter")
        io <- catalog
          .tableIO(info)
          .left
          .map(error => s"tableIO: ${error.operation}: ${error.detail}")
        outcome <- execute(config, request, requestBytes, lookupClient, membership, io)
      } yield outcome
      result match {
        case Left(error) =>
          Console.err.println(s"lakeindex-adapter: $error")
          sys.exit(1)
        case Right(report) =>
          val rendered = mapper.writeValueAsString(report)
          config.out match {
            case Some(out) =>
              Option(out.toAbsolutePath.getParent).foreach(parent =>
                Files.createDirectories(parent)
              )
              Files.writeString(out, rendered + "\n", StandardCharsets.UTF_8)
              println(s"lakeindex-adapter: wrote $out equivalent=${report.get("equivalent")}")
            case None => println(rendered)
          }
          val equivalent = Option(report.get("equivalent")).filter(_.isBoolean)
          if (equivalent.exists(!_.asBoolean())) sys.exit(1)
      }
    } finally catalog.close()
  }

  private def execute(
      config: Config,
      request: AdapterRequest,
      requestBytes: Array[Byte],
      lookupClient: LookupHttpClient,
      membership: lakeindex.catalog.FileMembership,
      io: org.apache.iceberg.io.FileIO
  ): Either[String, ObjectNode] = {
    val dataByPath = membership.dataFiles.map(file => file.path -> file).toMap
    val projection = request.fields.distinct.sortBy(_.value)
    val lookupStarted = System.nanoTime()
    val lookupResponse = lookupClient.lookup(requestBytes)
    val lookupMillis = (System.nanoTime() - lookupStarted) / 1000000L

    lookupResponse.flatMap { response =>
      val truncated = response.truncated
      val lookupFilesEither: Either[String, Vector[ScanFile]] =
        if (truncated) Right(Vector.empty)
        else {
          val built = response.candidates.map { candidate =>
            dataByPath.get(candidate.file) match {
              case None =>
                Left(s"lookup returned file not present in snapshot membership: ${candidate.file}")
              case Some(file) =>
                val ranges =
                  if (candidate.fallback && candidate.rowRanges.isEmpty)
                    Vector(RowRange(0L, file.recordCount))
                  else candidate.rowRanges.filter(_.rowCount > 0L)
                Right(ScanFile(candidate.file, ranges))
            }
          }
          built.collectFirst { case Left(error) => error } match {
            case Some(error) => Left(error)
            case None        => Right(built.collect { case Right(value) => value })
          }
        }
      lookupFilesEither.flatMap { candidateFiles =>
        val baselineFiles = membership.dataFiles
          .map(file => ScanFile(file.path, Vector(RowRange(0L, file.recordCount))))
          .sortBy(_.path)
        val scanFiles = if (truncated) baselineFiles else candidateFiles
        val started = System.nanoTime()
        val acceleratedResult =
          ParquetRangeScanner.scan(io, scanFiles, request.expression, projection)
        val acceleratedMillis = (System.nanoTime() - started) / 1000000L
        acceleratedResult.flatMap { accelerated =>
          if (config.skipBaseline) {
            Right(
              renderReport(
                request,
                lookupUsed = !truncated,
                truncated = truncated,
                lookupMillis = lookupMillis,
                accelerated = accelerated,
                acceleratedMillis = acceleratedMillis,
                baseline = None,
                baselineMillis = 0L,
                equivalent = None
              )
            )
          } else {
            val baselineStarted = System.nanoTime()
            val baselineResult =
              ParquetRangeScanner.scan(io, baselineFiles, request.expression, projection)
            val baselineMillis = (System.nanoTime() - baselineStarted) / 1000000L
            baselineResult.map { baseline =>
              val equivalent =
                accelerated.metrics.rowsMatched == baseline.metrics.rowsMatched &&
                  accelerated.digest == baseline.digest
              renderReport(
                request,
                lookupUsed = !truncated,
                truncated = truncated,
                lookupMillis = lookupMillis,
                accelerated = accelerated,
                acceleratedMillis = acceleratedMillis,
                baseline = Some(baseline),
                baselineMillis = baselineMillis,
                equivalent = Some(equivalent)
              )
            }
          }
        }
      }
    }
  }

  private def renderReport(
      request: AdapterRequest,
      lookupUsed: Boolean,
      truncated: Boolean,
      lookupMillis: Long,
      accelerated: ScanOutcome,
      acceleratedMillis: Long,
      baseline: Option[ScanOutcome],
      baselineMillis: Long,
      equivalent: Option[Boolean]
  ): ObjectNode = {
    val root = mapper.createObjectNode()
    root.put("adapter", "lakeindex-reference-scan-adapter")
    root.put("protocolVersion", 1)
    root.put("table", request.table.qualified)
    root.put("snapshotId", request.snapshotId.value)
    root.put("generatedAt", Instant.now().toString)
    root.put("lookupUsed", lookupUsed)
    if (truncated) root.put("fallbackReason", "lookup_response_truncated")
    root.put("lookupLatencyMs", lookupMillis)
    root.set[ObjectNode]("accelerated", metricsNode(accelerated, acceleratedMillis))
    baseline.foreach(outcome =>
      root.set[ObjectNode]("baseline", metricsNode(outcome, baselineMillis))
    )
    equivalent match {
      case Some(value) => root.put("equivalent", value)
      case None        => root.putNull("equivalent")
    }
    root.put(
      "bytesRatio",
      if (baseline.isEmpty) "unavailable"
      else
        format(
          accelerated.metrics.bytesFetched.toDouble /
            math.max(1L, baseline.get.metrics.bytesFetched).toDouble
        )
    )
    root
  }

  private def metricsNode(outcome: ScanOutcome, elapsedMillis: Long): ObjectNode = {
    val node = mapper.createObjectNode()
    node.put("filesOpened", outcome.metrics.filesOpened)
    node.put("rowGroupsTotal", outcome.metrics.rowGroupsTotal)
    node.put("rowGroupsRead", outcome.metrics.rowGroupsRead)
    node.put("rowGroupsSkipped", outcome.metrics.rowGroupsSkipped)
    node.put("rowsDecoded", outcome.metrics.rowsDecoded)
    node.put("rowsMatched", outcome.metrics.rowsMatched)
    node.put("bytesFetched", outcome.metrics.bytesFetched)
    node.put("streamReadCalls", outcome.metrics.streamReadCalls)
    node.put("elapsedMs", elapsedMillis)
    node.put("digest", outcome.digest)
    node
  }

  private def format(value: Double): String =
    String.format(java.util.Locale.ROOT, "%.6f", Double.box(value))

  def usage: String =
    """lakeindex-adapter query --request <lookup-request.json> [--lookup-url URL]
      |                         [--out report.json] [--skip-baseline] [--timeout-seconds N]
      |
      |Reads the engine-neutral HTTP lookup protocol, scans only candidate files/row ranges
      |through the Iceberg table FileIO, and compares against a full-scan baseline by row
      |count and SHA-256 digest. LAKEINDEX_LOOKUP_TOKEN enables bearer auth.""".stripMargin
}
