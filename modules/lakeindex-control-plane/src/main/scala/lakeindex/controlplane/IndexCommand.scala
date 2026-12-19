// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import java.io.ByteArrayOutputStream
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.CountDownLatch

import scala.util.control.NonFatal

import lakeindex.catalog.{PolarisIcebergCatalogAdapter, TableRef}
import lakeindex.index.IndexType
import lakeindex.metadata.config.SyncConfig
import lakeindex.metadata.index.{IndexIngestConfig, IndexIngester}
import lakeindex.metadata.persistence.{
  BoundedConnectionPool,
  IndexRegistryDao,
  LookupTelemetryDao,
  Migrations
}
import lakeindex.model.FieldId

/** `lakeindex index ...` — index-first data-skipping commands (Phase 8).
  *
  * `build` incrementally builds derived sidecar artifacts from new Iceberg data files (read-only
  * toward Iceberg; it never commits, rewrites or deletes table files). `lookup`, `synopsis` and
  * `status` query the registry/sidecars; `serve` exposes the engine-neutral protocol v1 over HTTP.
  */
object IndexCommand {

  private val supportedCatalogs = Set("polaris")

  final case class BuildOptions(
      catalog: String,
      namespace: Option[String],
      table: Option[TableRef],
      fields: Option[Vector[FieldId]],
      types: Vector[IndexType],
      indexPrefix: Option[String],
      bloomFields: Option[Vector[FieldId]] = None
  )

  final case class WatchOptions(
      build: BuildOptions,
      intervalSeconds: Int,
      iterations: Option[Int]
  )

  final case class StatusOptions(catalog: String, namespace: Option[String])

  final case class LookupOptions(catalog: String, request: Path)

  final case class ServeOptions(
      catalog: String,
      host: String,
      port: Int,
      maxBodyBytes: Int,
      maxConcurrentRequests: Int
  )

  def execute(args: List[String], env: String => Option[String]): Int =
    args match {
      case "build" :: rest =>
        parseBuild(rest) match {
          case Left(message)  => usageError(message)
          case Right(options) => runBuild(options, env)
        }
      case "watch" :: rest =>
        parseWatch(rest) match {
          case Left(message)  => usageError(message)
          case Right(options) => runWatch(options, env)
        }
      case "status" :: rest =>
        parseStatus(rest) match {
          case Left(message)  => usageError(message)
          case Right(options) => runStatus(options, env)
        }
      case "lookup" :: rest =>
        parseLookup(rest) match {
          case Left(message)  => usageError(message)
          case Right(options) => runLookup(options, env)
        }
      case "serve" :: rest =>
        parseServe(rest) match {
          case Left(message)  => usageError(message)
          case Right(options) => runServe(options, env)
        }
      case Nil        => usageError("index requires a subcommand")
      case other :: _ => usageError(s"unknown index subcommand '$other'")
    }

  private def usageError(message: String): Int = {
    Console.err.println(s"index: $message")
    Console.err.println(usage)
    2
  }

  private def parseBuild(args: List[String]): Either[String, BuildOptions] = {
    def loop(
        remaining: List[String],
        catalog: String,
        namespace: Option[String],
        table: Option[TableRef],
        fields: Option[Vector[FieldId]],
        types: Option[Vector[IndexType]],
        prefix: Option[String],
        bloomFields: Option[Vector[FieldId]]
    ): Either[String, BuildOptions] =
      remaining match {
        case Nil =>
          if (namespace.isEmpty && table.isEmpty)
            Left("index build requires --namespace <name> or --table <namespace.name>")
          else
            Right(
              BuildOptions(
                catalog,
                namespace,
                table,
                fields,
                types.getOrElse(IndexType.metadataTier),
                prefix,
                bloomFields
              )
            )
        case "--catalog" :: value :: tail =>
          loop(tail, value, namespace, table, fields, types, prefix, bloomFields)
        case "--namespace" :: value :: tail =>
          loop(tail, catalog, Some(value), table, fields, types, prefix, bloomFields)
        case "--table" :: value :: tail =>
          parseTableRef(value) match {
            case Left(error) => Left(error)
            case Right(ref) =>
              loop(tail, catalog, namespace, Some(ref), fields, types, prefix, bloomFields)
          }
        case "--fields" :: value :: tail =>
          parseFieldIds(value) match {
            case Left(error) => Left(error)
            case Right(parsed) =>
              loop(tail, catalog, namespace, table, Some(parsed), types, prefix, bloomFields)
          }
        case "--bloom-fields" :: value :: tail =>
          parseFieldIds(value) match {
            case Left(error) => Left(error)
            case Right(parsed) =>
              loop(tail, catalog, namespace, table, fields, types, prefix, Some(parsed))
          }
        case "--types" :: value :: tail =>
          parseIndexTypes(value) match {
            case Left(error) => Left(error)
            case Right(parsed) =>
              loop(tail, catalog, namespace, table, fields, Some(parsed), prefix, bloomFields)
          }
        case "--index-prefix" :: value :: tail =>
          loop(tail, catalog, namespace, table, fields, types, Some(value), bloomFields)
        case "--catalog" :: Nil      => Left("--catalog needs a value")
        case "--namespace" :: Nil    => Left("--namespace needs a value")
        case "--table" :: Nil        => Left("--table needs namespace.name")
        case "--fields" :: Nil       => Left("--fields needs a comma-separated id list")
        case "--bloom-fields" :: Nil => Left("--bloom-fields needs a comma-separated id list")
        case "--types" :: Nil        => Left("--types needs a comma-separated type list")
        case "--index-prefix" :: Nil => Left("--index-prefix needs a value")
        case option :: _             => Left(s"unexpected argument '$option'")
      }
    loop(args, "polaris", None, None, None, None, None, None).flatMap { options =>
      if (!supportedCatalogs.contains(options.catalog))
        Left(s"unknown catalog profile '${options.catalog}'")
      else Right(options)
    }
  }

  private def parseWatch(args: List[String]): Either[String, WatchOptions] = {
    val remaining = Vector.newBuilder[String]
    var interval = 30
    var iterations: Option[Int] = None
    var error: Option[String] = None
    var index = 0
    while (index < args.length && error.isEmpty) {
      args(index) match {
        case "--interval-seconds" =>
          args.lift(index + 1) match {
            case Some(value) if value.toIntOption.exists(_ > 0) =>
              interval = value.toInt
              index += 2
            case _ =>
              error = Some("--interval-seconds must be a positive integer")
          }
        case "--iterations" =>
          args.lift(index + 1) match {
            case Some(value) if value.toIntOption.exists(_ > 0) =>
              iterations = Some(value.toInt)
              index += 2
            case _ =>
              error = Some("--iterations must be a positive integer")
          }
        case value =>
          remaining += value
          index += 1
      }
    }
    error match {
      case Some(message) => Left(message)
      case None =>
        parseBuild(remaining.result().toList).map(build =>
          WatchOptions(build, interval, iterations)
        )
    }
  }

  private def parseStatus(args: List[String]): Either[String, StatusOptions] =
    args match {
      case Nil                           => Right(StatusOptions("polaris", None))
      case "--namespace" :: value :: Nil => Right(StatusOptions("polaris", Some(value)))
      case "--catalog" :: value :: rest =>
        parseStatus(rest).map(_.copy(catalog = value))
      case "--namespace" :: Nil => Left("--namespace needs a value")
      case option :: _          => Left(s"unexpected argument '$option'")
    }

  private def parseLookup(args: List[String]): Either[String, LookupOptions] =
    args match {
      case "--request" :: value :: Nil => Right(LookupOptions("polaris", Paths.get(value)))
      case "--request" :: Nil          => Left("--request needs a file path or -")
      case "--catalog" :: value :: rest =>
        parseLookup(rest).map(_.copy(catalog = value))
      case Nil         => Left("index lookup requires --request <file|->")
      case option :: _ => Left(s"unexpected argument '$option'")
    }

  private def parseServe(args: List[String]): Either[String, ServeOptions] = {
    def loop(
        remaining: List[String],
        catalog: String,
        host: String,
        port: Int,
        maxBody: Int,
        maxConcurrent: Int
    ): Either[String, ServeOptions] =
      remaining match {
        case Nil =>
          Right(ServeOptions(catalog, host, port, maxBody, maxConcurrent))
        case "--catalog" :: value :: tail => loop(tail, value, host, port, maxBody, maxConcurrent)
        case "--host" :: value :: tail =>
          loop(tail, catalog, value, port, maxBody, maxConcurrent)
        case "--port" :: value :: tail =>
          value.toIntOption.filter(p => p >= 0 && p <= 65535) match {
            case Some(parsed) => loop(tail, catalog, host, parsed, maxBody, maxConcurrent)
            case None         => Left("--port must be an integer in [0, 65535]")
          }
        case "--max-body-bytes" :: value :: tail =>
          value.toIntOption.filter(_ > 0) match {
            case Some(parsed) => loop(tail, catalog, host, port, parsed, maxConcurrent)
            case None         => Left("--max-body-bytes must be a positive integer")
          }
        case "--max-concurrent-requests" :: value :: tail =>
          value.toIntOption.filter(_ > 0) match {
            case Some(parsed) => loop(tail, catalog, host, port, maxBody, parsed)
            case None         => Left("--max-concurrent-requests must be a positive integer")
          }
        case option :: _ => Left(s"unexpected argument '$option'")
      }
    loop(args, "polaris", "127.0.0.1", 8092, 1024 * 1024, 8).flatMap { options =>
      if (!supportedCatalogs.contains(options.catalog))
        Left(s"unknown catalog profile '${options.catalog}'")
      else Right(options)
    }
  }

  private def parseTableRef(text: String): Either[String, TableRef] = {
    val dot = text.lastIndexOf('.')
    if (dot <= 0 || dot == text.length - 1) Left("--table must be namespace.name")
    else {
      val namespace = text.substring(0, dot).trim
      val name = text.substring(dot + 1).trim
      if (namespace.isEmpty || name.isEmpty) Left("--table must be namespace.name")
      else Right(TableRef(namespace, name))
    }
  }

  private def parseFieldIds(raw: String): Either[String, Vector[FieldId]] = {
    val parts = raw.split(',').toVector.map(_.trim).filter(_.nonEmpty)
    if (parts.isEmpty) Left("--fields must list at least one field ID")
    else {
      val parsed = parts.map(part =>
        part.toIntOption
          .filter(_ > 0)
          .map(FieldId.apply)
          .toRight(s"--fields entries must be positive field IDs (was '$part')")
      )
      parsed.collectFirst { case Left(error) => error } match {
        case Some(error) => Left(error)
        case None        => Right(parsed.collect { case Right(value) => value })
      }
    }
  }

  private def parseIndexTypes(raw: String): Either[String, Vector[IndexType]] = {
    val parts = raw.split(',').toVector.map(_.trim).filter(_.nonEmpty)
    if (parts.isEmpty) Left("--types must list at least one index type")
    else {
      val parsed = parts.map(part =>
        IndexType
          .fromName(part)
          .toRight(
            s"unknown index type '$part' (supported: ${IndexType.all.map(_.name).mkString(", ")})"
          )
      )
      parsed.collectFirst { case Left(error) => error } match {
        case Some(error) => Left(error)
        case None        => Right(parsed.collect { case Right(value) => value }.distinct)
      }
    }
  }

  private def sidecarIO(
      config: SyncConfig
  ): Either[(Int, String), org.apache.iceberg.io.FileIO] =
    lakeindex.catalog.SidecarStorageFileIO.create(config.polaris.s3, config.index) match {
      case Left(error) => Left((2, s"sidecar storage configuration error: $error"))
      case Right(io)   => Right(io)
    }

  private def withDatabase[A](
      env: String => Option[String],
      catalog: String
  )(
      body: (SyncConfig, BoundedConnectionPool, PolarisIcebergCatalogAdapter, IndexRegistryDao) => A
  ): Either[(Int, String), A] =
    SyncConfig.fromEnv(env, catalog) match {
      case Left(error) => Left((2, s"configuration error: ${error.render}"))
      case Right(config) =>
        val pool = new BoundedConnectionPool(config.postgres)
        try
          Migrations.apply(pool) match {
            case Left(error) => Left((2, s"migration failed: ${error.detail}"))
            case Right(_) =>
              val adapter = new PolarisIcebergCatalogAdapter(config.polaris)
              try Right(body(config, pool, adapter, new IndexRegistryDao(pool)))
              finally adapter.close()
          }
        finally pool.close()
    }

  private def runBuild(options: BuildOptions, env: String => Option[String]): Int =
    withDatabase(env, options.catalog) { (config, _, adapter, dao) =>
      sidecarIO(config) match {
        case Left((code, message)) =>
          Console.err.println(s"index build: $message")
          (code, ())
        case Right(sidecar) =>
          try {
            val ingestConfig = IndexIngestConfig(
              indexTypes = options.types,
              fieldsOverride = options.fields,
              parallelism = 2,
              indexPrefix = options.indexPrefix.orElse(config.index.prefix),
              bloomFields = options.bloomFields
            )
            val ingester = new IndexIngester(adapter, dao, ingestConfig, sidecarIO = Some(sidecar))
            val refs: Either[(Int, String), Vector[TableRef]] = options.table match {
              case Some(ref) => Right(Vector(ref))
              case None =>
                options.namespace match {
                  case None => Left((2, "index build requires --namespace or --table"))
                  case Some(namespace) =>
                    adapter.listTables(namespace) match {
                      case Left(error) =>
                        Left((1, s"listTables failed: ${error.operation}: ${error.detail}"))
                      case Right(value) => Right(value.sortBy(_.qualified))
                    }
                }
            }
            refs match {
              case Left((_, message)) =>
                Console.err.println(s"index build: $message")
                (1, ())
              case Right(tableRefs) =>
                var exitCode = 0
                tableRefs.foreach { ref =>
                  ingester.ingestTable(ref) match {
                    case Left(error) =>
                      Console.err.println(s"index build: ${ref.qualified}: ${error.detail}")
                      exitCode = 1
                    case Right(report) =>
                      println(
                        s"index build: ${report.tableRef.qualified} uuid=${report.tableUuid.value} " +
                          s"snapshot=${report.snapshotId.map(_.value).map(_.toString).getOrElse("none")} " +
                          s"considered=${report.filesConsidered} indexed=${report.filesIndexed} " +
                          s"skipped=${report.filesSkipped} failed=${report.filesFailed} " +
                          s"artifacts=${report.artifactsWritten} bytes_read=${report.bytesRead}"
                      )
                      report.outcomes.filter(_.status == "failed").foreach { outcome =>
                        Console.err.println(
                          s"index build: failed ${outcome.filePath}: ${outcome.error.getOrElse("unknown")}"
                        )
                      }
                      if (report.filesFailed > 0) exitCode = 1
                  }
                }
                (exitCode, ())
            }
          } finally sidecar.close()
      }
    } match {
      case Left((code, message)) =>
        Console.err.println(s"index build: $message")
        code
      case Right((code, _)) => code
    }

  /** Simple polling scheduler: rebuilds uncovered files at a fixed interval until interrupted (or
    * `--iterations` is reached for bounded runs). External schedulers may call `index build`
    * instead; ingest state is exposed through `index status` for freshness monitoring.
    */
  private def runWatch(options: WatchOptions, env: String => Option[String]): Int =
    withDatabase(env, options.build.catalog) { (config, _, adapter, dao) =>
      sidecarIO(config) match {
        case Left((code, message)) =>
          Console.err.println(s"index watch: $message")
          (code, ())
        case Right(sidecar) =>
          try {
            val ingestConfig = IndexIngestConfig(
              indexTypes = options.build.types,
              fieldsOverride = options.build.fields,
              parallelism = 2,
              indexPrefix = options.build.indexPrefix.orElse(config.index.prefix),
              bloomFields = options.build.bloomFields
            )
            val ingester = new IndexIngester(adapter, dao, ingestConfig, sidecarIO = Some(sidecar))
            var exitCode = 0
            var iteration = 0
            var interrupted = false
            while (!interrupted && options.iterations.forall(iteration < _) && exitCode == 0) {
              val refs: Either[String, Vector[TableRef]] = options.build.table match {
                case Some(ref) => Right(Vector(ref))
                case None =>
                  options.build.namespace match {
                    case None => Left("index watch requires --namespace or --table")
                    case Some(namespace) =>
                      adapter
                        .listTables(namespace)
                        .left
                        .map(error => s"listTables failed: ${error.operation}: ${error.detail}")
                  }
              }
              refs match {
                case Left(message) =>
                  Console.err.println(s"index watch: $message")
                  exitCode = 1
                case Right(tableRefs) =>
                  tableRefs.sortBy(_.qualified).foreach { ref =>
                    ingester.ingestTable(ref) match {
                      case Left(error) =>
                        Console.err.println(s"index watch: ${ref.qualified}: ${error.detail}")
                        exitCode = 1
                      case Right(report) =>
                        println(
                          s"index watch: ${report.tableRef.qualified} uuid=${report.tableUuid.value} " +
                            s"snapshot=${report.snapshotId.map(_.value).map(_.toString).getOrElse("none")} " +
                            s"considered=${report.filesConsidered} indexed=${report.filesIndexed} " +
                            s"skipped=${report.filesSkipped} failed=${report.filesFailed} " +
                            s"artifacts=${report.artifactsWritten} bytes_read=${report.bytesRead}"
                        )
                        if (report.filesFailed > 0) exitCode = 1
                    }
                  }
              }
              iteration += 1
              val more = !interrupted && options.iterations.forall(iteration < _) && exitCode == 0
              if (more) {
                try Thread.sleep(options.intervalSeconds.toLong * 1000L)
                catch {
                  case _: InterruptedException =>
                    Thread.currentThread().interrupt()
                    interrupted = true
                }
              }
            }
            (exitCode, ())
          } finally sidecar.close()
      }
    } match {
      case Left((code, message)) =>
        Console.err.println(s"index watch: $message")
        code
      case Right((code, _)) => code
    }

  private def runStatus(options: StatusOptions, env: String => Option[String]): Int =
    withDatabase(env, options.catalog) { (_, _, _, dao) =>
      (dao.status(options.namespace), dao.ingestStatus(options.namespace)) match {
        case (Left(error), _) =>
          Console.err.println(s"index status: ${error.detail}")
          1
        case (_, Left(error)) =>
          Console.err.println(s"index status: ${error.detail}")
          1
        case (Right(rows), Right(ingest)) =>
          println(LookupJson.renderStatus(rows, ingest))
          0
      }
    } match {
      case Left((code, message)) =>
        Console.err.println(s"index status: $message")
        code
      case Right(code) => code
    }

  private def runLookup(options: LookupOptions, env: String => Option[String]): Int = {
    val body =
      try
        if (options.request.toString == "-") readAll(System.in)
        else Files.readAllBytes(options.request)
      catch {
        case NonFatal(error) =>
          Console.err.println(
            s"index lookup: cannot read request: ${error.getClass.getSimpleName}"
          )
          return 2
      }
    LookupJson.parseLookupRequest(body) match {
      case Left(error) =>
        Console.err.println(LookupJson.renderError(error.code, error.message))
        2
      case Right(parsed) =>
        withDatabase(env, options.catalog) { (config, pool, adapter, dao) =>
          sidecarIO(config) match {
            case Left((code, message)) =>
              Console.err.println(LookupJson.renderError("configuration_error", message))
              code
            case Right(sidecar) =>
              try {
                val engine = new IndexLookupEngine(
                  adapter,
                  dao,
                  sidecarIO = Some(sidecar),
                  telemetry = Some(new LookupTelemetryDao(pool))
                )
                engine.lookup(parsed.request) match {
                  case Left(error) =>
                    Console.err.println(LookupJson.renderError(error.code, error.message))
                    1
                  case Right(response) =>
                    println(LookupJson.renderLookup(response))
                    0
                }
              } finally sidecar.close()
          }
        } match {
          case Left((code, message)) =>
            Console.err.println(LookupJson.renderError("configuration_error", message))
            code
          case Right(code) => code
        }
    }
  }

  private def runServe(options: ServeOptions, env: String => Option[String]): Int =
    withDatabase(env, options.catalog) { (config, pool, adapter, dao) =>
      sidecarIO(config) match {
        case Left((_, message)) =>
          Console.err.println(s"index serve: $message")
          2
        case Right(sidecar) =>
          try {
            val engine = new IndexLookupEngine(
              adapter,
              dao,
              sidecarIO = Some(sidecar),
              telemetry = Some(new LookupTelemetryDao(pool))
            )
            val authToken = env("LAKEINDEX_LOOKUP_TOKEN").map(_.trim).filter(_.nonEmpty)
            val server = new LookupHttpServer(
              engine,
              dao,
              LookupServerSettings(
                options.host,
                options.port,
                options.maxBodyBytes,
                maxConcurrentRequests = options.maxConcurrentRequests,
                authToken = authToken
              ),
              log = message => Console.err.println(message)
            )
            server.start() match {
              case Left(error) =>
                Console.err.println(s"index serve: ${error.message}")
                1
              case Right(address) =>
                println(s"index serve: listening on ${address.getHostString}:${address.getPort}")
                val latch = new CountDownLatch(1)
                val hook = new Thread(() => latch.countDown(), "lakeindex-index-shutdown")
                Runtime.getRuntime.addShutdownHook(hook)
                try latch.await()
                catch {
                  case _: InterruptedException =>
                    Thread.currentThread().interrupt()
                } finally {
                  server.close()
                  try Runtime.getRuntime.removeShutdownHook(hook)
                  catch { case _: IllegalStateException => () }
                }
                0
            }
          } finally sidecar.close()
      }
    } match {
      case Left((code, message)) =>
        Console.err.println(s"index serve: $message")
        code
      case Right(code) => code
    }

  private def readAll(stream: java.io.InputStream): Array[Byte] = {
    val out = new ByteArrayOutputStream()
    val buffer = new Array[Byte](8192)
    var count = stream.read(buffer)
    while (count >= 0) {
      out.write(buffer, 0, count)
      count = stream.read(buffer)
    }
    out.toByteArray
  }

  val usage: String =
    """Usage: lakeindex index build [--catalog polaris] --namespace <name> | --table <namespace.name>
      |                             [--fields <id,id,...>] [--bloom-fields <id,id,...>]
      |                             [--types <range-blocks,xray,synopsis,bloom-blocks>]
      |                             [--index-prefix <uri>]
      |       lakeindex index watch [--catalog polaris] --namespace <name> | --table <namespace.name>
      |                              [--interval-seconds 30] [--iterations <n>]
      |                              [--fields <id,id,...>] [--bloom-fields <id,id,...>]
      |                              [--types <...>] [--index-prefix <uri>]
      |       lakeindex index status [--namespace <name>]
      |       lakeindex index lookup --request <json-file|->
      |       lakeindex index serve [--host 127.0.0.1] [--port 8092]
      |                              [--max-concurrent-requests 8] [--max-body-bytes N]
      |
      |  build   Build/refresh derived sidecar indexes for new/changed data files (never rewrites data)
      |  watch   Poll and incrementally build sidecars at an interval (freshness trigger)
      |  status  Print registry coverage and ingest freshness as JSON
      |  lookup  Run a conservative lookup request read from a JSON file (or stdin)
      |  serve   Serve the engine-neutral lookup/synopsis protocol v1 over HTTP
      |          (optional bearer auth via LAKEINDEX_LOOKUP_TOKEN; bounded concurrency/body)
      |""".stripMargin
}
