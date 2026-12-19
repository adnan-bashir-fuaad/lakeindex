// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import java.io.ByteArrayOutputStream
import java.net.{BindException, InetSocketAddress}
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.concurrent.{
  ExecutorService,
  Executors,
  RejectedExecutionException,
  Semaphore,
  ThreadFactory
}

import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}

import scala.util.control.NonFatal

import lakeindex.metadata.persistence.IndexStatusSource

final case class LookupServerSettings(
    host: String,
    port: Int,
    maxBodyBytes: Int = 1024 * 1024,
    httpThreads: Int = 4,
    maxConcurrentRequests: Int = 8,
    authToken: Option[String] = None
) {
  require(port >= 0 && port <= 65535, "port must be in [0, 65535]")
  require(maxBodyBytes > 0, "maxBodyBytes must be positive")
  require(httpThreads >= 1, "httpThreads must be at least 1")
  require(maxConcurrentRequests >= 1, "maxConcurrentRequests must be at least 1")
  override def toString: String =
    s"LookupServerSettings(host=$host, port=$port, maxBodyBytes=$maxBodyBytes, " +
      s"httpThreads=$httpThreads, maxConcurrentRequests=$maxConcurrentRequests, " +
      s"authToken=${if (authToken.isDefined) "configured" else "disabled"})"
}

sealed trait LookupServerError extends Product with Serializable {
  def message: String
}

object LookupServerError {
  final case class BindFailed(host: String, port: Int, detail: String) extends LookupServerError {
    def message: String = s"could not bind $host:$port: $detail"
  }
}

/** Engine-neutral HTTP lookup/synopsis service (protocol v1).
  *
  * Endpoints:
  *   - `POST /v1/lookup` conservative predicate lookup with explicit coverage/fallback
  *   - `GET /v1/synopsis` metadata synopses for agent exploration
  *   - `GET /v1/status` registry coverage summary
  *
  * Bounded by a fixed request thread pool and a maximum request body; request literals are never
  * logged. No engine classes are loaded here.
  */
final class LookupHttpServer(
    engine: LookupService,
    registry: IndexStatusSource,
    settings: LookupServerSettings,
    log: String => Unit = message => Console.err.println(message)
) extends AutoCloseable {

  // JDK HttpServer worker threads may be created from its dispatcher thread, whose context
  // classloader does not see the application classpath in embedded/launcher test runners
  // (for example Iceberg's HTTP client configuration lookup inside FileIO). Capture and apply
  // the classloader of the thread constructing the server so request handling behaves like
  // the caller.
  private val contextClassLoader: ClassLoader = Thread.currentThread().getContextClassLoader

  private val pool: ExecutorService = Executors.newFixedThreadPool(
    settings.httpThreads,
    new ThreadFactory {
      override def newThread(runnable: Runnable): Thread = {
        val thread = new Thread(runnable, "lakeindex-index-http")
        thread.setDaemon(true)
        thread.setContextClassLoader(contextClassLoader)
        thread
      }
    }
  )

  private val inFlight = new Semaphore(settings.maxConcurrentRequests)

  @volatile private var server: HttpServer = _

  def start(): Either[LookupServerError, InetSocketAddress] =
    try {
      val created = HttpServer.create(new InetSocketAddress(settings.host, settings.port), 64)
      created.createContext(
        "/v1/lookup",
        new HttpHandler {
          override def handle(exchange: HttpExchange): Unit = handleLookup(exchange)
        }
      )
      created.createContext(
        "/v1/synopsis",
        new HttpHandler {
          override def handle(exchange: HttpExchange): Unit = handleSynopsis(exchange)
        }
      )
      created.createContext(
        "/v1/status",
        new HttpHandler {
          override def handle(exchange: HttpExchange): Unit = handleStatus(exchange)
        }
      )
      created.setExecutor(pool)
      created.start()
      server = created
      Right(created.getAddress)
    } catch {
      case bind: BindException =>
        Left(LookupServerError.BindFailed(settings.host, settings.port, bind.getMessage))
      case NonFatal(error) =>
        Left(
          LookupServerError.BindFailed(
            settings.host,
            settings.port,
            Option(error.getMessage).getOrElse(error.getClass.getSimpleName)
          )
        )
    }

  override def close(): Unit = {
    val current = server
    if (current != null) current.stop(0)
    pool.shutdownNow()
  }

  private def handleLookup(exchange: HttpExchange): Unit =
    handle(exchange) { () =>
      if (exchange.getRequestMethod != "POST") {
        respondError(exchange, 405, "method_not_allowed", "use POST for /v1/lookup")
      } else
        readBody(exchange) match {
          case Left(message) =>
            respondError(exchange, 413, "invalid_request", message)
          case Right(body) =>
            LookupJson.parseLookupRequest(body) match {
              case Left(error) =>
                respondError(exchange, error.statusCode, error.code, error.message)
              case Right(parsed) =>
                engine.lookup(parsed.request) match {
                  case Left(error) =>
                    respondError(exchange, error.statusCode, error.code, error.message)
                  case Right(response) =>
                    log(
                      s"index-lookup table=${response.tableUuid.value} " +
                        s"snapshot=${response.snapshotId.value} " +
                        s"phase=${parsed.phase.getOrElse("none")} " +
                        s"intent=${parsed.intent.getOrElse("none")} " +
                        s"files=${response.result.coverage.totalFiles} " +
                        s"fallback=${response.result.coverage.fallbackFiles} " +
                        s"pruned=${response.result.coverage.prunedFiles} " +
                        s"truncated=${response.result.truncated}"
                    )
                    respondJson(exchange, 200, LookupJson.renderLookup(response))
                }
            }
        }
    }

  private def handleSynopsis(exchange: HttpExchange): Unit =
    handle(exchange) { () =>
      if (exchange.getRequestMethod != "GET") {
        respondError(exchange, 405, "method_not_allowed", "use GET for /v1/synopsis")
      } else {
        val query = Option(exchange.getRequestURI.getRawQuery).getOrElse("")
        LookupJson.parseSynopsisQuery(query) match {
          case Left(error) =>
            respondError(exchange, error.statusCode, error.code, error.message)
          case Right((table, tableUuid, snapshotId, fields)) =>
            engine.synopsis(table, tableUuid, snapshotId, fields) match {
              case Left(error) =>
                respondError(exchange, error.statusCode, error.code, error.message)
              case Right(response) =>
                respondJson(exchange, 200, LookupJson.renderSynopsis(response))
            }
        }
      }
    }

  private def handleStatus(exchange: HttpExchange): Unit =
    handle(exchange) { () =>
      if (exchange.getRequestMethod != "GET") {
        respondError(exchange, 405, "method_not_allowed", "use GET for /v1/status")
      } else {
        val namespace = queryParam(exchange.getRequestURI.getRawQuery, "namespace")
        registry.status(namespace) match {
          case Left(error) =>
            respondError(exchange, 500, "service_failure", error.detail)
          case Right(rows) =>
            registry.ingestStatus(namespace) match {
              case Left(error) =>
                respondError(exchange, 500, "service_failure", error.detail)
              case Right(ingest) =>
                respondJson(exchange, 200, LookupJson.renderStatus(rows, ingest))
            }
        }
      }
    }

  private def handle(exchange: HttpExchange)(body: () => Unit): Unit =
    try {
      if (!authorized(exchange)) {
        respondError(exchange, 401, "unauthorized", "missing or invalid bearer token")
      } else if (!inFlight.tryAcquire()) {
        respondError(exchange, 503, "overloaded", "the lookup service is busy")
      } else {
        try body()
        finally inFlight.release()
      }
    } catch {
      case rejection: RejectedExecutionException =>
        respondError(exchange, 503, "overloaded", "the lookup service is busy")
      case NonFatal(error) =>
        log(
          s"index-http error class=${error.getClass.getSimpleName}"
        )
        try
          respondError(exchange, 500, "service_failure", "internal lookup failure")
        catch { case NonFatal(_) => () }
    } finally {
      try exchange.close()
      catch { case NonFatal(_) => () }
    }

  private def authorized(exchange: HttpExchange): Boolean =
    settings.authToken match {
      case None => true
      case Some(expected) =>
        val header = Option(exchange.getRequestHeaders.getFirst("Authorization")).getOrElse("")
        val prefix = "Bearer "
        header.startsWith(prefix) && MessageDigest.isEqual(
          header.substring(prefix.length).getBytes(StandardCharsets.UTF_8),
          expected.getBytes(StandardCharsets.UTF_8)
        )
    }

  private def readBody(exchange: HttpExchange): Either[String, Array[Byte]] = {
    val stream = exchange.getRequestBody
    try {
      val out = new ByteArrayOutputStream()
      val buffer = new Array[Byte](8192)
      var total = 0
      var count = stream.read(buffer)
      var tooLarge = false
      while (count >= 0 && !tooLarge) {
        total += count
        if (total > settings.maxBodyBytes) tooLarge = true
        else out.write(buffer, 0, count)
        if (!tooLarge) count = stream.read(buffer)
      }
      if (tooLarge) Left(s"request body exceeds ${settings.maxBodyBytes} bytes")
      else Right(out.toByteArray)
    } finally stream.close()
  }

  private def queryParam(rawQuery: String, name: String): Option[String] =
    Option(rawQuery)
      .filter(_.nonEmpty)
      .toVector
      .flatMap(_.split('&'))
      .flatMap { pair =>
        val equals = pair.indexOf('=')
        if (equals <= 0) None
        else
          Some(
            java.net.URLDecoder.decode(pair.substring(0, equals), "UTF-8") ->
              java.net.URLDecoder.decode(pair.substring(equals + 1), "UTF-8")
          )
      }
      .collectFirst { case (key, value) if key == name => value }

  private def respondJson(exchange: HttpExchange, status: Int, json: String): Unit =
    respond(exchange, status, json.getBytes(StandardCharsets.UTF_8))

  private def respondError(
      exchange: HttpExchange,
      status: Int,
      code: String,
      message: String
  ): Unit =
    respondJson(exchange, status, LookupJson.renderError(code, message))

  private def respond(exchange: HttpExchange, status: Int, body: Array[Byte]): Unit = {
    exchange.getResponseHeaders.set("Content-Type", "application/json; charset=utf-8")
    exchange.sendResponseHeaders(status, body.length.toLong)
    val out = exchange.getResponseBody
    try out.write(body)
    finally out.close()
  }
}
