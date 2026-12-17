// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import java.net.{BindException, InetSocketAddress}
import java.nio.charset.StandardCharsets
import java.time.{Duration => JavaDuration, Instant}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import java.util.concurrent.{
  ArrayBlockingQueue,
  ExecutorService,
  Executors,
  ThreadFactory,
  TimeUnit
}

import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}

import scala.util.control.NonFatal

/** Bounded, quick-ack HTTP receiver for Trino's `http` event listener.
  *
  * The request thread validates and decodes one event, then offers the observation to a bounded
  * queue and returns. It never waits for PostgreSQL. A single worker drains the queue in batches
  * and writes through [[TelemetrySink]]. A full queue returns 429, which the Trino listener
  * retries, so backpressure costs no events and no query latency. Malformed bodies return 400
  * immediately and do not affect the listener.
  *
  * Duplicate detection has two layers: a bounded in-memory LRU catches retries while an event is
  * still queued, and the sink's primary key makes duplicate inserts a no-op after a restart.
  */
final class TrinoEventReceiver(
    settings: TelemetrySettings,
    sink: TelemetrySink,
    wallClock: java.time.Clock = java.time.Clock.systemUTC(),
    log: String => Unit = message => Console.err.println(message)
) extends AutoCloseable {

  private val accepted = new AtomicLong(0L)
  private val duplicates = new AtomicLong(0L)
  private val malformed = new AtomicLong(0L)
  private val queueFull = new AtomicLong(0L)
  private val ignored = new AtomicLong(0L)
  private val persisted = new AtomicLong(0L)
  private val persistenceFailures = new AtomicLong(0L)
  private val dropped = new AtomicLong(0L)

  private val queue = new ArrayBlockingQueue[QueryObservation](settings.queueCapacity)
  private val recentIds = new RecentEventIds(settings.dedupCapacity)
  private val running = new AtomicBoolean(false)
  private val httpExecutor: ExecutorService =
    Executors.newFixedThreadPool(settings.httpThreads, daemonFactory("lakeindex-telemetry-http"))

  @volatile private var server: HttpServer = _
  @volatile private var worker: Thread = _
  @volatile private var lastSweep: Instant = Instant.EPOCH

  def start(): Either[TelemetryError, InetSocketAddress] =
    try {
      val created = HttpServer.create(new InetSocketAddress(settings.host, settings.port), 64)
      created.createContext(
        settings.path,
        new HttpHandler {
          override def handle(exchange: HttpExchange): Unit = handleRequest(exchange)
        }
      )
      created.createContext(
        "/health",
        new HttpHandler {
          override def handle(exchange: HttpExchange): Unit = handleHealth(exchange)
        }
      )
      created.setExecutor(httpExecutor)
      created.start()
      server = created
      running.set(true)
      lastSweep = Instant.now(wallClock)
      worker = new Thread(
        new Runnable { override def run(): Unit = work() },
        "lakeindex-telemetry-sink"
      )
      worker.setDaemon(true)
      worker.start()
      Right(created.getAddress)
    } catch {
      case error: BindException =>
        httpExecutor.shutdownNow()
        Left(
          TelemetryError.BindFailed(
            settings.host,
            settings.port,
            Option(error.getMessage).getOrElse(error.getClass.getSimpleName)
          )
        )
      case NonFatal(error) =>
        httpExecutor.shutdownNow()
        Left(
          TelemetryError.BindFailed(
            settings.host,
            settings.port,
            Option(error.getMessage).getOrElse(error.getClass.getSimpleName)
          )
        )
    }

  def stats: ReceiverStats =
    ReceiverStats(
      accepted = accepted.get(),
      duplicates = duplicates.get(),
      malformed = malformed.get(),
      queueFull = queueFull.get(),
      ignored = ignored.get(),
      persisted = persisted.get(),
      persistenceFailures = persistenceFailures.get(),
      dropped = dropped.get(),
      queueDepth = queue.size()
    )

  override def close(): Unit = stop()

  def stop(): Unit =
    if (running.compareAndSet(true, false)) {
      val currentServer = server
      if (currentServer != null) currentServer.stop(0)
      httpExecutor.shutdown()
      try httpExecutor.awaitTermination(5, TimeUnit.SECONDS)
      catch { case _: InterruptedException => Thread.currentThread().interrupt() }
      val currentWorker = worker
      if (currentWorker != null) {
        try currentWorker.join(10000L)
        catch { case _: InterruptedException => Thread.currentThread().interrupt() }
        if (currentWorker.isAlive) currentWorker.interrupt()
      }
      log(
        s"telemetry: receiver stopped accepted=${accepted.get()} persisted=${persisted.get()} " +
          s"duplicates=${duplicates.get()} malformed=${malformed.get()} queueFull=${queueFull.get()} " +
          s"dropped=${dropped.get()}"
      )
    }

  // --- HTTP ------------------------------------------------------------------

  private def handleRequest(exchange: HttpExchange): Unit =
    try {
      val path = exchange.getRequestURI.getPath
      val method = exchange.getRequestMethod.toUpperCase(java.util.Locale.ROOT)
      if (path != settings.path) {
        respond(exchange, 404, Some("""{"error":"not found"}"""))
      } else if (method != "POST" && method != "PUT") {
        exchange.getResponseHeaders.set("Allow", "POST, PUT")
        respond(exchange, 405, Some("""{"error":"method not allowed"}"""))
      } else ingest(exchange)
    } catch {
      case NonFatal(error) =>
        malformed.incrementAndGet()
        log(s"telemetry: request failed class=${error.getClass.getSimpleName}")
        try respond(exchange, 500, Some("""{"error":"receiver failure"}"""))
        catch { case NonFatal(_) => () }
    } finally {
      try exchange.close()
      catch { case NonFatal(_) => () }
    }

  private def ingest(exchange: HttpExchange): Unit = {
    val declared = Option(exchange.getRequestHeaders.getFirst("Content-Length"))
      .flatMap(_.toLongOption)
    if (declared.exists(_ > settings.maxEventBytes)) {
      respond(exchange, 413, Some("""{"error":"event too large"}"""))
    } else {
      val body = exchange.getRequestBody.readNBytes(settings.maxEventBytes + 1)
      if (body.length > settings.maxEventBytes) {
        respond(exchange, 413, Some("""{"error":"event too large"}"""))
      } else
        TrinoEventDecoder.decode(body, Instant.now(wallClock)) match {
          case Left(_: TelemetryError.MalformedEvent) =>
            malformed.incrementAndGet()
            respond(exchange, 400, Some("""{"error":"malformed event"}"""))
          case Left(error) =>
            malformed.incrementAndGet()
            log(s"telemetry: rejected event detail=${error.detail}")
            respond(exchange, 400, Some("""{"error":"malformed event"}"""))
          case Right(DecodedEvent.Completed(observation)) =>
            enqueue(exchange, observation)
          case Right(DecodedEvent.Created(_)) =>
            ignored.incrementAndGet()
            respond(exchange, 204, None)
          case Right(DecodedEvent.Ignored(_, _)) =>
            ignored.incrementAndGet()
            respond(exchange, 204, None)
        }
    }
  }

  private def enqueue(exchange: HttpExchange, observation: QueryObservation): Unit = {
    val key = observation.eventId.value
    if (recentIds.seenOrAdd(key)) {
      duplicates.incrementAndGet()
      respond(exchange, 204, None)
    } else if (queue.offer(observation)) {
      accepted.incrementAndGet()
      respond(exchange, 204, None)
    } else {
      // Let a retry through: the in-memory mark must not turn a rejected event into a lost one.
      recentIds.remove(key)
      queueFull.incrementAndGet()
      exchange.getResponseHeaders.set("Retry-After", "1")
      respond(exchange, 429, Some("""{"error":"queue full"}"""))
    }
  }

  private def handleHealth(exchange: HttpExchange): Unit =
    try {
      val method = exchange.getRequestMethod.toUpperCase(java.util.Locale.ROOT)
      if (method != "GET") {
        exchange.getResponseHeaders.set("Allow", "GET")
        respond(exchange, 405, Some("""{"error":"method not allowed"}"""))
      } else {
        val snapshot = stats
        val body =
          s"""{"status":"ok","accepted":${snapshot.accepted},"persisted":${snapshot.persisted},"duplicates":${snapshot.duplicates},"malformed":${snapshot.malformed},"queueDepth":${snapshot.queueDepth}}"""
        respond(exchange, 200, Some(body))
      }
    } finally {
      try exchange.close()
      catch { case NonFatal(_) => () }
    }

  private def respond(exchange: HttpExchange, status: Int, body: Option[String]): Unit =
    body match {
      case None =>
        exchange.sendResponseHeaders(status, -1L)
      case Some(text) =>
        val bytes = text.getBytes(StandardCharsets.UTF_8)
        exchange.getResponseHeaders.set("Content-Type", "application/json; charset=utf-8")
        exchange.sendResponseHeaders(status, bytes.length.toLong)
        val output = exchange.getResponseBody
        try output.write(bytes)
        finally output.close()
    }

  // --- persistence worker -----------------------------------------------------

  private def work(): Unit =
    while (running.get() || !queue.isEmpty) {
      val first = queue.poll(500L, TimeUnit.MILLISECONDS)
      if (first != null) {
        val batch = Vector.newBuilder[QueryObservation]
        batch += first
        var size = 1
        while (size < settings.batchSize) {
          val next = queue.poll()
          if (next == null) size = settings.batchSize
          else {
            batch += next
            size += 1
          }
        }
        persistWithRetry(batch.result())
      }
      sweepIfDue()
    }

  private def persistWithRetry(batch: Vector[QueryObservation]): Unit = {
    val delays = Vector(100L, 500L, 2000L)
    var attempt = 0
    var done = false
    while (!done) {
      sink.persist(batch) match {
        case Right(inserted) =>
          persisted.addAndGet(inserted.toLong)
          done = true
        case Left(error) =>
          if (attempt < delays.length) {
            val delay = delays(attempt)
            attempt += 1
            log(
              s"telemetry: persistence retry attempt=$attempt events=${batch.size} " +
                s"detail=${error.detail}"
            )
            try Thread.sleep(delay)
            catch {
              case _: InterruptedException =>
                Thread.currentThread().interrupt()
                done = true
            }
          } else {
            persistenceFailures.incrementAndGet()
            dropped.addAndGet(batch.size.toLong)
            log(s"telemetry: dropped events=${batch.size} detail=${error.detail}")
            done = true
          }
      }
    }
  }

  private def sweepIfDue(): Unit = {
    val now = Instant.now(wallClock)
    val sweepInterval = JavaDuration.ofNanos(settings.retentionSweepInterval.toNanos)
    if (lastSweep == Instant.EPOCH || now.isAfter(lastSweep.plus(sweepInterval))) {
      lastSweep = now
      val cutoff = now.minus(JavaDuration.ofNanos(settings.retention.toNanos))
      sink.deleteOlderThan(cutoff) match {
        case Right(deleted) if deleted > 0 =>
          log(s"telemetry: retention removed events=$deleted")
        case Right(_) => ()
        case Left(error) =>
          log(s"telemetry: retention sweep failed detail=${error.detail}")
      }
    }
  }

  private def daemonFactory(name: String): ThreadFactory =
    new ThreadFactory {
      private val counter = new AtomicLong(0L)
      override def newThread(runnable: Runnable): Thread = {
        val thread = new Thread(runnable, s"$name-${counter.incrementAndGet()}")
        thread.setDaemon(true)
        thread
      }
    }
}

/** Small bounded LRU of recently accepted event IDs.
  *
  * A capacity of zero disables the in-memory layer; the sink's unique key remains authoritative.
  */
private final class RecentEventIds(capacity: Int) {

  private val entries = new java.util.LinkedHashMap[String, java.lang.Boolean](16, 0.75f, true)

  def seenOrAdd(key: String): Boolean =
    if (capacity <= 0) false
    else
      synchronized {
        if (entries.containsKey(key)) true
        else {
          entries.put(key, java.lang.Boolean.TRUE)
          while (entries.size() > capacity) {
            val iterator = entries.keySet().iterator()
            if (iterator.hasNext) {
              iterator.next()
              iterator.remove()
            }
          }
          false
        }
      }

  def remove(key: String): Unit =
    if (capacity > 0) synchronized { entries.remove(key); () }
}
