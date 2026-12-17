// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import java.time.Instant
import java.util.concurrent.CountDownLatch

import lakeindex.metadata.config.PostgresSettings
import lakeindex.metadata.persistence.{BoundedConnectionPool, Migrations, WorkloadTelemetryDao}
import lakeindex.workload._

/** `lakeindex workload ...` commands.
  *
  * `ingest --source trino-events` runs the HTTP receiver. `summary` prints the aggregated workload
  * from PostgreSQL only. `purge` applies the retention setting on demand. None of these commands
  * mutates an Iceberg table.
  */
object WorkloadCommand {

  sealed trait Command extends Product with Serializable

  object Command {
    final case class Ingest(source: String, host: Option[String], port: Option[Int]) extends Command
    final case class Summary(
        since: Option[Instant],
        until: Option[Instant],
        limit: Int,
        highUseMin: Int,
        format: String
    ) extends Command
    final case class Purge(before: Option[Instant], retentionDays: Option[Int]) extends Command
  }

  private val supportedSources = Set("trino-events")
  private val defaultLimit = 100000
  private val defaultHighUseMin = 1

  def parse(args: List[String]): Either[String, Command] =
    args match {
      case "ingest" :: rest  => parseIngest(rest)
      case "serve" :: rest   => parseIngest(rest)
      case "summary" :: rest => parseSummary(rest)
      case "purge" :: rest   => parsePurge(rest)
      case Nil               => Left("workload requires a subcommand")
      case other :: _        => Left(s"unknown workload subcommand '$other'")
    }

  private def parseIngest(args: List[String]): Either[String, Command] = {
    def loop(
        remaining: List[String],
        source: Option[String],
        host: Option[String],
        port: Option[Int]
    ): Either[String, Command] =
      remaining match {
        case Nil =>
          val resolved = source.getOrElse("trino-events")
          if (supportedSources.contains(resolved)) Right(Command.Ingest(resolved, host, port))
          else
            Left(
              s"unsupported event source '$resolved' " +
                s"(supported: ${supportedSources.toVector.sorted.mkString(", ")})"
            )
        case "--source" :: value :: tail => loop(tail, Some(value), host, port)
        case "--host" :: value :: tail   => loop(tail, source, Some(value), port)
        case "--port" :: value :: tail =>
          value.toIntOption.filter(number => number >= 1 && number <= 65535) match {
            case Some(number) => loop(tail, source, host, Some(number))
            case None         => Left(s"--port must be an integer in [1, 65535] (was '$value')")
          }
        case "--source" :: Nil => Left("--source needs a value")
        case "--host" :: Nil   => Left("--host needs a value")
        case "--port" :: Nil   => Left("--port needs a value")
        case option :: _       => Left(s"unexpected argument '$option'")
      }
    loop(args, None, None, None)
  }

  private def parseSummary(args: List[String]): Either[String, Command] = {
    def loop(
        remaining: List[String],
        since: Option[Instant],
        until: Option[Instant],
        limit: Int,
        highUseMin: Int,
        format: String
    ): Either[String, Command] =
      remaining match {
        case Nil => Right(Command.Summary(since, until, limit, highUseMin, format))
        case "--since" :: value :: tail =>
          instant("--since", value).flatMap(parsed =>
            loop(tail, Some(parsed), until, limit, highUseMin, format)
          )
        case "--until" :: value :: tail =>
          instant("--until", value).flatMap(parsed =>
            loop(tail, since, Some(parsed), limit, highUseMin, format)
          )
        case "--limit" :: value :: tail =>
          value.toIntOption.filter(_ > 0) match {
            case Some(parsed) => loop(tail, since, until, parsed, highUseMin, format)
            case None         => Left(s"--limit must be a positive integer (was '$value')")
          }
        case "--high-use-min" :: value :: tail =>
          value.toIntOption.filter(_ > 0) match {
            case Some(parsed) => loop(tail, since, until, limit, parsed, format)
            case None         => Left(s"--high-use-min must be a positive integer (was '$value')")
          }
        case "--format" :: value :: tail =>
          value.toLowerCase match {
            case "text" | "json" => loop(tail, since, until, limit, highUseMin, value.toLowerCase)
            case _               => Left(s"--format must be 'text' or 'json' (was '$value')")
          }
        case "--since" :: Nil        => Left("--since needs an ISO-8601 instant")
        case "--until" :: Nil        => Left("--until needs an ISO-8601 instant")
        case "--limit" :: Nil        => Left("--limit needs a value")
        case "--high-use-min" :: Nil => Left("--high-use-min needs a value")
        case "--format" :: Nil       => Left("--format needs a value")
        case option :: _             => Left(s"unexpected argument '$option'")
      }
    loop(args, None, None, defaultLimit, defaultHighUseMin, "text")
  }

  private def parsePurge(args: List[String]): Either[String, Command] = {
    def loop(
        remaining: List[String],
        before: Option[Instant],
        retentionDays: Option[Int]
    ): Either[String, Command] =
      remaining match {
        case Nil => Right(Command.Purge(before, retentionDays))
        case "--before" :: value :: tail =>
          instant("--before", value).flatMap(parsed => loop(tail, Some(parsed), retentionDays))
        case "--retention-days" :: value :: tail =>
          value.toIntOption.filter(_ > 0) match {
            case Some(parsed) => loop(tail, before, Some(parsed))
            case None         => Left(s"--retention-days must be a positive integer (was '$value')")
          }
        case "--before" :: Nil         => Left("--before needs an ISO-8601 instant")
        case "--retention-days" :: Nil => Left("--retention-days needs a value")
        case option :: _               => Left(s"unexpected argument '$option'")
      }
    loop(args, None, None)
  }

  private def instant(flag: String, value: String): Either[String, Instant] =
    try Right(Instant.parse(value))
    catch {
      case _: java.time.format.DateTimeParseException =>
        Left(s"$flag must be an ISO-8601 instant such as 2026-12-15T00:00:00Z (was '$value')")
    }

  def execute(args: List[String], env: String => Option[String]): Int =
    parse(args) match {
      case Left(message) =>
        Console.err.println(s"workload: $message")
        Console.err.println(usage)
        2
      case Right(command) =>
        withDatabase(env) { pool =>
          command match {
            case ingest: Command.Ingest   => runIngest(ingest, env, pool)
            case summary: Command.Summary => runSummary(summary, pool)
            case purge: Command.Purge     => runPurge(purge, env, pool)
          }
        }
    }

  private def withDatabase(env: String => Option[String])(
      operation: BoundedConnectionPool => Int
  ): Int =
    PostgresSettings.fromEnv(env) match {
      case Left(error) =>
        Console.err.println(s"workload: configuration error: ${error.render}")
        2
      case Right(settings) =>
        val pool = new BoundedConnectionPool(settings)
        try
          Migrations.apply(pool) match {
            case Left(error) =>
              Console.err.println(s"workload: migration failed: ${error.detail}")
              2
            case Right(_) => operation(pool)
          }
        finally pool.close()
    }

  private def runIngest(
      command: Command.Ingest,
      env: String => Option[String],
      pool: BoundedConnectionPool
  ): Int =
    TelemetrySettings.fromEnv(env) match {
      case Left(error) =>
        Console.err.println(s"workload: configuration error: ${error.detail}")
        2
      case Right(base) =>
        val settings = base.copy(
          host = command.host.getOrElse(base.host),
          port = command.port.getOrElse(base.port)
        )
        val dao = new WorkloadTelemetryDao(pool)
        val receiver = new TrinoEventReceiver(settings, new DbTelemetrySink(dao))
        receiver.start() match {
          case Left(error) =>
            Console.err.println(s"workload ingest: ${error.detail}")
            2
          case Right(address) =>
            println(
              s"workload ingest: listening on http://${settings.host}:${address.getPort}${settings.path}"
            )
            println(
              s"workload ingest: source=${command.source} queue=${settings.queueCapacity} " +
                s"batch=${settings.batchSize} retention=${settings.retention.toDays} days"
            )
            val latch = new CountDownLatch(1)
            Runtime.getRuntime.addShutdownHook(
              new Thread(
                new Runnable {
                  override def run(): Unit = {
                    receiver.stop()
                    latch.countDown()
                  }
                },
                "lakeindex-telemetry-shutdown"
              )
            )
            try latch.await()
            catch { case _: InterruptedException => Thread.currentThread().interrupt() }
            0
        }
    }

  private def runSummary(command: Command.Summary, pool: BoundedConnectionPool): Int = {
    val dao = new WorkloadTelemetryDao(pool)
    dao.loadObservations(command.since, command.until, command.limit) match {
      case Left(error) =>
        Console.err.println(s"workload summary: ${error.detail}")
        1
      case Right(observations) =>
        if (observations.size >= command.limit) {
          Console.err.println(
            s"workload summary: observation window truncated at limit ${command.limit}; " +
              "raise --limit for a complete aggregate"
          )
        }
        val summary = WorkloadAggregator.summarize(observations, command.highUseMin)
        command.format match {
          case "json" => println(WorkloadSummaryRenderer.json(summary))
          case _      => print(WorkloadSummaryRenderer.text(summary))
        }
        0
    }
  }

  private def runPurge(
      command: Command.Purge,
      env: String => Option[String],
      pool: BoundedConnectionPool
  ): Int = {
    val cutoff = command.before.getOrElse {
      val days = command.retentionDays.getOrElse {
        TelemetrySettings.fromEnv(env) match {
          case Right(settings) => settings.retention.toDays.toInt
          case Left(_)         => 30
        }
      }
      Instant.now().minus(java.time.Duration.ofDays(days.toLong))
    }
    val dao = new WorkloadTelemetryDao(pool)
    dao.deleteOlderThan(cutoff) match {
      case Left(error) =>
        Console.err.println(s"workload purge: ${error.detail}")
        1
      case Right(deleted) =>
        println(s"workload purge: deleted $deleted event(s) older than $cutoff")
        0
    }
  }

  val usage: String =
    """Usage: lakeindex workload ingest --source trino-events [--host H] [--port P]
      |       lakeindex workload summary [--since ISO] [--until ISO] [--limit N]
      |                                     [--high-use-min N] [--format text|json]
      |       lakeindex workload purge [--before ISO | --retention-days N]
      |
      |  ingest   Run the bounded Trino HTTP event receiver (alias: serve)
      |  summary  Aggregate persisted query events; engine metrics only
      |  purge    Delete events older than the retention cutoff
      |""".stripMargin
}
