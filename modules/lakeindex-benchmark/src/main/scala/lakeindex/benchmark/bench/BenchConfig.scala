// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.Instant
import java.time.format.DateTimeFormatter
import java.time.ZoneOffset

import scala.concurrent.duration.{Deadline => _, _}
import scala.util.control.NonFatal

import lakeindex.benchmark.ResultComparator

/** Command-line configuration of the quick benchmark runner. */
final case class BenchConfig(
    deadline: FiniteDuration = 27.minutes,
    grace: FiniteDuration = 90.seconds,
    workloadDir: Path = Paths.get("bench/tpch-sf1-quick"),
    policyPath: Path = Paths.get("bench/tpch-sf1-quick/policy.yaml"),
    outputDir: Path = Paths.get("bench/results"),
    repetitions: Int = 3,
    tolerance: Double = ResultComparator.DefaultRelativeTolerance,
    baseSchema: String = "bench_base",
    optSchema: String = "bench_opt",
    trinoUrl: String = "http://localhost:8080",
    catalog: String = "iceberg",
    user: String = "lakeindex-bench"
) {

  def jdbcUrl(schema: String): String =
    "jdbc:trino://" + trinoUrl.stripPrefix("http://").stripPrefix("https://") + s"/$catalog/$schema"
}

object BenchConfig {

  /** Optional environment override for forced-timeout drills. It can only shrink the deadline
    * parsed from the command line, never extend it.
    */
  val DeadlineEnv: String = "LAKEINDEX_BENCH_DEADLINE"

  private val DurationPattern = "(\\d+)(ms|s|m|h)".r

  def parseDuration(value: String): Option[FiniteDuration] =
    value.trim match {
      case DurationPattern(amount, unit) =>
        amount.toLongOption.flatMap { number =>
          val duration = unit match {
            case "ms" => number.millis
            case "s"  => number.seconds
            case "m"  => number.minutes
            case "h"  => number.hours
          }
          if (duration.toNanos > 0L) Some(duration) else None
        }
      case _ => None
    }

  def parse(args: List[String]): Either[String, BenchConfig] = {
    def loop(remaining: List[String], config: BenchConfig): Either[String, BenchConfig] =
      remaining match {
        case Nil => Right(config)
        case "--deadline" :: value :: tail =>
          parseDuration(value) match {
            case Some(parsed) => loop(tail, config.copy(deadline = parsed))
            case None => Left(s"--deadline expects a duration like 27m or 90s, got '$value'")
          }
        case "--grace" :: value :: tail =>
          parseDuration(value) match {
            case Some(parsed) => loop(tail, config.copy(grace = parsed))
            case None         => Left(s"--grace expects a duration like 90s, got '$value'")
          }
        case "--workload" :: value :: tail =>
          loop(tail, config.copy(workloadDir = Paths.get(value)))
        case "--policy" :: value :: tail =>
          loop(tail, config.copy(policyPath = Paths.get(value)))
        case "--output" :: value :: tail =>
          loop(tail, config.copy(outputDir = Paths.get(value)))
        case "--repetitions" :: value :: tail =>
          value.toIntOption match {
            case Some(number) if number >= 1 => loop(tail, config.copy(repetitions = number))
            case _ => Left(s"--repetitions expects an integer >= 1, got '$value'")
          }
        case "--tolerance" :: value :: tail =>
          value.toDoubleOption match {
            case Some(number) if number >= 0.0 && java.lang.Double.isFinite(number) =>
              loop(tail, config.copy(tolerance = number))
            case _ => Left(s"--tolerance expects a finite non-negative number, got '$value'")
          }
        case "--base-schema" :: value :: tail =>
          loop(tail, config.copy(baseSchema = value))
        case "--opt-schema" :: value :: tail =>
          loop(tail, config.copy(optSchema = value))
        case "--trino-url" :: value :: tail =>
          loop(tail, config.copy(trinoUrl = value.stripSuffix("/")))
        case "--catalog" :: value :: tail =>
          loop(tail, config.copy(catalog = value))
        case "--user" :: value :: tail =>
          loop(tail, config.copy(user = value))
        case "--deadline" :: Nil    => Left("--deadline needs a value")
        case "--grace" :: Nil       => Left("--grace needs a value")
        case "--workload" :: Nil    => Left("--workload needs a path")
        case "--policy" :: Nil      => Left("--policy needs a path")
        case "--output" :: Nil      => Left("--output needs a path")
        case "--repetitions" :: Nil => Left("--repetitions needs a value")
        case "--tolerance" :: Nil   => Left("--tolerance needs a value")
        case "--base-schema" :: Nil => Left("--base-schema needs a value")
        case "--opt-schema" :: Nil  => Left("--opt-schema needs a value")
        case "--trino-url" :: Nil   => Left("--trino-url needs a value")
        case "--catalog" :: Nil     => Left("--catalog needs a value")
        case "--user" :: Nil        => Left("--user needs a value")
        case option :: _            => Left(s"unknown option '$option'")
      }
    loop(args, BenchConfig())
  }

  /** Apply `LAKEINDEX_BENCH_DEADLINE` as a one-way (shrink-only) override.
    *
    * A missing or blank value leaves the configuration untouched. A malformed value fails closed so
    * a typo cannot silently run a full evaluation when an operator asked for a timeout drill.
    */
  def applyEnvironmentOverrides(
      config: BenchConfig,
      env: Map[String, String]
  ): Either[String, BenchConfig] =
    env.get(DeadlineEnv).map(_.trim).filter(_.nonEmpty) match {
      case None => Right(config)
      case Some(raw) =>
        parseDuration(raw) match {
          case None =>
            Left(s"$DeadlineEnv expects a duration like 27m or 90s, got '$raw'")
          case Some(overrideDuration) =>
            if (overrideDuration < config.deadline)
              Right(config.copy(deadline = overrideDuration))
            else Right(config)
        }
    }

  def stamp(instant: Instant): String =
    DateTimeFormatter
      .ofPattern("yyyyMMdd'T'HHmmss'Z'")
      .withZone(ZoneOffset.UTC)
      .format(instant)
}

/** Configuration helpers shared by the runner and its launcher. */
object BenchEnvironment {

  /** Process environment wins over `.env` entries, mirroring the `./lakeindex` launcher. */
  def load(processEnv: Map[String, String], envFile: Path): Map[String, String] = {
    val fromFile =
      try {
        if (Files.exists(envFile))
          parse(Files.readString(envFile, StandardCharsets.UTF_8))
        else Map.empty[String, String]
      } catch {
        case NonFatal(_) => Map.empty[String, String]
      }
    fromFile ++ processEnv
  }

  def parse(content: String): Map[String, String] =
    content.linesIterator
      .map(_.trim)
      .filter(line => line.nonEmpty && !line.startsWith("#") && line.contains("="))
      .flatMap { line =>
        val index = line.indexOf('=')
        val key = line.substring(0, index).trim
        val value = line.substring(index + 1).trim
        if (key.nonEmpty) Some(key -> value) else None
      }
      .toMap
}
