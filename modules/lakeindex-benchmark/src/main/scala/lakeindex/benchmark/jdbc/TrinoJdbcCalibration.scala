// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.jdbc

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager}
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.Properties

import scala.util.control.NonFatal

import lakeindex.benchmark._
import lakeindex.workload.{WorkloadLoader, WorkloadQuerySpec}

/** JDBC calibration for the six quick queries on `bench_base`.
  *
  * Runs one discarded warm-up per query, then `--repetitions` measured executions. Each measured
  * run is compared to the first measured run with [[ResultComparator]]; queries with `LIMIT` are
  * additionally compared in returned order with [[ResultComparator.compareInOrder]], which is the
  * determinism check that multiset comparison cannot provide.
  *
  * The output is a Markdown summary and a raw CSV of every execution. It is a calibration tool, not
  * the Phase 7 benchmark runner: one variant, sequential repetitions, no deadline enforcement.
  */
object TrinoJdbcCalibration {

  private val DefaultJdbcUrl = "jdbc:trino://localhost:8080/iceberg/bench_base"
  private val DefaultUser = "lakeindex-calibration"
  private val DefaultWorkloadDir = Paths.get("bench/tpch-sf1-quick")
  private val DefaultOutputDir = Paths.get("bench/results")
  private val D7MeasuredRepetitions = 3

  final case class Config(
      workloadDir: Path,
      jdbcUrl: String,
      user: String,
      warmups: Int,
      repetitions: Int,
      outputDir: Path,
      tolerance: Double
  )

  private final case class CalibrationQuery(
      spec: WorkloadQuerySpec,
      sqlFile: String,
      rowCount: Int,
      rowCounts: Vector[Int],
      warmupMs: Vector[Double],
      warmupRowCounts: Vector[Int],
      measuredMs: Vector[Double],
      comparisons: Vector[ComparisonResult],
      orderedComparisons: Vector[ComparisonResult],
      digest: Option[String]
  ) {

    def stats: CalibrationStats = CalibrationStats(measuredMs)

    def equivalent: Boolean =
      comparisons.forall(_.isInstanceOf[ComparisonResult.Equivalent])

    def orderedDeterministic: Boolean =
      orderedComparisons.forall(_.isInstanceOf[ComparisonResult.Equivalent])

    def stableRowCounts: Boolean = rowCounts.distinct.size == 1
  }

  def main(args: Array[String]): Unit =
    if (args.exists(arg => arg == "--help" || arg == "-h")) {
      println(usage)
    } else
      parse(args) match {
        case Left(message) =>
          Console.err.println(s"calibration: $message")
          Console.err.println(usage)
          sys.exit(2)
        case Right(config) =>
          run(config) match {
            case Left(message) =>
              Console.err.println(s"calibration: $message")
              sys.exit(2)
            case Right(failures) =>
              if (failures.nonEmpty) {
                Console.err.println("calibration: correctness gate failed")
                failures.foreach(failure => Console.err.println(s"  - $failure"))
                sys.exit(1)
              }
          }
      }

  private def run(config: Config): Either[String, Vector[String]] = {
    val workload = WorkloadLoader.load(config.workloadDir.resolve("workload.yaml")) match {
      case Right(value) => value
      case Left(error)  => return Left(s"workload.yaml failed to load: $error")
    }

    val connection =
      try connect(config)
      catch {
        case NonFatal(error) =>
          return Left(s"cannot connect to ${config.jdbcUrl}: ${describeError(error)}")
      }

    try {
      val executor = new TrinoJdbcExecutor(connection)
      val trinoVersion = queryVersion(executor)
      val startedAt = Instant.now()

      val calibrations = workload.queries.map { spec =>
        calibrate(config, spec, executor)
      }

      val p95 = calibrations.map(query => query.spec.id -> query.stats.p95Ms).toMap
      val d7 = Stage6Estimate.from(
        perQueryP95Ms = p95,
        warmupPasses = 1,
        measuredRepetitions = D7MeasuredRepetitions,
        variants = 2
      )
      val maxRepetitions =
        Stage6Estimate.maxMeasuredRepetitions(p95, warmupPasses = 1, variants = 2)

      val failures = collectFailures(calibrations)
      val markdown =
        renderMarkdown(config, trinoVersion, startedAt, calibrations, d7, maxRepetitions)
      val csv = renderCsv(calibrations)
      val outputDir = config.outputDir
      Files.createDirectories(outputDir)
      val stamp = DateTimeFormatter
        .ofPattern("yyyyMMdd'T'HHmmss'Z'")
        .withZone(ZoneOffset.UTC)
        .format(startedAt)
      val markdownPath = outputDir.resolve(s"calibration-$stamp.md")
      val csvPath = outputDir.resolve(s"calibration-$stamp.csv")
      Files.writeString(markdownPath, markdown, StandardCharsets.UTF_8)
      Files.writeString(csvPath, csv, StandardCharsets.UTF_8)

      println(markdown)
      println(s"calibration: wrote $markdownPath")
      println(s"calibration: wrote $csvPath")

      Right(failures)
    } catch {
      case NonFatal(error) => Left(s"calibration failed: ${describeError(error)}")
    } finally {
      connection.close()
    }
  }

  private def calibrate(
      config: Config,
      spec: WorkloadQuerySpec,
      executor: TrinoJdbcExecutor
  ): CalibrationQuery = {
    val sqlPath = config.workloadDir.resolve(spec.file)
    val sql = Files.readString(sqlPath, StandardCharsets.UTF_8)
    val comparisonConfig = ComparisonConfig(
      relativeTolerance = config.tolerance,
      hasLimit = spec.hasLimit,
      orderIsTotal = spec.orderIsTotal
    )

    val warmups = (1 to config.warmups).map { _ =>
      val run = executor.execute(sql)
      println(
        f"calibration: ${spec.id} warm-up ${run.elapsedMs}%.1f ms, ${run.result.rows.size} rows"
      )
      run
    }.toVector

    val measured = (1 to config.repetitions).map { repetition =>
      val run = executor.execute(sql)
      println(
        f"calibration: ${spec.id} measured $repetition/${config.repetitions} ${run.elapsedMs}%.1f ms, ${run.result.rows.size} rows"
      )
      run
    }.toVector

    val reference = measured.head.result
    val comparisons =
      measured.tail.map(run => ResultComparator.compare(reference, run.result, comparisonConfig))
    val orderedComparisons =
      if (spec.hasLimit)
        measured.tail.map(run =>
          ResultComparator.compareInOrder(reference, run.result, comparisonConfig)
        )
      else Vector.empty

    val selfComparison = ResultComparator.compare(reference, reference, comparisonConfig)
    val digest = selfComparison match {
      case ComparisonResult.Equivalent(_, value) => Some(value)
      case _                                     => None
    }

    CalibrationQuery(
      spec = spec,
      sqlFile = spec.file,
      rowCount = reference.rows.size,
      rowCounts = measured.map(_.result.rows.size),
      warmupMs = warmups.map(_.elapsedMs),
      warmupRowCounts = warmups.map(_.result.rows.size),
      measuredMs = measured.map(_.elapsedMs),
      comparisons = comparisons,
      orderedComparisons = orderedComparisons,
      digest = digest
    )
  }

  private def collectFailures(calibrations: Vector[CalibrationQuery]): Vector[String] =
    calibrations.flatMap { query =>
      val equivalenceFailures = query.comparisons.collect {
        case result if !result.isInstanceOf[ComparisonResult.Equivalent] =>
          s"${query.spec.id}: result mismatch: ${describeComparison(result)}"
      }
      val orderedFailures =
        if (query.spec.hasLimit)
          query.orderedComparisons.collect {
            case result if !result.isInstanceOf[ComparisonResult.Equivalent] =>
              s"${query.spec.id}: LIMIT order is not deterministic: ${describeComparison(result)}"
          }
        else Vector.empty
      val rowCountFailures =
        if (query.stableRowCounts) Vector.empty
        else
          Vector(
            s"${query.spec.id}: unstable row counts across repetitions: ${query.rowCounts.mkString(", ")}"
          )
      equivalenceFailures ++ orderedFailures ++ rowCountFailures
    }

  private def renderMarkdown(
      config: Config,
      trinoVersion: String,
      startedAt: Instant,
      calibrations: Vector[CalibrationQuery],
      d7: Stage6Estimate,
      maxRepetitions: Int
  ): String = {
    val builder = new StringBuilder
    val power = envOrUnavailable("POWER_SOURCE")
    val thermal = envOrUnavailable("THERMAL")
    val gitCommit = envOrUnavailable("GIT_COMMIT")
    val battery = power.toLowerCase.contains("battery")

    builder.append("# JDBC calibration on bench_base\n\n")
    builder.append(s"- Generated: ${startedAt.toString}\n")
    builder.append(s"- Git commit: $gitCommit\n")
    builder.append(s"- Workload: `${config.workloadDir}`\n")
    builder.append(s"- JDBC URL: `${config.jdbcUrl}`\n")
    builder.append(s"- Trino: $trinoVersion; Java: ${System.getProperty("java.version")}\n")
    builder.append(s"- Warm-ups per query: ${config.warmups} (discarded)\n")
    builder.append(s"- Measured repetitions per query: ${config.repetitions}\n")
    builder.append(f"- Relative tolerance: ${config.tolerance}%.1e\n")
    builder.append(s"- Power source: $power\n")
    builder.append(s"- Thermal: $thermal\n")
    if (battery)
      builder.append("- **Timing suspect: the run used battery power (ARCHITECTURE §11.4).**\n")
    builder.append("\n")

    builder.append("## Per-query results\n\n")
    builder.append(
      "| Query | Rows | Min ms | Median ms | p95 ms | Max ms | Equivalence | Ordered (LIMIT) |\n"
    )
    builder.append("|---|---:|---:|---:|---:|---:|---|---|\n")
    calibrations.foreach { query =>
      val stats = query.stats
      val equivalence =
        if (query.comparisons.isEmpty) "no comparison"
        else if (query.equivalent) s"${query.comparisons.size}/${query.comparisons.size} equivalent"
        else
          s"FAILED: ${describeComparison(query.comparisons.collectFirst {
              case result if !result.isInstanceOf[ComparisonResult.Equivalent] => result
            }.get)}"
      val ordered =
        if (!query.spec.hasLimit) "-"
        else if (query.orderedComparisons.isEmpty) "no comparison"
        else if (query.orderedDeterministic)
          s"${query.orderedComparisons.size}/${query.orderedComparisons.size} identical"
        else
          s"FAILED: ${describeComparison(query.orderedComparisons.collectFirst {
              case result if !result.isInstanceOf[ComparisonResult.Equivalent] => result
            }.get)}"
      builder.append(
        f"| ${query.spec.id} | ${query.rowCount} | ${stats.minMs}%.1f | ${stats.medianMs}%.1f | ${stats.p95Ms}%.1f | ${stats.maxMs}%.1f | $equivalence | $ordered |\n"
      )
    }
    builder.append("\n")

    builder.append("## Raw repetitions (ms)\n\n")
    calibrations.foreach { query =>
      builder.append(
        s"- ${query.spec.id}: warm-up ${formatList(query.warmupMs)}; measured ${formatList(query.measuredMs)}\n"
      )
    }
    builder.append("\n")

    builder.append("## Digests\n\n")
    calibrations.foreach { query =>
      builder.append(s"- ${query.spec.id}: ${query.digest.getOrElse("unavailable")}\n")
    }
    builder.append("\n")

    builder.append("## Q3 LIMIT determinism\n\n")
    calibrations.find(_.spec.id == "q03") match {
      case None => builder.append("- q03 is missing from the workload\n\n")
      case Some(query) =>
        builder.append(
          s"- hasLimit=${query.spec.hasLimit}, orderIsTotal=${query.spec.orderIsTotal}, rows=${query.rowCount}\n"
        )
        builder.append(
          s"- ordered comparisons: ${countEquivalent(query.orderedComparisons)}/${query.orderedComparisons.size} equivalent\n"
        )
        builder.append(
          s"- verdict: ${if (query.spec.hasLimit && query.spec.orderIsTotal && query.orderedDeterministic) "deterministic"
            else "NOT deterministic or not checkable"}\n\n"
        )
    }

    builder.append("## Stage 6 estimate\n\n")
    builder.append(
      s"- D7 assumption: 1 warm-up pass on bench_opt + $D7MeasuredRepetitions measured repetitions x 2 variants x ${d7.queryCount} queries\n"
    )
    builder.append(
      s"- Warm-up executions: ${d7.warmupExecutions}; measured executions: ${d7.measuredExecutions}\n"
    )
    builder.append(f"- Sum of per-query p95: ${d7.sumP95Ms}%.1f ms\n")
    builder.append(
      f"- Estimated stage 6: ${d7.estimatedSeconds}%.1f s of ${d7.budgetMs / 1000.0}%.0f s\n"
    )
    builder.append(s"- Fits: ${d7.fits}\n")
    builder.append(s"- Max measured repetitions that fit at this p95: $maxRepetitions\n")
    if (!d7.fits) {
      builder.append(
        s"- **Budget exceeded.** The largest measured-repetition count that fits is $maxRepetitions. " +
          "If it is below 1, propose a budget change in PLAN and ARCHITECTURE §10.6.\n"
      )
    }
    builder.append("\n")

    builder.append("## Notes\n\n")
    builder.append(
      "- Elapsed time is wall clock around statement execution plus full result fetch.\n"
    )
    builder.append(
      "- p95 is nearest-rank; with few repetitions it equals the maximum and is intentionally conservative.\n"
    )
    builder.append(
      "- The estimate prices every base and optimized execution at the base p95. It is a calibration proxy, not a promise.\n"
    )

    builder.result()
  }

  private def renderCsv(calibrations: Vector[CalibrationQuery]): String = {
    val builder = new StringBuilder("query,kind,repetition,elapsed_ms,row_count\n")
    calibrations.foreach { query =>
      query.warmupMs.zipWithIndex.foreach { case (elapsed, index) =>
        builder.append(
          s"${query.spec.id},warmup,${index + 1},${formatNumber(elapsed)},${query.warmupRowCounts.lift(index).getOrElse(0)}\n"
        )
      }
      query.measuredMs.zipWithIndex.foreach { case (elapsed, index) =>
        builder.append(
          s"${query.spec.id},measured,${index + 1},${formatNumber(elapsed)},${query.rowCounts.lift(index).getOrElse(0)}\n"
        )
      }
    }
    builder.result()
  }

  private def connect(config: Config): Connection = {
    Class.forName("io.trino.jdbc.TrinoDriver")
    val properties = new Properties()
    properties.setProperty("user", config.user)
    properties.setProperty("source", "lakeindex-calibration")
    DriverManager.setLoginTimeout(30)
    DriverManager.getConnection(config.jdbcUrl, properties)
  }

  private def queryVersion(executor: TrinoJdbcExecutor): String =
    try
      executor
        .execute("SELECT version()")
        .result
        .rows
        .headOption
        .flatMap(_.headOption)
        .collect { case CellValue.Text(value) => value }
        .getOrElse("unavailable")
    catch {
      case NonFatal(_) => "unavailable"
    }

  private def countEquivalent(results: Vector[ComparisonResult]): Int =
    results.count(_.isInstanceOf[ComparisonResult.Equivalent])

  private def describeComparison(result: ComparisonResult): String =
    result match {
      case ComparisonResult.Equivalent(rowCount, digest) =>
        s"equivalent ($rowCount rows, digest ${digest.take(12)}...)"
      case ComparisonResult.Invalid(InvalidReason.LimitWithoutTotalOrder) =>
        "invalid comparison: LIMIT without a total order"
      case ComparisonResult.Invalid(InvalidReason.InvalidTolerance(value)) =>
        s"invalid tolerance $value"
      case ComparisonResult.RowCountMismatch(expected, actual) =>
        s"row count $expected != $actual"
      case ComparisonResult.SchemaMismatch(expected, actual) =>
        s"schema mismatch: ${expected.map(_.name).mkString(",")} != ${actual.map(_.name).mkString(",")}"
      case ComparisonResult.MalformedResult(side, message) =>
        s"malformed $side result: $message"
      case ComparisonResult.ValueMismatch(row, column, expected, actual, detail) =>
        s"row $row column $column: $detail (expected $expected, actual $actual)"
    }

  private def formatList(values: Vector[Double]): String =
    if (values.isEmpty) "none" else values.map(value => f"$value%.1f").mkString(", ")

  private def formatNumber(value: Double): String =
    java.math.BigDecimal.valueOf(value).setScale(3, java.math.RoundingMode.HALF_UP).toPlainString

  private def envOrUnavailable(name: String): String =
    sys.env.get(name).map(_.trim).filter(_.nonEmpty).getOrElse("unavailable")

  private def describeError(error: Throwable): String =
    Option(error.getMessage).map(_.trim).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)

  private val usage: String =
    s"""Usage: TrinoJdbcCalibration [options]
       |
       |  --workload <dir>     Workload directory (default: $DefaultWorkloadDir)
       |  --jdbc-url <url>     JDBC URL (default: $DefaultJdbcUrl)
       |  --user <name>        JDBC user (default: $DefaultUser)
       |  --warmups <n>        Discarded warm-up executions per query (default: 1)
       |  --repetitions <n>    Measured repetitions per query (default: 3, minimum 1)
       |  --output <dir>       Output directory (default: $DefaultOutputDir)
       |  --tolerance <value>  Relative tolerance for floating columns (default: 1e-9)
       |  --help               Print this help
       |""".stripMargin

  private def parse(args: Array[String]): Either[String, Config] = {
    val defaults = Config(
      workloadDir = DefaultWorkloadDir,
      jdbcUrl = DefaultJdbcUrl,
      user = DefaultUser,
      warmups = 1,
      repetitions = 3,
      outputDir = DefaultOutputDir,
      tolerance = ResultComparator.DefaultRelativeTolerance
    )

    def loop(remaining: List[String], config: Config): Either[String, Config] =
      remaining match {
        case Nil => Right(config)
        case "--workload" :: value :: tail =>
          loop(tail, config.copy(workloadDir = Paths.get(value)))
        case "--jdbc-url" :: value :: tail =>
          loop(tail, config.copy(jdbcUrl = value))
        case "--user" :: value :: tail =>
          loop(tail, config.copy(user = value))
        case "--warmups" :: value :: tail =>
          value.toIntOption match {
            case Some(number) if number >= 0 => loop(tail, config.copy(warmups = number))
            case _ => Left(s"--warmups expects a non-negative integer, got '$value'")
          }
        case "--repetitions" :: value :: tail =>
          value.toIntOption match {
            case Some(number) if number >= 1 => loop(tail, config.copy(repetitions = number))
            case _ => Left(s"--repetitions expects an integer >= 1, got '$value'")
          }
        case "--output" :: value :: tail =>
          loop(tail, config.copy(outputDir = Paths.get(value)))
        case "--tolerance" :: value :: tail =>
          value.toDoubleOption match {
            case Some(number) if number >= 0.0 && java.lang.Double.isFinite(number) =>
              loop(tail, config.copy(tolerance = number))
            case _ => Left(s"--tolerance expects a finite non-negative number, got '$value'")
          }
        case option :: _ => Left(s"unknown option '$option'")
      }

    loop(args.toList, defaults)
  }
}
