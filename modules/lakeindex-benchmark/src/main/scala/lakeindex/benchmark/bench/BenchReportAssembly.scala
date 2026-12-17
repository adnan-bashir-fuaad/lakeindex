// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import lakeindex.benchmark.{CalibrationStats, ComparisonResult, InvalidReason, StageOutcome}
import lakeindex.benchmark.report._

/** Pure assembly of a [[BenchmarkReport]] from a run snapshot (ARCHITECTURE §10.8).
  *
  * Every partial state maps to an honest report: unmeasured stages and metrics are explicitly
  * `unavailable` with a reason, the equivalence gate is evaluated before any aggregate, and the run
  * status reflects the hard gate rather than merely whether a stage produced output.
  */
object BenchReportAssembly {

  def assemble(snapshot: RunSnapshot, generatedAt: String): BenchmarkReport = {
    val equivalence = equivalenceReport(snapshot)
    BenchmarkReport(
      generatedAt = generatedAt,
      build = BuildReport(
        gitCommit = snapshot.gitCommit,
        dependencyVersions = snapshot.dependencyVersions
      ),
      host = HostReport(
        os = snapshot.hostOs,
        chip = snapshot.hostChip,
        memoryBytes = optionalMetric(
          snapshot.hostMemoryBytes.map(_.toDouble),
          "bytes",
          "host memory not captured"
        ),
        containerVmMemoryBytes = optionalMetric(
          snapshot.containerVmMemoryBytes.map(_.toDouble),
          "bytes",
          "container VM memory not captured"
        ),
        powerSourceAtStart = snapshot.hostStateStart.power.label,
        powerSourceAtEnd = snapshot.hostStateEnd.flatMap(_.power.label),
        thermalStateAtStart = snapshot.hostStateStart.thermal.label,
        thermalStateAtEnd = snapshot.hostStateEnd.flatMap(_.thermal.label)
      ),
      dataset = DatasetReport(
        identity = snapshot.workloadName,
        tableUuids = snapshot.tableUuids,
        baselineSnapshotIds = snapshot.baselineSnapshotIds,
        optimizedSnapshotIds = snapshot.optimizedSnapshotIds
      ),
      policy = PolicyReport(snapshot.policyName, snapshot.targetFileSizeBytes),
      queries = queryReports(snapshot),
      equivalence = equivalence,
      tables = tableReports(snapshot),
      rewrites = rewriteReports(snapshot),
      aggregates = aggregates(snapshot, equivalence.status),
      stages = stageReports(snapshot),
      warnings = warnings(snapshot),
      status = status(snapshot, equivalence.status)
    )
  }

  // --- status ----------------------------------------------------------------

  def status(snapshot: RunSnapshot, equivalenceStatus: EquivalenceStatus): RunStatus =
    if (snapshot.failure.isDefined || snapshot.noOpReason.isDefined) RunStatus.Failed
    else
      equivalenceStatus match {
        case EquivalenceStatus.NotEquivalent | EquivalenceStatus.Invalid => RunStatus.Failed
        case _ if snapshot.timedOut                                      => RunStatus.TimedOut
        case EquivalenceStatus.Equivalent if snapshot.stageOutcomes.size >= StagePlan.stages.size =>
          RunStatus.Completed
        case _ => RunStatus.Partial
      }

  // --- queries ---------------------------------------------------------------

  private def queryReports(snapshot: RunSnapshot): Vector[QueryReport] =
    snapshot.measured.filter(_.repetition > 0).map(queryReport)

  private def queryReport(record: ExecutionRecord): QueryReport = {
    val stats = record.stats
    def stat(value: Option[Double], unit: String, missingReason: String): Metric =
      engineMetric(stats, value, unit, missingReason)
    QueryReport(
      query = record.query,
      variant = record.variant,
      repetition = record.repetition,
      elapsedMs = Metric.measured(record.elapsedMs, "ms"),
      cpuMs = stat(stats.cpuMs, "ms", "trino-jdbc did not report CPU time"),
      physicalInputBytes =
        stat(stats.physicalInputBytes, "bytes", "trino-jdbc did not report physical input bytes"),
      processedInputBytes = stat(
        stats.processedInputBytes,
        "bytes",
        "trino-jdbc did not report processed input bytes"
      ),
      physicalInputRows = stat(
        stats.physicalInputRows,
        "rows",
        "engine telemetry did not report physical input rows"
      ),
      processedInputRows =
        stat(stats.processedInputRows, "rows", "trino-jdbc did not report processed input rows"),
      planningMs = stat(stats.planningMs, "ms", "trino-jdbc did not report planning time"),
      queueMs = stat(stats.queueMs, "ms", "trino-jdbc did not report queue time")
    )
  }

  /** Engine statistics are trusted only when the monitor reported the final query state. */
  private def engineMetric(
      stats: lakeindex.benchmark.jdbc.CapturedStats,
      value: Option[Double],
      unit: String,
      missingReason: String
  ): Metric =
    if (stats.state.isEmpty) Metric.unavailable("no query statistics were captured")
    else if (!stats.state.contains("FINISHED"))
      Metric.unavailable(
        s"query statistics were not finished when captured (state ${stats.state.getOrElse("unknown")})"
      )
    else
      value match {
        case Some(measured) => Metric.measured(measured, unit)
        case None           => Metric.unavailable(missingReason)
      }

  // --- equivalence -----------------------------------------------------------

  def equivalenceStatus(comparisons: Vector[ComparisonRecord]): EquivalenceStatus = {
    def equivalent(record: ComparisonRecord): Boolean =
      record.multiset.isInstanceOf[ComparisonResult.Equivalent] &&
        record.ordered.forall(_.isInstanceOf[ComparisonResult.Equivalent])
    if (comparisons.isEmpty) EquivalenceStatus.NotRun
    else if (comparisons.exists(isInvalid)) EquivalenceStatus.Invalid
    else if (!comparisons.forall(equivalent)) EquivalenceStatus.NotEquivalent
    else EquivalenceStatus.Equivalent
  }

  private def isInvalid(record: ComparisonRecord): Boolean =
    record.multiset.isInstanceOf[ComparisonResult.Invalid] ||
      record.ordered.exists(_.isInstanceOf[ComparisonResult.Invalid])

  private def equivalenceReport(snapshot: RunSnapshot): EquivalenceReport = {
    val status = equivalenceStatus(snapshot.comparisons)
    val details = Vector.newBuilder[String]
    val digest = snapshot.comparisons.iterator
      .map(_.multiset)
      .collectFirst { case ComparisonResult.Equivalent(_, value) => value }

    if (snapshot.comparisons.isEmpty) {
      details += (if (snapshot.timedOut)
                    "equivalence verification did not run before the hard deadline"
                  else "equivalence verification did not run")
    } else {
      details += s"floating columns compare with relative tolerance ${snapshot.tolerance}; other columns exact"
      val orderedQueries = snapshot.comparisons
        .groupBy(_.query)
        .toVector
        .sortBy(_._1)
      orderedQueries.foreach { case (query, records) =>
        val multisetOk =
          records.count(_.multiset.isInstanceOf[ComparisonResult.Equivalent])
        details += s"$query: $multisetOk/${records.size} repetition pair(s) equivalent"
        val ordered = records.flatMap(record => record.ordered.map(record.repetition -> _))
        if (ordered.nonEmpty) {
          val orderedOk = ordered.count(_._2.isInstanceOf[ComparisonResult.Equivalent])
          details += s"$query: $orderedOk/${ordered.size} ordered comparison(s) identical (LIMIT total order)"
        }
        records.foreach { record =>
          if (!record.multiset.isInstanceOf[ComparisonResult.Equivalent])
            details += s"$query repetition ${record.repetition}: ${describeComparison(record.multiset)}"
          record.ordered.foreach { orderedResult =>
            if (!orderedResult.isInstanceOf[ComparisonResult.Equivalent])
              details +=
                s"$query repetition ${record.repetition} (ordered): ${describeComparison(orderedResult)}"
          }
        }
      }
      if (snapshot.timedOut)
        details += "equivalence covers only the repetitions completed before the hard deadline"
    }

    EquivalenceReport(
      status = status,
      tolerance = snapshot.tolerance,
      digest = digest,
      details = details.result()
    )
  }

  private def describeComparison(result: ComparisonResult): String =
    result match {
      case ComparisonResult.Equivalent(rowCount, _) => s"equivalent ($rowCount rows)"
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

  // --- tables and rewrites ---------------------------------------------------

  private def tableReports(snapshot: RunSnapshot): Vector[TableReport] =
    snapshot.tableStats.toVector.sortBy(_._1).map { case (table, stats) =>
      TableReport(
        table = table,
        beforeFileCount = optionalMetric(
          stats.before.map(s => s.fileCount.toDouble),
          "files",
          "table stats not captured"
        ),
        afterFileCount = optionalMetric(
          stats.after.map(s => s.fileCount.toDouble),
          "files",
          "rewrite or copy did not complete"
        ),
        beforeBytes = optionalMetric(
          stats.before.map(s => s.bytes.toDouble),
          "bytes",
          "table stats not captured"
        ),
        afterBytes = optionalMetric(
          stats.after.map(s => s.bytes.toDouble),
          "bytes",
          "rewrite or copy did not complete"
        ),
        beforeRowGroups = optionalMetric(
          stats.before.flatMap(_.rowGroups).map(_.toDouble),
          "rowGroups",
          "row groups not captured"
        ),
        afterRowGroups = optionalMetric(
          stats.after.flatMap(_.rowGroups).map(_.toDouble),
          "rowGroups",
          "row groups not captured"
        )
      )
    }

  private def rewriteReports(snapshot: RunSnapshot): Vector[RewriteReport] =
    snapshot.rewrites.sortBy(_.table).map { outcome =>
      outcome.result match {
        case Right(stats) =>
          RewriteReport(
            table = outcome.table,
            bytes = Metric.measured(stats.bytes.toDouble, "bytes"),
            durationMs = Metric.measured(stats.durationMs.toDouble, "ms"),
            outputFileCount = Metric.measured(stats.outputFileCount.toDouble, "files")
          )
        case Left(reason) =>
          RewriteReport(
            table = outcome.table,
            bytes = Metric.unavailable(reason),
            durationMs = Metric.unavailable(reason),
            outputFileCount = Metric.unavailable(reason)
          )
      }
    }

  // --- aggregates ------------------------------------------------------------

  private def aggregates(snapshot: RunSnapshot, equivalence: EquivalenceStatus): AggregateReport = {
    def allUnavailable(reason: String): AggregateReport =
      AggregateReport(Metric.unavailable(reason), Metric.unavailable(reason))

    if (snapshot.timedOut || snapshot.failure.isDefined || snapshot.noOpReason.isDefined)
      allUnavailable("requires completed baseline and optimized measurements")
    else if (equivalence != EquivalenceStatus.Equivalent)
      allUnavailable("requires equivalent baseline and optimized results")
    else {
      val queries = snapshot.measured.filter(_.repetition > 0).map(_.query).distinct.sorted
      if (queries.isEmpty) allUnavailable("no measured executions were recorded")
      else {
        def median(
            query: String,
            variant: String,
            value: ExecutionRecord => Option[Double]
        ): Option[Double] = {
          val samples = snapshot.measured
            .filter(record =>
              record.repetition > 0 && record.query == query && record.variant == variant
            )
            .flatMap(value)
          if (samples.isEmpty) None
          else Some(CalibrationStats(samples).medianMs)
        }
        def elapsed(record: ExecutionRecord): Option[Double] = Some(record.elapsedMs)
        def physicalBytes(record: ExecutionRecord): Option[Double] =
          if (record.stats.state.contains("FINISHED")) record.stats.physicalInputBytes else None

        def totals(
            value: ExecutionRecord => Option[Double],
            missingReason: String
        ): Either[String, (Double, Double)] = {
          val base = queries.map(query => median(query, Variant.Base.name, value))
          val opt = queries.map(query => median(query, Variant.Opt.name, value))
          if (base.forall(_.isDefined) && opt.forall(_.isDefined)) {
            val baseSum = base.flatten.sum
            val optSum = opt.flatten.sum
            if (baseSum <= 0.0) Left(s"baseline $missingReason total is zero")
            else Right((baseSum, optSum))
          } else Left(s"$missingReason unavailable for at least one query")
        }

        val bytes = totals(physicalBytes, "physical input bytes")
        val latency = totals(elapsed, "elapsed time")
        val bytesMetric = bytes match {
          case Right((baseSum, optSum)) =>
            Metric.measured(1.0 - optSum / baseSum, "ratio")
          case Left(reason) => Metric.unavailable(reason)
        }
        val latencyMetric = latency match {
          case Right((baseSum, optSum)) => Metric.measured(optSum / baseSum, "ratio")
          case Left(reason)             => Metric.unavailable(reason)
        }
        AggregateReport(bytesMetric, latencyMetric)
      }
    }
  }

  // --- stages and warnings ---------------------------------------------------

  private def stageReports(snapshot: RunSnapshot): Vector[StageReport] =
    StagePlan.stages.map { spec =>
      snapshot.stageOutcomes.find(_.stage == spec.name) match {
        case Some(outcome) => completedStage(spec, outcome)
        case None =>
          val reason =
            if (snapshot.timedOut) "stage cancelled at the hard deadline"
            else if (snapshot.failure.isDefined || snapshot.noOpReason.isDefined)
              "stage did not complete"
            else "stage did not run"
          StageReport(
            stage = spec.name,
            plannedMs = ms(spec.planned.toMillis.toDouble),
            elapsedMs = Metric.unavailable(reason),
            overrunMs = Metric.unavailable(reason),
            contingencyConsumedMs = Metric.unavailable(reason),
            contingencyRemainingMs = Metric.unavailable(reason),
            exceededContingency = false,
            completed = false
          )
      }
    }

  private def completedStage(spec: StageSpec, outcome: StageOutcome): StageReport =
    StageReport(
      stage = spec.name,
      plannedMs = ms(outcome.planned.toMillis.toDouble),
      elapsedMs = ms(outcome.elapsed.toMillis.toDouble),
      overrunMs = ms(outcome.overrun.toMillis.toDouble),
      contingencyConsumedMs = ms(outcome.contingencyConsumed.toMillis.toDouble),
      contingencyRemainingMs = ms(outcome.contingencyRemaining.toMillis.toDouble),
      exceededContingency = outcome.exceededContingency,
      completed = true
    )

  private def warnings(snapshot: RunSnapshot): ReportWarnings = {
    val notes = Vector.newBuilder[String]
    notes ++= snapshot.notes
    if (snapshot.timedOut)
      notes += "hard deadline reached; partial report written from completed stages"
    if (snapshot.reducedRepetitions)
      notes +=
        s"repetitions reduced from ${snapshot.configuredRepetitions} to " +
          s"${snapshot.selectedRepetitions} under deadline pressure"
    snapshot.noOpReason.foreach(reason => notes += s"advisor returned no-op: $reason")
    snapshot.failure.foreach(reason => notes += s"run failed: $reason")
    if (hasUnavailableQueryMetric(snapshot))
      notes += "one or more engine metrics are unavailable; the reason is recorded per metric"
    ReportWarnings(
      reducedRepetitions = snapshot.reducedRepetitions,
      suspectThermalState =
        snapshot.hostStateStart.suspect || snapshot.hostStateEnd.exists(_.suspect),
      timeout = snapshot.timedOut,
      notes = notes.result().distinct
    )
  }

  private def hasUnavailableQueryMetric(snapshot: RunSnapshot): Boolean =
    queryReports(snapshot).exists { query =>
      Vector(
        query.cpuMs,
        query.physicalInputBytes,
        query.processedInputBytes,
        query.physicalInputRows,
        query.processedInputRows,
        query.planningMs,
        query.queueMs
      ).exists(_.isInstanceOf[Metric.Unavailable])
    }

  private def ms(value: Double): Metric = Metric.measured(value, "ms")

  private def optionalMetric(
      value: Option[Double],
      unit: String,
      missingReason: String
  ): Metric =
    value match {
      case Some(measured) => Metric.measured(measured, unit)
      case None           => Metric.unavailable(missingReason)
    }
}
