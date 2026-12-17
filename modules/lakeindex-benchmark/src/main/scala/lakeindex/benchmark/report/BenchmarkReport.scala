// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.report

/** A metric is either measured or explicitly unavailable. `Unavailable` is never rendered as zero
  * or as an empty cell without explanation (ARCHITECTURE §10.5, §10.8).
  */
sealed trait Metric extends Product with Serializable

object Metric {
  final case class Measured(value: Double, unit: String) extends Metric
  final case class Unavailable(reason: String) extends Metric

  def measured(value: Double, unit: String): Metric = Measured(value, unit)
  def unavailable(reason: String): Metric = Unavailable(reason)
}

sealed trait RunStatus extends Product with Serializable

object RunStatus {
  case object Completed extends RunStatus
  case object Partial extends RunStatus
  case object TimedOut extends RunStatus
  case object Failed extends RunStatus
}

sealed trait EquivalenceStatus extends Product with Serializable

object EquivalenceStatus {
  case object Equivalent extends EquivalenceStatus
  case object NotEquivalent extends EquivalenceStatus
  case object Invalid extends EquivalenceStatus
  case object NotRun extends EquivalenceStatus
}

final case class BuildReport(gitCommit: Option[String], dependencyVersions: Map[String, String])

final case class HostReport(
    os: String,
    chip: String,
    memoryBytes: Metric,
    containerVmMemoryBytes: Metric,
    powerSourceAtStart: Option[String],
    powerSourceAtEnd: Option[String],
    thermalStateAtStart: Option[String],
    thermalStateAtEnd: Option[String]
)

final case class DatasetReport(
    identity: String,
    tableUuids: Map[String, String],
    baselineSnapshotIds: Map[String, String],
    optimizedSnapshotIds: Map[String, String]
)

final case class PolicyReport(name: String, targetFileSizeBytes: Long)

final case class QueryReport(
    query: String,
    variant: String,
    repetition: Int,
    elapsedMs: Metric,
    cpuMs: Metric,
    physicalInputBytes: Metric,
    processedInputBytes: Metric,
    physicalInputRows: Metric,
    processedInputRows: Metric,
    planningMs: Metric,
    queueMs: Metric
)

final case class EquivalenceReport(
    status: EquivalenceStatus,
    tolerance: Double,
    digest: Option[String],
    details: Vector[String]
)

final case class TableReport(
    table: String,
    beforeFileCount: Metric,
    afterFileCount: Metric,
    beforeBytes: Metric,
    afterBytes: Metric,
    beforeRowGroups: Metric,
    afterRowGroups: Metric
)

final case class RewriteReport(
    table: String,
    bytes: Metric,
    durationMs: Metric,
    outputFileCount: Metric
)

final case class AggregateReport(bytesReadReduction: Metric, latencyRatio: Metric)

/** One pipeline stage as recorded by the deadline runner (ARCHITECTURE §10.6).
  *
  * `plannedMs` is the allocation from the budget table; an incomplete stage has no elapsed time and
  * reports its metrics as unavailable instead of zero.
  */
final case class StageReport(
    stage: String,
    plannedMs: Metric,
    elapsedMs: Metric,
    overrunMs: Metric,
    contingencyConsumedMs: Metric,
    contingencyRemainingMs: Metric,
    exceededContingency: Boolean,
    completed: Boolean
)

final case class ReportWarnings(
    reducedRepetitions: Boolean,
    suspectThermalState: Boolean,
    timeout: Boolean,
    notes: Vector[String]
)

/** Complete or partial benchmark report (ARCHITECTURE §10.8).
  *
  * `generatedAt` is supplied by the caller from an injectable clock; building a report performs no
  * time lookup of its own.
  */
final case class BenchmarkReport(
    generatedAt: String,
    build: BuildReport,
    host: HostReport,
    dataset: DatasetReport,
    policy: PolicyReport,
    queries: Vector[QueryReport],
    equivalence: EquivalenceReport,
    tables: Vector[TableReport],
    rewrites: Vector[RewriteReport],
    aggregates: AggregateReport,
    stages: Vector[StageReport],
    warnings: ReportWarnings,
    status: RunStatus
)

sealed trait ReportFormat extends Product with Serializable

object ReportFormat {
  case object Json extends ReportFormat
  case object Csv extends ReportFormat
  case object Markdown extends ReportFormat
}
