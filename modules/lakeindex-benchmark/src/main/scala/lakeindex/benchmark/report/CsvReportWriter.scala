// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.report

import scala.collection.mutable.Builder

/** Long-form CSV: one row per report field.
  *
  * Unavailable metrics have `status=unavailable`, an empty value and the reason in the last column.
  */
object CsvReportWriter {

  private val Header =
    Vector("section", "group", "field", "value", "unit", "status", "reason")

  def write(report: BenchmarkReport): String = {
    val rows = Vector.newBuilder[Vector[String]]
    rows += Header
    appendRun(rows, report)
    appendBuild(rows, report)
    appendHost(rows, report)
    appendDataset(rows, report)
    appendPolicy(rows, report)
    appendEquivalence(rows, report)
    appendQueries(rows, report)
    appendTables(rows, report)
    appendRewrites(rows, report)
    appendAggregates(rows, report)
    appendStages(rows, report)
    appendWarnings(rows, report)

    rows.result().map(row => row.map(csvField).mkString(",")).mkString("\n") + "\n"
  }

  private def appendRun(
      rows: Builder[Vector[String], Vector[Vector[String]]],
      report: BenchmarkReport
  ): Unit = {
    rows += valueRow("run", "run", "status", ReportFormatting.status(report.status))
    rows += valueRow("run", "run", "generated_at", report.generatedAt)
  }

  private def appendBuild(
      rows: Builder[Vector[String], Vector[Vector[String]]],
      report: BenchmarkReport
  ): Unit = {
    rows += valueRow("build", "git", "commit", ReportFormatting.optional(report.build.gitCommit))
    ReportFormatting.sortedPairs(report.build.dependencyVersions).foreach { case (name, version) =>
      rows += valueRow("build", "dependency", name, version)
    }
  }

  private def appendHost(
      rows: Builder[Vector[String], Vector[Vector[String]]],
      report: BenchmarkReport
  ): Unit = {
    rows += valueRow("host", "host", "os", report.host.os)
    rows += valueRow("host", "host", "chip", report.host.chip)
    rows += metricRow("host", "host", "memory_bytes", report.host.memoryBytes)
    rows += metricRow(
      "host",
      "host",
      "container_vm_memory_bytes",
      report.host.containerVmMemoryBytes
    )
    rows += valueRow(
      "host",
      "host",
      "power_source_at_start",
      ReportFormatting.optional(report.host.powerSourceAtStart)
    )
    rows += valueRow(
      "host",
      "host",
      "power_source_at_end",
      ReportFormatting.optional(report.host.powerSourceAtEnd)
    )
    rows += valueRow(
      "host",
      "host",
      "thermal_state_at_start",
      ReportFormatting.optional(report.host.thermalStateAtStart)
    )
    rows += valueRow(
      "host",
      "host",
      "thermal_state_at_end",
      ReportFormatting.optional(report.host.thermalStateAtEnd)
    )
  }

  private def appendDataset(
      rows: Builder[Vector[String], Vector[Vector[String]]],
      report: BenchmarkReport
  ): Unit = {
    rows += valueRow("dataset", "dataset", "identity", report.dataset.identity)
    val tables = (
      report.dataset.tableUuids.keySet ++
        report.dataset.baselineSnapshotIds.keySet ++
        report.dataset.optimizedSnapshotIds.keySet
    ).toVector.sorted

    tables.foreach { table =>
      rows += valueRow(
        "dataset",
        table,
        "table_uuid",
        report.dataset.tableUuids.getOrElse(table, "unavailable")
      )
      rows += valueRow(
        "dataset",
        table,
        "baseline_snapshot_id",
        report.dataset.baselineSnapshotIds.getOrElse(table, "unavailable")
      )
      rows += valueRow(
        "dataset",
        table,
        "optimized_snapshot_id",
        report.dataset.optimizedSnapshotIds.getOrElse(table, "unavailable")
      )
    }
  }

  private def appendPolicy(
      rows: Builder[Vector[String], Vector[Vector[String]]],
      report: BenchmarkReport
  ): Unit = {
    rows += valueRow("policy", report.policy.name, "name", report.policy.name)
    rows += metricRow(
      "policy",
      report.policy.name,
      "target_file_size_bytes",
      Metric.measured(report.policy.targetFileSizeBytes.toDouble, "bytes")
    )
  }

  private def appendEquivalence(
      rows: Builder[Vector[String], Vector[Vector[String]]],
      report: BenchmarkReport
  ): Unit = {
    val equivalence = report.equivalence
    rows += valueRow(
      "equivalence",
      "all",
      "status",
      ReportFormatting.equivalence(equivalence.status)
    )
    rows += metricRow(
      "equivalence",
      "all",
      "tolerance",
      Metric.measured(equivalence.tolerance, "ratio")
    )
    rows += valueRow(
      "equivalence",
      "all",
      "digest",
      equivalence.digest.filter(_.nonEmpty).getOrElse("unavailable")
    )
    equivalence.details.zipWithIndex.foreach { case (detail, index) =>
      rows += valueRow("equivalence", "all", s"detail_${index + 1}", detail)
    }
  }

  private def appendQueries(
      rows: Builder[Vector[String], Vector[Vector[String]]],
      report: BenchmarkReport
  ): Unit =
    ReportFormatting.sortedQueries(report.queries).foreach { query =>
      val group = s"${query.query}/${query.variant}/${query.repetition}"
      rows += metricRow("query", group, "elapsed_ms", query.elapsedMs)
      rows += metricRow("query", group, "cpu_ms", query.cpuMs)
      rows += metricRow("query", group, "physical_input_bytes", query.physicalInputBytes)
      rows += metricRow("query", group, "processed_input_bytes", query.processedInputBytes)
      rows += metricRow("query", group, "physical_input_rows", query.physicalInputRows)
      rows += metricRow("query", group, "processed_input_rows", query.processedInputRows)
      rows += metricRow("query", group, "planning_ms", query.planningMs)
      rows += metricRow("query", group, "queue_ms", query.queueMs)
    }

  private def appendTables(
      rows: Builder[Vector[String], Vector[Vector[String]]],
      report: BenchmarkReport
  ): Unit =
    report.tables.sortBy(_.table).foreach { table =>
      rows += metricRow("table", table.table, "before_file_count", table.beforeFileCount)
      rows += metricRow("table", table.table, "after_file_count", table.afterFileCount)
      rows += metricRow("table", table.table, "before_bytes", table.beforeBytes)
      rows += metricRow("table", table.table, "after_bytes", table.afterBytes)
      rows += metricRow("table", table.table, "before_row_groups", table.beforeRowGroups)
      rows += metricRow("table", table.table, "after_row_groups", table.afterRowGroups)
    }

  private def appendRewrites(
      rows: Builder[Vector[String], Vector[Vector[String]]],
      report: BenchmarkReport
  ): Unit =
    report.rewrites.sortBy(_.table).foreach { rewrite =>
      rows += metricRow("rewrite", rewrite.table, "bytes", rewrite.bytes)
      rows += metricRow("rewrite", rewrite.table, "duration_ms", rewrite.durationMs)
      rows += metricRow("rewrite", rewrite.table, "output_file_count", rewrite.outputFileCount)
    }

  private def appendAggregates(
      rows: Builder[Vector[String], Vector[Vector[String]]],
      report: BenchmarkReport
  ): Unit = {
    rows += metricRow(
      "aggregate",
      "all",
      "bytes_read_reduction",
      report.aggregates.bytesReadReduction
    )
    rows += metricRow("aggregate", "all", "latency_ratio", report.aggregates.latencyRatio)
  }

  private def appendStages(
      rows: Builder[Vector[String], Vector[Vector[String]]],
      report: BenchmarkReport
  ): Unit =
    report.stages.foreach { stage =>
      rows += metricRow("stage", stage.stage, "planned_ms", stage.plannedMs)
      rows += metricRow("stage", stage.stage, "elapsed_ms", stage.elapsedMs)
      rows += metricRow("stage", stage.stage, "overrun_ms", stage.overrunMs)
      rows += metricRow(
        "stage",
        stage.stage,
        "contingency_consumed_ms",
        stage.contingencyConsumedMs
      )
      rows += metricRow(
        "stage",
        stage.stage,
        "contingency_remaining_ms",
        stage.contingencyRemainingMs
      )
      rows += valueRow(
        "stage",
        stage.stage,
        "exceeded_contingency",
        stage.exceededContingency.toString
      )
      rows += valueRow("stage", stage.stage, "completed", stage.completed.toString)
    }

  private def appendWarnings(
      rows: Builder[Vector[String], Vector[Vector[String]]],
      report: BenchmarkReport
  ): Unit = {
    rows += valueRow(
      "warning",
      "warnings",
      "reduced_repetitions",
      report.warnings.reducedRepetitions.toString
    )
    rows += valueRow(
      "warning",
      "warnings",
      "suspect_thermal_state",
      report.warnings.suspectThermalState.toString
    )
    rows += valueRow("warning", "warnings", "timeout", report.warnings.timeout.toString)
    report.warnings.notes.zipWithIndex.foreach { case (note, index) =>
      rows += valueRow("warning", "warnings", s"note_${index + 1}", note)
    }
  }

  private def metricRow(
      section: String,
      group: String,
      field: String,
      metric: Metric
  ): Vector[String] =
    metric match {
      case Metric.Measured(value, unit) =>
        Vector(section, group, field, ReportFormatting.number(value), unit, "measured", "")
      case Metric.Unavailable(reason) =>
        Vector(section, group, field, "", "", "unavailable", reason)
    }

  private def valueRow(
      section: String,
      group: String,
      field: String,
      value: String
  ): Vector[String] =
    Vector(section, group, field, value, "", "measured", "")

  private def csvField(value: String): String =
    if (
      value.exists(character =>
        character == ',' || character == '"' || character == '\n' || character == '\r'
      )
    )
      "\"" + value.replace("\"", "\"\"") + "\""
    else value
}
