// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.report

/** Human-readable Markdown report with the same sections as the JSON form. */
object MarkdownReportWriter {

  def write(report: BenchmarkReport): String = {
    val builder = new StringBuilder
    builder.append("# LakeIndex benchmark report\n\n")
    builder.append(s"- Generated: ${report.generatedAt}\n")
    builder.append(s"- Status: ${ReportFormatting.status(report.status)}\n")
    builder.append(s"- Git commit: ${ReportFormatting.optional(report.build.gitCommit)}\n")
    builder.append(s"- Dependencies: ${dependencies(report.build.dependencyVersions)}\n\n")

    appendHost(builder, report)
    appendDataset(builder, report)
    appendPolicy(builder, report)
    appendEquivalence(builder, report)
    appendQueries(builder, report)
    appendTables(builder, report)
    appendRewrites(builder, report)
    appendAggregates(builder, report)
    appendStages(builder, report)
    appendWarnings(builder, report)

    builder.result()
  }

  private def appendHost(builder: StringBuilder, report: BenchmarkReport): Unit = {
    builder.append("## Host\n\n")
    appendTable(
      builder,
      Vector("Field", "Value"),
      Vector(
        Vector("OS", report.host.os),
        Vector("Chip", report.host.chip),
        Vector("Memory", ReportFormatting.metric(report.host.memoryBytes)),
        Vector(
          "Container VM memory",
          ReportFormatting.metric(report.host.containerVmMemoryBytes)
        ),
        Vector(
          "Power source at start",
          ReportFormatting.optional(report.host.powerSourceAtStart)
        ),
        Vector(
          "Power source at end",
          ReportFormatting.optional(report.host.powerSourceAtEnd)
        ),
        Vector(
          "Thermal state at start",
          ReportFormatting.optional(report.host.thermalStateAtStart)
        ),
        Vector(
          "Thermal state at end",
          ReportFormatting.optional(report.host.thermalStateAtEnd)
        )
      )
    )
  }

  private def appendDataset(builder: StringBuilder, report: BenchmarkReport): Unit = {
    builder.append("## Dataset\n\n")
    builder.append(s"- Identity: ${report.dataset.identity}\n\n")

    val tables = (
      report.dataset.tableUuids.keySet ++
        report.dataset.baselineSnapshotIds.keySet ++
        report.dataset.optimizedSnapshotIds.keySet
    ).toVector.sorted

    appendTable(
      builder,
      Vector("Table", "Table UUID", "Baseline snapshot", "Optimized snapshot"),
      tables.map { table =>
        Vector(
          table,
          report.dataset.tableUuids.getOrElse(table, "unavailable"),
          report.dataset.baselineSnapshotIds.getOrElse(table, "unavailable"),
          report.dataset.optimizedSnapshotIds.getOrElse(table, "unavailable")
        )
      }
    )
  }

  private def appendPolicy(builder: StringBuilder, report: BenchmarkReport): Unit = {
    builder.append("## Policy\n\n")
    appendTable(
      builder,
      Vector("Field", "Value"),
      Vector(
        Vector("Name", report.policy.name),
        Vector("Target file size", s"${report.policy.targetFileSizeBytes} bytes")
      )
    )
  }

  private def appendEquivalence(builder: StringBuilder, report: BenchmarkReport): Unit = {
    builder.append("## Equivalence\n\n")
    appendTable(
      builder,
      Vector("Field", "Value"),
      Vector(
        Vector("Status", ReportFormatting.equivalence(report.equivalence.status)),
        Vector("Tolerance", ReportFormatting.number(report.equivalence.tolerance)),
        Vector("Digest", report.equivalence.digest.filter(_.nonEmpty).getOrElse("unavailable"))
      )
    )

    if (report.equivalence.details.nonEmpty) {
      report.equivalence.details.foreach { detail =>
        builder.append(s"- $detail\n")
      }
      builder.append("\n")
    }
  }

  private def appendQueries(builder: StringBuilder, report: BenchmarkReport): Unit = {
    builder.append("## Per-query metrics\n\n")
    appendTable(
      builder,
      Vector(
        "Query",
        "Variant",
        "Rep",
        "Elapsed",
        "CPU",
        "Physical bytes",
        "Processed bytes",
        "Physical rows",
        "Processed rows",
        "Planning",
        "Queue"
      ),
      ReportFormatting.sortedQueries(report.queries).map { query =>
        Vector(
          query.query,
          query.variant,
          query.repetition.toString,
          ReportFormatting.metric(query.elapsedMs),
          ReportFormatting.metric(query.cpuMs),
          ReportFormatting.metric(query.physicalInputBytes),
          ReportFormatting.metric(query.processedInputBytes),
          ReportFormatting.metric(query.physicalInputRows),
          ReportFormatting.metric(query.processedInputRows),
          ReportFormatting.metric(query.planningMs),
          ReportFormatting.metric(query.queueMs)
        )
      }
    )
  }

  private def appendTables(builder: StringBuilder, report: BenchmarkReport): Unit = {
    builder.append("## Tables\n\n")
    appendTable(
      builder,
      Vector(
        "Table",
        "Files before",
        "Files after",
        "Bytes before",
        "Bytes after",
        "Row groups before",
        "Row groups after"
      ),
      report.tables.sortBy(_.table).map { table =>
        Vector(
          table.table,
          ReportFormatting.metric(table.beforeFileCount),
          ReportFormatting.metric(table.afterFileCount),
          ReportFormatting.metric(table.beforeBytes),
          ReportFormatting.metric(table.afterBytes),
          ReportFormatting.metric(table.beforeRowGroups),
          ReportFormatting.metric(table.afterRowGroups)
        )
      }
    )
  }

  private def appendRewrites(builder: StringBuilder, report: BenchmarkReport): Unit = {
    builder.append("## Rewrites\n\n")
    appendTable(
      builder,
      Vector("Table", "Bytes", "Duration", "Output files"),
      report.rewrites.sortBy(_.table).map { rewrite =>
        Vector(
          rewrite.table,
          ReportFormatting.metric(rewrite.bytes),
          ReportFormatting.metric(rewrite.durationMs),
          ReportFormatting.metric(rewrite.outputFileCount)
        )
      }
    )
  }

  private def appendAggregates(builder: StringBuilder, report: BenchmarkReport): Unit = {
    builder.append("## Aggregates\n\n")
    appendTable(
      builder,
      Vector("Metric", "Value"),
      Vector(
        Vector(
          "Bytes-read reduction",
          ReportFormatting.metric(report.aggregates.bytesReadReduction)
        ),
        Vector("Latency ratio", ReportFormatting.metric(report.aggregates.latencyRatio))
      )
    )
  }

  private def appendStages(builder: StringBuilder, report: BenchmarkReport): Unit = {
    builder.append("## Stages\n\n")
    appendTable(
      builder,
      Vector(
        "Stage",
        "Planned",
        "Elapsed",
        "Overrun",
        "Contingency consumed",
        "Contingency remaining",
        "Exceeded contingency",
        "Completed"
      ),
      report.stages.map { stage =>
        Vector(
          stage.stage,
          ReportFormatting.metric(stage.plannedMs),
          ReportFormatting.metric(stage.elapsedMs),
          ReportFormatting.metric(stage.overrunMs),
          ReportFormatting.metric(stage.contingencyConsumedMs),
          ReportFormatting.metric(stage.contingencyRemainingMs),
          stage.exceededContingency.toString,
          stage.completed.toString
        )
      }
    )
  }

  private def appendWarnings(builder: StringBuilder, report: BenchmarkReport): Unit = {
    builder.append("## Warnings\n\n")
    appendTable(
      builder,
      Vector("Warning", "Value"),
      Vector(
        Vector("Reduced repetitions", report.warnings.reducedRepetitions.toString),
        Vector("Suspect thermal state", report.warnings.suspectThermalState.toString),
        Vector("Timeout", report.warnings.timeout.toString)
      )
    )

    if (report.warnings.notes.nonEmpty) {
      report.warnings.notes.foreach { note =>
        builder.append(s"- $note\n")
      }
      builder.append("\n")
    }
  }

  private def dependencies(values: Map[String, String]): String = {
    val rendered = ReportFormatting
      .sortedPairs(values)
      .map { case (name, version) => s"$name=$version" }
      .mkString(", ")
    if (rendered.nonEmpty) rendered else "unavailable"
  }

  private def appendTable(
      builder: StringBuilder,
      headers: Vector[String],
      rows: Vector[Vector[String]]
  ): Unit = {
    builder.append("| ").append(headers.map(escapeCell).mkString(" | ")).append(" |\n")
    builder
      .append("| ")
      .append(headers.map(_ => "---").mkString(" | "))
      .append(" |\n")
    rows.foreach { row =>
      builder.append("| ").append(row.map(escapeCell).mkString(" | ")).append(" |\n")
    }
    builder.append("\n")
  }

  private def escapeCell(value: String): String =
    value.replace("|", "\\|").replace("\r", " ").replace("\n", " ")
}
