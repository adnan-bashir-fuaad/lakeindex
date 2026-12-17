// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.report

object ReportWriter {

  def render(report: BenchmarkReport, format: ReportFormat): String =
    format match {
      case ReportFormat.Json     => JsonReportWriter.write(report)
      case ReportFormat.Csv      => CsvReportWriter.write(report)
      case ReportFormat.Markdown => MarkdownReportWriter.write(report)
    }
}

private[report] object ReportFormatting {

  /** Stable decimal rendering; `1e-9` becomes `0.000000001`, never `0`. */
  def number(value: Double): String =
    if (value.isNaN || value.isInfinite) "unavailable"
    else if (value == 0.0) "0"
    else java.math.BigDecimal.valueOf(value).stripTrailingZeros.toPlainString

  def metric(metric: Metric): String =
    metric match {
      case Metric.Measured(value, unit) => s"${number(value)} $unit"
      case Metric.Unavailable(reason)   => s"unavailable ($reason)"
    }

  def optional(value: Option[String]): String =
    value.filter(_.nonEmpty).getOrElse("unavailable")

  def status(value: RunStatus): String =
    value match {
      case RunStatus.Completed => "completed"
      case RunStatus.Partial   => "partial"
      case RunStatus.TimedOut  => "timedOut"
      case RunStatus.Failed    => "failed"
    }

  def equivalence(value: EquivalenceStatus): String =
    value match {
      case EquivalenceStatus.Equivalent    => "equivalent"
      case EquivalenceStatus.NotEquivalent => "notEquivalent"
      case EquivalenceStatus.Invalid       => "invalid"
      case EquivalenceStatus.NotRun        => "notRun"
    }

  def sortedPairs(values: Map[String, String]): Vector[(String, String)] =
    values.toVector.sortBy(_._1)

  def sortedQueries(queries: Vector[QueryReport]): Vector[QueryReport] =
    queries.sortBy(query => (query.query, query.variant, query.repetition))
}
