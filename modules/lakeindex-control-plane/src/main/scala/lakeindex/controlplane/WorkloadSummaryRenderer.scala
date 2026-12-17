// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}

import lakeindex.workload._

/** Text and JSON views of an aggregated workload.
  *
  * Both render only `redactedSql`. Engine metrics are printed as `unavailable` when no observation
  * supplied them; they are never derived from SQL text.
  */
object WorkloadSummaryRenderer {

  private val mapper = new ObjectMapper()

  def text(summary: WorkloadSummary): String = {
    val builder = new StringBuilder
    builder.append("Workload summary\n")
    builder.append(s"  executions: ${summary.totalExecutions}\n")
    builder.append(s"  distinct fingerprints: ${summary.distinctFingerprints}\n")
    builder.append(s"  classified: ${summary.classifiedExecutions}\n")
    builder.append(s"  unclassified: ${summary.unclassifiedExecutions}\n")
    builder.append(s"  high-use threshold (executions): ${summary.highUseMinQueries}\n")
    builder.append("  engine statistics (present-value totals):\n")
    renderMetrics(builder, summary.stats, "    ")

    builder.append(
      s"\nHigh-use filter columns (observed in at least ${summary.highUseMinQueries} executions):\n"
    )
    if (summary.highUseFilterColumns.isEmpty) builder.append("  (none)\n")
    else summary.highUseFilterColumns.foreach(column => renderColumn(builder, "  ", column))

    builder.append("\nFilter columns by frequency:\n")
    if (summary.filterColumns.isEmpty) builder.append("  (none)\n")
    else summary.filterColumns.foreach(column => renderColumn(builder, "  ", column))

    builder.append("\nFingerprints:\n")
    if (summary.fingerprints.isEmpty) builder.append("  (none)\n")
    else
      summary.fingerprints.foreach { fingerprint =>
        builder.append(s"  ${fingerprint.fingerprint.value}\n")
        builder.append(
          s"    executions=${fingerprint.executionCount} success=${fingerprint.successCount} " +
            s"failure=${fingerprint.failureCount}\n"
        )
        builder.append(s"    tables=${fingerprint.tables.mkString("[", ", ", "]")}\n")
        fingerprint.classification match {
          case QueryClassification.Unclassified(reason) =>
            builder.append(s"    unclassified: $reason\n")
          case _: QueryClassification.Classified => ()
        }
        builder.append(
          s"    filters=${fingerprint.filterColumns.map(renderColumnInline).mkString("[", ", ", "]")}\n"
        )
        builder.append(
          s"    join-keys=${fingerprint.joinKeys.map(renderJoinKey).mkString("[", ", ", "]")}\n"
        )
        builder.append(s"    redacted=${fingerprint.redactedSql}\n")
        renderMetrics(builder, fingerprint.stats, "    ")
      }

    builder.toString()
  }

  def json(summary: WorkloadSummary): String = {
    val root = mapper.createObjectNode()
    root.put("totalExecutions", summary.totalExecutions)
    root.put("distinctFingerprints", summary.distinctFingerprints)
    root.put("classifiedExecutions", summary.classifiedExecutions)
    root.put("unclassifiedExecutions", summary.unclassifiedExecutions)
    root.put("highUseMinQueries", summary.highUseMinQueries)

    root.set[ObjectNode]("stats", metricsNode(summary.stats))
    root.set[ArrayNode]("filterColumns", columnsNode(summary.filterColumns))
    root.set[ArrayNode]("highUseFilterColumns", columnsNode(summary.highUseFilterColumns))

    val fingerprints = mapper.createArrayNode()
    summary.fingerprints.foreach { fingerprint =>
      val node = mapper.createObjectNode()
      node.put("fingerprint", fingerprint.fingerprint.value)
      node.put("executions", fingerprint.executionCount)
      node.put("success", fingerprint.successCount)
      node.put("failure", fingerprint.failureCount)
      node.set[ArrayNode]("tables", strings(fingerprint.tables))
      fingerprint.classification match {
        case QueryClassification.Classified(_) =>
          node.put("classification", "classified")
        case QueryClassification.Unclassified(reason) =>
          node.put("classification", "unclassified")
          node.put("reason", reason)
      }
      node.set[ArrayNode]("filterColumns", columnsNode(fingerprint.filterColumns))
      node.set[ArrayNode]("projectionColumns", columnsNode(fingerprint.projectionColumns))
      node.set[ArrayNode]("joinKeys", joinKeysNode(fingerprint.joinKeys))
      node.set[ArrayNode]("joinColumns", columnsNode(fingerprint.joinColumns))
      node.set[ArrayNode]("aggregationColumns", columnsNode(fingerprint.aggregationColumns))
      node.set[ArrayNode]("groupByColumns", columnsNode(fingerprint.groupByColumns))
      node.put("redactedSql", fingerprint.redactedSql)
      node.set[ObjectNode]("stats", metricsNode(fingerprint.stats))
      fingerprints.add(node)
    }
    root.set[ArrayNode]("fingerprints", fingerprints)

    mapper.writerWithDefaultPrettyPrinter().writeValueAsString(root)
  }

  private def renderMetrics(
      builder: StringBuilder,
      stats: AggregatedEngineStats,
      indent: String
  ): Unit = {
    def line(name: String, metric: Option[MetricSummary]): Unit =
      builder.append(
        s"$indent$name: ${metric.map(renderMetric).getOrElse("unavailable")}\n"
      )
    builder.append(s"${indent}executions: ${stats.executions}\n")
    line("elapsedMillis", stats.elapsedMillis)
    line("cpuMillis", stats.cpuMillis)
    line("physicalInputBytes", stats.physicalInputBytes)
    line("physicalInputRows", stats.physicalInputRows)
    line("processedInputBytes", stats.processedInputBytes)
    line("processedInputRows", stats.processedInputRows)
    line("outputBytes", stats.outputBytes)
    line("outputRows", stats.outputRows)
    line("peakMemoryBytes", stats.peakMemoryBytes)
  }

  private def renderMetric(metric: MetricSummary): String =
    s"total=${metric.total} min=${metric.min} max=${metric.max} samples=${metric.samples}"

  private def renderColumn(builder: StringBuilder, indent: String, column: ColumnFrequency): Unit =
    builder.append(s"$indent${renderColumnInline(column)}\n")

  private def renderColumnInline(column: ColumnFrequency): String = {
    val operators =
      if (column.operators.isEmpty) ""
      else s" operators=[${column.operators.mkString(", ")}]"
    val classes =
      if (column.literalClasses.isEmpty) ""
      else s" literal-classes=[${column.literalClasses.mkString(", ")}]"
    s"${column.display}: executions=${column.executions}$operators$classes"
  }

  private def metricsNode(stats: AggregatedEngineStats): ObjectNode = {
    val node = mapper.createObjectNode()
    node.put("executions", stats.executions)
    def metric(name: String, value: Option[MetricSummary]): Unit =
      value match {
        case Some(summary) =>
          val metricNode = mapper.createObjectNode()
          metricNode.put("total", summary.total)
          metricNode.put("min", summary.min)
          metricNode.put("max", summary.max)
          metricNode.put("samples", summary.samples)
          node.set[ObjectNode](name, metricNode)
        case None =>
          node.putNull(name)
      }
    metric("elapsedMillis", stats.elapsedMillis)
    metric("cpuMillis", stats.cpuMillis)
    metric("physicalInputBytes", stats.physicalInputBytes)
    metric("physicalInputRows", stats.physicalInputRows)
    metric("processedInputBytes", stats.processedInputBytes)
    metric("processedInputRows", stats.processedInputRows)
    metric("outputBytes", stats.outputBytes)
    metric("outputRows", stats.outputRows)
    metric("peakMemoryBytes", stats.peakMemoryBytes)
    node
  }

  private def renderJoinKey(key: JoinKey): String =
    s"${key.left.display}=${key.right.display}"

  private def joinKeysNode(keys: Vector[JoinKey]): ArrayNode = {
    val array = mapper.createArrayNode()
    keys.foreach { key =>
      val node = mapper.createObjectNode()
      node.set[ObjectNode]("left", columnNode(key.left))
      node.set[ObjectNode]("right", columnNode(key.right))
      array.add(node)
    }
    array
  }

  private def columnNode(column: ColumnRef): ObjectNode = {
    val node = mapper.createObjectNode()
    node.put("column", column.name)
    column.table match {
      case Some(table) => node.put("table", table)
      case None        => node.putNull("table")
    }
    node
  }

  private def columnsNode(columns: Vector[ColumnFrequency]): ArrayNode = {
    val array = mapper.createArrayNode()
    columns.foreach { column =>
      val node = mapper.createObjectNode()
      node.put("column", column.column.name)
      column.column.table match {
        case Some(table) => node.put("table", table)
        case None        => node.putNull("table")
      }
      node.put("executions", column.executions)
      node.set[ArrayNode]("operators", strings(column.operators))
      node.set[ArrayNode]("literalClasses", strings(column.literalClasses))
      array.add(node)
    }
    array
  }

  private def strings(values: Vector[String]): ArrayNode = {
    val array = mapper.createArrayNode()
    values.foreach(array.add)
    array
  }
}
