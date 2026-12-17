// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.report

/** Dependency-free, deterministic JSON rendering of a benchmark report. */
object JsonReportWriter {

  def write(report: BenchmarkReport): String =
    render(reportJson(report), level = 0) + "\n"

  private sealed trait Json

  private object Json {
    final case class Str(value: String) extends Json
    final case class Num(value: Double) extends Json
    final case class Bool(value: Boolean) extends Json
    case object Null extends Json
    final case class Arr(values: Vector[Json]) extends Json
    final case class Obj(fields: Vector[(String, Json)]) extends Json
  }

  private def reportJson(report: BenchmarkReport): Json =
    obj(
      "generatedAt" -> Json.Str(report.generatedAt),
      "status" -> Json.Str(ReportFormatting.status(report.status)),
      "build" -> obj(
        "gitCommit" -> report.build.gitCommit.fold[Json](Json.Null)(Json.Str),
        "dependencyVersions" -> stringMap(report.build.dependencyVersions)
      ),
      "host" -> obj(
        "os" -> Json.Str(report.host.os),
        "chip" -> Json.Str(report.host.chip),
        "memoryBytes" -> metric(report.host.memoryBytes),
        "containerVmMemoryBytes" -> metric(report.host.containerVmMemoryBytes),
        "powerSourceAtStart" -> optionalString(report.host.powerSourceAtStart),
        "powerSourceAtEnd" -> optionalString(report.host.powerSourceAtEnd),
        "thermalStateAtStart" -> optionalString(report.host.thermalStateAtStart),
        "thermalStateAtEnd" -> optionalString(report.host.thermalStateAtEnd)
      ),
      "dataset" -> obj(
        "identity" -> Json.Str(report.dataset.identity),
        "tableUuids" -> stringMap(report.dataset.tableUuids),
        "baselineSnapshotIds" -> stringMap(report.dataset.baselineSnapshotIds),
        "optimizedSnapshotIds" -> stringMap(report.dataset.optimizedSnapshotIds)
      ),
      "policy" -> obj(
        "name" -> Json.Str(report.policy.name),
        "targetFileSizeBytes" -> Json.Num(report.policy.targetFileSizeBytes.toDouble)
      ),
      "equivalence" -> obj(
        "status" -> Json.Str(ReportFormatting.equivalence(report.equivalence.status)),
        "tolerance" -> Json.Num(report.equivalence.tolerance),
        "digest" -> report.equivalence.digest.fold[Json](Json.Null)(Json.Str),
        "details" -> Json.Arr(report.equivalence.details.map(Json.Str))
      ),
      "queries" -> Json.Arr(
        ReportFormatting.sortedQueries(report.queries).map(queryJson)
      ),
      "tables" -> Json.Arr(report.tables.sortBy(_.table).map(tableJson)),
      "rewrites" -> Json.Arr(report.rewrites.sortBy(_.table).map(rewriteJson)),
      "aggregates" -> obj(
        "bytesReadReduction" -> metric(report.aggregates.bytesReadReduction),
        "latencyRatio" -> metric(report.aggregates.latencyRatio)
      ),
      "stages" -> Json.Arr(report.stages.map(stageJson)),
      "warnings" -> obj(
        "reducedRepetitions" -> Json.Bool(report.warnings.reducedRepetitions),
        "suspectThermalState" -> Json.Bool(report.warnings.suspectThermalState),
        "timeout" -> Json.Bool(report.warnings.timeout),
        "notes" -> Json.Arr(report.warnings.notes.map(Json.Str))
      )
    )

  private def queryJson(query: QueryReport): Json =
    obj(
      "query" -> Json.Str(query.query),
      "variant" -> Json.Str(query.variant),
      "repetition" -> Json.Num(query.repetition.toDouble),
      "elapsedMs" -> metric(query.elapsedMs),
      "cpuMs" -> metric(query.cpuMs),
      "physicalInputBytes" -> metric(query.physicalInputBytes),
      "processedInputBytes" -> metric(query.processedInputBytes),
      "physicalInputRows" -> metric(query.physicalInputRows),
      "processedInputRows" -> metric(query.processedInputRows),
      "planningMs" -> metric(query.planningMs),
      "queueMs" -> metric(query.queueMs)
    )

  private def tableJson(table: TableReport): Json =
    obj(
      "table" -> Json.Str(table.table),
      "beforeFileCount" -> metric(table.beforeFileCount),
      "afterFileCount" -> metric(table.afterFileCount),
      "beforeBytes" -> metric(table.beforeBytes),
      "afterBytes" -> metric(table.afterBytes),
      "beforeRowGroups" -> metric(table.beforeRowGroups),
      "afterRowGroups" -> metric(table.afterRowGroups)
    )

  private def rewriteJson(rewrite: RewriteReport): Json =
    obj(
      "table" -> Json.Str(rewrite.table),
      "bytes" -> metric(rewrite.bytes),
      "durationMs" -> metric(rewrite.durationMs),
      "outputFileCount" -> metric(rewrite.outputFileCount)
    )

  private def stageJson(stage: StageReport): Json =
    obj(
      "stage" -> Json.Str(stage.stage),
      "plannedMs" -> metric(stage.plannedMs),
      "elapsedMs" -> metric(stage.elapsedMs),
      "overrunMs" -> metric(stage.overrunMs),
      "contingencyConsumedMs" -> metric(stage.contingencyConsumedMs),
      "contingencyRemainingMs" -> metric(stage.contingencyRemainingMs),
      "exceededContingency" -> Json.Bool(stage.exceededContingency),
      "completed" -> Json.Bool(stage.completed)
    )

  private def metric(value: Metric): Json =
    value match {
      case Metric.Measured(measured, unit) =>
        obj(
          "status" -> Json.Str("measured"),
          "value" -> Json.Num(measured),
          "unit" -> Json.Str(unit)
        )
      case Metric.Unavailable(reason) =>
        obj(
          "status" -> Json.Str("unavailable"),
          "reason" -> Json.Str(reason)
        )
    }

  private def optionalString(value: Option[String]): Json =
    Json.Str(ReportFormatting.optional(value))

  private def stringMap(values: Map[String, String]): Json =
    Json.Obj(
      ReportFormatting.sortedPairs(values).map { case (key, value) =>
        key -> Json.Str(value)
      }
    )

  private def obj(fields: (String, Json)*): Json = Json.Obj(fields.toVector)

  private def render(json: Json, level: Int): String =
    json match {
      case Json.Null        => "null"
      case Json.Bool(true)  => "true"
      case Json.Bool(false) => "false"
      case Json.Num(value)  => ReportFormatting.number(value)
      case Json.Str(value)  => quote(value)
      case Json.Arr(values) => renderArray(values, level)
      case Json.Obj(fields) => renderObject(fields, level)
    }

  private def renderArray(values: Vector[Json], level: Int): String =
    if (values.isEmpty) "[]"
    else {
      val inner = values
        .map(value => padding(level + 1) + render(value, level + 1))
        .mkString(",\n")
      "[\n" + inner + "\n" + padding(level) + "]"
    }

  private def renderObject(fields: Vector[(String, Json)], level: Int): String =
    if (fields.isEmpty) "{}"
    else {
      val inner = fields
        .map { case (key, value) =>
          padding(level + 1) + quote(key) + ": " + render(value, level + 1)
        }
        .mkString(",\n")
      "{\n" + inner + "\n" + padding(level) + "}"
    }

  private def padding(level: Int): String = "  " * level

  private def quote(value: String): String = {
    val builder = new StringBuilder("\"")
    value.foreach {
      case '"'  => builder.append("\\\"")
      case '\\' => builder.append("\\\\")
      case '\b' => builder.append("\\b")
      case '\f' => builder.append("\\f")
      case '\n' => builder.append("\\n")
      case '\r' => builder.append("\\r")
      case '\t' => builder.append("\\t")
      case character if character < ' ' =>
        builder.append(f"\\u${character.toInt}%04x")
      case character => builder.append(character)
    }
    builder.append("\"")
    builder.result()
  }
}
