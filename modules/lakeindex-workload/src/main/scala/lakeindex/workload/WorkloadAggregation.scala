// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import lakeindex.model.QueryFingerprint

/** Present-value summary of one engine metric. `samples` is how many observations reported it. */
final case class MetricSummary(total: Long, min: Long, max: Long, samples: Int)

object MetricSummary {
  def from(values: Vector[Long]): Option[MetricSummary] =
    if (values.isEmpty) None
    else Some(MetricSummary(values.sum, values.min, values.max, values.size))
}

/** Engine metrics aggregated over one fingerprint. Nothing here is inferred from SQL. */
final case class AggregatedEngineStats(
    executions: Int,
    elapsedMillis: Option[MetricSummary],
    cpuMillis: Option[MetricSummary],
    physicalInputBytes: Option[MetricSummary],
    physicalInputRows: Option[MetricSummary],
    processedInputBytes: Option[MetricSummary],
    processedInputRows: Option[MetricSummary],
    outputBytes: Option[MetricSummary],
    outputRows: Option[MetricSummary],
    peakMemoryBytes: Option[MetricSummary]
)

object AggregatedEngineStats {
  def from(observations: Vector[QueryObservation]): AggregatedEngineStats = {
    def values(metric: EngineQueryStats => Option[Long]): Option[MetricSummary] =
      MetricSummary.from(observations.flatMap(observation => metric(observation.stats)))

    AggregatedEngineStats(
      executions = observations.size,
      elapsedMillis = values(_.elapsedMillis),
      cpuMillis = values(_.cpuMillis),
      physicalInputBytes = values(_.physicalInputBytes),
      physicalInputRows = values(_.physicalInputRows),
      processedInputBytes = values(_.processedInputBytes),
      processedInputRows = values(_.processedInputRows),
      outputBytes = values(_.outputBytes),
      outputRows = values(_.outputRows),
      peakMemoryBytes = values(_.peakMemoryBytes)
    )
  }
}

/** How often one column played a role, across distinct executions. */
final case class ColumnFrequency(
    column: ColumnRef,
    executions: Int,
    operators: Vector[String],
    literalClasses: Vector[String]
) {
  def display: String = column.display
}

/** One normalized query shape and everything observed for it. */
final case class FingerprintAggregate(
    fingerprint: QueryFingerprint,
    redactedSql: String,
    executionCount: Int,
    successCount: Int,
    failureCount: Int,
    classification: QueryClassification,
    tables: Vector[String],
    filterColumns: Vector[ColumnFrequency],
    projectionColumns: Vector[ColumnFrequency],
    joinKeys: Vector[JoinKey],
    joinColumns: Vector[ColumnFrequency],
    aggregationColumns: Vector[ColumnFrequency],
    groupByColumns: Vector[ColumnFrequency],
    stats: AggregatedEngineStats
)

/** Aggregated workload evidence.
  *
  * `highUseMinQueries` is explicit configuration, not a hidden heuristic. The quick profile has
  * only six queries, so the default of 1 means every observed filter column is surfaced as
  * high-use; larger workloads raise it.
  */
final case class WorkloadSummary(
    totalExecutions: Int,
    distinctFingerprints: Int,
    classifiedExecutions: Int,
    unclassifiedExecutions: Int,
    highUseMinQueries: Int,
    filterColumns: Vector[ColumnFrequency],
    highUseFilterColumns: Vector[ColumnFrequency],
    fingerprints: Vector[FingerprintAggregate],
    stats: AggregatedEngineStats
)

/** Deterministic aggregation of stored query observations.
  *
  * Column usage is counted once per execution, even when one query mentions a column in several
  * predicates, so an `OR`-expanded Q19 does not outweigh Q1. Frequencies are ordered by execution
  * count and then by column name.
  */
object WorkloadAggregator {

  def summarize(
      observations: Vector[QueryObservation],
      highUseMinQueries: Int = 1
  ): WorkloadSummary = {
    val threshold = math.max(1, highUseMinQueries)
    val grouped = observations
      .groupBy(_.fingerprint)
      .toVector
      .sortBy { case (fingerprint, _) => fingerprint.value }

    val aggregates = grouped.map { case (fingerprint, group) => aggregate(fingerprint, group) }

    val classified =
      observations.count(_.classification.isInstanceOf[QueryClassification.Classified])
    val filterColumns = rankDetailed(observations, _.filters)

    WorkloadSummary(
      totalExecutions = observations.size,
      distinctFingerprints = aggregates.size,
      classifiedExecutions = classified,
      unclassifiedExecutions = observations.size - classified,
      highUseMinQueries = threshold,
      filterColumns = filterColumns,
      highUseFilterColumns = filterColumns.filter(_.executions >= threshold),
      fingerprints = aggregates.sortBy(_.fingerprint.value),
      stats = AggregatedEngineStats.from(observations)
    )
  }

  private def aggregate(
      fingerprint: QueryFingerprint,
      group: Vector[QueryObservation]
  ): FingerprintAggregate = {
    val firstClassified = group.collectFirst {
      case observation if observation.classification.isInstanceOf[QueryClassification.Classified] =>
        observation.classification
    }
    val classification = firstClassified.getOrElse {
      group.headOption
        .map(_.classification)
        .getOrElse(
          QueryClassification.Unclassified("no observation for fingerprint")
        )
    }

    val usage = group.map(columnUsage)
    def rankAll(select: ColumnUsage => Vector[ColumnRef]): Vector[ColumnFrequency] =
      rank(usage.flatMap(select))

    FingerprintAggregate(
      fingerprint = fingerprint,
      redactedSql = group.headOption.map(_.redactedSql).getOrElse(""),
      executionCount = group.size,
      successCount = group.count(_.success),
      failureCount = group.count(!_.success),
      classification = classification,
      tables = analysisOf(classification).map(_.tables).getOrElse(Vector.empty),
      filterColumns = rankDetailed(group, _.filters),
      projectionColumns = rankAll(_.projections),
      joinKeys = analysisOf(classification).map(_.joinKeys).getOrElse(Vector.empty),
      joinColumns = rankAll(_.joins),
      aggregationColumns = rankAll(_.aggregations),
      groupByColumns = rankAll(_.groupBy),
      stats = AggregatedEngineStats.from(group)
    )
  }

  private final case class ColumnUsage(
      filters: Vector[ColumnRef],
      projections: Vector[ColumnRef],
      joins: Vector[ColumnRef],
      aggregations: Vector[ColumnRef],
      groupBy: Vector[ColumnRef]
  )

  private val EmptyUsage =
    ColumnUsage(Vector.empty, Vector.empty, Vector.empty, Vector.empty, Vector.empty)

  private def columnUsage(observation: QueryObservation): ColumnUsage =
    observation.classification match {
      case QueryClassification.Classified(analysis) =>
        ColumnUsage(
          filters = analysis.filters.map(_.column).distinct,
          projections = analysis.projectionColumns.distinct,
          joins = analysis.joinKeys.flatMap(key => Vector(key.left, key.right)).distinct,
          aggregations = analysis.aggregationColumns.distinct,
          groupBy = analysis.groupByColumns.distinct
        )
      case _: QueryClassification.Unclassified => EmptyUsage
    }

  private def analysisOf(classification: QueryClassification): Option[QueryAnalysis] =
    classification match {
      case QueryClassification.Classified(analysis) => Some(analysis)
      case _: QueryClassification.Unclassified      => None
    }

  private def rank(columns: Vector[ColumnRef]): Vector[ColumnFrequency] = {
    val counts = scala.collection.mutable.LinkedHashMap.empty[ColumnRef, Int]
    columns.foreach(column => counts.update(column, counts.getOrElse(column, 0) + 1))
    counts.toVector
      .map { case (column, executions) =>
        ColumnFrequency(column, executions, Vector.empty, Vector.empty)
      }
      .sortBy(frequency => (-frequency.executions, frequency.column.display))
  }

  /** Rank with operator and literal-class detail for the summary. */
  def rankDetailed(
      observations: Vector[QueryObservation],
      select: QueryAnalysis => Vector[FilterPredicate]
  ): Vector[ColumnFrequency] = {
    val perExecution = observations.map { observation =>
      observation.classification match {
        case classified: QueryClassification.Classified =>
          select(classified.analysis).groupBy(_.column).map { case (column, predicates) =>
            column -> (predicates.map(_.operator).distinct, predicates.map(_.literalClass).distinct)
          }
        case _: QueryClassification.Unclassified =>
          Map.empty[ColumnRef, (Vector[String], Vector[String])]
      }
    }

    val counts = scala.collection.mutable.LinkedHashMap.empty[
      ColumnRef,
      (
          Int,
          scala.collection.mutable.LinkedHashSet[String],
          scala.collection.mutable.LinkedHashSet[String]
      )
    ]
    perExecution.foreach { usage =>
      usage.foreach { case (column, (operators, literalClasses)) =>
        val current = counts.getOrElseUpdate(
          column,
          (
            0,
            scala.collection.mutable.LinkedHashSet.empty[String],
            scala.collection.mutable.LinkedHashSet.empty[String]
          )
        )
        counts.update(
          column,
          (current._1 + 1, current._2 ++ operators, current._3 ++ literalClasses)
        )
      }
    }

    counts.toVector
      .map { case (column, (executions, operators, literalClasses)) =>
        ColumnFrequency(
          column,
          executions,
          operators.toVector.sorted,
          literalClasses.toVector.sorted
        )
      }
      .sortBy(frequency => (-frequency.executions, frequency.column.display))
  }
}
