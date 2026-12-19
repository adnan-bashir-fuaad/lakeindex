// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.advisor.cost

import lakeindex.advisor.evidence.{AdvisorTable, FieldUsage}
import lakeindex.advisor.policy.OptimizationPolicy
import lakeindex.index.IndexType
import lakeindex.model.{FieldId, SchemaId, SnapshotId, TableUuid}
import lakeindex.parquet.{FieldLocality, FieldRangeObservation, LocalityMetrics}

/** File-level locality fact used by the estimate. */
final case class LocalityEstimate(
    fileCount: Int,
    filesWithUsableBounds: Int,
    boundsPresentFiles: Int,
    overlapPairRatio: Option[Double],
    expectedFilePruneFraction: Option[Double]
)

/** Deterministic cost/benefit estimate for one (table, sort field) candidate.
  *
  * All byte quantities are estimates. The model is heuristic by design (ARCHITECTURE §6.3); no
  * value here is a measurement of a future rewrite.
  */
final case class CandidateEstimate(
    tableUuid: TableUuid,
    namespace: String,
    tableName: String,
    sourceSnapshotId: SnapshotId,
    sourceSchemaId: SchemaId,
    fieldId: FieldId,
    fieldName: String,
    tableBytes: Long,
    rewriteBytes: Long,
    targetFileCount: Long,
    filterExecutions: Long,
    joinExecutions: Long,
    operators: Vector[String],
    literalClasses: Vector[String],
    attributedPhysicalInputBytes: Long,
    locality: LocalityEstimate,
    benefit: Double,
    rewriteIoCost: Double,
    maintenanceCost: Double,
    storageCost: Double,
    operationalRiskPenalty: Double,
    sortConflictPenalty: Double,
    netValue: Double,
    estimatedRewriteSeconds: Long,
    transientStorageAmplificationBytes: Long,
    confidence: String,
    unknowns: Vector[String],
    assumptions: Vector[String]
)

/** Deterministic estimate for one (table, field) sidecar-index candidate.
  *
  * Build cost is a conservative read-once bound: metadata-tier sidecars read only footers/page
  * indexes and bloom-tier sidecars read one column's values, both bounded by reading the file once.
  * No data rewrite, Iceberg commit or sort-conflict penalty applies.
  */
final case class IndexCandidateEstimate(
    tableUuid: TableUuid,
    namespace: String,
    tableName: String,
    sourceSnapshotId: SnapshotId,
    sourceSchemaId: SchemaId,
    fieldId: FieldId,
    fieldName: String,
    tableBytes: Long,
    indexTypes: Vector[String],
    filterExecutions: Long,
    joinExecutions: Long,
    operators: Vector[String],
    literalClasses: Vector[String],
    probePhases: Vector[String],
    attributedPhysicalInputBytes: Long,
    locality: LocalityEstimate,
    expectedIndexPruneFraction: Option[Double],
    benefit: Double,
    indexBuildBytes: Double,
    sidecarBytesEstimate: Double,
    lookupCost: Double,
    netValue: Double,
    estimatedBuildSeconds: Long,
    confidence: String,
    unknowns: Vector[String],
    assumptions: Vector[String]
)

/** Heuristic cost model (ARCHITECTURE §6.3).
  *
  * The common unit is bytes: benefit is engine bytes avoided over the amortization horizon; rewrite
  * I/O is the one-time table bytes read and written. This is deliberately simple and reviewable,
  * and every constant is documented here rather than hidden in an advisor branch.
  */
object CostModel {

  /** Placeholder write throughput until Phase 6 measures the real rewrite. It only feeds the
    * wall-clock estimate; it never decides whether an action is recommended.
    */
  val assumedRewriteBytesPerSecond: Long = 64L * 1024L * 1024L

  /** Placeholder build throughput for the wall-clock estimate; never decides an action. */
  val assumedIndexBuildBytesPerSecond: Long = assumedRewriteBytesPerSecond

  /** Documented heuristic share of data bytes for sidecar storage (page indexes measured at ~0.11 %
    * of data bytes; bloom blocks are larger, so 2 % is deliberately conservative).
    */
  val assumedSidecarByteFraction: Double = 0.02

  private val maintenanceByteFraction = 0.05
  private val metadataEntryBytes = 4096.0
  private val sortConflictPenaltyFraction = 0.5

  /** Index types chosen from observed predicate operator shapes (no table/column names, no ML). */
  def indexTypesFor(usage: FieldUsage): Vector[IndexType] = {
    val operators = usage.operators.map(_.trim.toUpperCase).toSet
    val equality = operators.exists(op => op == "=" || op == "==" || op == "IN")
    val range =
      operators.exists(op =>
        op == "<" || op == "<=" || op == ">" || op == ">=" || op.contains("BETWEEN")
      )
    val builder = Vector.newBuilder[IndexType]
    builder += IndexType.RangeBlocks
    builder += IndexType.Synopsis
    if (equality) builder += IndexType.BloomBlocks
    if (equality || range || operators.nonEmpty) builder += IndexType.Xray
    builder.result().distinct
  }

  def evaluateIndex(
      table: AdvisorTable,
      usage: FieldUsage,
      policy: OptimizationPolicy
  ): IndexCandidateEstimate = {
    require(
      table.currentSnapshotId.isDefined,
      "an index candidate table must have a current snapshot; the engine excludes the rest"
    )
    val locality = localityOf(table, usage)
    val tableBytes = table.dataBytes
    val pruneFraction = locality.expectedFilePruneFraction
    val benefit = pruneFraction.getOrElse(0.0) *
      policy.benefitAmortizationWindows.toDouble *
      usage.attributedPhysicalInputBytes.toDouble
    val indexBuildBytes = tableBytes.toDouble
    val sidecarBytesEstimate = tableBytes.toDouble * assumedSidecarByteFraction
    val lookupCost = 0.0
    val netValue = benefit - indexBuildBytes - sidecarBytesEstimate - lookupCost
    val missingBounds = locality.fileCount - locality.filesWithUsableBounds
    val unknowns = Vector(
      Option.when(missingBounds > 0)(
        s"$missingBounds of ${locality.fileCount} files have no usable bounds for field " +
          s"${usage.fieldName}"
      ),
      Option.when(usage.fingerprintsMissingBytes.nonEmpty)(
        s"${usage.fingerprintsMissingBytes.size} contributing fingerprint(s) reported no physical " +
          "input bytes"
      ),
      Option.when(locality.overlapPairRatio.isEmpty)(
        "no comparable file range pairs; the prune estimate is unavailable"
      )
    ).flatten
    val assumptions = Vector(
      "a sidecar build reads each data file at most once and never rewrites data or commits to Iceberg",
      "metadata-tier block pruning is estimated from file-level locality bounds; actual block geometry is read at build time",
      "bloom-tier builds read the indexed column values once during ingestion",
      s"sidecar storage is estimated at ${assumedSidecarByteFraction * 100.0}% of data bytes",
      "lookup/serve memory cost is not modeled in bytes",
      s"benefit is amortized over ${policy.benefitAmortizationWindows} workload windows",
      s"wall-clock estimate assumes ${assumedIndexBuildBytesPerSecond} bytes/second build throughput"
    )
    IndexCandidateEstimate(
      tableUuid = table.tableUuid,
      namespace = table.namespace,
      tableName = table.tableName,
      sourceSnapshotId = table.currentSnapshotId.get,
      sourceSchemaId = table.currentSchemaId,
      fieldId = usage.fieldId,
      fieldName = usage.fieldName,
      tableBytes = tableBytes,
      indexTypes = indexTypesFor(usage).map(_.name),
      filterExecutions = usage.filterExecutions,
      joinExecutions = usage.joinExecutions,
      operators = usage.operators,
      literalClasses = usage.literalClasses,
      probePhases = usage.probePhases,
      attributedPhysicalInputBytes = usage.attributedPhysicalInputBytes,
      locality = locality,
      expectedIndexPruneFraction = pruneFraction,
      benefit = benefit,
      indexBuildBytes = indexBuildBytes,
      sidecarBytesEstimate = sidecarBytesEstimate,
      lookupCost = lookupCost,
      netValue = netValue,
      estimatedBuildSeconds =
        math.ceil(indexBuildBytes / assumedIndexBuildBytesPerSecond.toDouble).toLong,
      confidence =
        if (missingBounds == 0 && usage.fingerprintsMissingBytes.isEmpty) "medium" else "low",
      unknowns = unknowns.sorted,
      assumptions = assumptions
    )
  }

  def evaluate(
      table: AdvisorTable,
      usage: FieldUsage,
      policy: OptimizationPolicy
  ): CandidateEstimate = {
    require(
      table.currentSnapshotId.isDefined,
      "a candidate table must have a current snapshot; the engine excludes the rest"
    )
    val locality = localityOf(table, usage)
    val tableBytes = table.dataBytes
    val rewriteBytes = tableBytes
    val targetFileCount = targetFileCountFor(rewriteBytes, policy.targetFileSizeBytes)
    val pruneFraction = locality.expectedFilePruneFraction

    val benefit = pruneFraction.getOrElse(0.0) *
      policy.benefitAmortizationWindows.toDouble *
      usage.attributedPhysicalInputBytes.toDouble
    val rewriteIoCost = rewriteBytes.toDouble
    val maintenanceCost =
      rewriteBytes.toDouble * maintenanceByteFraction + targetFileCount.toDouble * metadataEntryBytes
    val storageCost = 0.0
    val operationalRiskPenalty =
      benefit * math.min(1.0, rewriteBytes.toDouble / policy.rewriteByteBudget.toDouble)
    val sortConflictPenalty =
      if (table.defaultSortOrder.isDefined && !table.sortedBy(usage.fieldId))
        benefit * sortConflictPenaltyFraction
      else 0.0
    val netValue =
      benefit - rewriteIoCost - maintenanceCost - storageCost - operationalRiskPenalty -
        sortConflictPenalty

    val missingBounds = locality.fileCount - locality.filesWithUsableBounds
    val unknowns = Vector(
      Option.when(missingBounds > 0)(
        s"$missingBounds of ${locality.fileCount} files have no usable bounds for field " +
          s"${usage.fieldName}"
      ),
      Option.when(usage.fingerprintsMissingBytes.nonEmpty)(
        s"${usage.fingerprintsMissingBytes.size} contributing fingerprint(s) reported no physical " +
          "input bytes"
      ),
      Option.when(locality.overlapPairRatio.isEmpty)(
        "no comparable file range pairs; the prune estimate is unavailable"
      ),
      Option.when(usage.joinExecutions > 0 && usage.filterExecutions > 0)(
        "join usage was observed; benefit is estimated from filter executions only"
      )
    ).flatten

    val assumptions = Vector(
      "a sort rewrite reads and rewrites the table's current data files",
      "physical input bytes are attributed equally across referenced tables",
      s"benefit is amortized over ${policy.benefitAmortizationWindows} workload windows",
      "prune estimate assumes one file's share per range predicate, scaled by measured overlap",
      s"wall-clock estimate assumes ${assumedRewriteBytesPerSecond} bytes/second rewrite throughput"
    )

    CandidateEstimate(
      tableUuid = table.tableUuid,
      namespace = table.namespace,
      tableName = table.tableName,
      sourceSnapshotId = table.currentSnapshotId.get,
      sourceSchemaId = table.currentSchemaId,
      fieldId = usage.fieldId,
      fieldName = usage.fieldName,
      tableBytes = tableBytes,
      rewriteBytes = rewriteBytes,
      targetFileCount = targetFileCount,
      filterExecutions = usage.filterExecutions,
      joinExecutions = usage.joinExecutions,
      operators = usage.operators,
      literalClasses = usage.literalClasses,
      attributedPhysicalInputBytes = usage.attributedPhysicalInputBytes,
      locality = locality,
      benefit = benefit,
      rewriteIoCost = rewriteIoCost,
      maintenanceCost = maintenanceCost,
      storageCost = storageCost,
      operationalRiskPenalty = operationalRiskPenalty,
      sortConflictPenalty = sortConflictPenalty,
      netValue = netValue,
      estimatedRewriteSeconds =
        math.ceil(rewriteBytes.toDouble / assumedRewriteBytesPerSecond.toDouble).toLong,
      transientStorageAmplificationBytes = rewriteBytes,
      confidence =
        if (missingBounds == 0 && usage.fingerprintsMissingBytes.isEmpty) "medium" else "low",
      unknowns = unknowns.sorted,
      assumptions = assumptions
    )
  }

  /** Build the file-interval observations and reuse the Phase 3 locality arithmetic. */
  def localityOf(table: AdvisorTable, usage: FieldUsage): LocalityEstimate = {
    val observations = table.dataFiles.zipWithIndex.map { case (file, index) =>
      val metrics = file.metrics.get(usage.fieldId)
      val boundsPresent =
        metrics.exists(metric => metric.lowerBound.isDefined || metric.upperBound.isDefined)
      FieldRangeObservation(
        rowGroupOrdinal = index,
        boundsPresent = boundsPresent,
        usableRange = file.ranges.get(usage.fieldId)
      )
    }
    val locality: FieldLocality =
      LocalityMetrics.compute(usage.fieldId, Vector(usage.fieldName), observations)
    val expected = locality.overlapPairRatio.filter(_ => observations.size > 1).map { ratio =>
      ratio * (observations.size - 1).toDouble / observations.size.toDouble
    }
    LocalityEstimate(
      fileCount = observations.size,
      filesWithUsableBounds = observations.count(_.usableRange.isDefined),
      boundsPresentFiles = observations.count(_.boundsPresent),
      overlapPairRatio = locality.overlapPairRatio,
      expectedFilePruneFraction = expected
    )
  }

  private def targetFileCountFor(rewriteBytes: Long, targetFileSizeBytes: Long): Long =
    if (rewriteBytes <= 0L) 0L
    else if (targetFileSizeBytes <= 0L) 1L
    else 1L + (rewriteBytes - 1L) / targetFileSizeBytes
}
