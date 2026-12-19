// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.advisor.evidence

import lakeindex.catalog.{FieldInfo, SortOrderInfo}
import lakeindex.metadata.persistence.TableInventoryRow
import lakeindex.model._
import lakeindex.parquet.ValueRange
import lakeindex.workload._

/** One data file reduced to what the advisor needs. */
final case class AdvisorFile(
    path: String,
    sizeBytes: Long,
    recordCount: Long,
    metrics: Map[FieldId, ColumnMetrics],
    ranges: Map[FieldId, ValueRange]
)

/** One table's current-snapshot evidence. */
final case class AdvisorTable(
    tableUuid: TableUuid,
    namespace: String,
    tableName: String,
    currentSnapshotId: Option[SnapshotId],
    currentSchemaId: SchemaId,
    fields: Vector[FieldInfo],
    sortOrders: Vector[SortOrderInfo],
    defaultSortOrderId: SortOrderId,
    dataFiles: Vector[AdvisorFile],
    deleteFileCount: Int
) {

  def dataBytes: Long = dataFiles.iterator.map(_.sizeBytes).sum

  def field(fieldId: FieldId): Option[FieldInfo] = fields.find(_.fieldId == fieldId)

  def fieldByName(name: String): Option[FieldInfo] = {
    fields.find(_.name == name).orElse {
      val insensitive = fields.filter(_.name.equalsIgnoreCase(name))
      if (insensitive.size == 1) insensitive.headOption else None
    }
  }

  def defaultSortOrder: Option[SortOrderInfo] =
    if (defaultSortOrderId.value == 0) None
    else sortOrders.find(_.sortOrderId == defaultSortOrderId)

  def sortedBy(fieldId: FieldId): Boolean =
    defaultSortOrder.exists(_.fields.headOption.exists(_.sourceId == fieldId))

  def boundsPresent(fieldId: FieldId): Boolean =
    dataFiles.exists(
      _.metrics
        .get(fieldId)
        .exists(metrics => metrics.lowerBound.isDefined || metrics.upperBound.isDefined)
    )
}

/** Observed filter/join usage of one field, with the engine bytes attributed to its table.
  *
  * `probePhases` carries optional agentic probe annotations observed for this field's fingerprints
  * (metadata exploration vs solution formulation). It is always a built-in label, never query text
  * or a literal.
  */
final case class FieldUsage(
    tableUuid: TableUuid,
    fieldId: FieldId,
    fieldName: String,
    filterExecutions: Long,
    operators: Vector[String],
    literalClasses: Vector[String],
    joinExecutions: Long,
    attributedPhysicalInputBytes: Long,
    fingerprintsWithBytes: Set[QueryFingerprint],
    fingerprintsMissingBytes: Set[QueryFingerprint],
    probePhases: Vector[String] = Vector.empty
)

final case class TableWorkloadEvidence(
    tableUuid: TableUuid,
    executions: Long,
    attributedPhysicalInputBytes: Long,
    fields: Map[FieldId, FieldUsage],
    unknowns: Vector[String]
)

/** Workload evidence after name → UUID/field-ID resolution.
  *
  * `unknowns` holds names that could not be resolved and missing engine statistics. It never
  * contains query literals; the telemetry layer already redacted them.
  */
final case class WorkloadEvidence(
    totalExecutions: Int,
    classifiedExecutions: Int,
    unclassifiedExecutions: Int,
    distinctFingerprints: Int,
    matchedFingerprints: Int,
    unmatchedWorkloadFingerprints: Vector[String],
    tables: Map[TableUuid, TableWorkloadEvidence],
    unknowns: Vector[String]
)

final case class AdvisorEvidence(
    tables: Vector[AdvisorTable],
    workload: WorkloadEvidence
)

/** Joins inventory rows to observed workload without knowing any table or column name.
  *
  * Resolution is fail-closed: an ambiguous table or column produces an unknown and contributes no
  * evidence. The advisor therefore never guesses which physical column a query meant.
  */
object EvidenceAssembler {

  def assemble(
      inventory: Vector[TableInventoryRow],
      observations: Vector[QueryObservation],
      workloadFingerprints: Option[Set[QueryFingerprint]] = None,
      probeAnnotations: Map[QueryFingerprint, ProbePhase] = Map.empty
  ): AdvisorEvidence = {
    val tables = inventory.map(toAdvisorTable)
    val tableByUuid = tables.map(table => table.tableUuid -> table).toMap

    val (selected, unmatched) = workloadFingerprints match {
      case None => (observations, Vector.empty[String])
      case Some(expected) =>
        val matched = observations.filter(observation => expected.contains(observation.fingerprint))
        val seen = matched.map(_.fingerprint).toSet
        (matched, (expected -- seen).map(_.value).toVector.sorted)
    }

    val workload = assembleWorkload(
      tables,
      tableByUuid,
      selected,
      unmatched,
      workloadFingerprints,
      probeAnnotations
    )
    AdvisorEvidence(tables.sortBy(_.tableUuid.value.toString), workload)
  }

  private def toAdvisorTable(row: TableInventoryRow): AdvisorTable = {
    val fields = row.currentSchema.map(_.fields).getOrElse(Vector.empty)
    val fieldById = fields.map(field => field.fieldId -> field).toMap
    val files = row.dataFiles.map { file =>
      val ranges = file.metrics.foldLeft(Map.empty[FieldId, ValueRange]) {
        case (acc, (fieldId, metrics)) =>
          fieldById.get(fieldId) match {
            case None => acc
            case Some(field) =>
              val range = for {
                lower <- metrics.lowerBound
                upper <- metrics.upperBound
                decodedLower <- BoundsDecoder.decode(field.typeString, lower)
                decodedUpper <- BoundsDecoder.decode(field.typeString, upper)
                value <- ValueRange.between(decodedLower, decodedUpper)
              } yield fieldId -> value
              range.fold(acc)(pair => acc + pair)
          }
      }
      AdvisorFile(
        path = file.path,
        sizeBytes = file.sizeBytes,
        recordCount = file.recordCount,
        metrics = file.metrics,
        ranges = ranges
      )
    }
    AdvisorTable(
      tableUuid = row.tableUuid,
      namespace = row.namespace,
      tableName = row.tableName,
      currentSnapshotId = row.currentSnapshotId,
      currentSchemaId = row.currentSchemaId,
      fields = fields,
      sortOrders = row.sortOrders,
      defaultSortOrderId = row.defaultSortOrderId,
      dataFiles = files.sortBy(_.path),
      deleteFileCount = row.deleteFiles.size
    )
  }

  private def assembleWorkload(
      tables: Vector[AdvisorTable],
      tableByUuid: Map[TableUuid, AdvisorTable],
      observations: Vector[QueryObservation],
      unmatchedWorkloadFingerprints: Vector[String],
      workloadFingerprints: Option[Set[QueryFingerprint]],
      probeAnnotations: Map[QueryFingerprint, ProbePhase]
  ): WorkloadEvidence = {
    val globalUnknowns = Vector.newBuilder[String]
    val tableEvidence = scala.collection.mutable.LinkedHashMap.empty[
      TableUuid,
      (Long, Long, scala.collection.mutable.LinkedHashMap[FieldId, FieldUsageBuilder])
    ]
    tables.foreach { table =>
      tableEvidence.update(table.tableUuid, (0L, 0L, scala.collection.mutable.LinkedHashMap.empty))
    }

    val grouped = observations.groupBy(_.fingerprint)
    var classified = 0
    var unclassified = 0

    grouped.toVector.sortBy(_._1.value).foreach { case (fingerprint, group) =>
      val executions = group.size.toLong
      val phaseLabel: Option[String] = group
        .collectFirst {
          case observation if observation.probePhase.isDefined => observation.probePhase.get
        }
        .orElse(probeAnnotations.get(fingerprint))
        .map(_.label)
      val classification = group.collectFirst {
        case observation
            if observation.classification.isInstanceOf[QueryClassification.Classified] =>
          observation.classification
      }
      classification match {
        case None =>
          unclassified += group.size
        case Some(QueryClassification.Unclassified(_)) =>
          unclassified += group.size
        case Some(QueryClassification.Classified(analysis)) =>
          classified += group.size
          resolveQueryTables(analysis.tables, tables) match {
            case Left(reason) =>
              globalUnknowns += s"${fingerprint.value}: $reason; execution(s) not attributed"
            case Right(queryTables) if queryTables.isEmpty =>
              globalUnknowns +=
                s"${fingerprint.value}: no parsable table reference; execution(s) not attributed"
            case Right(queryTables) =>
              val tableCount = queryTables.size.toLong
              val bytes = group.flatMap(_.stats.physicalInputBytes)
              val totalBytes = bytes.sum
              val completeBytes = bytes.size == group.size
              if (!completeBytes) {
                globalUnknowns +=
                  s"${fingerprint.value}: ${group.size - bytes.size} of ${group.size} execution(s) " +
                    "reported no physical input bytes"
              }
              queryTables.foreach { table =>
                val attributed = if (tableCount == 0L) 0L else totalBytes / tableCount
                val (execs, bytesTotal, fields) = tableEvidence(table.tableUuid)
                tableEvidence.update(
                  table.tableUuid,
                  (execs + executions, bytesTotal + attributed, fields)
                )
              }

              val perTableAttribution = queryTables.map { table =>
                table.tableUuid -> (if (tableCount == 0L) 0L else totalBytes / tableCount)
              }.toMap

              val filterGroups = resolveFilterGroups(
                analysis.filters,
                queryTables,
                fingerprint,
                globalUnknowns
              )
              filterGroups.foreach { case (fieldKey, predicates) =>
                val (_, _, fields) = tableEvidence(fieldKey._1)
                val builder = fields.getOrElseUpdate(
                  fieldKey._2,
                  new FieldUsageBuilder(fieldKey._1, fieldKey._2, fieldKey._3)
                )
                builder.addFilters(
                  executions,
                  predicates.map(_.operator).distinct,
                  predicates.map(_.literalClass).distinct,
                  perTableAttribution.getOrElse(fieldKey._1, 0L),
                  fingerprint,
                  completeBytes,
                  phaseLabel
                )
              }

              val joinGroups = resolveColumnGroups(
                analysis.joinKeys.flatMap(key => Vector(key.left, key.right)),
                queryTables,
                fingerprint,
                globalUnknowns
              )
              joinGroups.foreach { case (fieldKey, _) =>
                val (_, _, fields) = tableEvidence(fieldKey._1)
                val builder = fields.getOrElseUpdate(
                  fieldKey._2,
                  new FieldUsageBuilder(fieldKey._1, fieldKey._2, fieldKey._3)
                )
                builder.addJoin(executions, phaseLabel)
              }
          }
      }
    }

    val builtTables = tableEvidence.map { case (tableUuid, (execs, bytes, fields)) =>
      tableUuid -> TableWorkloadEvidence(
        tableUuid = tableUuid,
        executions = execs,
        attributedPhysicalInputBytes = bytes,
        fields = fields.map { case (fieldId, builder) => fieldId -> builder.result }.toMap,
        unknowns = Vector.empty
      )
    }.toMap

    WorkloadEvidence(
      totalExecutions = observations.size,
      classifiedExecutions = classified,
      unclassifiedExecutions = unclassified,
      distinctFingerprints = workloadFingerprints.map(_.size).getOrElse(grouped.size),
      matchedFingerprints = grouped.size,
      unmatchedWorkloadFingerprints = unmatchedWorkloadFingerprints,
      tables = builtTables,
      unknowns = globalUnknowns.result().distinct.sorted
    )
  }

  private def resolveQueryTables(
      names: Vector[String],
      tables: Vector[AdvisorTable]
  ): Either[String, Vector[AdvisorTable]] =
    names
      .foldLeft[Either[String, Vector[AdvisorTable]]](Right(Vector.empty)) {
        case (Left(reason), _)  => Left(reason)
        case (Right(acc), name) => resolveTable(name, tables).map(acc :+ _)
      }
      .map(_.distinctBy(_.tableUuid))

  private def resolveTable(
      name: String,
      tables: Vector[AdvisorTable]
  ): Either[String, AdvisorTable] = {
    val normalized = name.trim
    val lastPart = normalized.split('.').lastOption.getOrElse(normalized)
    val candidates = tables.filter { table =>
      table.tableName == normalized ||
      s"${table.namespace}.${table.tableName}" == normalized ||
      table.tableName == lastPart
    }
    candidates.distinctBy(_.tableUuid) match {
      case Vector(single) => Right(single)
      case Vector()       => Left(s"unresolved table '$normalized'")
      case many =>
        Left(
          s"ambiguous table '$normalized' matches " +
            many.map(table => s"${table.namespace}.${table.tableName}").sorted.mkString(", ")
        )
    }
  }

  /** Resolve filters to (table UUID, field ID, field name) groups; one group per field. */
  private def resolveFilterGroups(
      filters: Vector[FilterPredicate],
      queryTables: Vector[AdvisorTable],
      fingerprint: QueryFingerprint,
      unknowns: scala.collection.mutable.Builder[String, Vector[String]]
  ): Vector[((TableUuid, FieldId, String), Vector[FilterPredicate])] = {
    val groups = scala.collection.mutable.LinkedHashMap.empty[
      (TableUuid, FieldId, String),
      Vector[FilterPredicate]
    ]
    filters.foreach { filter =>
      resolveField(filter.column, queryTables) match {
        case Left(reason) =>
          unknowns += s"${fingerprint.value}: $reason"
        case Right((table, field)) =>
          val key = (table.tableUuid, field.fieldId, field.name)
          groups.update(key, groups.getOrElse(key, Vector.empty) :+ filter)
      }
    }
    groups.toVector
  }

  /** Resolve columns to (table UUID, field ID, field name) groups; one group per field. */
  private def resolveColumnGroups(
      columns: Vector[ColumnRef],
      queryTables: Vector[AdvisorTable],
      fingerprint: QueryFingerprint,
      unknowns: scala.collection.mutable.Builder[String, Vector[String]]
  ): Vector[((TableUuid, FieldId, String), Vector[ColumnRef])] = {
    val groups = scala.collection.mutable.LinkedHashMap.empty[
      (TableUuid, FieldId, String),
      Vector[ColumnRef]
    ]
    columns.foreach { column =>
      resolveField(column, queryTables) match {
        case Left(reason) =>
          unknowns += s"${fingerprint.value}: $reason"
        case Right((table, field)) =>
          val key = (table.tableUuid, field.fieldId, field.name)
          groups.update(key, groups.getOrElse(key, Vector.empty) :+ column)
      }
    }
    groups.toVector
  }

  private def resolveField(
      column: ColumnRef,
      queryTables: Vector[AdvisorTable]
  ): Either[String, (AdvisorTable, FieldInfo)] = {
    val candidates: Vector[AdvisorTable] = column.table match {
      case Some(qualifier) =>
        val normalized = qualifier.trim
        val lastPart = normalized.split('.').lastOption.getOrElse(normalized)
        queryTables.filter { table =>
          table.tableName == normalized ||
          s"${table.namespace}.${table.tableName}" == normalized ||
          table.tableName == lastPart
        }
      case None => queryTables
    }

    val matchingTables = candidates.distinctBy(_.tableUuid)
    val matches = matchingTables.flatMap(table => table.fieldByName(column.name).map(table -> _))
    matches match {
      case Vector(single) => Right(single)
      case Vector() =>
        Left(
          s"unresolved column '${column.display}' in " +
            queryTables.map(_.tableName).sorted.mkString(", ")
        )
      case many =>
        Left(
          s"ambiguous column '${column.display}' matches " +
            many
              .map { case (table, field) => s"${table.tableName}.${field.name}" }
              .sorted
              .mkString(", ")
        )
    }
  }

  private final class FieldUsageBuilder(
      tableUuid: TableUuid,
      fieldId: FieldId,
      fieldName: String
  ) {
    private var filterExecutions = 0L
    private var joinExecutions = 0L
    private var attributedBytes = 0L
    private val operators = scala.collection.mutable.LinkedHashSet.empty[String]
    private val literalClasses = scala.collection.mutable.LinkedHashSet.empty[String]
    private val withBytes = scala.collection.mutable.LinkedHashSet.empty[QueryFingerprint]
    private val missingBytes = scala.collection.mutable.LinkedHashSet.empty[QueryFingerprint]
    private val probePhases = scala.collection.mutable.LinkedHashSet.empty[String]

    def addFilters(
        executions: Long,
        newOperators: Vector[String],
        newLiteralClasses: Vector[String],
        bytes: Long,
        fingerprint: QueryFingerprint,
        completeBytes: Boolean,
        phase: Option[String]
    ): Unit = {
      filterExecutions += executions
      attributedBytes += bytes
      operators ++= newOperators
      literalClasses ++= newLiteralClasses
      if (completeBytes) withBytes += fingerprint else missingBytes += fingerprint
      phase.foreach(probePhases += _)
    }

    def addJoin(executions: Long, phase: Option[String]): Unit = {
      joinExecutions += executions
      phase.foreach(probePhases += _)
    }

    def result: FieldUsage =
      FieldUsage(
        tableUuid = tableUuid,
        fieldId = fieldId,
        fieldName = fieldName,
        filterExecutions = filterExecutions,
        operators = operators.toVector.sorted,
        literalClasses = literalClasses.toVector.sorted,
        joinExecutions = joinExecutions,
        attributedPhysicalInputBytes = attributedBytes,
        fingerprintsWithBytes = withBytes.toSet,
        fingerprintsMissingBytes = missingBytes.toSet,
        probePhases = probePhases.toVector.sorted
      )
  }

}
