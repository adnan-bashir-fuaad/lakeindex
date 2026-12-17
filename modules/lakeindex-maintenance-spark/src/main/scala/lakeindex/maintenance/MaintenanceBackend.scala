// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.maintenance

import lakeindex.catalog.{CurrentSnapshot, FieldInfo, SchemaInfo, TableInfo, TableRef}
import lakeindex.model._

/** An immutable maintenance request pinned to a source snapshot.
  *
  * Field identity is the Iceberg field ID; `sortFieldId` is the only column reference the plan
  * carries. File identities are paths because that is how Iceberg names data and delete files.
  */
final case class MaintenancePlan(
    planId: OptimizationPlanId,
    tableUuid: TableUuid,
    tableRef: TableRef,
    sourceSnapshotId: SnapshotId,
    sourceSchemaId: SchemaId,
    sourcePartitionSpecId: PartitionSpecId,
    sourceSortOrderId: SortOrderId,
    sortFieldId: FieldId,
    selectedDataFiles: Vector[DataFileId],
    selectedDeleteFiles: Vector[DataFileId],
    targetFileSizeBytes: Long,
    rewriteMode: RewriteMode = RewriteMode.Sort
) {

  def selectedDataFileSet: Set[DataFileId] = selectedDataFiles.toSet

  def selectedDeleteFileSet: Set[DataFileId] = selectedDeleteFiles.toSet

  /** Structural checks that do not need the catalog. */
  def validate: Either[MaintenanceError, Unit] = {
    val problems = Vector.newBuilder[String]
    if (planId.value.isEmpty) problems += "plan ID is empty"
    if (tableRef.namespace.isEmpty) problems += "table namespace is empty"
    if (tableRef.name.isEmpty) problems += "table name is empty"
    if (targetFileSizeBytes <= 0L) problems += "target file size must be positive"
    if (sortFieldId.value <= 0) problems += "sort field ID must be positive"
    if (selectedDataFiles.isEmpty) problems += "no data files are selected"
    if (selectedDataFiles.distinct.size != selectedDataFiles.size)
      problems += "selected data files contain duplicates"
    if (selectedDeleteFiles.distinct.size != selectedDeleteFiles.size)
      problems += "selected delete files contain duplicates"
    val collected = problems.result()
    if (collected.isEmpty) Right(())
    else Left(MaintenanceError.InvalidPlan(collected.mkString("; ")))
  }
}

object MaintenancePlan {

  /** Pin a plan to an already-read source snapshot. Selected files are the snapshot's data and
    * delete files, so a later conflict check can prove each one is still live.
    */
  def fromSnapshot(
      planId: OptimizationPlanId,
      info: TableInfo,
      source: CurrentSnapshot,
      sortFieldId: FieldId,
      targetFileSizeBytes: Long,
      rewriteMode: RewriteMode = RewriteMode.Sort
  ): MaintenancePlan =
    MaintenancePlan(
      planId = planId,
      tableUuid = info.tableUuid,
      tableRef = info.ref,
      sourceSnapshotId = source.snapshot.snapshotId,
      sourceSchemaId = source.snapshot.schemaId,
      sourcePartitionSpecId = source.snapshot.partitionSpecId,
      sourceSortOrderId = source.snapshot.sortOrderId,
      sortFieldId = sortFieldId,
      selectedDataFiles = source.membership.dataFiles.map(_.fileId).sortBy(_.value),
      selectedDeleteFiles = source.membership.deleteFiles.map(_.fileId).sortBy(_.value),
      targetFileSizeBytes = targetFileSizeBytes,
      rewriteMode = rewriteMode
    )
}

/** A plan that passed validation against the current table state.
  *
  * Rewrite execution is intentionally absent in this phase. The validated snapshot, schema and
  * resolved column name are the inputs a later Spark backend will use.
  */
final case class ValidatedPlan(
    plan: MaintenancePlan,
    table: TableInfo,
    currentSnapshot: CurrentSnapshot,
    currentSchema: SchemaInfo,
    sortField: FieldInfo,
    sortColumnName: String,
    appendedDataFiles: Vector[DataFileId],
    notes: Vector[String]
)

/** Outcome of a committed rewrite.
  *
  * `beforeSnapshotId` is the plan's pinned source snapshot; `afterSnapshotId` is the table's
  * current snapshot after the Iceberg commit (or after a follow-up dangling-delete removal). Counts
  * come from the rewrite action and are cross-checked against fresh catalog membership.
  */
final case class MaintenanceResult(
    planId: OptimizationPlanId,
    tableUuid: TableUuid,
    beforeSnapshotId: SnapshotId,
    afterSnapshotId: SnapshotId,
    rewrittenDataBytes: Long,
    rewrittenFileCount: Long,
    durationMillis: Long,
    addedDataFileCount: Int = 0,
    removedDeleteFileCount: Int = 0,
    beforeDataFileCount: Int = 0,
    afterDataFileCount: Int = 0,
    beforeRecordCount: Long = 0L,
    afterRecordCount: Long = 0L,
    rewriteMode: RewriteMode = RewriteMode.Sort,
    cancellationRequested: Boolean = false,
    notes: Vector[String] = Vector.empty
)

/** Expected validation and conflict failures. Infrastructure exceptions remain exceptions. */
sealed trait MaintenanceError extends Product with Serializable {
  def detail: String
}

object MaintenanceError {

  final case class InvalidPlan(reason: String) extends MaintenanceError {
    override def detail: String = s"invalid maintenance plan: $reason"
  }

  final case class CatalogFailure(operation: String, reason: String) extends MaintenanceError {
    override def detail: String = s"catalog read failed for $operation: $reason"
  }

  final case class TableUuidMismatch(expected: TableUuid, actual: TableUuid)
      extends MaintenanceError {
    override def detail: String =
      s"table UUID changed: plan has ${expected.value}, catalog has ${actual.value}"
  }

  final case class SourceSnapshotMissing(
      snapshotId: SnapshotId,
      knownSnapshotCount: Int
  ) extends MaintenanceError {
    override def detail: String =
      s"source snapshot ${snapshotId.value} is no longer in table metadata " +
        s"($knownSnapshotCount snapshot(s) known)"
  }

  final case class NoCurrentSnapshot(tableUuid: TableUuid) extends MaintenanceError {
    override def detail: String = s"table ${tableUuid.value} has no current snapshot"
  }

  final case class SourceSchemaMissing(schemaId: SchemaId) extends MaintenanceError {
    override def detail: String =
      s"plan source schema ${schemaId.value} is no longer present in table metadata"
  }

  final case class CurrentSchemaMissing(schemaId: SchemaId) extends MaintenanceError {
    override def detail: String = s"current schema ${schemaId.value} is missing from table metadata"
  }

  final case class FieldMissing(
      fieldId: FieldId,
      schemaId: SchemaId,
      role: String
  ) extends MaintenanceError {
    override def detail: String =
      s"field ID ${fieldId.value} is missing from the $role schema ${schemaId.value}"
  }

  final case class FieldTypeChanged(
      fieldId: FieldId,
      expected: String,
      actual: String
  ) extends MaintenanceError {
    override def detail: String =
      s"field ID ${fieldId.value} changed type from '$expected' to '$actual'"
  }

  final case class UnsupportedFieldType(fieldId: FieldId, typeString: String)
      extends MaintenanceError {
    override def detail: String =
      s"field ID ${fieldId.value} has unsupported sort type '$typeString'"
  }

  final case class UnsupportedNestedField(fieldId: FieldId, name: String) extends MaintenanceError {
    override def detail: String =
      s"field ID ${fieldId.value} ('$name') is nested; only top-level primitive sort fields are supported"
  }

  final case class PartitionSpecChanged(
      expected: PartitionSpecId,
      actual: PartitionSpecId
  ) extends MaintenanceError {
    override def detail: String =
      s"partition spec changed from ${expected.value} to ${actual.value}"
  }

  final case class SortOrderChanged(expected: SortOrderId, actual: SortOrderId)
      extends MaintenanceError {
    override def detail: String =
      s"sort order changed from ${expected.value} to ${actual.value}"
  }

  final case class SelectedDataFilesMissing(
      paths: Vector[DataFileId],
      currentSnapshotId: SnapshotId
  ) extends MaintenanceError {
    override def detail: String =
      s"${paths.size} selected data file(s) are missing from snapshot ${currentSnapshotId.value}"
  }

  final case class SelectedDeleteFilesMissing(
      paths: Vector[DataFileId],
      currentSnapshotId: SnapshotId
  ) extends MaintenanceError {
    override def detail: String =
      s"${paths.size} selected delete file(s) are missing from snapshot ${currentSnapshotId.value}"
  }

  final case class DeleteFilesPresent(
      paths: Vector[DataFileId],
      currentSnapshotId: SnapshotId
  ) extends MaintenanceError {
    override def detail: String =
      s"${paths.size} new delete file(s) apply to the rewrite in snapshot ${currentSnapshotId.value}"
  }

  final case class FilesReplaced(operation: String, currentSnapshotId: SnapshotId)
      extends MaintenanceError {
    override def detail: String =
      s"snapshot ${currentSnapshotId.value} is a '$operation' operation; selected files may have been replaced"
  }

  final case class OverwriteDetected(operation: String, currentSnapshotId: SnapshotId)
      extends MaintenanceError {
    override def detail: String =
      s"snapshot ${currentSnapshotId.value} is a '$operation' operation; replan is required"
  }

  final case class HistoryDiverged(source: SnapshotId, current: SnapshotId)
      extends MaintenanceError {
    override def detail: String =
      s"source snapshot ${source.value} is not an ancestor of current snapshot ${current.value}"
  }

  final case class UnrecognizedChange(
      operation: Option[String],
      currentSnapshotId: SnapshotId
  ) extends MaintenanceError {
    override def detail: String =
      s"unrecognized change at snapshot ${currentSnapshotId.value} " +
        s"(operation ${operation.getOrElse("<unknown>")})"
  }

  /** A cooperative cancellation was observed before an Iceberg commit completed. The table still
    * points at the pre-rewrite snapshot, which is always a complete snapshot.
    */
  final case class RewriteCancelled(reason: String, sourceSnapshotId: SnapshotId)
      extends MaintenanceError {
    override def detail: String =
      s"rewrite of snapshot ${sourceSnapshotId.value} was cancelled: $reason"
  }

  /** The live table changed between validation and execution, so the rewrite action's
    * current-snapshot scan would no longer match the plan's selected files. Replan and rerun.
    */
  final case class RewriteScopeChanged(reason: String) extends MaintenanceError {
    override def detail: String = s"rewrite scope changed since validation: $reason"
  }

  /** The rewrite action produced no new snapshot. A plan that selected files should change
    * something; a silent no-op would be reported as success by mistake.
    */
  final case class RewriteProducedNoChange(sourceSnapshotId: SnapshotId) extends MaintenanceError {
    override def detail: String =
      s"rewrite produced no new snapshot; table is still at ${sourceSnapshotId.value}"
  }

  /** The committed snapshot failed the post-commit structural checks. */
  final case class RewriteVerificationFailed(sourceSnapshotId: SnapshotId, reason: String)
      extends MaintenanceError {
    override def detail: String =
      s"rewrite from snapshot ${sourceSnapshotId.value} failed verification: $reason"
  }

  /** The rewrite action failed before committing. Expected Spark/Iceberg failures are typed;
    * unexpected exceptions still escape this boundary.
    */
  final case class RewriteFailed(reason: String) extends MaintenanceError {
    override def detail: String = s"rewrite failed: $reason"
  }

  /** The validation-only backend refuses execution rather than silently pretending to rewrite. */
  final case class RewriteNotImplemented(backend: String) extends MaintenanceError {
    override def detail: String = s"rewrite execution is not implemented by backend '$backend'"
  }
}

/** Backend boundary for maintenance.
  *
  * The catalog-backed implementation validates and refuses execution. The Spark implementation
  * validates and executes through Iceberg's rewrite action; both must use the validated
  * snapshot/schema and must never bypass this boundary by editing table metadata directly.
  */
trait MaintenanceBackend {

  def backendName: String

  /** Validate a pinned plan against live catalog state. Conflict-policy violations are `Left`. */
  def validate(plan: MaintenancePlan): Either[MaintenanceError, ValidatedPlan]

  /** Execute an already-validated rewrite. */
  def rewrite(validated: ValidatedPlan): Either[MaintenanceError, MaintenanceResult]

  /** Execute with cooperative cancellation. Backends that cannot observe the token fall back to the
    * one-argument method after a pre-flight checkpoint.
    */
  def rewrite(
      validated: ValidatedPlan,
      cancellation: CancellationToken
  ): Either[MaintenanceError, MaintenanceResult] =
    try {
      cancellation.checkpoint("rewrite")
      rewrite(validated)
    } catch {
      case cancelled: RewriteCancelled =>
        Left(
          MaintenanceError.RewriteCancelled(
            cancelled.reason,
            validated.plan.sourceSnapshotId
          )
        )
    }
}
