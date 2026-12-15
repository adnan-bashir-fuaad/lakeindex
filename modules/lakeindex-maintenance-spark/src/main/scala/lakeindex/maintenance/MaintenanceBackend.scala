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
    targetFileSizeBytes: Long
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
      targetFileSizeBytes: Long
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
      targetFileSizeBytes = targetFileSizeBytes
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

/** Result of a future rewrite. Deliberately complete enough that the Spark backend can fill it
  * without changing the interface.
  */
final case class MaintenanceResult(
    planId: OptimizationPlanId,
    tableUuid: TableUuid,
    beforeSnapshotId: SnapshotId,
    afterSnapshotId: SnapshotId,
    rewrittenDataBytes: Long,
    rewrittenFileCount: Long,
    durationMillis: Long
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

  /** Rewrite execution is added in the next Phase 6 step. The validation backend refuses rather
    * than silently pretending to rewrite.
    */
  final case class RewriteNotImplemented(backend: String) extends MaintenanceError {
    override def detail: String = s"rewrite execution is not implemented by backend '$backend'"
  }
}

/** Backend boundary for maintenance.
  *
  * The interface includes execution so the Spark backend can be added without changing callers.
  * This phase's catalog-backed implementation validates and refuses execution with
  * [[MaintenanceError.RewriteNotImplemented]]. A rewrite must use the validated snapshot/schema and
  * must never bypass this boundary by calling the catalog directly.
  */
trait MaintenanceBackend {

  def backendName: String

  /** Validate a pinned plan against live catalog state. Conflict-policy violations are `Left`. */
  def validate(plan: MaintenancePlan): Either[MaintenanceError, ValidatedPlan]

  /** Execute an already-validated rewrite. Not implemented in the validation phase. */
  def rewrite(validated: ValidatedPlan): Either[MaintenanceError, MaintenanceResult]
}
