// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.maintenance

import java.util.Locale

import scala.annotation.tailrec

import lakeindex.catalog.{
  CatalogAdapter,
  CatalogError,
  CurrentSnapshot,
  FieldInfo,
  SchemaInfo,
  TableInfo
}
import lakeindex.model.{DataFileId, SnapshotId}

/** Catalog-backed plan validation and conflict-policy enforcement.
  *
  * This backend only reads Iceberg metadata. It never commits, rewrites or deletes files. The
  * rewrite step will be added behind the same interface after this validation layer is trusted.
  */
final class CatalogMaintenanceBackend(adapter: CatalogAdapter) extends MaintenanceBackend {

  override val backendName: String = "catalog-validation"

  override def rewrite(
      validated: ValidatedPlan
  ): Either[MaintenanceError, MaintenanceResult] =
    Left(MaintenanceError.RewriteNotImplemented(backendName))

  override def validate(plan: MaintenancePlan): Either[MaintenanceError, ValidatedPlan] =
    for {
      _ <- plan.validate
      info <- adapter.loadTableInfo(plan.tableRef).left.map(catalogFailure)
      _ <- checkTableUuid(plan, info)
      _ <- checkSourceSnapshot(plan, info)
      current <- adapter.loadCurrentSnapshot(info).left.map(catalogFailure).flatMap {
        case Some(value) => Right(value)
        case None        => Left(MaintenanceError.NoCurrentSnapshot(info.tableUuid))
      }
      schema <- checkSchema(plan, info)
      _ <- checkPartitionAndSort(plan, info, current)
      validated <- evaluateConflict(plan, info, current, schema)
    } yield validated

  private def checkTableUuid(
      plan: MaintenancePlan,
      info: TableInfo
  ): Either[MaintenanceError, Unit] =
    if (info.tableUuid == plan.tableUuid) Right(())
    else Left(MaintenanceError.TableUuidMismatch(plan.tableUuid, info.tableUuid))

  private def checkSourceSnapshot(
      plan: MaintenancePlan,
      info: TableInfo
  ): Either[MaintenanceError, Unit] =
    if (info.snapshotIds.contains(plan.sourceSnapshotId)) Right(())
    else
      Left(
        MaintenanceError.SourceSnapshotMissing(
          plan.sourceSnapshotId,
          info.snapshotIds.size
        )
      )

  private def checkSchema(
      plan: MaintenancePlan,
      info: TableInfo
  ): Either[MaintenanceError, SchemaResolution] =
    for {
      sourceSchema <- info.schemas
        .find(_.schemaId == plan.sourceSchemaId)
        .toRight(MaintenanceError.SourceSchemaMissing(plan.sourceSchemaId))
      currentSchema <- info.schemas
        .find(_.schemaId == info.currentSchemaId)
        .toRight(MaintenanceError.CurrentSchemaMissing(info.currentSchemaId))
      sourceField <- sourceSchema.fields
        .find(_.fieldId == plan.sortFieldId)
        .toRight(MaintenanceError.FieldMissing(plan.sortFieldId, sourceSchema.schemaId, "source"))
      currentField <- currentSchema.fields
        .find(_.fieldId == plan.sortFieldId)
        .toRight(MaintenanceError.FieldMissing(plan.sortFieldId, currentSchema.schemaId, "current"))
      _ <-
        if (sourceField.typeString == currentField.typeString) Right(())
        else
          Left(
            MaintenanceError.FieldTypeChanged(
              plan.sortFieldId,
              sourceField.typeString,
              currentField.typeString
            )
          )
      _ <-
        if (currentField.name.contains("."))
          Left(
            MaintenanceError.UnsupportedNestedField(plan.sortFieldId, currentField.name)
          )
        else Right(())
      _ <-
        if (MaintenanceFieldTypes.isSupportedPrimitive(currentField.typeString)) Right(())
        else
          Left(
            MaintenanceError.UnsupportedFieldType(plan.sortFieldId, currentField.typeString)
          )
      notes = Vector(
        Option.when(sourceField.name != currentField.name)(
          s"field ID ${plan.sortFieldId.value} was renamed from '${sourceField.name}' to " +
            s"'${currentField.name}'; resolved by field ID"
        ),
        Option.when(info.currentSchemaId != plan.sourceSchemaId)(
          s"schema changed from ${plan.sourceSchemaId.value} to ${info.currentSchemaId.value}; " +
            "the selected field ID still resolves with the same type"
        )
      ).flatten
    } yield SchemaResolution(currentSchema, currentField, notes)

  private def checkPartitionAndSort(
      plan: MaintenancePlan,
      info: TableInfo,
      current: CurrentSnapshot
  ): Either[MaintenanceError, Unit] =
    if (current.snapshot.partitionSpecId != plan.sourcePartitionSpecId)
      Left(
        MaintenanceError.PartitionSpecChanged(
          plan.sourcePartitionSpecId,
          current.snapshot.partitionSpecId
        )
      )
    else if (info.defaultSortOrderId != plan.sourceSortOrderId)
      Left(MaintenanceError.SortOrderChanged(plan.sourceSortOrderId, info.defaultSortOrderId))
    else Right(())

  private def evaluateConflict(
      plan: MaintenancePlan,
      info: TableInfo,
      current: CurrentSnapshot,
      schema: SchemaResolution
  ): Either[MaintenanceError, ValidatedPlan] = {
    val currentSnapshotId = current.snapshot.snapshotId
    val currentData = current.membership.dataFiles.map(_.fileId).toSet
    val currentDeletes = current.membership.deleteFiles.map(_.fileId).toSet
    val missingData = plan.selectedDataFiles.filterNot(currentData.contains)
    val missingDeletes = plan.selectedDeleteFiles.filterNot(currentDeletes.contains)
    val newDeletes = (currentDeletes -- plan.selectedDeleteFileSet).toVector.sortBy(_.value)

    def validated(appended: Vector[DataFileId], extraNotes: Vector[String]): ValidatedPlan =
      ValidatedPlan(
        plan = plan,
        table = info,
        currentSnapshot = current,
        currentSchema = schema.currentSchema,
        sortField = schema.field,
        sortColumnName = schema.field.name,
        appendedDataFiles = appended,
        notes = (schema.notes ++ extraNotes).distinct.sorted
      )

    if (currentSnapshotId == plan.sourceSnapshotId) {
      if (missingData.nonEmpty)
        Left(MaintenanceError.SelectedDataFilesMissing(missingData, currentSnapshotId))
      else if (missingDeletes.nonEmpty)
        Left(MaintenanceError.SelectedDeleteFilesMissing(missingDeletes, currentSnapshotId))
      else Right(validated(Vector.empty, Vector("no change since the plan's source snapshot")))
    } else if (!isAncestor(plan.sourceSnapshotId, currentSnapshotId, info.snapshotParents)) {
      Left(MaintenanceError.HistoryDiverged(plan.sourceSnapshotId, currentSnapshotId))
    } else
      current.operation.map(_.toLowerCase(Locale.ROOT)) match {
        case Some("overwrite") =>
          Left(MaintenanceError.OverwriteDetected("overwrite", currentSnapshotId))
        case Some("replace") =>
          Left(MaintenanceError.FilesReplaced("replace", currentSnapshotId))
        case Some("append") =>
          if (missingData.nonEmpty)
            Left(MaintenanceError.SelectedDataFilesMissing(missingData, currentSnapshotId))
          else if (missingDeletes.nonEmpty)
            Left(MaintenanceError.SelectedDeleteFilesMissing(missingDeletes, currentSnapshotId))
          else if (newDeletes.nonEmpty)
            Left(MaintenanceError.DeleteFilesPresent(newDeletes, currentSnapshotId))
          else {
            val appended = (currentData -- plan.selectedDataFileSet).toVector.sortBy(_.value)
            Right(
              validated(
                appended,
                Vector(
                  s"append-only change: ${appended.size} new data file(s) are not part of this rewrite"
                )
              )
            )
          }
        case Some("delete") =>
          if (currentDeletes.nonEmpty)
            Left(
              MaintenanceError.DeleteFilesPresent(
                currentDeletes.toVector.sortBy(_.value),
                currentSnapshotId
              )
            )
          else Left(MaintenanceError.UnrecognizedChange(Some("delete"), currentSnapshotId))
        case other => Left(MaintenanceError.UnrecognizedChange(other, currentSnapshotId))
      }
  }

  @tailrec
  private def isAncestor(
      source: SnapshotId,
      candidate: SnapshotId,
      parents: Map[SnapshotId, Option[SnapshotId]],
      visited: Set[SnapshotId] = Set.empty
  ): Boolean =
    if (candidate == source) true
    else if (visited.contains(candidate)) false
    else
      parents.get(candidate).flatten match {
        case Some(parent) => isAncestor(source, parent, parents, visited + candidate)
        case None         => false
      }

  private def catalogFailure(error: CatalogError): MaintenanceError =
    MaintenanceError.CatalogFailure(error.operation, error.detail)
}

private[maintenance] final case class SchemaResolution(
    currentSchema: SchemaInfo,
    field: FieldInfo,
    notes: Vector[String]
)
