// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.maintenance

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.catalog.TableRef
import lakeindex.model._

final class MaintenancePlanSpec extends AnyFunSuite {

  private def plan(
      planId: OptimizationPlanId = OptimizationPlanId.random(),
      selectedDataFiles: Vector[DataFileId] = Vector(DataFileId("s3://fixture/a.parquet")),
      targetFileSizeBytes: Long = 16777216L,
      sortFieldId: FieldId = FieldId(1)
  ): MaintenancePlan =
    MaintenancePlan(
      planId = planId,
      tableUuid = TableUuid.random(),
      tableRef = TableRef("ns", "table"),
      sourceSnapshotId = SnapshotId(1L),
      sourceSchemaId = SchemaId(0),
      sourcePartitionSpecId = PartitionSpecId(0),
      sourceSortOrderId = SortOrderId(0),
      sortFieldId = sortFieldId,
      selectedDataFiles = selectedDataFiles,
      selectedDeleteFiles = Vector.empty,
      targetFileSizeBytes = targetFileSizeBytes
    )

  test("a structurally valid plan is accepted") {
    assert(plan().validate == Right(()))
  }

  test("empty selected files, invalid sizes, duplicate files and empty IDs fail closed") {
    assert(
      plan(selectedDataFiles = Vector.empty).validate match {
        case Left(_: MaintenanceError.InvalidPlan) => true
        case _                                     => false
      }
    )
    assert(
      plan(targetFileSizeBytes = 0L).validate match {
        case Left(_: MaintenanceError.InvalidPlan) => true
        case _                                     => false
      }
    )
    assert(
      plan(
        selectedDataFiles = Vector(
          DataFileId("s3://fixture/a.parquet"),
          DataFileId("s3://fixture/a.parquet")
        )
      ).validate match {
        case Left(_: MaintenanceError.InvalidPlan) => true
        case _                                     => false
      }
    )
    assert(
      plan(planId = OptimizationPlanId("")).validate match {
        case Left(_: MaintenanceError.InvalidPlan) => true
        case _                                     => false
      }
    )
    assert(
      plan(sortFieldId = FieldId(0)).validate match {
        case Left(_: MaintenanceError.InvalidPlan) => true
        case _                                     => false
      }
    )
  }

  test("the default rewrite mode is sort and bin-pack plans validate structurally") {
    assert(plan().rewriteMode == RewriteMode.Sort)
    assert(plan().copy(rewriteMode = RewriteMode.BinPack).validate == Right(()))
  }

  test("primitive sort types are supported and complex types are not") {
    Vector(
      "boolean",
      "int",
      "long",
      "date",
      "timestamp",
      "string",
      "uuid",
      "binary",
      "decimal(10, 2)",
      "fixed[16]"
    ).foreach(typeString =>
      assert(MaintenanceFieldTypes.isSupportedPrimitive(typeString), typeString)
    )

    Vector("", "struct<x:bigint>", "list<bigint>", "map<string, bigint>").foreach { typeString =>
      assert(!MaintenanceFieldTypes.isSupportedPrimitive(typeString), typeString)
    }
  }
}
