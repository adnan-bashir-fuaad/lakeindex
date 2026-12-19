// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import lakeindex.advisor.plan.{OptimizationPlan, RewriteAction}
import lakeindex.catalog.SchemaInfo
import lakeindex.model.FieldId

/** One advisor action translated to the `bench_opt` variant. */
final case class RewriteTarget(tableName: String, fieldName: String, fieldId: FieldId)

sealed trait RewriteTargetError extends Product with Serializable {
  def detail: String
}

object RewriteTargetError {
  final case class TableOutsideScope(table: String, allowed: Vector[String])
      extends RewriteTargetError {
    override def detail: String =
      s"advisor action targets '$table', which is not one of the copied tables " +
        s"(${allowed.mkString(", ")})"
  }
  final case class DuplicateTable(table: String) extends RewriteTargetError {
    override def detail: String = s"the plan has more than one action for table '$table'"
  }
  final case class NonRewriteAction(table: String, actionType: String) extends RewriteTargetError {
    override def detail: String =
      s"the plan contains a non-rewrite action '$actionType' for table '$table'; " +
        "the quick benchmark expects the legacy rewrite policy profile"
  }
  final case class FieldNotFound(table: String, fieldName: String) extends RewriteTargetError {
    override def detail: String =
      s"sort field '$fieldName' is missing from the $table current schema"
  }
  final case class FieldAmbiguous(table: String, fieldName: String, matches: Int)
      extends RewriteTargetError {
    override def detail: String =
      s"sort field '$fieldName' matches $matches columns in the $table current schema"
  }
  final case class FieldIdMismatch(
      table: String,
      fieldName: String,
      planFieldId: FieldId,
      variantFieldId: FieldId
  ) extends RewriteTargetError {
    override def detail: String =
      s"field ID mismatch for $table.$fieldName: the plan recorded ${planFieldId.value}, " +
        s"the copied table has ${variantFieldId.value}"
  }
}

/** Resolves advisor plan actions onto the `bench_opt` copies, fail-closed.
  *
  * The advisor plan pins the `bench_base` table UUID, snapshot and field ID. `bench_opt` is a new
  * physical table with its own UUID and snapshot, so the plan cannot be applied verbatim; the
  * bridge is the sort field's name, which both tables share because the copy is `SELECT *` of the
  * same column list. The resolved field ID must still equal the plan's ID: if it does not, the
  * variant is not the table we think it is and the run fails instead of sorting a different column.
  */
object RewriteTargets {

  def fromPlan(
      plan: OptimizationPlan,
      allowedTables: Vector[String]
  ): Either[RewriteTargetError, Vector[RewriteTarget]] = {
    val nonRewrite = plan.actions.collectFirst {
      case action if !action.isInstanceOf[RewriteAction] =>
        RewriteTargetError.NonRewriteAction(action.estimateTableName, action.actionType)
    }
    nonRewrite match {
      case Some(error) => Left(error)
      case None =>
        fromTargets(
          plan.actions.collect { case action: RewriteAction =>
            RewriteTarget(
              tableName = action.estimate.tableName,
              fieldName = action.estimate.fieldName,
              fieldId = action.estimate.fieldId
            )
          },
          allowedTables
        )
    }
  }

  /** Scope check preserving the plan's action order. Fails on the first out-of-scope table or
    * duplicate action.
    */
  def fromTargets(
      targets: Vector[RewriteTarget],
      allowedTables: Vector[String]
  ): Either[RewriteTargetError, Vector[RewriteTarget]] = {
    val allowed = allowedTables.toSet
    val builder = Vector.newBuilder[RewriteTarget]
    var seen = Set.empty[String]
    var error: Option[RewriteTargetError] = None
    targets.foreach { target =>
      if (error.isEmpty) {
        if (!allowed.contains(target.tableName))
          error = Some(RewriteTargetError.TableOutsideScope(target.tableName, allowedTables))
        else if (seen.contains(target.tableName))
          error = Some(RewriteTargetError.DuplicateTable(target.tableName))
        else {
          seen += target.tableName
          builder += target
        }
      }
    }
    error match {
      case Some(value) => Left(value)
      case None        => Right(builder.result())
    }
  }

  /** Find the target column by name in the variant's current schema and require the plan's field ID
    * to match. Names are never guessed: zero or multiple matches fail.
    */
  def resolveField(
      target: RewriteTarget,
      schema: SchemaInfo
  ): Either[RewriteTargetError, FieldId] = {
    val matches = schema.fields.filter(_.name == target.fieldName)
    matches match {
      case Vector() =>
        Left(RewriteTargetError.FieldNotFound(target.tableName, target.fieldName))
      case Vector(field) if field.fieldId == target.fieldId => Right(field.fieldId)
      case Vector(field) =>
        Left(
          RewriteTargetError.FieldIdMismatch(
            target.tableName,
            target.fieldName,
            target.fieldId,
            field.fieldId
          )
        )
      case many =>
        Left(RewriteTargetError.FieldAmbiguous(target.tableName, target.fieldName, many.size))
    }
  }
}
