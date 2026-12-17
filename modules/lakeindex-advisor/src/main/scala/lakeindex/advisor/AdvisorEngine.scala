// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.advisor

import lakeindex.advisor.cost.{CandidateEstimate, CostModel}
import lakeindex.advisor.evidence.{AdvisorEvidence, AdvisorTable, FieldUsage}
import lakeindex.advisor.plan.{OptimizationPlan, PlanAction, PlanExclusion}
import lakeindex.advisor.policy.OptimizationPolicy
import lakeindex.model.FieldId

/** Pure, deterministic advisor.
  *
  * The engine contains no table or column names. It reads evidence and policy only. Every exclusion
  * carries the gate that stopped it, and every action carries the evidence, estimates, confidence,
  * unknowns and safety constraints needed to review it.
  */
object AdvisorEngine {

  def plan(policy: OptimizationPolicy, evidence: AdvisorEvidence): OptimizationPlan = {
    val exclusions = Vector.newBuilder[PlanExclusion]

    val tableWinners = evidence.tables.flatMap { table =>
      tableCandidate(table, evidence, policy, exclusions)
    }

    val ordered = tableWinners.sortBy(estimate =>
      (-estimate.netValue, estimate.tableUuid.value.toString, estimate.fieldId.value)
    )

    var remainingBytes = policy.rewriteByteBudget
    val accepted = Vector.newBuilder[CandidateEstimate]
    var acceptedCount = 0

    ordered.foreach { candidate =>
      if (acceptedCount >= policy.maxTablesPerRun) {
        exclusions += PlanExclusion(
          Some(candidate.tableUuid),
          Some(candidate.tableName),
          Some(candidate.fieldId),
          Some(candidate.fieldName),
          "max_tables_per_run_reached",
          s"the plan already contains ${policy.maxTablesPerRun} table(s)"
        )
      } else if (candidate.rewriteBytes > remainingBytes) {
        exclusions += PlanExclusion(
          Some(candidate.tableUuid),
          Some(candidate.tableName),
          Some(candidate.fieldId),
          Some(candidate.fieldName),
          "rewrite_byte_budget_exceeded",
          s"rewrite needs ${candidate.rewriteBytes} bytes but only $remainingBytes bytes remain"
        )
      } else if (
        candidate.estimatedRewriteSeconds * 1000L > policy.rewriteWallClockBudget.toMillis
      ) {
        exclusions += PlanExclusion(
          Some(candidate.tableUuid),
          Some(candidate.tableName),
          Some(candidate.fieldId),
          Some(candidate.fieldName),
          "rewrite_wall_clock_budget_exceeded",
          s"estimated ${candidate.estimatedRewriteSeconds}s exceeds the " +
            s"${policy.rewriteWallClockBudget.toMillis / 1000}s budget"
        )
      } else {
        accepted += candidate
        acceptedCount += 1
        remainingBytes -= candidate.rewriteBytes
      }
    }

    val actions = accepted
      .result()
      .map(candidate => PlanAction(candidate, safetyConstraints(candidate, policy)))
    val allExclusions = exclusions.result()
    val noOpReason =
      if (actions.nonEmpty) None
      else Some(noOpReasonFor(evidence, allExclusions, policy))

    OptimizationPlan.create(
      policy = policy,
      workload = evidence.workload,
      actions = actions,
      excluded = allExclusions,
      noOpReason = noOpReason
    )
  }

  private def tableCandidate(
      table: AdvisorTable,
      evidence: AdvisorEvidence,
      policy: OptimizationPolicy,
      exclusions: scala.collection.mutable.Builder[PlanExclusion, Vector[PlanExclusion]]
  ): Option[CandidateEstimate] = {
    val usage = evidence.workload.tables.get(table.tableUuid)

    if (table.currentSnapshotId.isEmpty) {
      exclusions += tableExclusion(
        table,
        "missing_current_snapshot",
        "the table has no current snapshot"
      )
      None
    } else if (table.deleteFileCount > 0) {
      exclusions += tableExclusion(
        table,
        "delete_files_present",
        s"${table.deleteFileCount} delete file(s) are present; the MVP does not plan around them"
      )
      None
    } else if (table.dataFiles.isEmpty) {
      exclusions += tableExclusion(table, "no_data_files", "the current snapshot has no data files")
      None
    } else if (table.dataBytes < policy.minTableBytes) {
      exclusions += tableExclusion(
        table,
        "table_bytes_below_min_table_bytes",
        s"${table.dataBytes} bytes is below min_table_bytes ${policy.minTableBytes}"
      )
      None
    } else if (table.fields.isEmpty) {
      exclusions += tableExclusion(
        table,
        "missing_current_schema",
        "the current schema has no fields"
      )
      None
    } else {
      val fields = usage.map(_.fields.toVector.sortBy(_._1.value)).getOrElse(Vector.empty)
      val active = fields.filter { case (_, fieldUsage) => fieldUsage.filterExecutions > 0 }
      if (active.isEmpty) {
        exclusions += tableExclusion(
          table,
          "no_observed_filter_columns",
          "the workload filters no column of this table"
        )
        None
      } else {
        val viable = Vector.newBuilder[CandidateEstimate]
        active.foreach { case (fieldId, fieldUsage) =>
          evaluateField(table, fieldUsage, policy, exclusions).foreach(viable += _)
        }
        val candidates = viable.result()
        if (candidates.isEmpty) None
        else {
          val winner =
            candidates.sortBy(candidate => (-candidate.netValue, candidate.fieldId.value)).head
          candidates.filterNot(_.fieldId == winner.fieldId).foreach { other =>
            exclusions += PlanExclusion(
              Some(table.tableUuid),
              Some(table.tableName),
              Some(other.fieldId),
              Some(other.fieldName),
              "lower_net_value_within_table",
              s"net value ${other.netValue} is below the selected field's ${winner.netValue}"
            )
          }
          Some(winner)
        }
      }
    }
  }

  private def evaluateField(
      table: AdvisorTable,
      usage: FieldUsage,
      policy: OptimizationPolicy,
      exclusions: scala.collection.mutable.Builder[PlanExclusion, Vector[PlanExclusion]]
  ): Option[CandidateEstimate] = {
    val field = table.field(usage.fieldId)
    field match {
      case None =>
        exclusions += fieldExclusion(
          table,
          usage.fieldId,
          usage.fieldName,
          "field_metadata_missing",
          "the field is no longer present in the current schema"
        )
        None
      case Some(info) =>
        if (!lakeindex.advisor.evidence.BoundsDecoder.isSortable(info.typeString)) {
          exclusions += fieldExclusion(
            table,
            usage.fieldId,
            usage.fieldName,
            "unsupported_sort_type",
            s"type '${info.typeString}' has no truncation-safe ordering for locality"
          )
          None
        } else {
          val estimate = CostModel.evaluate(table, usage, policy)
          estimate.locality.expectedFilePruneFraction match {
            case None =>
              exclusions += fieldExclusion(
                table,
                usage.fieldId,
                usage.fieldName,
                "prune_estimate_unavailable",
                "no comparable file ranges for this field"
              )
              None
            case Some(fraction) if fraction < policy.minExpectedFilePruneFraction =>
              exclusions += fieldExclusion(
                table,
                usage.fieldId,
                usage.fieldName,
                "expected_file_prune_fraction_below_minimum",
                s"$fraction is below min_expected_file_prune_fraction " +
                  policy.minExpectedFilePruneFraction
              )
              None
            case Some(_) if estimate.netValue <= 0.0 =>
              exclusions += fieldExclusion(
                table,
                usage.fieldId,
                usage.fieldName,
                "net_value_not_positive",
                s"net value ${estimate.netValue} is not positive"
              )
              None
            case Some(_) => Some(estimate)
          }
        }
    }
  }

  private def safetyConstraints(
      estimate: CandidateEstimate,
      policy: OptimizationPolicy
  ): Vector[String] =
    Vector(
      s"source snapshot ${estimate.sourceSnapshotId.value} must still be current before apply; " +
        "replan on any incompatible change",
      s"source schema ${estimate.sourceSchemaId.value} must still be the table's current schema",
      "plan and apply are separate; this plan is dry-run only",
      "do not change the partition spec or field IDs",
      "do not delete files immediately after the rewrite; keep old snapshots until expiry",
      "preserve sort-order metadata and delete-file semantics",
      s"this action spends ${estimate.rewriteBytes} bytes of the " +
        s"${policy.rewriteByteBudget}-byte run budget"
    )

  private def noOpReasonFor(
      evidence: AdvisorEvidence,
      exclusions: Vector[PlanExclusion],
      policy: OptimizationPolicy
  ): String = {
    val tableByteGates = exclusions.filter(_.gate == "table_bytes_below_min_table_bytes")
    if (evidence.tables.isEmpty)
      "no inventoried tables matched the workload"
    else if (
      exclusions.nonEmpty && exclusions.forall(_.gate == "table_bytes_below_min_table_bytes")
    )
      s"all ${tableByteGates.size} applicable table(s) are below min_table_bytes " +
        s"${policy.minTableBytes}; see excluded reasons"
    else if (exclusions.isEmpty)
      "no observed filter column had usable bounds and engine statistics"
    else "no candidate passed the policy gates; see excluded reasons"
  }

  private def tableExclusion(
      table: AdvisorTable,
      gate: String,
      reason: String
  ): PlanExclusion =
    PlanExclusion(
      tableUuid = Some(table.tableUuid),
      tableName = Some(table.tableName),
      fieldId = None,
      fieldName = None,
      gate = gate,
      reason = reason
    )

  private def fieldExclusion(
      table: AdvisorTable,
      fieldId: FieldId,
      fieldName: String,
      gate: String,
      reason: String
  ): PlanExclusion =
    PlanExclusion(
      tableUuid = Some(table.tableUuid),
      tableName = Some(table.tableName),
      fieldId = Some(fieldId),
      fieldName = Some(fieldName),
      gate = gate,
      reason = reason
    )
}
