// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.advisor

import lakeindex.advisor.cost.{CandidateEstimate, CostModel, IndexCandidateEstimate}
import lakeindex.advisor.evidence.{AdvisorEvidence, AdvisorTable, FieldUsage}
import lakeindex.advisor.plan.{
  IndexAction,
  OptimizationPlan,
  PlanAction,
  PlanExclusion,
  PlanGuidance,
  RewriteAction
}
import lakeindex.advisor.policy.OptimizationPolicy
import lakeindex.model.{FieldId, TableUuid}

/** Pure, deterministic advisor (ARCHITECTURE §6).
  *
  * The engine contains no table or column names. It reads evidence and policy only. Every exclusion
  * carries the gate that stopped it, and every action carries the evidence, estimates, confidence,
  * unknowns and safety constraints needed to review it.
  *
  * Default behaviour is index-first: sidecar index actions plus non-executable guidance are
  * recommended and data rewrites are not. A policy may set `recommend_rewrites: true` to reach the
  * legacy rewrite planner (the TPC-H quick benchmark profile does this to preserve the Phase 7
  * 30-minute contract).
  */
object AdvisorEngine {

  def plan(policy: OptimizationPolicy, evidence: AdvisorEvidence): OptimizationPlan =
    if (policy.recommendRewrites) planRewrites(policy, evidence)
    else if (policy.limitedRewrites) planLimited(policy, evidence)
    else if (policy.sidecarIndexEnabled) planIndexes(policy, evidence)
    else
      OptimizationPlan.create(
        policy = policy,
        workload = evidence.workload,
        actions = Vector.empty,
        excluded = Vector.empty,
        noOpReason = Some(
          "sidecar indexing is disabled by policy and rewrite recommendations are off"
        )
      )

  // --- index-first planning ---------------------------------------------------

  private def planIndexes(
      policy: OptimizationPolicy,
      evidence: AdvisorEvidence
  ): OptimizationPlan = {
    val exclusions = Vector.newBuilder[PlanExclusion]
    val viable = Vector.newBuilder[IndexCandidateEstimate]

    evidence.tables.foreach { table =>
      indexCandidates(table, evidence, policy, exclusions, viable)
    }

    val ordered = viable
      .result()
      .sortBy(candidate =>
        (-candidate.netValue, candidate.tableUuid.value.toString, candidate.fieldId.value)
      )

    var remainingBytes = policy.indexByteBudget
    val acceptedTables = scala.collection.mutable.LinkedHashSet.empty[TableUuid]
    val acceptedPerTable = scala.collection.mutable.Map.empty[TableUuid, Int]
    val accepted = Vector.newBuilder[IndexCandidateEstimate]

    ordered.foreach { candidate =>
      val tableAccepted = acceptedPerTable.getOrElse(candidate.tableUuid, 0)
      if (
        !acceptedTables.contains(
          candidate.tableUuid
        ) && acceptedTables.size >= policy.maxTablesPerRun
      ) {
        exclusions += PlanExclusion(
          Some(candidate.tableUuid),
          Some(candidate.tableName),
          Some(candidate.fieldId),
          Some(candidate.fieldName),
          "max_tables_per_run_reached",
          s"the plan already contains ${policy.maxTablesPerRun} table(s)"
        )
      } else if (tableAccepted >= policy.maxIndexedFieldsPerTable) {
        exclusions += PlanExclusion(
          Some(candidate.tableUuid),
          Some(candidate.tableName),
          Some(candidate.fieldId),
          Some(candidate.fieldName),
          "max_indexed_fields_per_table_reached",
          s"the table already has $tableAccepted indexed field(s) in this plan"
        )
      } else if (candidate.tableBytes > remainingBytes) {
        exclusions += PlanExclusion(
          Some(candidate.tableUuid),
          Some(candidate.tableName),
          Some(candidate.fieldId),
          Some(candidate.fieldName),
          "index_byte_budget_exceeded",
          s"build needs ${candidate.tableBytes} bytes but only $remainingBytes bytes remain"
        )
      } else if (candidate.estimatedBuildSeconds * 1000L > policy.indexWallClockBudget.toMillis) {
        exclusions += PlanExclusion(
          Some(candidate.tableUuid),
          Some(candidate.tableName),
          Some(candidate.fieldId),
          Some(candidate.fieldName),
          "index_wall_clock_budget_exceeded",
          s"estimated ${candidate.estimatedBuildSeconds}s exceeds the " +
            s"${policy.indexWallClockBudget.toMillis / 1000}s budget"
        )
      } else {
        accepted += candidate
        acceptedTables += candidate.tableUuid
        acceptedPerTable.update(candidate.tableUuid, tableAccepted + 1)
        remainingBytes -= candidate.tableBytes
      }
    }

    val acceptedCandidates = accepted.result()
    val actions: Vector[PlanAction] = acceptedCandidates.map(candidate =>
      IndexAction(candidate, indexSafetyConstraints(candidate, policy))
    )
    val guidance = indexGuidance(acceptedCandidates, evidence)
    val allExclusions = exclusions.result()
    val noOpReason =
      if (actions.nonEmpty) None
      else Some(noOpReasonFor(evidence, allExclusions, policy.minTableBytes))

    OptimizationPlan.create(
      policy = policy,
      workload = evidence.workload,
      actions = actions,
      excluded = allExclusions,
      noOpReason = noOpReason,
      guidance = guidance
    )
  }

  private def indexCandidates(
      table: AdvisorTable,
      evidence: AdvisorEvidence,
      policy: OptimizationPolicy,
      exclusions: scala.collection.mutable.Builder[PlanExclusion, Vector[PlanExclusion]],
      viable: scala.collection.mutable.Builder[IndexCandidateEstimate, Vector[
        IndexCandidateEstimate
      ]]
  ): Unit = {
    val usage = evidence.workload.tables.get(table.tableUuid)
    if (table.currentSnapshotId.isEmpty) {
      exclusions += tableExclusion(
        table,
        "missing_current_snapshot",
        "the table has no current snapshot"
      )
    } else if (table.dataFiles.isEmpty) {
      exclusions += tableExclusion(table, "no_data_files", "the current snapshot has no data files")
    } else if (table.dataBytes < policy.minTableBytes) {
      exclusions += tableExclusion(
        table,
        "table_bytes_below_min_table_bytes",
        s"${table.dataBytes} bytes is below min_table_bytes ${policy.minTableBytes}"
      )
    } else if (table.fields.isEmpty) {
      exclusions += tableExclusion(
        table,
        "missing_current_schema",
        "the current schema has no fields"
      )
    } else {
      val fields = usage.map(_.fields.toVector.sortBy(_._1.value)).getOrElse(Vector.empty)
      val active = fields.filter { case (_, fieldUsage) => fieldUsage.filterExecutions > 0 }
      if (active.isEmpty) {
        exclusions += tableExclusion(
          table,
          "no_observed_filter_columns",
          "the workload filters no column of this table"
        )
      } else {
        active.foreach { case (fieldId, fieldUsage) =>
          evaluateIndexField(table, fieldUsage, policy, exclusions).foreach(viable += _)
        }
      }
    }
  }

  private def evaluateIndexField(
      table: AdvisorTable,
      usage: FieldUsage,
      policy: OptimizationPolicy,
      exclusions: scala.collection.mutable.Builder[PlanExclusion, Vector[PlanExclusion]]
  ): Option[IndexCandidateEstimate] =
    table.field(usage.fieldId) match {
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
            "unsupported_index_type",
            s"type '${info.typeString}' has no truncation-safe ordering for sidecar pruning"
          )
          None
        } else {
          val estimate = CostModel.evaluateIndex(table, usage, policy)
          estimate.expectedIndexPruneFraction match {
            case None =>
              exclusions += fieldExclusion(
                table,
                usage.fieldId,
                usage.fieldName,
                "prune_estimate_unavailable",
                "no comparable file ranges for this field"
              )
              None
            case Some(fraction) if fraction < policy.minExpectedIndexPruneFraction =>
              exclusions += fieldExclusion(
                table,
                usage.fieldId,
                usage.fieldName,
                "expected_index_prune_fraction_below_minimum",
                s"$fraction is below min_expected_index_prune_fraction " +
                  policy.minExpectedIndexPruneFraction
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

  private def indexGuidance(
      candidates: Vector[IndexCandidateEstimate],
      evidence: AdvisorEvidence
  ): Vector[PlanGuidance] = {
    val byTable = candidates.groupBy(_.tableUuid)
    byTable.toVector.sortBy(_._1.value.toString).flatMap { case (tableUuid, estimates) =>
      val first = estimates.minBy(_.fieldId.value)
      val fields = estimates.map(_.fieldId).distinct.sortBy(_.value)
      val activeFields = evidence.workload.tables
        .get(tableUuid)
        .map(
          _.fields.toVector
            .filter(_._2.filterExecutions > 0)
            .map(_._1)
            .sortBy(_.value)
        )
        .getOrElse(Vector.empty)
      val base = Vector(
        PlanGuidance(
          tableUuid = Some(tableUuid),
          tableName = Some(first.tableName),
          kind = "writer-page-indexes",
          fieldIds = fields,
          message =
            "ensure writers emit Parquet ColumnIndex/OffsetIndex and bloom filters for new files",
          reason =
            "sidecar indexes cover existing files without rewriting them; stock readers still benefit from in-file page indexes and bloom filters"
        ),
        PlanGuidance(
          tableUuid = Some(tableUuid),
          tableName = Some(first.tableName),
          kind = "stock-reader-settings",
          fieldIds = fields,
          message =
            "verify stock readers keep parquet_use_column_index and parquet_use_bloom_filter enabled",
          reason =
            "these settings are checked/validated as guidance only; LakeIndex does not change engine configuration"
        )
      )
      if (activeFields.size > 1)
        base :+ PlanGuidance(
          tableUuid = Some(tableUuid),
          tableName = Some(first.tableName),
          kind = "multi-column-layout",
          fieldIds = activeFields,
          message = "consider a manual z-order/Hilbert layout rewrite for multi-column predicates",
          reason =
            "sidecar indexes intersect per-column block candidates; a clustered layout can additionally reduce file/row-group fan-out for stock readers"
        )
      else base
    }
  }

  // --- limited rewrite planner (explicit policy opt-in) -----------------------

  /** Limited mode: keep sidecar index recommendations and add bounded sort-rewrite actions only for
    * unsorted tables whose estimated rewrite benefit clears the policy budgets. Unlike the legacy
    * benchmark planner this never recommends a rewrite for a table already sorted by the candidate
    * field, and it stays inside `rewrite_byte_budget`, `rewrite_wall_clock_budget` and
    * `max_tables_per_run`.
    */
  private def planLimited(
      policy: OptimizationPolicy,
      evidence: AdvisorEvidence
  ): OptimizationPlan = {
    val rewriteExclusions = Vector.newBuilder[PlanExclusion]
    val tableWinners = evidence.tables.flatMap { table =>
      tableCandidate(table, evidence, policy, rewriteExclusions, requireUnsorted = true)
    }
    val ordered = tableWinners.sortBy(estimate =>
      (-estimate.netValue, estimate.tableUuid.value.toString, estimate.fieldId.value)
    )
    var remainingBytes = policy.rewriteByteBudget
    val accepted = Vector.newBuilder[CandidateEstimate]
    var acceptedCount = 0
    ordered.foreach { candidate =>
      if (acceptedCount >= policy.maxTablesPerRun) {
        rewriteExclusions += PlanExclusion(
          Some(candidate.tableUuid),
          Some(candidate.tableName),
          Some(candidate.fieldId),
          Some(candidate.fieldName),
          "max_tables_per_run_reached",
          s"the plan already contains ${policy.maxTablesPerRun} rewrite table(s)"
        )
      } else if (candidate.rewriteBytes > remainingBytes) {
        rewriteExclusions += PlanExclusion(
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
        rewriteExclusions += PlanExclusion(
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
    val rewriteActions = accepted.result().map { candidate =>
      RewriteAction(
        candidate,
        rewriteSafetyConstraints(candidate, policy) :+
          "limited rewrite mode: candidate is unsorted by this field and bounded by policy budgets"
      )
    }
    val indexPlan =
      if (policy.sidecarIndexEnabled) Some(planIndexes(policy, evidence)) else None
    val actions = indexPlan.map(_.actions).getOrElse(Vector.empty) ++ rewriteActions
    val exclusions =
      indexPlan.map(_.excluded).getOrElse(Vector.empty) ++ rewriteExclusions.result()
    val noOpReason =
      if (actions.nonEmpty) None
      else
        indexPlan
          .flatMap(_.noOpReason)
          .orElse(Some("no limited rewrite candidates cleared the policy gates"))
    OptimizationPlan.create(
      policy = policy,
      workload = evidence.workload,
      actions = actions,
      excluded = exclusions,
      noOpReason = noOpReason,
      guidance = indexPlan.map(_.guidance).getOrElse(Vector.empty)
    )
  }

  // --- legacy rewrite planner (explicit policy opt-in only) -------------------

  private def planRewrites(
      policy: OptimizationPolicy,
      evidence: AdvisorEvidence
  ): OptimizationPlan = {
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

    val actions: Vector[PlanAction] = accepted
      .result()
      .map(candidate => RewriteAction(candidate, rewriteSafetyConstraints(candidate, policy)))
    val allExclusions = exclusions.result()
    val noOpReason =
      if (actions.nonEmpty) None
      else Some(noOpReasonFor(evidence, allExclusions, policy.minTableBytes))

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
      exclusions: scala.collection.mutable.Builder[PlanExclusion, Vector[PlanExclusion]],
      requireUnsorted: Boolean = false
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
        active.foreach { case (_, fieldUsage) =>
          evaluateRewriteField(table, fieldUsage, policy, exclusions, requireUnsorted)
            .foreach(viable += _)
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

  private def evaluateRewriteField(
      table: AdvisorTable,
      usage: FieldUsage,
      policy: OptimizationPolicy,
      exclusions: scala.collection.mutable.Builder[PlanExclusion, Vector[PlanExclusion]],
      requireUnsorted: Boolean = false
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
      case Some(info) if requireUnsorted && table.sortedBy(usage.fieldId) =>
        exclusions += fieldExclusion(
          table,
          usage.fieldId,
          usage.fieldName,
          "already_sorted_by_field",
          "the table's default sort order already starts with this field in limited rewrite mode"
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

  private def rewriteSafetyConstraints(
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

  private def indexSafetyConstraints(
      estimate: IndexCandidateEstimate,
      policy: OptimizationPolicy
  ): Vector[String] =
    Vector(
      s"source snapshot ${estimate.sourceSnapshotId.value} pins the candidate evidence; only files in the indexed snapshot are covered",
      s"source schema ${estimate.sourceSchemaId.value} must still describe field ${estimate.fieldId.value}",
      "plan and apply are separate; index build is a separate command (lakeindex index build) and never commits, rewrites or deletes Iceberg data files",
      "do not change the partition spec, field IDs or sort-order metadata",
      "sidecar artifacts are immutable and keyed by table UUID + file identity + field ID + index type + format/builder version",
      "missing, stale, corrupt or unsupported-version sidecars always fall back to a normal scan",
      "sidecars are never authoritative table state and never bypass Iceberg authorization",
      s"this action spends ${estimate.tableBytes} bytes of the " +
        s"${policy.indexByteBudget}-byte index build budget"
    )

  private def noOpReasonFor(
      evidence: AdvisorEvidence,
      exclusions: Vector[PlanExclusion],
      minTableBytes: Long
  ): String = {
    val tableByteGates = exclusions.filter(_.gate == "table_bytes_below_min_table_bytes")
    if (evidence.tables.isEmpty)
      "no inventoried tables matched the workload"
    else if (
      exclusions.nonEmpty && exclusions.forall(_.gate == "table_bytes_below_min_table_bytes")
    )
      s"all ${tableByteGates.size} applicable table(s) are below min_table_bytes " +
        s"$minTableBytes; see excluded reasons"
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
