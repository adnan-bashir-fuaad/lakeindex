// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.advisor.plan

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}

import lakeindex.advisor.cost.CandidateEstimate
import lakeindex.advisor.evidence.WorkloadEvidence
import lakeindex.advisor.policy.OptimizationPolicy
import lakeindex.model.{FieldId, OptimizationPlanId, TableUuid}

/** One accepted recommendation. */
final case class PlanAction(
    estimate: CandidateEstimate,
    safetyConstraints: Vector[String]
)

/** One table/field (or table) that did not become an action, with the gate that stopped it. */
final case class PlanExclusion(
    tableUuid: Option[TableUuid],
    tableName: Option[String],
    fieldId: Option[FieldId],
    fieldName: Option[String],
    gate: String,
    reason: String
)

/** Versioned, immutable plan document (ARCHITECTURE §6.3). */
final case class OptimizationPlan(
    planVersion: Int,
    planId: OptimizationPlanId,
    policy: OptimizationPolicy,
    workload: WorkloadEvidence,
    decision: String,
    noOpReason: Option[String],
    actions: Vector[PlanAction],
    excluded: Vector[PlanExclusion]
) {
  def totalRewriteBytes: Long = actions.iterator.map(_.estimate.rewriteBytes).sum
}

object OptimizationPlan {

  val PlanVersion: Int = 1

  def create(
      policy: OptimizationPolicy,
      workload: WorkloadEvidence,
      actions: Vector[PlanAction],
      excluded: Vector[PlanExclusion],
      noOpReason: Option[String]
  ): OptimizationPlan = {
    val orderedActions = actions.sortBy(action =>
      (
        -action.estimate.netValue,
        action.estimate.tableUuid.value.toString,
        action.estimate.fieldId.value
      )
    )
    val orderedExcluded = excluded.sortBy(exclusion =>
      (
        exclusion.tableName.getOrElse(""),
        exclusion.tableUuid.map(_.value.toString).getOrElse(""),
        exclusion.fieldId.map(_.value).getOrElse(Int.MinValue),
        exclusion.gate,
        exclusion.reason
      )
    )
    val draft = OptimizationPlan(
      planVersion = PlanVersion,
      planId = OptimizationPlanId("pending"),
      policy = policy,
      workload = workload,
      decision = if (orderedActions.nonEmpty) "recommend" else "no-op",
      noOpReason = noOpReason,
      actions = orderedActions,
      excluded = orderedExcluded
    )
    draft.copy(planId = OptimizationPlanId(sha256(OptimizationPlanJson.renderBody(draft))))
  }

  private def sha256(value: String): String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(value.getBytes(StandardCharsets.UTF_8))
      .map(byte => f"${byte & 0xff}%02x")
      .mkString
}

/** Deterministic JSON rendering of an optimization plan.
  *
  * Field order is insertion order; every collection is sorted before rendering by the engine. The
  * plan ID is the SHA-256 of the body rendered without the `planId` field, so it is stable for
  * fixed inputs and does not depend on time or host state.
  */
object OptimizationPlanJson {

  private val mapper = new ObjectMapper()

  def render(plan: OptimizationPlan): String =
    mapper
      .writerWithDefaultPrettyPrinter()
      .writeValueAsString(node(plan, includePlanId = true)) + "\n"

  private[plan] def renderBody(plan: OptimizationPlan): String =
    mapper.writeValueAsString(node(plan, includePlanId = false))

  private def node(plan: OptimizationPlan, includePlanId: Boolean): ObjectNode = {
    val root = mapper.createObjectNode()
    root.put("planVersion", plan.planVersion)
    if (includePlanId) root.put("planId", plan.planId.value)
    root.put("decision", plan.decision)
    plan.noOpReason match {
      case Some(reason) => root.put("noOpReason", reason)
      case None         => root.putNull("noOpReason")
    }

    val policy = mapper.createObjectNode()
    policy.put("minTableBytes", plan.policy.minTableBytes)
    policy.put("minExpectedFilePruneFraction", plan.policy.minExpectedFilePruneFraction)
    policy.put("targetFileSizeBytes", plan.policy.targetFileSizeBytes)
    policy.put("rewriteByteBudget", plan.policy.rewriteByteBudget)
    policy.put("rewriteWallClockBudgetMillis", plan.policy.rewriteWallClockBudget.toMillis)
    policy.put("maxTablesPerRun", plan.policy.maxTablesPerRun)
    policy.put("benefitAmortizationWindows", plan.policy.benefitAmortizationWindows)
    root.set[ObjectNode]("policy", policy)

    val workload = mapper.createObjectNode()
    workload.put("totalExecutions", plan.workload.totalExecutions)
    workload.put("classifiedExecutions", plan.workload.classifiedExecutions)
    workload.put("unclassifiedExecutions", plan.workload.unclassifiedExecutions)
    workload.put("distinctFingerprints", plan.workload.distinctFingerprints)
    workload.put("matchedFingerprints", plan.workload.matchedFingerprints)
    workload.set[ArrayNode](
      "unmatchedWorkloadFingerprints",
      strings(plan.workload.unmatchedWorkloadFingerprints)
    )
    workload.set[ArrayNode]("unknowns", strings(plan.workload.unknowns))
    root.set[ObjectNode]("workload", workload)

    val budgets = mapper.createObjectNode()
    budgets.put("rewriteByteBudget", plan.policy.rewriteByteBudget)
    budgets.put("rewriteWallClockBudgetMillis", plan.policy.rewriteWallClockBudget.toMillis)
    budgets.put("maxTablesPerRun", plan.policy.maxTablesPerRun)
    root.set[ObjectNode]("budgets", budgets)

    root.put("totalRewriteBytes", plan.totalRewriteBytes)
    root.set[ArrayNode]("actions", actions(plan.actions))
    root.set[ArrayNode]("excluded", exclusions(plan.excluded))
    root
  }

  private def actions(values: Vector[PlanAction]): ArrayNode = {
    val array = mapper.createArrayNode()
    values.foreach { action =>
      val estimate = action.estimate
      val node = mapper.createObjectNode()

      val table = mapper.createObjectNode()
      table.put("uuid", estimate.tableUuid.value.toString)
      table.put("namespace", estimate.namespace)
      table.put("name", estimate.tableName)
      table.put("sourceSnapshotId", estimate.sourceSnapshotId.value)
      table.put("schemaId", estimate.sourceSchemaId.value)
      node.set[ObjectNode]("table", table)

      val chosen = mapper.createObjectNode()
      chosen.put("type", "sort-rewrite")
      chosen.put("sortFieldId", estimate.fieldId.value)
      chosen.put("sortFieldName", estimate.fieldName)
      node.set[ObjectNode]("action", chosen)

      val evidence = mapper.createObjectNode()
      evidence.put("filterExecutions", estimate.filterExecutions)
      evidence.put("joinExecutions", estimate.joinExecutions)
      evidence.set[ArrayNode]("operators", strings(estimate.operators))
      evidence.set[ArrayNode]("literalClasses", strings(estimate.literalClasses))
      evidence.put("physicalInputBytesObserved", estimate.attributedPhysicalInputBytes)
      evidence.put("fileCount", estimate.locality.fileCount)
      evidence.put("filesWithUsableBounds", estimate.locality.filesWithUsableBounds)
      evidence.put("boundsPresentFiles", estimate.locality.boundsPresentFiles)
      putOptionalDouble(evidence, "overlapPairRatio", estimate.locality.overlapPairRatio)
      node.set[ObjectNode]("evidence", evidence)

      val estimates = mapper.createObjectNode()
      estimates.put("rewriteBytes", estimate.rewriteBytes)
      putOptionalDouble(
        estimates,
        "expectedFilePruneFraction",
        estimate.locality.expectedFilePruneFraction
      )
      estimates.put("expectedBytesAvoided", estimate.benefit)
      estimates.put("targetFileCount", estimate.targetFileCount)
      estimates.put("estimatedRewriteSeconds", estimate.estimatedRewriteSeconds)
      estimates.put(
        "transientStorageAmplificationBytes",
        estimate.transientStorageAmplificationBytes
      )
      node.set[ObjectNode]("estimates", estimates)

      val costs = mapper.createObjectNode()
      costs.put("rewriteIo", estimate.rewriteIoCost)
      costs.put("maintenance", estimate.maintenanceCost)
      costs.put("storage", estimate.storageCost)
      costs.put("operationalRiskPenalty", estimate.operationalRiskPenalty)
      costs.put("sortConflictPenalty", estimate.sortConflictPenalty)
      node.set[ObjectNode]("costs", costs)

      node.put("netValue", estimate.netValue)
      node.put("confidence", estimate.confidence)
      node.set[ArrayNode]("unknowns", strings(estimate.unknowns))
      node.set[ArrayNode]("assumptions", strings(estimate.assumptions))
      node.set[ArrayNode]("safetyConstraints", strings(action.safetyConstraints))
      array.add(node)
    }
    array
  }

  private def exclusions(values: Vector[PlanExclusion]): ArrayNode = {
    val array = mapper.createArrayNode()
    values.foreach { exclusion =>
      val node = mapper.createObjectNode()
      exclusion.tableUuid match {
        case Some(uuid) => node.put("tableUuid", uuid.value.toString)
        case None       => node.putNull("tableUuid")
      }
      exclusion.tableName match {
        case Some(name) => node.put("tableName", name)
        case None       => node.putNull("tableName")
      }
      exclusion.fieldId match {
        case Some(fieldId) => node.put("fieldId", fieldId.value)
        case None          => node.putNull("fieldId")
      }
      exclusion.fieldName match {
        case Some(name) => node.put("fieldName", name)
        case None       => node.putNull("fieldName")
      }
      node.put("gate", exclusion.gate)
      node.put("reason", exclusion.reason)
      array.add(node)
    }
    array
  }

  private def strings(values: Vector[String]): ArrayNode = {
    val array = mapper.createArrayNode()
    values.foreach(array.add)
    array
  }

  private def putOptionalDouble(node: ObjectNode, name: String, value: Option[Double]): Unit =
    value match {
      case Some(number) => node.put(name, number)
      case None         => node.putNull(name)
    }
}
