// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.advisor

import java.nio.file.{Files, Path, Paths}

import scala.concurrent.duration._

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.advisor.evidence.EvidenceAssembler
import lakeindex.advisor.plan.{OptimizationPlanJson, RewriteAction}
import lakeindex.advisor.policy.{OptimizationPolicy, PolicyLoader}
import lakeindex.model.FieldId

final class AdvisorEngineSpec extends AnyFunSuite {

  private def repoRoot: Path = {
    var current = Paths.get(sys.props("user.dir")).toAbsolutePath.normalize()
    while (current != null && !Files.exists(current.resolve("versions.env"))) {
      current = current.getParent
    }
    assert(current != null, "could not locate the repository root (versions.env)")
    current
  }

  private def loadPolicy(path: String): OptimizationPolicy =
    PolicyLoader.load(repoRoot.resolve(path)) match {
      case Right(policy) => policy
      case Left(error)   => fail(s"policy $path failed to load: $error")
    }

  private def rewriteActions(
      plan: lakeindex.advisor.plan.OptimizationPlan
  ): Vector[RewriteAction] =
    plan.actions.collect { case action: RewriteAction => action }

  private val alpha = AdvisorFixtures.uuid("00000000-0000-0000-0000-0000000000a1")
  private val beta = AdvisorFixtures.uuid("00000000-0000-0000-0000-0000000000b2")
  private val gamma = AdvisorFixtures.uuid("00000000-0000-0000-0000-0000000000c3")

  private def alphaTable(defaultSortField: Option[FieldId] = None) =
    AdvisorFixtures.table(
      tableUuid = alpha,
      namespace = "ns_alpha",
      tableName = "t_alpha",
      fieldId = FieldId(11),
      fieldName = "c_alpha",
      typeString = "date",
      // SF1 lineitem data bytes from the Phase 1/3 measurements.
      tableBytes = 151869591L,
      fileCount = 3,
      ranges = Vector((1, 20), (10, 30), (20, 40)),
      defaultSortField = defaultSortField
    )

  private def betaTable =
    AdvisorFixtures.table(
      tableUuid = beta,
      namespace = "ns_beta",
      tableName = "t_beta",
      fieldId = FieldId(5),
      fieldName = "c_beta",
      typeString = "date",
      // SF1 orders data bytes from the Phase 1/3 measurements.
      tableBytes = 35280270L,
      fileCount = 3,
      ranges = Vector((1, 20), (10, 30), (20, 40))
    )

  private def gammaTable =
    AdvisorFixtures.table(
      tableUuid = gamma,
      namespace = "ns_gamma",
      tableName = "t_gamma",
      fieldId = FieldId(7),
      fieldName = "c_gamma",
      typeString = "date",
      tableBytes = 1500000L,
      fileCount = 3,
      ranges = Vector((1, 20), (10, 30), (20, 40))
    )

  private def observations =
    Vector(
      AdvisorFixtures.observation(
        "fp-alpha",
        "q-alpha",
        tables = Vector("t_alpha"),
        filters = Vector(("c_alpha", "<=", "date")),
        physicalInputBytes = Some(151869591L)
      ),
      AdvisorFixtures.observation(
        "fp-beta",
        "q-beta",
        tables = Vector("t_beta"),
        filters = Vector(("c_beta", "<", "date")),
        physicalInputBytes = Some(35280270L)
      )
    )

  test("the default policy returns a justified no-op on SF1-sized tables") {
    val policy = loadPolicy("policy.default.yaml")
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable(), betaTable), observations)
    val plan = AdvisorEngine.plan(policy, evidence)

    assert(plan.decision == "no-op")
    assert(plan.actions.isEmpty)
    assert(plan.noOpReason.exists(_.contains("min_table_bytes")))
    assert(
      plan.excluded.forall(_.gate == "table_bytes_below_min_table_bytes"),
      plan.excluded.map(exclusion => exclusion.gate -> exclusion.reason)
    )
    assert(plan.excluded.size == 2)
  }

  test("the benchmark policy selects candidates from workload and metadata evidence") {
    val policy = loadPolicy("bench/tpch-sf1-quick/policy.yaml")
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable(), betaTable), observations)
    val plan = AdvisorEngine.plan(policy, evidence)

    assert(plan.decision == "recommend")
    assert(plan.actions.size == 2)
    assert(
      rewriteActions(plan)
        .map(action => (action.estimate.tableUuid, action.estimate.fieldId))
        .toSet ==
        Set((alpha, FieldId(11)), (beta, FieldId(5)))
    )
    assert(rewriteActions(plan).head.estimate.tableUuid == alpha)
    assert(rewriteActions(plan).forall(_.estimate.netValue > 0.0))
    assert(rewriteActions(plan).forall(_.estimate.locality.filesWithUsableBounds == 3))
    assert(
      rewriteActions(plan).forall(_.estimate.locality.expectedFilePruneFraction.contains(2.0 / 3.0))
    )
    assert(plan.actions.forall(_.safetyConstraints.exists(_.contains("source snapshot"))))
  }

  test("identical evidence produces identical JSON and plan ID") {
    val policy = loadPolicy("bench/tpch-sf1-quick/policy.yaml")
    val forward = EvidenceAssembler.assemble(
      Vector(alphaTable(), betaTable),
      observations
    )
    val reverse = EvidenceAssembler.assemble(
      Vector(betaTable, alphaTable()),
      observations.reverse
    )

    val first = AdvisorEngine.plan(policy, forward)
    val second = AdvisorEngine.plan(policy, reverse)

    assert(first.planId == second.planId)
    assert(OptimizationPlanJson.render(first) == OptimizationPlanJson.render(second))
  }

  test("the byte budget removes lower-net actions deterministically") {
    val base = loadPolicy("bench/tpch-sf1-quick/policy.yaml")
    // Enough for the two higher-net actions (alpha + beta) but not the third.
    val policy = base.copy(rewriteByteBudget = 187149861L, maxTablesPerRun = 10)
    val observations = Vector(
      AdvisorFixtures.observation(
        "fp-alpha",
        "q-alpha",
        tables = Vector("t_alpha"),
        filters = Vector(("c_alpha", "=", "date")),
        physicalInputBytes = Some(151869591L)
      ),
      AdvisorFixtures.observation(
        "fp-beta",
        "q-beta",
        tables = Vector("t_beta"),
        filters = Vector(("c_beta", "=", "date")),
        physicalInputBytes = Some(35280270L)
      ),
      AdvisorFixtures.observation(
        "fp-gamma",
        "q-gamma",
        tables = Vector("t_gamma"),
        filters = Vector(("c_gamma", "=", "date")),
        physicalInputBytes = Some(1500000L)
      )
    )
    val evidence = EvidenceAssembler.assemble(
      Vector(alphaTable(), betaTable, gammaTable),
      observations
    )
    val plan = AdvisorEngine.plan(policy, evidence)

    assert(rewriteActions(plan).map(_.estimate.tableUuid).toSet == Set(alpha, beta))
    assert(
      plan.excluded.exists(exclusion =>
        exclusion.tableUuid.contains(gamma) && exclusion.gate == "rewrite_byte_budget_exceeded"
      ),
      plan.excluded.map(exclusion => exclusion.tableName -> exclusion.gate)
    )
  }

  test("the max-tables gate keeps only the highest-net table") {
    val base = loadPolicy("bench/tpch-sf1-quick/policy.yaml")
    val policy = base.copy(maxTablesPerRun = 1)
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable(), betaTable), observations)
    val plan = AdvisorEngine.plan(policy, evidence)

    assert(rewriteActions(plan).map(_.estimate.tableUuid) == Vector(alpha))
    assert(plan.excluded.exists(_.gate == "max_tables_per_run_reached"))
  }

  test("the wall-clock budget rejects estimates that exceed it") {
    val base = loadPolicy("bench/tpch-sf1-quick/policy.yaml")
    val policy = base.copy(rewriteWallClockBudget = 1.millis)
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable(), betaTable), observations)
    val plan = AdvisorEngine.plan(policy, evidence)

    assert(plan.actions.isEmpty)
    assert(plan.excluded.exists(_.gate == "rewrite_wall_clock_budget_exceeded"))
  }

  test("limited rewrite mode emits gated rewrites alongside sidecar index actions") {
    val policy = loadPolicy("policy.limited.yaml")
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable(), betaTable), observations)
    val plan = AdvisorEngine.plan(policy, evidence)

    assert(plan.actions.exists(_.isInstanceOf[RewriteAction]))
    assert(plan.actions.exists(_.actionType == "build-sidecar-index"))
    assert(rewriteActions(plan).map(_.estimate.tableUuid).toSet.contains(alpha))
    assert(
      rewriteActions(plan).forall(_.safetyConstraints.exists(_.contains("limited rewrite mode")))
    )
  }

  test("limited rewrite mode never recommends a table already sorted by the candidate field") {
    val policy = loadPolicy("policy.limited.yaml")
    val evidence = EvidenceAssembler.assemble(
      Vector(alphaTable(defaultSortField = Some(FieldId(11)))),
      observations.take(1)
    )
    val plan = AdvisorEngine.plan(policy, evidence)

    assert(rewriteActions(plan).isEmpty)
    assert(
      plan.excluded.exists(exclusion =>
        exclusion.tableUuid.contains(alpha) && exclusion.gate == "already_sorted_by_field"
      )
    )
  }

  test("a sort-order conflict adds a penalty but does not silently win") {
    val policy = loadPolicy("bench/tpch-sf1-quick/policy.yaml")
    val evidence = EvidenceAssembler.assemble(
      Vector(alphaTable(defaultSortField = Some(FieldId(99)))),
      observations.take(1)
    )
    val plan = AdvisorEngine.plan(policy, evidence)

    assert(plan.actions.size == 1)
    assert(rewriteActions(plan).head.estimate.sortConflictPenalty > 0.0)
    assert(rewriteActions(plan).head.estimate.netValue > 0.0)
  }

  test("a single file has no comparable range pair and is excluded fail-closed") {
    val policy = loadPolicy("bench/tpch-sf1-quick/policy.yaml")
    val single = AdvisorFixtures.table(
      tableUuid = alpha,
      namespace = "ns_alpha",
      tableName = "t_alpha",
      fieldId = FieldId(11),
      fieldName = "c_alpha",
      typeString = "date",
      tableBytes = 6000000L,
      fileCount = 1,
      ranges = Vector((1, 20))
    )
    val evidence = EvidenceAssembler.assemble(Vector(single), observations.take(1))
    val plan = AdvisorEngine.plan(policy, evidence)

    assert(plan.actions.isEmpty)
    assert(plan.excluded.exists(_.gate == "prune_estimate_unavailable"))
  }

  test("files without bounds are not treated as non-overlapping") {
    val policy = loadPolicy("bench/tpch-sf1-quick/policy.yaml")
    val noBounds = AdvisorFixtures.table(
      tableUuid = alpha,
      namespace = "ns_alpha",
      tableName = "t_alpha",
      fieldId = FieldId(11),
      fieldName = "c_alpha",
      typeString = "date",
      tableBytes = 6000000L,
      fileCount = 3,
      ranges = Vector.empty
    )
    val evidence = EvidenceAssembler.assemble(Vector(noBounds), observations.take(1))
    val plan = AdvisorEngine.plan(policy, evidence)

    assert(plan.actions.isEmpty)
    assert(plan.excluded.exists(_.gate == "prune_estimate_unavailable"))
  }

  test("a string field is excluded instead of using truncated bounds") {
    val policy = loadPolicy("bench/tpch-sf1-quick/policy.yaml")
    val stringTable = AdvisorFixtures.table(
      tableUuid = alpha,
      namespace = "ns_alpha",
      tableName = "t_alpha",
      fieldId = FieldId(11),
      fieldName = "c_alpha",
      typeString = "string",
      tableBytes = 6000000L,
      fileCount = 3,
      ranges = Vector((1, 20), (10, 30), (20, 40))
    )
    val evidence = EvidenceAssembler.assemble(Vector(stringTable), observations.take(1))
    val plan = AdvisorEngine.plan(policy, evidence)

    assert(plan.actions.isEmpty)
    assert(plan.excluded.exists(_.gate == "unsupported_sort_type"))
  }
}
