// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.advisor

import java.nio.file.{Files, Path, Paths}
import java.util.UUID

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.advisor.cost.IndexCandidateEstimate
import lakeindex.advisor.evidence.EvidenceAssembler
import lakeindex.advisor.plan.{IndexAction, OptimizationPlanJson}
import lakeindex.advisor.policy.{OptimizationPolicy, PolicyLoader}
import lakeindex.catalog.{FieldInfo, SchemaInfo, SortOrderInfo}
import lakeindex.metadata.persistence.TableInventoryRow
import lakeindex.model._
import lakeindex.workload.{ProbePhase, QueryObservation}

final class IndexAdvisorSpec extends AnyFunSuite {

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

  private def indexPolicy: OptimizationPolicy =
    loadPolicy("policy.default.yaml").copy(
      minTableBytes = 1048576L,
      minExpectedFilePruneFraction = 0.05,
      minExpectedIndexPruneFraction = 0.05,
      benefitAmortizationWindows = 10,
      maxTablesPerRun = 4
    )

  private val alpha = AdvisorFixtures.uuid("00000000-0000-0000-0000-0000000000a1")

  private def alphaTable(): TableInventoryRow =
    AdvisorFixtures.table(
      tableUuid = alpha,
      namespace = "ns_alpha",
      tableName = "t_alpha",
      fieldId = FieldId(11),
      fieldName = "c_alpha",
      typeString = "date",
      tableBytes = 151869591L,
      fileCount = 3,
      ranges = Vector((1, 20), (10, 30), (20, 40))
    )

  private def observation(
      operator: String,
      phase: Option[ProbePhase] = None
  ): QueryObservation =
    AdvisorFixtures
      .observation(
        "fp-alpha",
        "q-alpha",
        tables = Vector("t_alpha"),
        filters = Vector(("c_alpha", operator, "date")),
        physicalInputBytes = Some(151869591L)
      )
      .copy(probePhase = phase)

  private def indexActions(plan: lakeindex.advisor.plan.OptimizationPlan): Vector[IndexAction] =
    plan.actions.collect { case action: IndexAction => action }

  test("the default index-first policy emits sidecar index actions and guidance, not rewrites") {
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable()), Vector(observation("=")))
    val plan = AdvisorEngine.plan(indexPolicy, evidence)

    assert(plan.decision == "recommend")
    assert(plan.actions.forall(_.isInstanceOf[IndexAction]))
    val action = indexActions(plan).head
    assert(action.estimate.indexTypes.contains("range-blocks"))
    assert(action.estimate.indexTypes.contains("bloom-blocks"))
    assert(action.estimate.indexTypes.contains("xray"))
    assert(action.estimate.indexTypes.contains("synopsis"))
    assert(action.estimate.netValue > 0.0)
    assert(action.safetyConstraints.exists(_.contains("never commits, rewrites or deletes")))
    assert(action.safetyConstraints.exists(_.contains("fall back to a normal scan")))
    assert(plan.guidance.exists(_.kind == "writer-page-indexes"))
    assert(plan.guidance.exists(_.kind == "stock-reader-settings"))
    assert(!plan.guidance.exists(_.kind == "multi-column-layout"))
  }

  test("range predicates select range, xray and synopsis without bloom") {
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable()), Vector(observation("<=")))
    val plan = AdvisorEngine.plan(indexPolicy, evidence)
    val estimate = indexActions(plan).head.estimate
    assert(estimate.indexTypes.contains("range-blocks"))
    assert(estimate.indexTypes.contains("xray"))
    assert(estimate.indexTypes.contains("synopsis"))
    assert(!estimate.indexTypes.contains("bloom-blocks"))
  }

  test("probe phase annotations are carried into index evidence") {
    val annotated =
      EvidenceAssembler.assemble(Vector(alphaTable()), Vector(observation("=")))
    val viaMap = EvidenceAssembler.assemble(
      Vector(alphaTable()),
      Vector(observation("=")),
      probeAnnotations = Map(QueryFingerprint("fp-alpha") -> ProbePhase.MetadataExploration)
    )
    val fromObservation = EvidenceAssembler.assemble(
      Vector(alphaTable()),
      Vector(observation("=", Some(ProbePhase.MetadataExploration)))
    )
    assert(annotated.workload.tables(alpha).fields(FieldId(11)).probePhases.isEmpty)
    assert(
      viaMap.workload.tables(alpha).fields(FieldId(11)).probePhases ==
        Vector("metadata_exploration")
    )
    assert(
      fromObservation.workload.tables(alpha).fields(FieldId(11)).probePhases ==
        Vector("metadata_exploration")
    )
    val plan = AdvisorEngine.plan(indexPolicy, fromObservation)
    assert(indexActions(plan).head.estimate.probePhases == Vector("metadata_exploration"))
  }

  test("disabling both index actions and rewrites yields an explained no-op") {
    val policy = indexPolicy.copy(sidecarIndexEnabled = false, recommendRewrites = false)
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable()), Vector(observation("=")))
    val plan = AdvisorEngine.plan(policy, evidence)
    assert(plan.decision == "no-op")
    assert(plan.actions.isEmpty)
    assert(plan.noOpReason.exists(_.contains("disabled")))
  }

  test("the index byte budget excludes candidates deterministically") {
    val policy = indexPolicy.copy(indexByteBudget = 1L)
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable()), Vector(observation("=")))
    val plan = AdvisorEngine.plan(policy, evidence)
    assert(plan.actions.isEmpty)
    assert(plan.excluded.exists(_.gate == "index_byte_budget_exceeded"))
  }

  test("two active filter fields produce multi-column guidance and obey the field cap") {
    val uuid = TableUuid(UUID.fromString("00000000-0000-0000-0000-0000000000d4"))
    val f1 = FieldId(11)
    val f2 = FieldId(12)
    def file(path: String, bounds: (Int, Int)): DataFileRecord =
      DataFileRecord(
        tableUuid = uuid,
        fileId = DataFileId(path),
        content = FileContent.Data,
        format = FileFormat.Parquet,
        sizeBytes = 40000000L,
        recordCount = 1000L,
        partitionSpecId = PartitionSpecId(0),
        partition = Map.empty,
        sequenceNumber = Some(1L),
        sortOrderId = Some(SortOrderId(0)),
        metrics = Map(
          f1 -> ColumnMetrics(
            Some(1000L),
            Some(0L),
            None,
            Some(AdvisorFixtures.dateHex(bounds._1)),
            Some(AdvisorFixtures.dateHex(bounds._2))
          ),
          f2 -> ColumnMetrics(
            Some(1000L),
            Some(0L),
            None,
            Some(AdvisorFixtures.dateHex(bounds._1)),
            Some(AdvisorFixtures.dateHex(bounds._2))
          )
        )
      )
    val table = TableInventoryRow(
      tableUuid = uuid,
      namespace = "ns_two",
      tableName = "t_two",
      currentSnapshotId = Some(SnapshotId(100L)),
      currentSchemaId = SchemaId(0),
      currentSchema = Some(
        SchemaInfo(
          SchemaId(0),
          Vector(
            FieldInfo(f1, "c_one", "date", optional = true),
            FieldInfo(f2, "c_two", "date", optional = true)
          )
        )
      ),
      sortOrders = Vector(SortOrderInfo(SortOrderId(0), Vector.empty)),
      defaultSortOrderId = SortOrderId(0),
      dataFiles = Vector(
        file("s3://fixture/t/f0.parquet", (1, 20)),
        file("s3://fixture/t/f1.parquet", (10, 30)),
        file("s3://fixture/t/f2.parquet", (20, 40))
      ),
      deleteFiles = Vector.empty
    )
    val observations = Vector(
      AdvisorFixtures.observation(
        "fp-one",
        "q-one",
        Vector("t_two"),
        Vector(("c_one", "=", "date")),
        Some(60000000L)
      ),
      AdvisorFixtures.observation(
        "fp-two",
        "q-two",
        Vector("t_two"),
        Vector(("c_two", "<=", "date")),
        Some(60000000L)
      )
    )
    val evidence = EvidenceAssembler.assemble(Vector(table), observations)
    val plan = AdvisorEngine.plan(indexPolicy, evidence)
    assert(plan.guidance.exists(_.kind == "multi-column-layout"))
    assert(indexActions(plan).size == 2)

    val capped = AdvisorEngine.plan(indexPolicy.copy(maxIndexedFieldsPerTable = 1), evidence)
    assert(indexActions(capped).size == 1)
    assert(capped.excluded.exists(_.gate == "max_indexed_fields_per_table_reached"))
  }

  test("plan v2 JSON is deterministic and carries the action type, budget and guidance") {
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable()), Vector(observation("=")))
    val first = AdvisorEngine.plan(indexPolicy, evidence)
    val second = AdvisorEngine.plan(indexPolicy, evidence)
    assert(first.planVersion == 2)
    assert(first.planId == second.planId)
    val json = OptimizationPlanJson.render(first)
    assert(json == OptimizationPlanJson.render(second))
    assert(json.contains("\"planVersion\" : 2"))
    assert(json.contains("\"build-sidecar-index\""))
    assert(json.contains("\"guidance\""))
    assert(json.contains("\"indexTypes\""))
    assert(json.contains("\"recommendRewrites\" : false"))
  }

  test("index estimates document their unknowns and assumptions without inventing numbers") {
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable()), Vector(observation("=")))
    val estimate: IndexCandidateEstimate =
      indexActions(AdvisorEngine.plan(indexPolicy, evidence)).head.estimate
    assert(estimate.confidence == "medium")
    assert(estimate.assumptions.exists(_.contains("never rewrites data")))
    assert(estimate.assumptions.exists(_.contains("amortized")))
    assert(estimate.indexBuildBytes == estimate.tableBytes.toDouble)
    assert(estimate.sidecarBytesEstimate > 0.0)
  }
}
