// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.advisor.evidence

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.advisor.AdvisorFixtures
import lakeindex.model.FieldId

final class EvidenceResolutionSpec extends AnyFunSuite {

  private val alpha = AdvisorFixtures.uuid("00000000-0000-0000-0000-0000000000a1")
  private val beta = AdvisorFixtures.uuid("00000000-0000-0000-0000-0000000000b2")

  private def alphaTable(
      namespace: String = "ns_alpha"
  ): lakeindex.metadata.persistence.TableInventoryRow =
    AdvisorFixtures.table(
      tableUuid = alpha,
      namespace = namespace,
      tableName = "t_alpha",
      fieldId = FieldId(1),
      fieldName = "c_alpha",
      typeString = "date",
      tableBytes = 3000000L,
      fileCount = 3,
      ranges = Vector((1, 20), (10, 30), (20, 40))
    )

  private def betaTable(
      namespace: String = "ns_beta"
  ): lakeindex.metadata.persistence.TableInventoryRow =
    AdvisorFixtures.table(
      tableUuid = beta,
      namespace = namespace,
      tableName = "t_beta",
      fieldId = FieldId(2),
      fieldName = "c_beta",
      typeString = "date",
      tableBytes = 2000000L,
      fileCount = 2,
      ranges = Vector((1, 20), (10, 30))
    )

  test("a unique table and column resolve to a UUID and field ID") {
    val observation = AdvisorFixtures.observation(
      "fp-1",
      "q-1",
      tables = Vector("t_alpha"),
      filters = Vector(("c_alpha", "<=", "date")),
      physicalInputBytes = Some(1200L)
    )
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable()), Vector(observation))

    assert(evidence.workload.totalExecutions == 1)
    assert(evidence.workload.classifiedExecutions == 1)
    assert(evidence.workload.unknowns.isEmpty)

    val table = evidence.workload.tables(alpha)
    assert(table.executions == 1L)
    assert(table.attributedPhysicalInputBytes == 1200L)
    val usage = table.fields(FieldId(1))
    assert(usage.fieldName == "c_alpha")
    assert(usage.filterExecutions == 1L)
    assert(usage.attributedPhysicalInputBytes == 1200L)
    assert(usage.operators == Vector("<="))
    assert(usage.literalClasses == Vector("date"))
    assert(usage.fingerprintsWithBytes.map(_.value) == Set("fp-1"))
  }

  test("a namespace-qualified workload table name resolves") {
    val observation = AdvisorFixtures.observation(
      "fp-1",
      "q-1",
      tables = Vector("ns_alpha.t_alpha"),
      filters = Vector(("c_alpha", "<", "date")),
      physicalInputBytes = Some(10L)
    )
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable()), Vector(observation))

    assert(evidence.workload.unknowns.isEmpty)
    assert(evidence.workload.tables(alpha).fields(FieldId(1)).filterExecutions == 1L)
  }

  test("two tables with the same name make the workload table ambiguous") {
    val duplicate = AdvisorFixtures.table(
      tableUuid = AdvisorFixtures.uuid("00000000-0000-0000-0000-0000000000a2"),
      namespace = "ns_other",
      tableName = "t_alpha",
      fieldId = FieldId(1),
      fieldName = "c_alpha",
      typeString = "date",
      tableBytes = 3000000L,
      fileCount = 3,
      ranges = Vector((1, 20), (10, 30), (20, 40))
    )
    val observation = AdvisorFixtures.observation(
      "fp-1",
      "q-1",
      tables = Vector("t_alpha"),
      filters = Vector(("c_alpha", "=", "date")),
      physicalInputBytes = Some(100L)
    )
    val evidence =
      EvidenceAssembler.assemble(Vector(alphaTable(), duplicate), Vector(observation))

    assert(evidence.workload.unknowns.exists(_.contains("ambiguous table 't_alpha'")))
    assert(evidence.workload.tables(alpha).executions == 0L)
    assert(evidence.workload.tables(alpha).fields.isEmpty)
    assert(evidence.workload.classifiedExecutions == 1)
  }

  test(
    "an unqualified column present in two referenced tables is ambiguous and contributes no evidence"
  ) {
    val betaWithSameColumn = AdvisorFixtures.table(
      tableUuid = beta,
      namespace = "ns_beta",
      tableName = "t_beta",
      fieldId = FieldId(2),
      fieldName = "c_alpha",
      typeString = "date",
      tableBytes = 2000000L,
      fileCount = 2,
      ranges = Vector((1, 20), (10, 30))
    )
    val observation = AdvisorFixtures.observation(
      "fp-1",
      "q-1",
      tables = Vector("t_alpha", "t_beta"),
      filters = Vector(("c_alpha", "=", "date")),
      physicalInputBytes = Some(100L)
    )
    val evidence =
      EvidenceAssembler.assemble(Vector(alphaTable(), betaWithSameColumn), Vector(observation))

    assert(evidence.workload.unknowns.exists(_.contains("ambiguous column 'c_alpha'")))
    assert(evidence.workload.tables(alpha).fields.isEmpty)
    assert(evidence.workload.tables(beta).fields.isEmpty)
  }

  test("a column missing from every referenced table is unresolved, not guessed") {
    val observation = AdvisorFixtures.observation(
      "fp-1",
      "q-1",
      tables = Vector("t_alpha"),
      filters = Vector(("c_missing", "=", "date")),
      physicalInputBytes = Some(100L)
    )
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable()), Vector(observation))

    assert(evidence.workload.unknowns.exists(_.contains("unresolved column 'c_missing'")))
    assert(evidence.workload.tables(alpha).fields.isEmpty)
  }

  test("missing engine bytes are recorded and never replaced by an estimate") {
    val observation = AdvisorFixtures.observation(
      "fp-1",
      "q-1",
      tables = Vector("t_alpha"),
      filters = Vector(("c_alpha", "=", "date")),
      physicalInputBytes = None
    )
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable()), Vector(observation))

    val usage = evidence.workload.tables(alpha).fields(FieldId(1))
    assert(usage.attributedPhysicalInputBytes == 0L)
    assert(usage.fingerprintsMissingBytes.map(_.value) == Set("fp-1"))
    assert(evidence.workload.unknowns.exists(_.contains("reported no physical input bytes")))
  }

  test("bytes are attributed equally across the referenced tables") {
    val observation = AdvisorFixtures.observation(
      "fp-1",
      "q-1",
      tables = Vector("t_alpha", "t_beta"),
      filters = Vector(("c_alpha", "=", "date")),
      physicalInputBytes = Some(101L)
    )
    val evidence =
      EvidenceAssembler.assemble(Vector(alphaTable(), betaTable()), Vector(observation))

    assert(evidence.workload.tables(alpha).fields(FieldId(1)).attributedPhysicalInputBytes == 50L)
    assert(evidence.workload.tables(beta).executions == 1L)
  }

  test("an unclassified execution counts but contributes no column evidence") {
    val observation =
      AdvisorFixtures.unclassifiedObservation("fp-1", "q-1", Some(500L))
    val evidence = EvidenceAssembler.assemble(Vector(alphaTable()), Vector(observation))

    assert(evidence.workload.totalExecutions == 1)
    assert(evidence.workload.unclassifiedExecutions == 1)
    assert(evidence.workload.classifiedExecutions == 0)
    assert(evidence.workload.tables(alpha).fields.isEmpty)
  }

  test("workload fingerprints with no observations are reported") {
    val observation = AdvisorFixtures.observation(
      "fp-1",
      "q-1",
      tables = Vector("t_alpha"),
      filters = Vector(("c_alpha", "=", "date")),
      physicalInputBytes = Some(1L)
    )
    val expected = Set(
      lakeindex.model.QueryFingerprint("fp-1"),
      lakeindex.model.QueryFingerprint("fp-missing")
    )
    val evidence =
      EvidenceAssembler.assemble(Vector(alphaTable()), Vector(observation), Some(expected))

    assert(evidence.workload.matchedFingerprints == 1)
    assert(evidence.workload.unmatchedWorkloadFingerprints == Vector("fp-missing"))
  }
}
