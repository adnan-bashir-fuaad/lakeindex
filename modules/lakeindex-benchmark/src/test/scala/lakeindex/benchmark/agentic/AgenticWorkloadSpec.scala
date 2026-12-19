// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.agentic

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.model.{FieldId, SnapshotId, TableUuid}

final class AgenticWorkloadSpec extends AnyFunSuite {

  private def repoRoot: Path = {
    var current = Paths.get(sys.props("user.dir")).toAbsolutePath.normalize()
    while (current != null && !Files.exists(current.resolve("versions.env"))) {
      current = current.getParent
    }
    assert(current != null, "could not locate the repository root (versions.env)")
    current
  }

  test("the agentic workload descriptor parses and builds a complete fixture") {
    val workload = AgenticWorkload
      .load(repoRoot.resolve("bench/agentic/agentic-workload.json"))
      .fold(error => fail(error), identity)

    assert(workload.name == "agentic-fixture-v1")
    assert(workload.probes.size == 11)
    assert(workload.probes.exists(_.phase.contains("metadata_exploration")))
    assert(workload.probes.exists(_.phase.contains("solution_formulation")))
    assert(workload.probes.exists(_.expectedFallback))
    assert(workload.probes.exists(_.expectedTruncated))
    assert(workload.probes.filter(_.kind == "lookup").forall(_.lookupRequest.isDefined))
    assert(workload.probes.filter(_.kind == "synopsis").forall(_.synopsisPath.isDefined))

    val dir = Files.createTempDirectory("lakeindex-agentic-test")
    try {
      val fixture = AgenticFixture.build(workload, dir).fold(error => fail(error), identity)
      assert(fixture.rows.size == workload.rows)
      assert(fixture.artifactCount == 11)
      assert(fixture.sidecarTotalBytes > 0L)
      assert(fixture.synopses.contains(FieldId(1)))
      assert(fixture.lookupFile.indexes.contains(FieldId(1)))
      assert(fixture.lookupFile.indexes.contains(FieldId(3)))
      assert(!fixture.lookupFile.indexes.contains(FieldId(4)))

      val tableUuid = TableUuid.parse("00000000-0000-0000-0000-0000000000f1").toOption.get
      val service = new FixtureLookupService(
        tableUuid,
        Set(SnapshotId(1L), SnapshotId(2L)),
        fixture
      )
      val point = workload.probes.find(_.label == "point-day").get.lookupRequest.get
      val first = service.lookup(point).fold(error => fail(error.message), identity)
      val second = service.lookup(point).fold(error => fail(error.message), identity)
      assert(first.result.coverage.complete)
      assert(second.result == first.result)
      assert(service.misses == 1L)
      assert(service.hits == 1L)

      val otherSnapshot = point.copy(snapshotId = SnapshotId(2L))
      service.lookup(otherSnapshot).fold(error => fail(error.message), identity)
      assert(service.misses == 2L)
    } finally {
      Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete)
    }
  }

  test("malformed workload descriptors are rejected") {
    def parse(json: String) =
      AgenticWorkload.parse(json.getBytes(StandardCharsets.UTF_8))

    assert(parse("""{"name":"x","indexedFields":[1],"probes":[]}""").isLeft)
    assert(
      parse(
        """{"name":"x","indexedFields":[1],"probes":[{"label":"A","kind":"lookup","request":{"table":"ns.t","snapshotId":1}}]}"""
      ).isLeft
    )
    assert(
      parse(
        """{"name":"x","indexedFields":[1],"bloomFields":[2],"probes":[{"label":"p","kind":"synopsis","fields":[1]}]}"""
      ).isLeft
    )
    assert(
      parse(
        """{"name":"x","indexedFields":[1],"probes":[{"label":"p","kind":"synopsis","fields":[1],"phase":"guess"}]}"""
      ).isLeft
    )
  }
}
