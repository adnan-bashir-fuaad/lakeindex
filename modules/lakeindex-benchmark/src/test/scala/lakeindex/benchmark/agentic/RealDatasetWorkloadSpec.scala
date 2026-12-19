// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.agentic

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.index._
import lakeindex.model.FieldId

final class RealDatasetWorkloadSpec extends AnyFunSuite {

  private def repoRoot: Path = {
    var current = Paths.get(sys.props("user.dir")).toAbsolutePath.normalize()
    while (current != null && !Files.exists(current.resolve("versions.env"))) {
      current = current.getParent
    }
    assert(current != null, "could not locate the repository root (versions.env)")
    current
  }

  test("the real-dataset workload descriptor parses every configured dataset") {
    val workload = RealDatasetWorkload
      .load(repoRoot.resolve("bench/agentic/real-datasets.json"))
      .fold(error => fail(error), identity)
    assert(workload.name == "agentic-real-datasets-v1")
    assert(
      workload.datasets.map(_.label) == Vector(
        "sf1-unsorted",
        "sf1-sorted",
        "sf10-unsorted",
        "sf10-sorted",
        "taxi-unsorted",
        "taxi-sorted"
      )
    )
    workload.datasets.foreach { dataset =>
      assert(dataset.indexFields.nonEmpty)
      assert(dataset.bloomFields.exists(_.nonEmpty))
      assert(dataset.bloomFields.forall(_.forall(dataset.indexFields.contains)))
      assert(dataset.probes.exists(_.phase.contains("metadata_exploration")))
      assert(dataset.probes.exists(_.phase.contains("solution_formulation")))
      assert(dataset.probes.exists(_.kind == "synopsis"))
      assert(dataset.probes.exists(_.expectedFallback))
      assert(dataset.probes.exists(_.expectedTruncated))
      dataset.probes.foreach { probe =>
        if (probe.kind == "lookup") assert(probe.predicate.isDefined)
        else assert(probe.columns.nonEmpty)
      }
    }
  }

  test("predicate specs resolve column names against a live schema and parse typed literals") {
    val json =
      """{"name":"w","datasets":[{"label":"t","table":"ns.tbl","indexFields":["a"],"probes":[{"label":"p","kind":"lookup","predicate":{"and":[{"column":"a","op":"ge","literal":{"type":"date","value":"1995-06-01"}},{"column":"b","op":"eq","literal":{"type":"string","value":"x"}}]}}]}]}"""
    val workload = RealDatasetWorkload
      .parse(json.getBytes(StandardCharsets.UTF_8))
      .fold(error => fail(error), identity)
    val predicate = workload.datasets.head.probes.head.predicate.get
    val fields = Map("a" -> FieldId(11), "b" -> FieldId(15))
    val resolved = PredicateSpec
      .resolve(predicate, name => fields.get(name).toRight(s"missing $name"))
      .fold(error => fail(error), identity)
    resolved match {
      case LookupExpr.And(terms) =>
        assert(terms.length == 2)
        assert(
          terms.head == LookupExpr.Cmp(
            Comparison(
              FieldId(11),
              ComparisonOp.Ge,
              Literal.DateLit(java.time.LocalDate.parse("1995-06-01").toEpochDay.toInt)
            )
          )
        )
        assert(
          terms(1) == LookupExpr.Cmp(
            Comparison(
              FieldId(15),
              ComparisonOp.Eq,
              Literal.BytesLit(BloomFilter.utf8("x"))
            )
          )
        )
      case other => fail(s"unexpected expression $other")
    }
    assert(
      PredicateSpec.resolve(predicate, _ => Left("missing")).isLeft
    )
  }

  test("malformed real-dataset workloads are rejected") {
    def parse(json: String) =
      RealDatasetWorkload.parse(json.getBytes(StandardCharsets.UTF_8))

    assert(parse("""{"name":"w","datasets":[]}""").isLeft)
    assert(
      parse(
        """{"name":"w","datasets":[{"label":"Bad","table":"ns.tbl","indexFields":["a"],"probes":[{"label":"p","kind":"synopsis","columns":["a"]}]}]}"""
      ).isLeft
    )
    assert(
      parse(
        """{"name":"w","datasets":[{"label":"ok","table":"badtbl","indexFields":["a"],"probes":[{"label":"p","kind":"synopsis","columns":["a"]}]}]}"""
      ).isLeft
    )
    assert(
      parse(
        """{"name":"w","datasets":[{"label":"ok","table":"ns.tbl","indexFields":[],"probes":[{"label":"p","kind":"synopsis","columns":["a"]}]}]}"""
      ).isLeft
    )
    assert(
      parse(
        """{"name":"w","datasets":[{"label":"ok","table":"ns.tbl","indexFields":["a"],"probes":[{"label":"p","kind":"synopsis","columns":["a"],"predicate":{"column":"a","op":"eq","literal":{"type":"int","value":1}}}]}]}"""
      ).isLeft
    )
    assert(
      parse(
        """{"name":"w","datasets":[{"label":"ok","table":"ns.tbl","indexFields":["a"],"probes":[{"label":"p","kind":"lookup","predicate":{"column":"a","op":"eq","literal":{"type":"int","value":1.5}}}]}]}"""
      ).isLeft
    )
    assert(
      parse(
        """{"name":"w","datasets":[{"label":"ok","table":"ns.tbl","indexFields":["a"],"probes":[{"label":"p","kind":"lookup","predicate":{"column":"a","op":"in","literals":[]}}]}]}"""
      ).isLeft
    )
    assert(
      parse(
        """{"name":"w","datasets":[{"label":"ok","table":"ns.tbl","indexFields":["a"],"probes":[{"label":"p","kind":"lookup","predicate":{"column":"a","op":"eq","literal":{"type":"timestamp","value":"not-a-timestamp"}}}]}]}"""
      ).isLeft
    )
    assert(
      parse(
        """{"name":"w","datasets":[{"label":"a","table":"ns.t","indexFields":["x"],"probes":[{"label":"p","kind":"synopsis","columns":["x"]}]},{"label":"b","table":"ns.t","indexFields":["x"],"probes":[{"label":"p","kind":"synopsis","columns":["x"]}]}]}"""
      ).isLeft
    )
    assert(
      parse(
        """{"name":"w","datasets":[{"label":"ok","table":"ns.tbl","indexFields":["a"],"bloomFields":["b"],"probes":[{"label":"p","kind":"synopsis","columns":["a"]}]}]}"""
      ).isLeft
    )
  }
}
