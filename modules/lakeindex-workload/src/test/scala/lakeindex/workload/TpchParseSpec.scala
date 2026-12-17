// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import org.scalatest.funsuite.AnyFunSuite

final class TpchParseSpec extends AnyFunSuite {

  private def repoRoot: Path = {
    var current = Paths.get(sys.props("user.dir")).toAbsolutePath.normalize()
    while (current != null && !Files.exists(current.resolve("versions.env"))) {
      current = current.getParent
    }
    assert(current != null, "could not locate the repository root (versions.env)")
    current
  }

  private val workloadDir = repoRoot.resolve("bench/tpch-sf1-quick")

  private def loadedWorkload: Workload =
    WorkloadLoader.load(workloadDir.resolve("workload.yaml")) match {
      case Right(workload) => workload
      case Left(error)     => fail(s"workload.yaml failed to load: $error")
    }

  private def sqlOf(spec: WorkloadQuerySpec): String =
    Files.readString(workloadDir.resolve(spec.file), StandardCharsets.UTF_8)

  test("workload.yaml lists the six quick queries and their files exist") {
    val workload = loadedWorkload

    assert(workload.name == "tpch-sf1-quick")
    assert(workload.queries.map(_.id) == Vector("q01", "q03", "q06", "q12", "q14", "q19"))
    assert(workload.queries.exists(spec => spec.id == "q03" && spec.hasLimit))

    workload.queries.foreach { spec =>
      assert(Files.isRegularFile(workloadDir.resolve(spec.file)), s"missing ${spec.file}")
    }
  }

  test("query files contain no benchmark-qualified table names") {
    loadedWorkload.queries.foreach { spec =>
      assert(!sqlOf(spec).contains("bench_"), s"${spec.id} contains a qualified benchmark name")
    }
  }

  test("every query is parsed or recorded as unclassified with a reason") {
    val results = loadedWorkload.queries.map { spec =>
      CalciteQueryParser.parse(spec, sqlOf(spec))
    }

    assert(results.size == 6)

    results.foreach {
      case QueryParseResult.Parsed(_, analysis) =>
        assert(analysis.tables.nonEmpty, "a parsed query must name at least one table")
      case QueryParseResult.Unclassified(spec, reason) =>
        assert(reason.nonEmpty, s"${spec.id} was unclassified without a reason")
    }

    info(
      results
        .map {
          case QueryParseResult.Parsed(spec, analysis) =>
            s"${spec.id}=parsed(${analysis.tables.mkString("+")})"
          case QueryParseResult.Unclassified(spec, why) => s"${spec.id}=unclassified($why)"
        }
        .mkString(", ")
    )
  }
}
