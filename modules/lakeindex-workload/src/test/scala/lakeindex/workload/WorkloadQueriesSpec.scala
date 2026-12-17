// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import org.scalatest.funsuite.AnyFunSuite

final class WorkloadQueriesSpec extends AnyFunSuite {

  private def repoRoot: Path = {
    var current = Paths.get(sys.props("user.dir")).toAbsolutePath.normalize()
    while (current != null && !Files.exists(current.resolve("versions.env"))) {
      current = current.getParent
    }
    assert(current != null, "could not locate the repository root (versions.env)")
    current
  }

  private val fixtureDir =
    repoRoot.resolve("modules/lakeindex-workload/src/test/resources/sql")
  private val fixtureFiles = Vector(
    "sales_range.sql",
    "orders_join.sql",
    "transfers_between.sql",
    "shipments_in.sql",
    "case_filter.sql",
    "or_branches.sql"
  )

  private def loadedWorkload(path: Path): Workload =
    WorkloadLoader.load(path) match {
      case Right(workload) => workload
      case Left(error)     => fail(s"workload failed to load: $error")
    }

  private def sqlOf(name: String): String =
    Files.readString(fixtureDir.resolve(name), StandardCharsets.UTF_8)

  test("benchmark workload descriptor lists the six quick query ids") {
    val workload = loadedWorkload(repoRoot.resolve("bench/tpch-sf1-quick/workload.yaml"))

    assert(workload.name == "tpch-sf1-quick")
    assert(workload.queries.map(_.id) == Vector("q01", "q03", "q06", "q12", "q14", "q19"))
    assert(workload.queries.exists(spec => spec.id == "q03" && spec.hasLimit))
    assert(workload.queries.forall(_.file.startsWith("queries/")))
  }

  test("first-party parser fixture files exist") {
    fixtureFiles.foreach { name =>
      assert(Files.isRegularFile(fixtureDir.resolve(name)), s"missing fixture $name")
    }
  }

  test("every fixture query is parsed or recorded as unclassified with a reason") {
    val results = fixtureFiles.map { name =>
      CalciteQueryParser.analyze(sqlOf(name)) match {
        case Right(analysis) =>
          assert(analysis.tables.nonEmpty, s"$name parsed without naming a table")
          s"$name=parsed(${analysis.tables.mkString("+")})"
        case Left(reason) =>
          assert(reason.nonEmpty, s"$name was unclassified without a reason")
          s"$name=unclassified($reason)"
      }
    }

    info(results.mkString(", "))
  }
}
