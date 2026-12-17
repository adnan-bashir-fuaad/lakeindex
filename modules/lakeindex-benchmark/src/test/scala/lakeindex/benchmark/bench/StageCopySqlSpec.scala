// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import java.nio.file.{Files, Paths}

import org.scalatest.funsuite.AnyFunSuite

final class StageCopySqlSpec extends AnyFunSuite {

  private val target = 16777216L

  private val tables = Vector("lineitem", "orders", "customer", "part")

  test("opt-tables.conf defines exactly the four query tables") {
    val conf = repoRoot.resolve("bench/tpch-sf1-quick/opt-tables.conf")
    val loaded = StageCopySql.loadTableNames(conf)
    assert(loaded == Right(Vector("customer", "orders", "part", "lineitem")))
    assert(loaded.map(_.toSet) == Right(tables.toSet))
  }

  test("the conf parser ignores comments and blank lines and allows a note after a pipe") {
    val content =
      """# comment
        |customer | Q3
        |
        |lineitem | Q1, Q3
        |""".stripMargin
    assert(StageCopySql.parseTableNames(content) == Right(Vector("customer", "lineitem")))
  }

  test("invalid identifiers, duplicates and an empty file are rejected") {
    assert(StageCopySql.parseTableNames("Lineitem").isLeft)
    assert(StageCopySql.parseTableNames("1table").isLeft)
    assert(StageCopySql.parseTableNames("lineitem; DROP TABLE x").isLeft)
    assert(StageCopySql.parseTableNames("lineitem\nlineitem").isLeft)
    assert(StageCopySql.parseTableNames("# only comments\n").isLeft)
  }

  test("ddl creates the schema once, then drops and recreates each table by physical CTAS") {
    val statements =
      StageCopySql.ddl(tables, "iceberg", "bench_base", "bench_opt", target)
    assert(statements.size == 1 + tables.size * 2)
    assert(statements.head == "CREATE SCHEMA IF NOT EXISTS iceberg.bench_opt")

    tables.foreach { table =>
      val drop = statements.find(_.startsWith(s"DROP TABLE IF EXISTS iceberg.bench_opt.$table"))
      assert(drop.contains(s"DROP TABLE IF EXISTS iceberg.bench_opt.$table"))

      val create = statements.find(_.contains(s"CREATE TABLE iceberg.bench_opt.$table")).get
      assert(create.contains("format = 'PARQUET'"))
      assert(create.contains("format_version = 2"))
      assert(create.contains(s"target_max_file_size = '${target}B'"))
      assert(create.contains(s"AS SELECT * FROM iceberg.bench_base.$table"))
      assert(!create.contains("CREATE VIEW"))
      assert(!create.contains("SHALLOW"))

      val dropIndex = statements.indexOf(drop.get)
      val createIndex = statements.indexOf(create)
      assert(dropIndex < createIndex)
    }
  }

  test("ddl is deterministic and safe to re-run (idempotent reset)") {
    val first = StageCopySql.ddl(tables, "iceberg", "bench_base", "bench_opt", target)
    val second = StageCopySql.ddl(tables, "iceberg", "bench_base", "bench_opt", target)
    assert(first == second)
    // Every table is dropped-if-exists before its CTAS, so a second run cannot inherit old data.
    assert(first.count(_.startsWith("DROP TABLE IF EXISTS")) == tables.size)
    assert(first.count(_.startsWith("CREATE TABLE")) == tables.size)
  }

  test("the target file size flows from the policy into every CTAS and is validated") {
    val custom =
      StageCopySql.ddl(Vector("lineitem"), "iceberg", "bench_base", "bench_opt", 1048576L)
    assert(custom.exists(_.contains("target_max_file_size = '1048576B'")))
    intercept[IllegalArgumentException] {
      StageCopySql.ddl(Vector("lineitem"), "iceberg", "bench_base", "bench_opt", 0L)
    }
    intercept[IllegalArgumentException] {
      StageCopySql.ddl(Vector("bad-name"), "iceberg", "bench_base", "bench_opt", target)
    }
  }

  private def repoRoot = {
    var current = Paths.get(sys.props("user.dir")).toAbsolutePath.normalize()
    while (current != null && !Files.exists(current.resolve("versions.env"))) {
      current = current.getParent
    }
    assert(current != null, "could not locate the repository root")
    current
  }
}
