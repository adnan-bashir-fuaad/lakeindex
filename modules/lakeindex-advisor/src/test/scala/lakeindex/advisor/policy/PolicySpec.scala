// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.advisor.policy

import java.nio.file.{Files, Path, Paths}

import scala.concurrent.duration._

import org.scalatest.funsuite.AnyFunSuite

final class PolicySpec extends AnyFunSuite {

  private val validYaml =
    """# a complete policy
      |min_table_bytes: 1024
      |min_expected_file_prune_fraction: 0.25
      |target_file_size_bytes: 2048
      |rewrite_byte_budget: 4096
      |rewrite_wall_clock_budget: 90s
      |max_tables_per_run: 3
      |benefit_amortization_windows: 12
      |recommend_rewrites: false
      |limited_rewrites: false
      |sidecar_index_enabled: true
      |index_byte_budget: 8192
      |index_wall_clock_budget: 2m
      |min_expected_index_prune_fraction: 0.3
      |max_indexed_fields_per_table: 4
      |""".stripMargin

  private def repoRoot: Path = {
    var current = Paths.get(sys.props("user.dir")).toAbsolutePath.normalize()
    while (current != null && !Files.exists(current.resolve("versions.env"))) {
      current = current.getParent
    }
    assert(current != null, "could not locate the repository root (versions.env)")
    current
  }

  test("a complete policy parses") {
    assert(
      PolicyLoader.parse(validYaml) ==
        Right(
          OptimizationPolicy(
            minTableBytes = 1024L,
            minExpectedFilePruneFraction = 0.25,
            targetFileSizeBytes = 2048L,
            rewriteByteBudget = 4096L,
            rewriteWallClockBudget = 90.seconds,
            maxTablesPerRun = 3,
            benefitAmortizationWindows = 12,
            recommendRewrites = false,
            limitedRewrites = false,
            sidecarIndexEnabled = true,
            indexByteBudget = 8192L,
            indexWallClockBudget = 2.minutes,
            minExpectedIndexPruneFraction = 0.3,
            maxIndexedFieldsPerTable = 4
          )
        )
    )
  }

  test("comments and quoted values are accepted") {
    val yaml =
      """min_table_bytes: "1024"   # quoted number
        |min_expected_file_prune_fraction: 0.25
        |target_file_size_bytes: 2048
        |rewrite_byte_budget: 4096
        |rewrite_wall_clock_budget: '2m'
        |max_tables_per_run: 3
        |benefit_amortization_windows: 4
        |recommend_rewrites: false
        |limited_rewrites: false
        |sidecar_index_enabled: true
        |index_byte_budget: 8192
        |index_wall_clock_budget: 2m
        |min_expected_index_prune_fraction: 0.3
        |max_indexed_fields_per_table: 4
        |""".stripMargin

    val policy = PolicyLoader.parse(yaml).toOption.get

    assert(policy.minTableBytes == 1024L)
    assert(policy.rewriteWallClockBudget == 2.minutes)
  }

  test("a missing key is rejected") {
    val yaml = validYaml.linesIterator.filterNot(_.startsWith("max_tables_per_run")).mkString("\n")

    assert(PolicyLoader.parse(yaml) == Left(PolicyError.MissingKey("max_tables_per_run")))
  }

  test("the amortization window is required and positive") {
    val missing = validYaml.linesIterator
      .filterNot(_.startsWith("benefit_amortization_windows"))
      .mkString("\n")
    assert(
      PolicyLoader.parse(missing) == Left(PolicyError.MissingKey("benefit_amortization_windows"))
    )

    assert(
      PolicyLoader.parse(
        validYaml.replace("benefit_amortization_windows: 12", "benefit_amortization_windows: 0")
      ) ==
        Left(PolicyError.InvalidValue("benefit_amortization_windows", "must be >= 1"))
    )
  }

  test("an unknown key is rejected rather than ignored") {
    val yaml = validYaml + "extra_key: 1\n"

    assert(PolicyLoader.parse(yaml) == Left(PolicyError.UnknownKey("extra_key")))
  }

  test("a duplicate key is rejected") {
    val yaml = validYaml + "min_table_bytes: 2048\n"

    assert(PolicyLoader.parse(yaml) == Left(PolicyError.DuplicateKey("min_table_bytes")))
  }

  test("a malformed line is rejected") {
    assert(
      PolicyLoader.parse("not a mapping\n") ==
        Left(PolicyError.ParseError(1, "expected 'key: value'"))
    )
  }

  test("an unbalanced quote is rejected") {
    val yaml = validYaml.replace("min_table_bytes: 1024", "min_table_bytes: \"1024")

    assert(
      PolicyLoader.parse(yaml) ==
        Left(PolicyError.ParseError(2, "unbalanced quotes in value '\"1024'"))
    )
  }

  test("the prune fraction must be between zero and one") {
    val yaml = validYaml.replace(
      "min_expected_file_prune_fraction: 0.25",
      "min_expected_file_prune_fraction: 1.5"
    )

    assert(
      PolicyLoader.parse(yaml) ==
        Left(
          PolicyError.InvalidValue(
            "min_expected_file_prune_fraction",
            "must be between 0.0 and 1.0"
          )
        )
    )
  }

  test("an invalid duration is rejected") {
    val yaml =
      validYaml.replace("rewrite_wall_clock_budget: 90s", "rewrite_wall_clock_budget: 10 days")

    assert(
      PolicyLoader.parse(yaml) match {
        case Left(PolicyError.InvalidValue("rewrite_wall_clock_budget", _)) => true
        case _                                                              => false
      }
    )
  }

  test("non-positive budgets are rejected") {
    assert(
      PolicyLoader.parse(
        validYaml.replace("target_file_size_bytes: 2048", "target_file_size_bytes: 0")
      ) ==
        Left(PolicyError.InvalidValue("target_file_size_bytes", "must be > 0"))
    )
    assert(
      PolicyLoader.parse(validYaml.replace("max_tables_per_run: 3", "max_tables_per_run: 0")) ==
        Left(PolicyError.InvalidValue("max_tables_per_run", "must be >= 1"))
    )
  }

  test("the default policy file loads with conservative thresholds") {
    val loaded = PolicyLoader.load(repoRoot.resolve("policy.default.yaml"))
    assert(loaded.isRight, s"default policy failed to load: $loaded")

    val policy = loaded.toOption.get
    assert(policy.minTableBytes == 10737418240L)
    assert(policy.minExpectedFilePruneFraction == 0.10)
    assert(policy.targetFileSizeBytes == 536870912L)
    assert(policy.rewriteWallClockBudget == 30.minutes)
    assert(policy.maxTablesPerRun == 2)
    assert(policy.benefitAmortizationWindows == 50)
  }

  test("the benchmark policy file loads with scaled-down thresholds") {
    val loaded = PolicyLoader.load(repoRoot.resolve("bench/tpch-sf1-quick/policy.yaml"))
    assert(loaded.isRight, s"benchmark policy failed to load: $loaded")

    val policy = loaded.toOption.get
    assert(policy.minTableBytes == 1048576L)
    assert(policy.minExpectedFilePruneFraction == 0.05)
    assert(policy.targetFileSizeBytes == 16777216L)
    assert(policy.rewriteByteBudget == 4294967296L)
    assert(policy.rewriteWallClockBudget == 6.minutes)
    assert(policy.maxTablesPerRun == 4)
    assert(policy.benefitAmortizationWindows == 10)
    assert(policy.recommendRewrites)
    assert(!policy.limitedRewrites)
    assert(!policy.sidecarIndexEnabled)
  }

  test("the default policy recommends sidecar indexes, not rewrites") {
    val policy = PolicyLoader.load(repoRoot.resolve("policy.default.yaml")).toOption.get
    assert(!policy.recommendRewrites)
    assert(!policy.limitedRewrites)
    assert(policy.sidecarIndexEnabled)
    assert(policy.minExpectedIndexPruneFraction == 0.10)
  }

  test("the limited rewrite policy enables bounded rewrites alongside sidecar indexes") {
    val loaded = PolicyLoader.load(repoRoot.resolve("policy.limited.yaml"))
    assert(loaded.isRight, s"limited policy failed to load: $loaded")
    val policy = loaded.toOption.get
    assert(policy.limitedRewrites)
    assert(!policy.recommendRewrites)
    assert(policy.sidecarIndexEnabled)
  }

  test("limited rewrites and legacy recommend_rewrites cannot both be enabled") {
    val yaml = validYaml
      .replace("recommend_rewrites: false", "recommend_rewrites: true")
      .replace("limited_rewrites: false", "limited_rewrites: true")
    assert(
      PolicyLoader.parse(yaml) ==
        Left(
          PolicyError.InvalidValue(
            "limited_rewrites",
            "cannot be enabled together with recommend_rewrites"
          )
        )
    )
  }

  test("a missing file is reported as an IO error") {
    val missing = repoRoot.resolve("policy-does-not-exist.yaml")

    assert(
      PolicyLoader.load(missing) match {
        case Left(PolicyError.IoError(path, reason)) =>
          path == missing.toString && reason.nonEmpty
        case _ => false
      }
    )
  }
}
