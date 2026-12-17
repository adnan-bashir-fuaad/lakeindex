// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import java.time.Instant

import scala.concurrent.duration._

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.benchmark._
import lakeindex.benchmark.jdbc.CapturedStats
import lakeindex.benchmark.report._

final class BenchReportAssemblySpec extends AnyFunSuite {

  private val queryIds = Vector("q01", "q03", "q06", "q12", "q14", "q19")
  private val generatedAt = "2026-12-16T00:00:00Z"

  private val result = ResultSet(
    columns = Vector(ResultColumn("v", ColumnKind.Exact)),
    rows = Vector(Vector(CellValue.Integral(1L)))
  )

  private val finishedStats = CapturedStats(
    queryId = Some("qid"),
    state = Some("FINISHED"),
    cpuMs = Some(10.0),
    planningMs = Some(2.0),
    queueMs = Some(1.0),
    physicalInputBytes = Some(100.0),
    physicalInputRows = Some(5.0),
    processedInputBytes = Some(100.0),
    processedInputRows = Some(5.0)
  )

  private def record(
      query: String,
      variant: String,
      repetition: Int,
      elapsedMs: Double,
      stats: CapturedStats
  ): ExecutionRecord =
    ExecutionRecord(query, variant, repetition, result, elapsedMs, stats)

  private def stageOutcomes: Vector[StageOutcome] = {
    var contingency = StagePlan.contingency
    StagePlan.stages.map { spec =>
      val budget = StagePlan.budgetFor(spec.name, contingency)
      val outcome = budget.complete(1.minute)
      contingency = outcome.contingencyRemaining
      outcome
    }
  }

  private def fullSnapshot: RunSnapshot = {
    val measured = for {
      query <- queryIds
      variant <- Vector("base", "opt")
      repetition <- 1 to 3
    } yield {
      val base = variant == "base"
      val stats = finishedStats.copy(
        physicalInputBytes = Some(if (base) 100.0 else 60.0),
        physicalInputRows = Some(if (base) 50.0 else 30.0)
      )
      record(query, variant, repetition, if (base) 100.0 else 80.0, stats)
    }
    val comparisons = for {
      query <- queryIds
      repetition <- 1 to 3
    } yield ComparisonRecord(
      query,
      repetition,
      ComparisonResult.Equivalent(1, "digest"),
      if (query == "q03") Some(ComparisonResult.Equivalent(1, "digest")) else None
    )
    RunSnapshot(
      startedAt = Instant.parse("2026-12-16T00:00:00Z"),
      stamp = "20261216T000000Z",
      workloadName = "tpch-sf1-quick",
      policyName = "bench/tpch-sf1-quick/policy.yaml",
      targetFileSizeBytes = 16777216L,
      tolerance = 1e-9,
      baseSchema = "bench_base",
      optSchema = "bench_opt",
      hostStateStart = HostState(
        PowerState(Some("Now drawing from 'AC Power'"), onBattery = false),
        ThermalState(Some("nominal"), warning = false)
      ),
      hostStateEnd = Some(
        HostState(
          PowerState(Some("Now drawing from 'AC Power'"), onBattery = false),
          ThermalState(Some("nominal"), warning = false)
        )
      ),
      hostOs = "Darwin 25.6.0",
      hostChip = "Apple M5",
      hostMemoryBytes = Some(25769803776L),
      containerVmMemoryBytes = Some(12884901888L),
      gitCommit = Some("abc1234"),
      dependencyVersions = Map("scala" -> "2.13.18"),
      stageOutcomes = stageOutcomes,
      tableUuids = Map("lineitem" -> "uuid-1"),
      baselineSnapshotIds = Map("lineitem" -> "1001"),
      optimizedSnapshotIds = Map("lineitem" -> "1002"),
      profiling = queryIds.map(query => record(query, "base", 0, 100.0, finishedStats)),
      measured = measured,
      comparisons = comparisons,
      tableStats = Map(
        "lineitem" -> TableStats(
          before = Some(TableSize(15, 151869591L, Some(15))),
          after = Some(TableSize(9, 150000000L, Some(9)))
        )
      ),
      rewrites = Vector(
        RewriteOutcome("lineitem", Right(RewriteStats(151869591L, 5000L, 9L)))
      ),
      configuredRepetitions = 3,
      selectedRepetitions = 3
    )
  }

  private def unavailableReason(metric: Metric): String =
    metric match {
      case Metric.Unavailable(reason) => reason
      case other                      => fail(s"expected an unavailable metric, got $other")
    }

  private def measuredValue(metric: Metric): Double =
    metric match {
      case Metric.Measured(value, _) => value
      case other                     => fail(s"expected a measured metric, got $other")
    }

  test("a completed run is Completed with computed aggregates and a populated stages table") {
    val report = BenchReportAssembly.assemble(fullSnapshot, generatedAt)

    assert(report.status == RunStatus.Completed)
    assert(report.equivalence.status == EquivalenceStatus.Equivalent)
    assert(report.queries.size == 36)
    assert(report.stages.size == 7)
    assert(report.stages.forall(_.completed))
    assert(report.stages.head.stage == "preflight")
    assert(report.stages(5).plannedMs == Metric.measured(480000.0, "ms"))
    assert(report.stages.head.contingencyRemainingMs == Metric.measured(180000.0, "ms"))

    assert(math.abs(measuredValue(report.aggregates.bytesReadReduction) - 0.4) < 1e-9)
    assert(math.abs(measuredValue(report.aggregates.latencyRatio) - 0.8) < 1e-9)

    assert(report.warnings.timeout == false)
    assert(report.warnings.reducedRepetitions == false)
    assert(report.warnings.suspectThermalState == false)
    assert(report.host.powerSourceAtEnd.contains("Now drawing from 'AC Power'"))
    assert(report.dataset.tableUuids == Map("lineitem" -> "uuid-1"))
    assert(report.policy.targetFileSizeBytes == 16777216L)
    assert(report.tables.head.beforeFileCount == Metric.measured(15.0, "files"))
    assert(report.tables.head.afterFileCount == Metric.measured(9.0, "files"))
    assert(report.rewrites.head.outputFileCount == Metric.measured(9.0, "files"))
  }

  test("profiling executions are warm-up only and never appear as measured repetitions") {
    val report = BenchReportAssembly.assemble(fullSnapshot, generatedAt)
    assert(report.queries.forall(_.repetition >= 1))
    assert(
      report.queries
        .map(query => (query.query, query.variant, query.repetition))
        .distinct
        .size == 36
    )
  }

  test(
    "a timeout mid-measurement is TimedOut with unavailable tail metrics and completed stages kept"
  ) {
    val timedOut = fullSnapshot.copy(
      stageOutcomes = stageOutcomes.take(4),
      measured = Vector(
        record("q01", "base", 1, 100.0, finishedStats),
        record("q01", "opt", 1, 80.0, finishedStats)
      ),
      comparisons = Vector(
        ComparisonRecord("q01", 1, ComparisonResult.Equivalent(1, "digest"), None)
      ),
      configuredRepetitions = 3,
      selectedRepetitions = 1,
      reducedRepetitions = true,
      timedOut = true
    )
    val report = BenchReportAssembly.assemble(timedOut, generatedAt)

    assert(report.status == RunStatus.TimedOut)
    assert(report.warnings.timeout)
    assert(report.warnings.reducedRepetitions)
    assert(report.warnings.notes.exists(_.contains("hard deadline reached")))
    assert(report.warnings.notes.exists(_.contains("repetitions reduced from 3 to 1")))

    assert(report.stages.take(4).forall(_.completed))
    val measure = report.stages(5)
    assert(!measure.completed)
    assert(unavailableReason(measure.elapsedMs) == "stage cancelled at the hard deadline")
    assert(!report.stages(6).completed)

    assert(unavailableReason(report.aggregates.bytesReadReduction).contains("completed"))
    assert(unavailableReason(report.aggregates.latencyRatio).contains("completed"))

    assert(report.queries.size == 2)
    assert(report.equivalence.status == EquivalenceStatus.Equivalent)
    assert(report.equivalence.details.exists(_.contains("completed before the hard deadline")))
  }

  test("a timeout without any paired repetition leaves equivalence NotRun and status TimedOut") {
    val timedOut = fullSnapshot.copy(
      stageOutcomes = stageOutcomes.take(3),
      measured = Vector(record("q01", "base", 1, 100.0, finishedStats)),
      comparisons = Vector.empty,
      timedOut = true
    )
    val report = BenchReportAssembly.assemble(timedOut, generatedAt)

    assert(report.status == RunStatus.TimedOut)
    assert(report.equivalence.status == EquivalenceStatus.NotRun)
    assert(report.equivalence.details.exists(_.contains("did not run before the hard deadline")))
    assert(report.queries.size == 1)
  }

  test("an advisor no-op fails the run and keeps the reason, exclusion notes and stages") {
    val noOp = fullSnapshot.copy(
      stageOutcomes = stageOutcomes.take(2),
      measured = Vector.empty,
      comparisons = Vector.empty,
      noOpReason = Some("all 8 applicable table(s) are below min_table_bytes 10737418240"),
      notes = Vector("advisor exclusions: lineitem:table_bytes_below_min_table_bytes")
    )
    val report = BenchReportAssembly.assemble(noOp, generatedAt)

    assert(report.status == RunStatus.Failed)
    assert(report.equivalence.status == EquivalenceStatus.NotRun)
    assert(report.warnings.notes.exists(_.contains("advisor returned no-op")))
    assert(report.warnings.notes.exists(_.contains("min_table_bytes")))
    assert(report.warnings.notes.exists(_.contains("advisor exclusions")))
    assert(report.queries.isEmpty)
    assert(!report.stages(2).completed)
    assert(unavailableReason(report.stages(2).elapsedMs) == "stage did not complete")
  }

  test("a result mismatch fails the correctness gate and suppresses aggregates") {
    val mismatch = fullSnapshot.copy(
      comparisons = fullSnapshot.comparisons.updated(
        0,
        ComparisonRecord(
          "q01",
          1,
          ComparisonResult.RowCountMismatch(4, 3),
          None
        )
      )
    )
    val report = BenchReportAssembly.assemble(mismatch, generatedAt)

    assert(report.status == RunStatus.Failed)
    assert(report.equivalence.status == EquivalenceStatus.NotEquivalent)
    assert(report.equivalence.details.exists(_.contains("row count 4 != 3")))
    assert(
      unavailableReason(report.aggregates.bytesReadReduction)
        .contains("equivalent baseline and optimized results")
    )
    assert(
      unavailableReason(report.aggregates.latencyRatio)
        .contains("equivalent baseline and optimized results")
    )
  }

  test("an invalid comparison is flagged as Invalid, not ignored") {
    val invalid = fullSnapshot.copy(
      comparisons = fullSnapshot.comparisons.updated(
        1,
        ComparisonRecord(
          "q03",
          1,
          ComparisonResult.Equivalent(10, "digest"),
          Some(ComparisonResult.Invalid(InvalidReason.LimitWithoutTotalOrder))
        )
      )
    )
    val report = BenchReportAssembly.assemble(invalid, generatedAt)

    assert(report.status == RunStatus.Failed)
    assert(report.equivalence.status == EquivalenceStatus.Invalid)
    assert(report.equivalence.details.exists(_.contains("LIMIT without a total order")))
  }

  test("unfinished or uncaptured query statistics are unavailable with an explicit reason") {
    val unfinished = record(
      "q01",
      "base",
      1,
      100.0,
      finishedStats.copy(state = Some("RUNNING"))
    )
    val uncaptured = record("q01", "opt", 1, 80.0, CapturedStats())
    val snapshot = fullSnapshot.copy(
      measured = Vector(unfinished, uncaptured),
      comparisons = Vector(
        ComparisonRecord("q01", 1, ComparisonResult.Equivalent(1, "digest"), None)
      ),
      stageOutcomes = stageOutcomes.take(6)
    )
    val report = BenchReportAssembly.assemble(snapshot, generatedAt)
    val base = report.queries.find(_.variant == "base").get
    val opt = report.queries.find(_.variant == "opt").get

    assert(base.elapsedMs == Metric.measured(100.0, "ms"))
    assert(unavailableReason(base.cpuMs).contains("not finished"))
    assert(unavailableReason(base.physicalInputBytes).contains("not finished"))
    assert(unavailableReason(opt.cpuMs).contains("no query statistics were captured"))
    assert(report.warnings.notes.exists(_.contains("engine metrics are unavailable")))

    assert(unavailableReason(report.aggregates.bytesReadReduction).contains("physical input bytes"))
    assert(report.aggregates.latencyRatio.isInstanceOf[Metric.Measured])
  }

  test("missing physical input rows from telemetry stay unavailable, never invented") {
    val snapshot = fullSnapshot.copy(
      measured = fullSnapshot.measured.map(record =>
        record.copy(stats = record.stats.copy(physicalInputRows = None))
      )
    )
    val report = BenchReportAssembly.assemble(snapshot, generatedAt)
    val query = report.queries.head
    assert(
      unavailableReason(query.physicalInputRows).contains("did not report physical input rows")
    )
    assert(query.processedInputRows.isInstanceOf[Metric.Measured])
  }

  test("battery power or a thermal warning raises the suspect flag") {
    val snapshot = fullSnapshot.copy(
      hostStateEnd = Some(
        HostState(
          PowerState(Some("Now drawing from 'Battery Power'"), onBattery = true),
          ThermalState(Some("nominal"), warning = false)
        )
      )
    )
    val report = BenchReportAssembly.assemble(snapshot, generatedAt)
    assert(report.warnings.suspectThermalState)
  }

  test("missing host facts and table stats are explicit unavailable metrics") {
    val snapshot = fullSnapshot.copy(
      hostMemoryBytes = None,
      containerVmMemoryBytes = None,
      tableStats =
        Map("orders" -> TableStats(before = Some(TableSize(3, 100L, None)), after = None))
    )
    val report = BenchReportAssembly.assemble(snapshot, generatedAt)
    assert(unavailableReason(report.host.memoryBytes) == "host memory not captured")
    assert(
      unavailableReason(report.host.containerVmMemoryBytes) == "container VM memory not captured"
    )
    val orders = report.tables.head
    assert(unavailableReason(orders.afterFileCount).contains("did not complete"))
    assert(unavailableReason(orders.beforeRowGroups) == "row groups not captured")
  }

  test("incomplete stages without a timeout produce a Partial status") {
    val snapshot = fullSnapshot.copy(
      stageOutcomes = stageOutcomes.take(6),
      comparisons = Vector.empty
    )
    val report = BenchReportAssembly.assemble(snapshot, generatedAt)
    assert(report.status == RunStatus.Partial)
    assert(report.equivalence.status == EquivalenceStatus.NotRun)
    assert(!report.stages.last.completed)
    assert(unavailableReason(report.stages.last.elapsedMs) == "stage did not run")
  }
}
