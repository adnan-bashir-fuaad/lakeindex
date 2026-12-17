// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.report

object ReportFixtures {

  private def ms(value: Double): Metric = Metric.measured(value, "ms")

  private def completedStage(
      stage: String,
      plannedMs: Double,
      elapsedMs: Double
  ): StageReport = {
    val overrun = math.max(0.0, elapsedMs - plannedMs)
    StageReport(
      stage = stage,
      plannedMs = ms(plannedMs),
      elapsedMs = ms(elapsedMs),
      overrunMs = ms(overrun),
      contingencyConsumedMs = ms(0),
      contingencyRemainingMs = ms(180000),
      exceededContingency = false,
      completed = true
    )
  }

  val fullStages: Vector[StageReport] = Vector(
    completedStage("preflight", 90000, 4200),
    completedStage("profiling", 90000, 5100),
    completedStage("plan", 120000, 3100),
    completedStage("copy", 180000, 18500),
    completedStage("rewrite", 360000, 41000),
    completedStage("measure", 480000, 14200),
    completedStage("report", 120000, 800)
  )

  val partialStages: Vector[StageReport] = Vector(
    completedStage("preflight", 90000, 4200),
    completedStage("profiling", 90000, 5100),
    completedStage("plan", 120000, 3100),
    completedStage("copy", 180000, 18500),
    completedStage("rewrite", 360000, 41000),
    StageReport(
      stage = "measure",
      plannedMs = ms(480000),
      elapsedMs = Metric.unavailable("stage cancelled at the hard deadline"),
      overrunMs = Metric.unavailable("stage cancelled at the hard deadline"),
      contingencyConsumedMs = Metric.unavailable("stage cancelled at the hard deadline"),
      contingencyRemainingMs = Metric.unavailable("stage cancelled at the hard deadline"),
      exceededContingency = false,
      completed = false
    ),
    StageReport(
      stage = "report",
      plannedMs = ms(120000),
      elapsedMs = ms(900),
      overrunMs = ms(0),
      contingencyConsumedMs = ms(0),
      contingencyRemainingMs = ms(0),
      exceededContingency = false,
      completed = true
    )
  )

  def full: BenchmarkReport =
    BenchmarkReport(
      generatedAt = "2026-01-15T10:00:00Z",
      build = BuildReport(
        gitCommit = Some("abc1234"),
        dependencyVersions = Map(
          "calcite" -> "1.38.0",
          "scala" -> "2.13.16"
        )
      ),
      host = HostReport(
        os = "macOS 15.3",
        chip = "Apple M5",
        memoryBytes = Metric.measured(25769803776.0, "bytes"),
        containerVmMemoryBytes = Metric.measured(12884901888.0, "bytes"),
        powerSourceAtStart = Some("AC Power"),
        powerSourceAtEnd = Some("AC Power"),
        thermalStateAtStart = Some("nominal"),
        thermalStateAtEnd = Some("nominal")
      ),
      dataset = DatasetReport(
        identity = "tpch-sf1",
        tableUuids = Map(
          "lineitem" -> "11111111-1111-1111-1111-111111111111",
          "orders" -> "22222222-2222-2222-2222-222222222222"
        ),
        baselineSnapshotIds = Map("lineitem" -> "1001", "orders" -> "2001"),
        optimizedSnapshotIds = Map("lineitem" -> "1002", "orders" -> "2002")
      ),
      policy = PolicyReport(
        name = "bench/tpch-sf1-quick/policy.yaml",
        targetFileSizeBytes = 16777216L
      ),
      queries = Vector(
        QueryReport(
          query = "q01",
          variant = "base",
          repetition = 1,
          elapsedMs = Metric.measured(1234.5, "ms"),
          cpuMs = Metric.measured(1100.0, "ms"),
          physicalInputBytes = Metric.measured(157286400.0, "bytes"),
          processedInputBytes = Metric.measured(157286400.0, "bytes"),
          physicalInputRows = Metric.measured(6001215.0, "rows"),
          processedInputRows = Metric.measured(6001215.0, "rows"),
          planningMs = Metric.measured(12.0, "ms"),
          queueMs = Metric.measured(3.0, "ms")
        ),
        QueryReport(
          query = "q01",
          variant = "opt",
          repetition = 1,
          elapsedMs = Metric.measured(1000.0, "ms"),
          cpuMs = Metric.unavailable("engine did not report CPU time"),
          physicalInputBytes = Metric.measured(120000000.0, "bytes"),
          processedInputBytes = Metric.measured(120000000.0, "bytes"),
          physicalInputRows = Metric.measured(4500000.0, "rows"),
          processedInputRows = Metric.measured(4500000.0, "rows"),
          planningMs = Metric.measured(10.0, "ms"),
          queueMs = Metric.unavailable("planning/queue split unavailable")
        ),
        QueryReport(
          query = "q06",
          variant = "base",
          repetition = 1,
          elapsedMs = Metric.measured(400.0, "ms"),
          cpuMs = Metric.measured(380.0, "ms"),
          physicalInputBytes = Metric.unavailable("connector did not expose physical bytes"),
          processedInputBytes = Metric.measured(50000000.0, "bytes"),
          physicalInputRows = Metric.unavailable("connector did not expose physical rows"),
          processedInputRows = Metric.measured(2000000.0, "rows"),
          planningMs = Metric.measured(8.0, "ms"),
          queueMs = Metric.measured(2.0, "ms")
        )
      ),
      equivalence = EquivalenceReport(
        status = EquivalenceStatus.Equivalent,
        tolerance = 1e-9,
        digest = Some("9f2c1d3e4b5a69788796a5b4c3d2e1f0"),
        details = Vector(
          "row counts match",
          "all non-floating columns match exactly",
          "floating columns match within 1e-9"
        )
      ),
      tables = Vector(
        TableReport(
          table = "lineitem",
          beforeFileCount = Metric.measured(48.0, "files"),
          afterFileCount = Metric.measured(24.0, "files"),
          beforeBytes = Metric.measured(157286400.0, "bytes"),
          afterBytes = Metric.measured(150000000.0, "bytes"),
          beforeRowGroups = Metric.measured(96.0, "rowGroups"),
          afterRowGroups = Metric.measured(48.0, "rowGroups")
        )
      ),
      rewrites = Vector(
        RewriteReport(
          table = "lineitem",
          bytes = Metric.measured(150000000.0, "bytes"),
          durationMs = Metric.measured(180000.0, "ms"),
          outputFileCount = Metric.measured(24.0, "files")
        )
      ),
      aggregates = AggregateReport(
        bytesReadReduction = Metric.measured(0.24, "ratio"),
        latencyRatio = Metric.measured(0.81, "ratio")
      ),
      stages = fullStages,
      warnings = ReportWarnings(
        reducedRepetitions = false,
        suspectThermalState = false,
        timeout = false,
        notes = Vector.empty
      ),
      status = RunStatus.Completed
    )

  def partial: BenchmarkReport = {
    val complete = full.copy(
      generatedAt = "2026-01-15T10:27:00Z",
      status = RunStatus.TimedOut,
      host = full.host.copy(
        powerSourceAtEnd = Some("Battery Power"),
        thermalStateAtEnd = Some("throttled")
      ),
      queries = Vector(
        full.queries.head.copy(
          physicalInputBytes = Metric.unavailable("profiling pass did not complete"),
          processedInputBytes = Metric.unavailable("profiling pass did not complete")
        )
      ),
      equivalence = EquivalenceReport(
        status = EquivalenceStatus.NotRun,
        tolerance = 1e-9,
        digest = None,
        details = Vector("equivalence verification did not run before the hard deadline")
      ),
      tables = Vector(
        full.tables.head.copy(
          afterFileCount = Metric.unavailable("rewrite did not complete"),
          afterBytes = Metric.unavailable("rewrite did not complete"),
          afterRowGroups = Metric.unavailable("rewrite did not complete")
        )
      ),
      rewrites = Vector(
        RewriteReport(
          table = "lineitem",
          bytes = Metric.unavailable("rewrite cancelled at the hard deadline"),
          durationMs = Metric.unavailable("rewrite cancelled at the hard deadline"),
          outputFileCount = Metric.unavailable("rewrite cancelled at the hard deadline")
        )
      ),
      aggregates = AggregateReport(
        bytesReadReduction = Metric.unavailable(
          "requires completed baseline and optimized measurements"
        ),
        latencyRatio = Metric.unavailable(
          "requires completed baseline and optimized measurements"
        )
      ),
      stages = partialStages,
      warnings = ReportWarnings(
        reducedRepetitions = true,
        suspectThermalState = true,
        timeout = true,
        notes = Vector(
          "hard deadline reached",
          "active Trino statements were cancelled",
          "partial report written from completed stages"
        )
      )
    )
    complete
  }
}
