// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import java.time.Instant

import lakeindex.benchmark.{ComparisonResult, ResultSet, StageOutcome}
import lakeindex.benchmark.jdbc.CapturedStats

/** One executed query with its typed result and captured engine statistics. */
final case class ExecutionRecord(
    query: String,
    variant: String,
    repetition: Int,
    result: ResultSet,
    elapsedMs: Double,
    stats: CapturedStats
)

/** Base-vs-opt comparison for one query and repetition. `ordered` is present for `LIMIT` queries
  * with a total order.
  */
final case class ComparisonRecord(
    query: String,
    repetition: Int,
    multiset: ComparisonResult,
    ordered: Option[ComparisonResult]
)

final case class TableSize(fileCount: Long, bytes: Long, rowGroups: Option[Long])

final case class TableStats(before: Option[TableSize], after: Option[TableSize])

final case class RewriteStats(bytes: Long, durationMs: Long, outputFileCount: Long)

/** Outcome of one table's rewrite; `Left` carries a reason when it did not produce a result. */
final case class RewriteOutcome(table: String, result: Either[String, RewriteStats])

/** Immutable picture of a run at one point in time.
  *
  * The runner mutates a [[BenchRunState]] holder; the watchdog and the final report both read a
  * snapshot, so a partial report written at the grace deadline sees a consistent prefix of the run
  * rather than a torn one.
  */
final case class RunSnapshot(
    startedAt: Instant,
    stamp: String,
    workloadName: String,
    policyName: String,
    targetFileSizeBytes: Long,
    tolerance: Double,
    baseSchema: String,
    optSchema: String,
    hostStateStart: HostState,
    hostStateEnd: Option[HostState] = None,
    hostOs: String = "",
    hostChip: String = "",
    hostMemoryBytes: Option[Long] = None,
    containerVmMemoryBytes: Option[Long] = None,
    gitCommit: Option[String] = None,
    dependencyVersions: Map[String, String] = Map.empty,
    stageOutcomes: Vector[StageOutcome] = Vector.empty,
    inFlightStage: Option[String] = None,
    tableUuids: Map[String, String] = Map.empty,
    baselineSnapshotIds: Map[String, String] = Map.empty,
    optimizedSnapshotIds: Map[String, String] = Map.empty,
    profiling: Vector[ExecutionRecord] = Vector.empty,
    measured: Vector[ExecutionRecord] = Vector.empty,
    comparisons: Vector[ComparisonRecord] = Vector.empty,
    tableStats: Map[String, TableStats] = Map.empty,
    rewrites: Vector[RewriteOutcome] = Vector.empty,
    configuredRepetitions: Int = 3,
    selectedRepetitions: Int = 3,
    reducedRepetitions: Boolean = false,
    timedOut: Boolean = false,
    failure: Option[String] = None,
    noOpReason: Option[String] = None,
    notes: Vector[String] = Vector.empty
)

/** Thread-safe holder for the mutable run state read by the watchdog thread. */
final class BenchRunState(initial: RunSnapshot) {

  private var current: RunSnapshot = initial

  def snapshot: RunSnapshot = synchronized(current)

  def update(change: RunSnapshot => RunSnapshot): Unit = synchronized {
    current = change(current)
  }
}
