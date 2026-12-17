// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.time.Instant
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.concurrent.duration._

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.benchmark.Deadline
import lakeindex.benchmark.report._
import lakeindex.maintenance.CancellationToken

/** Regression coverage for the Phase 7 forced-timeout drill: deadline shrinkage, cooperative
  * unwinding without interrupting an in-flight commit, and valid partial reports in all formats.
  */
final class TimeoutDrillSpec extends AnyFunSuite {

  private def completedStage(stage: String, planned: FiniteDuration, elapsed: FiniteDuration) =
    StagePlan.budgetFor(stage, StagePlan.contingency).complete(elapsed)

  private def timedOutSnapshot: RunSnapshot = {
    val stageOutcomes = Vector(
      completedStage(StagePlan.preflight, 90.seconds, 1.second),
      completedStage(StagePlan.profiling, 90.seconds, 2.seconds),
      completedStage(StagePlan.plan, 2.minutes, 100.millis),
      completedStage(StagePlan.copy, 3.minutes, 5.seconds),
      completedStage(StagePlan.rewrite, 6.minutes, 15.seconds)
    )
    RunSnapshot(
      startedAt = Instant.parse("2026-12-16T00:00:00Z"),
      stamp = "20261216T000000Z",
      workloadName = "timeout-drill",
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
      stageOutcomes = stageOutcomes,
      rewrites = Vector(
        RewriteOutcome("lineitem", Left("rewrite cancelled at the hard deadline"))
      ),
      configuredRepetitions = 3,
      selectedRepetitions = 1,
      reducedRepetitions = true,
      timedOut = true,
      notes = Vector(s"hard deadline shrunk by ${BenchConfig.DeadlineEnv}")
    )
  }

  test("a forced timeout writes a valid partial report in Markdown, JSON and CSV") {
    val report = BenchReportAssembly.assemble(timedOutSnapshot, "2026-12-16T00:01:00Z")
    assert(report.status == RunStatus.TimedOut)
    assert(report.warnings.timeout)
    assert(report.equivalence.status == EquivalenceStatus.NotRun)
    assert(report.stages.take(5).forall(_.completed))
    assert(!report.stages(5).completed)
    assert(!report.stages(6).completed)
    assert(report.aggregates.bytesReadReduction.isInstanceOf[Metric.Unavailable])
    assert(report.aggregates.latencyRatio.isInstanceOf[Metric.Unavailable])

    val directory = Files.createTempDirectory(s"lakeindex-timeout-drill-${UUID.randomUUID()}")
    try {
      val files = BenchQuick.writeReportFiles(directory, "20261216T000000Z", report)
      assert(
        files.map(_.getFileName.toString) ==
          Vector(
            "bench-quick-20261216T000000Z.md",
            "bench-quick-20261216T000000Z.json",
            "bench-quick-20261216T000000Z.csv"
          )
      )
      files.foreach(path => assert(Files.size(path) > 0L, s"$path is empty"))

      val markdown = Files.readString(files(0), StandardCharsets.UTF_8)
      val json = Files.readString(files(1), StandardCharsets.UTF_8)
      val csv = Files.readString(files(2), StandardCharsets.UTF_8)

      assert(markdown.contains("- Status: timedOut"))
      assert(markdown.contains("| Timeout | true |"))
      assert(
        markdown.contains("unavailable (requires completed baseline and optimized measurements)")
      )
      assert(json.contains("\"status\": \"timedOut\""))
      assert(json.contains("\"timeout\": true"))
      assert(json.contains("\"status\": \"unavailable\""))
      assert(csv.contains("run,run,status,timedOut"))
      assert(csv.contains(",unavailable,"))
    } finally {
      val stream = Files.walk(directory)
      try {
        val paths = stream.iterator()
        val collected = scala.collection.mutable.ArrayBuffer.empty[java.nio.file.Path]
        while (paths.hasNext) collected += paths.next()
        collected.sortBy(_.getNameCount).reverse.foreach(path => Files.deleteIfExists(path))
      } finally stream.close()
    }
  }

  test("a forced timeout report is repeatable for the same snapshot") {
    val snapshot = timedOutSnapshot
    val first = BenchReportAssembly.assemble(snapshot, "2026-12-16T00:01:00Z")
    val second = BenchReportAssembly.assemble(snapshot, "2026-12-16T00:01:00Z")
    Vector(ReportFormat.Markdown, ReportFormat.Json, ReportFormat.Csv).foreach { format =>
      assert(ReportWriter.render(first, format) == ReportWriter.render(second, format))
    }
  }

  test("token cancellation neither interrupts an in-flight commit nor fires the grace halt early") {
    val token = CancellationToken()
    val commitStarted = new CountDownLatch(1)
    val allowCommitFinish = new CountDownLatch(1)
    val commitFinished = new CountDownLatch(1)
    val interrupted = new AtomicBoolean(false)
    val commit = new Thread(
      new Runnable {
        override def run(): Unit = {
          commitStarted.countDown()
          try {
            if (!allowCommitFinish.await(5, TimeUnit.SECONDS)) interrupted.set(true)
            else commitFinished.countDown()
          } catch {
            case _: InterruptedException => interrupted.set(true)
          }
        }
      },
      "in-flight-commit-simulation"
    )
    commit.start()
    assert(commitStarted.await(5, TimeUnit.SECONDS))

    val deadline = Deadline(startNanos = 0L, limit = 60.seconds)
    var graceCalls = 0
    val watcher = new DeadlineWatcher(
      deadline = deadline,
      grace = 90.seconds,
      onDeadline = () => token.cancel("hard deadline reached"),
      onGraceExpired = () => graceCalls += 1
    )
    val second = 1000000000L

    assert(watcher.tick(60L * second, runComplete = false))
    assert(token.isCancelled)
    // Cancellation is advisory: the commit thread was not interrupted and can finish.
    allowCommitFinish.countDown()
    assert(commitFinished.await(5, TimeUnit.SECONDS))
    commit.join(5000L)
    assert(!interrupted.get())
    assert(!commit.isAlive)

    // A run that unwinds inside the grace period stops the watcher without the forced-report halt.
    assert(!watcher.tick(61L * second, runComplete = true))
    assert(graceCalls == 0)
  }
}
