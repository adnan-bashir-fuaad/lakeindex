// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.scan

import java.time.Instant

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.catalog.TableRef
import lakeindex.model.{SnapshotId, TableUuid}

final class ScanReportSpec extends AnyFunSuite {

  private val tableUuid = TableUuid.random()
  private val started = Instant.parse("2026-12-15T00:00:00Z")

  private def outcome(
      name: String,
      status: ScanStatus,
      dataFiles: Option[Long],
      metadataBytes: Option[Long],
      error: Option[String] = None
  ): TableScanOutcome =
    TableScanOutcome(
      ref = TableRef("bench_base", name),
      tableUuid = Some(tableUuid),
      status = status,
      previousSnapshotId = Some(SnapshotId(1L)),
      currentSnapshotId = Some(SnapshotId(2L)),
      dataFileCount = dataFiles,
      deleteFileCount = Some(0L),
      filesAdded = Some(1L),
      filesRemoved = Some(0L),
      dataBytes = Some(1024L),
      deleteBytes = Some(0L),
      metadataBytesRead = metadataBytes,
      durationMillis = 12L,
      error = error
    )

  test("counts summarise scanned, unchanged and failed tables") {
    val report = ScanReport(
      "polaris",
      "bench_base",
      started,
      started.plusSeconds(3),
      Vector(
        outcome("lineitem", ScanStatus.Scanned, Some(15L), Some(500L)),
        outcome("orders", ScanStatus.Unchanged, Some(3L), Some(0L)),
        outcome("part", ScanStatus.Failed, None, None, Some("boom"))
      )
    )

    assert(report.scannedCount == 1)
    assert(report.unchangedCount == 1)
    assert(report.failedCount == 1)
    assert(report.failed)
    assert(report.summaryLine.contains("scanned=1 unchanged=1 failed=1"))
  }

  test("the rendered table marks missing measurements as unavailable") {
    val report = ScanReport(
      "polaris",
      "bench_base",
      started,
      started,
      Vector(outcome("part", ScanStatus.Failed, None, None, Some("catalog unreachable")))
    )

    val rendered = report.render
    assert(rendered.contains("unavailable"))
    assert(rendered.contains("catalog unreachable"))
  }

  test("tables are rendered in a stable order") {
    val report = ScanReport(
      "polaris",
      "bench_base",
      started,
      started,
      Vector(
        outcome("orders", ScanStatus.Scanned, Some(3L), Some(1L)),
        outcome("customer", ScanStatus.Scanned, Some(1L), Some(1L))
      )
    )
    val lines = report.render.linesIterator.toVector
    assert(lines(0).startsWith("TABLE"))
    assert(lines(1).startsWith("bench_base.customer"))
    assert(lines(2).startsWith("bench_base.orders"))
  }
}
