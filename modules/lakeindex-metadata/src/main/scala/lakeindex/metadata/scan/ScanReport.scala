// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.scan

import java.time.Instant

import lakeindex.catalog.TableRef
import lakeindex.model.{SnapshotId, TableUuid}

sealed trait ScanStatus extends Product with Serializable

object ScanStatus {

  /** The scan walked a new snapshot and persisted the result. */
  case object Scanned extends ScanStatus

  /** The checkpoint already held the current snapshot; nothing was read but catalog metadata. */
  case object Unchanged extends ScanStatus

  /** The table failed; other tables in the namespace are unaffected. */
  case object Failed extends ScanStatus
}

/** Outcome for one table. Missing measurements are `None`, never zero. */
final case class TableScanOutcome(
    ref: TableRef,
    tableUuid: Option[TableUuid],
    status: ScanStatus,
    previousSnapshotId: Option[SnapshotId],
    currentSnapshotId: Option[SnapshotId],
    dataFileCount: Option[Long],
    deleteFileCount: Option[Long],
    filesAdded: Option[Long],
    filesRemoved: Option[Long],
    dataBytes: Option[Long],
    deleteBytes: Option[Long],
    metadataBytesRead: Option[Long],
    durationMillis: Long,
    error: Option[String]
)

final case class ScanReport(
    catalogName: String,
    namespace: String,
    startedAt: Instant,
    finishedAt: Instant,
    outcomes: Vector[TableScanOutcome]
) {

  def scannedCount: Int = outcomes.count(_.status == ScanStatus.Scanned)

  def unchangedCount: Int = outcomes.count(_.status == ScanStatus.Unchanged)

  def failedCount: Int = outcomes.count(_.status == ScanStatus.Failed)

  def failed: Boolean = failedCount > 0

  /** Human-readable table for the CLI. Secrets never appear here. */
  def render: String = {
    val header =
      Vector("TABLE", "STATUS", "SNAPSHOT", "FILES (DATA+DELETE)", "BYTES READ", "MS", "NOTE")
    val rows = outcomes.sortBy(_.ref.qualified).map { outcome =>
      val files = (outcome.dataFileCount, outcome.deleteFileCount) match {
        case (Some(data), Some(deleted)) => s"$data+$deleted"
        case _                           => "unavailable"
      }
      val bytes = outcome.metadataBytesRead.fold("unavailable")(_.toString)
      Vector(
        outcome.ref.qualified,
        outcome.status.toString,
        outcome.currentSnapshotId.fold("none")(_.value.toString),
        files,
        bytes,
        outcome.durationMillis.toString,
        outcome.error.getOrElse("")
      )
    }
    val widths = header.indices.map { index =>
      (header(index) +: rows.map(_(index))).map(_.length).max
    }
    def line(cells: Vector[String]): String =
      cells.zipWithIndex.map { case (cell, index) => cell.padTo(widths(index), ' ') }.mkString("  ")

    (line(header) +: rows.map(line)).mkString("\n")
  }

  def summaryLine: String =
    s"catalog=$catalogName namespace=$namespace scanned=$scannedCount unchanged=$unchangedCount " +
      s"failed=$failedCount elapsed=${java.time.Duration.between(startedAt, finishedAt).toMillis}ms"
}
