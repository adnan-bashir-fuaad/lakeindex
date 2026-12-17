// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.scan

import java.time.Instant
import java.util.concurrent.Callable

import lakeindex.catalog.{CatalogAdapter, FileMembership, TableInfo, TableRef}
import lakeindex.metadata.config.SyncConfig
import lakeindex.metadata.persistence.{
  CheckpointRow,
  CheckpointWrite,
  FileKey,
  InventoryDao,
  TableScanWrite
}
import lakeindex.model.{Clock, SnapshotId, TableUuid}

/** Inventory sync for one namespace.
  *
  * For each table: read catalog metadata (one REST call), compare the checkpoint with the current
  * snapshot, and only when it changed walk the current snapshot's manifests and persist the diff in
  * one transaction. Tables are processed with bounded parallelism; each table has an explicit
  * timeout and failures are isolated to the table.
  *
  * The scanner is read-only towards Iceberg: it never commits, rewrites or deletes.
  */
final class InventoryScanner(
    adapter: CatalogAdapter,
    dao: InventoryDao,
    config: SyncConfig,
    monotonicClock: Clock = Clock.system,
    wallClock: java.time.Clock = java.time.Clock.systemUTC()
) {

  def syncNamespace(namespace: String): ScanReport = {
    val startedAt = Instant.now(wallClock)

    val outcomeEither: Either[String, Vector[TableRef]] =
      adapter.listTables(namespace).left.map(error => s"${error.operation}: ${error.detail}")

    val outcomes = outcomeEither match {
      case Left(message) =>
        Vector(
          TableScanOutcome(
            ref = TableRef(namespace, "(namespace)"),
            tableUuid = None,
            status = ScanStatus.Failed,
            previousSnapshotId = None,
            currentSnapshotId = None,
            dataFileCount = None,
            deleteFileCount = None,
            filesAdded = None,
            filesRemoved = None,
            dataBytes = None,
            deleteBytes = None,
            metadataBytesRead = None,
            durationMillis = 0L,
            error = Some(message)
          )
        )
      case Right(refs) =>
        runBounded(refs.sortBy(_.qualified))
    }

    ScanReport(
      catalogName = config.catalogName,
      namespace = namespace,
      startedAt = startedAt,
      finishedAt = Instant.now(wallClock),
      outcomes = outcomes
    )
  }

  private def runBounded(refs: Vector[TableRef]): Vector[TableScanOutcome] = {
    val tasks = refs.map { ref =>
      new Callable[TableScanOutcome] {
        override def call(): TableScanOutcome = scanQuietly(ref)
      }
    }
    val results = BoundedScanRunner.run(
      tasks,
      config.scan.parallelism,
      config.scan.perTableTimeout,
      "lakeindex-inventory-scan"
    )
    refs.zip(results).map {
      case (_, Right(outcome)) => outcome
      case (ref, Left(timeout: java.util.concurrent.TimeoutException)) =>
        failed(ref, None, None, None, timeout.getMessage)
      case (ref, Left(cause)) =>
        failed(ref, None, None, None, describe(cause))
    }
  }

  /** One table scan. Any failure becomes this table's outcome, never the namespace's. */
  private def scanQuietly(ref: TableRef): TableScanOutcome = {
    val startNanos = monotonicClock.nanoTime
    try scan(ref, startNanos)
    catch {
      case exception: Exception =>
        failed(ref, None, None, Some(elapsedMillis(startNanos)), describe(exception))
    }
  }

  private def scan(ref: TableRef, startNanos: Long): TableScanOutcome =
    adapter.loadTableInfo(ref) match {
      case Left(error) =>
        failed(
          ref,
          None,
          None,
          Some(elapsedMillis(startNanos)),
          s"${error.operation}: ${error.detail}"
        )
      case Right(info) =>
        dao.readCheckpoint(info.tableUuid) match {
          case Left(error) =>
            failed(ref, Some(info.tableUuid), None, Some(elapsedMillis(startNanos)), error.detail)
          case Right(checkpoint) if checkpoint.exists(_.lastSnapshotId == info.currentSnapshotId) =>
            unchanged(ref, info, checkpoint.get, elapsedMillis(startNanos))
          case Right(checkpoint) =>
            scanChanged(ref, info, checkpoint, startNanos)
        }
    }

  /** Walk and persist one changed table.
    *
    * `durationMillis` covers the catalog reads, the manifest walk and the write, but is captured
    * before the transaction commits; the checkpoint row therefore never claims time it cannot
    * measure.
    */
  private def scanChanged(
      ref: TableRef,
      info: TableInfo,
      checkpoint: Option[CheckpointRow],
      startNanos: Long
  ): TableScanOutcome = {
    val startedAt = Instant.now(wallClock)
    val previousSnapshotId = checkpoint.flatMap(_.lastSnapshotId)

    val result: Either[String, TableScanOutcome] =
      for {
        persisted <- dao.persistedSnapshotIds(info.tableUuid).left.map(_.detail)
        previous <- previousSnapshotId match {
          case Some(snapshotId) => dao.membershipOf(info.tableUuid, snapshotId).left.map(_.detail)
          case None             => Right(Vector.empty[FileKey])
        }
        current <- adapter.loadCurrentSnapshot(info).left.map(catalogMessage)
        walkedSnapshotId = current.map(_.snapshot.snapshotId)
        membership = current.map(_.membership).getOrElse(FileMembership.empty)
        pendingSnapshotIds =
          info.snapshotIds.filterNot(persisted.contains).toSet -- walkedSnapshotId.toSet
        pendingRecords <- adapter
          .loadSnapshotRecords(info, pendingSnapshotIds)
          .left
          .map(catalogMessage)
        diff = ScanDiff.between(
          previous,
          membership.files.map(file => FileKey(file.path, file.content))
        )
        durationMillis = elapsedMillis(startNanos)
        snapshotRecords = (pendingRecords.records
          .map(record => record.snapshotId -> record)
          .toMap ++
          current.map(c => c.snapshot.snapshotId -> c.snapshot).toMap).values.toVector
          .sortBy(_.snapshotId.value)
        checkpointWrite = CheckpointWrite(
          lastSnapshotId = walkedSnapshotId,
          startedAt = startedAt,
          finishedAt = Instant.now(wallClock),
          durationMillis = durationMillis,
          metadataBytesRead = membership.totalBytesRead + pendingRecords.manifestListBytesRead,
          dataFileCount = membership.dataFiles.size.toLong,
          deleteFileCount = membership.deleteFiles.size.toLong,
          dataBytes = membership.dataBytes,
          deleteBytes = membership.deleteBytes,
          filesAdded = diff.added.size.toLong,
          filesRemoved = diff.removed.size.toLong
        )
        _ <- dao
          .applyScan(
            TableScanWrite(
              catalogName = config.catalogName,
              info = info,
              snapshotRecords = snapshotRecords,
              membership = membership,
              checkpoint = checkpointWrite
            )
          )
          .left
          .map(_.detail)
      } yield TableScanOutcome(
        ref = ref,
        tableUuid = Some(info.tableUuid),
        status = ScanStatus.Scanned,
        previousSnapshotId = previousSnapshotId,
        currentSnapshotId = walkedSnapshotId,
        dataFileCount = Some(checkpointWrite.dataFileCount),
        deleteFileCount = Some(checkpointWrite.deleteFileCount),
        filesAdded = Some(checkpointWrite.filesAdded),
        filesRemoved = Some(checkpointWrite.filesRemoved),
        dataBytes = Some(checkpointWrite.dataBytes),
        deleteBytes = Some(checkpointWrite.deleteBytes),
        metadataBytesRead = Some(checkpointWrite.metadataBytesRead),
        durationMillis = durationMillis,
        error = None
      )

    result match {
      case Right(outcome) => outcome
      case Left(message) =>
        failed(
          ref,
          Some(info.tableUuid),
          previousSnapshotId,
          Some(elapsedMillis(startNanos)),
          message
        )
    }
  }

  private def unchanged(
      ref: TableRef,
      info: TableInfo,
      checkpoint: CheckpointRow,
      durationMillis: Long
  ): TableScanOutcome =
    TableScanOutcome(
      ref = ref,
      tableUuid = Some(info.tableUuid),
      status = ScanStatus.Unchanged,
      previousSnapshotId = checkpoint.lastSnapshotId,
      currentSnapshotId = checkpoint.lastSnapshotId,
      dataFileCount = Some(checkpoint.dataFileCount),
      deleteFileCount = Some(checkpoint.deleteFileCount),
      filesAdded = Some(0L),
      filesRemoved = Some(0L),
      dataBytes = Some(checkpoint.dataBytes),
      deleteBytes = Some(checkpoint.deleteBytes),
      metadataBytesRead = Some(0L),
      durationMillis = durationMillis,
      error = None
    )

  private def failed(
      ref: TableRef,
      tableUuid: Option[TableUuid],
      previousSnapshotId: Option[SnapshotId],
      durationMillis: Option[Long],
      message: String
  ): TableScanOutcome =
    TableScanOutcome(
      ref = ref,
      tableUuid = tableUuid,
      status = ScanStatus.Failed,
      previousSnapshotId = previousSnapshotId,
      currentSnapshotId = None,
      dataFileCount = None,
      deleteFileCount = None,
      filesAdded = None,
      filesRemoved = None,
      dataBytes = None,
      deleteBytes = None,
      metadataBytesRead = None,
      durationMillis = durationMillis.getOrElse(0L),
      error = Some(message)
    )

  private def elapsedMillis(startNanos: Long): Long =
    (monotonicClock.nanoTime - startNanos) / 1000000L

  private def catalogMessage(error: lakeindex.catalog.CatalogError): String =
    s"${error.operation}: ${error.detail}"

  private def describe(exception: Throwable): String =
    Option(exception.getMessage)
      .filter(_.nonEmpty)
      .map(message => s"${exception.getClass.getSimpleName}: $message")
      .getOrElse(exception.getClass.getSimpleName)
}
