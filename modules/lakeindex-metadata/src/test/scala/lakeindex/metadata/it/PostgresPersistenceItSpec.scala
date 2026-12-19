// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.it

import scala.jdk.CollectionConverters._

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.catalog.{FieldInfo, PartitionSpecInfo, SchemaInfo, TableInfo, TableRef}
import lakeindex.metadata.persistence.{CheckpointWrite, FileKey, Migrations, TableScanWrite}
import lakeindex.model._

import java.time.Instant

final class PostgresPersistenceItSpec extends AnyFunSuite {

  test("migrations apply, are idempotent and detect checksum drift", IntegrationTag) {
    val env = IntegrationEnv.open()
    try {
      // A clean re-run of version 1 must be possible: truncate the bookkeeping and re-apply.
      env.execute("TRUNCATE schema_migrations")
      assert(Migrations.apply(env.pool) == Right(Migrations.all.map(_.version).sorted))
      assert(Migrations.apply(env.pool) == Right(Vector.empty))

      val checksum =
        env.query("SELECT checksum FROM schema_migrations WHERE version = 1")(_ => ()) { result =>
          assert(result.next())
          result.getString(1)
        }
      env.execute("UPDATE schema_migrations SET checksum = 'deadbeef' WHERE version = 1")
      val drift = Migrations.apply(env.pool)
      assert(drift.isLeft)
      assert(
        drift.swap.toOption.get
          .isInstanceOf[lakeindex.metadata.persistence.MetadataError.MigrationFailed]
      )

      env.executeBound("UPDATE schema_migrations SET checksum = ? WHERE version = 1")(
        _.setString(1, checksum)
      )
      assert(Migrations.apply(env.pool) == Right(Vector.empty))
    } finally env.close()
  }

  test("concurrent migration starts are serialised by the advisory lock", IntegrationTag) {
    val env = IntegrationEnv.open()
    val executor = java.util.concurrent.Executors.newFixedThreadPool(4)
    try {
      env.execute("TRUNCATE schema_migrations")
      val tasks = (1 to 4).map { _ =>
        new java.util.concurrent.Callable[Either[
          lakeindex.metadata.persistence.MetadataError,
          Vector[Int]
        ]] {
          override def call() = Migrations.apply(env.pool)
        }
      }
      val results = executor.invokeAll(tasks.toList.asJava).asScala.toVector.map(_.get())
      assert(results.forall(_.isRight))
      assert(results.flatMap(_.toOption.get).sorted == Migrations.all.map(_.version).sorted)
    } finally {
      executor.shutdownNow()
      env.close()
    }
  }

  test("a scan write round-trips through the DAO and stays idempotent", IntegrationTag) {
    val env = IntegrationEnv.open()
    val tableUuid = TableUuid.random()
    try {
      val info = fixtureInfo(tableUuid)
      val first = fixtureWrite(
        info,
        snapshotId = 200L,
        files = Vector(file(tableUuid, "a"), file(tableUuid, "b"), delete(tableUuid, "d"))
      )
      assert(env.dao.applyScan(first).isRight)
      assert(
        env.dao.persistedSnapshotIds(tableUuid) == Right(Set(SnapshotId(100L), SnapshotId(200L)))
      )
      assert(
        env.dao.membershipOf(tableUuid, SnapshotId(200L)) ==
          Right(
            Vector(
              FileKey("s3://fixture/a.parquet", FileContent.Data),
              FileKey("s3://fixture/b.parquet", FileContent.Data),
              FileKey("s3://fixture/d.parquet", FileContent.PositionDelete)
            )
          )
      )

      val checkpoint = env.dao.readCheckpoint(tableUuid).toOption.get.get
      assert(checkpoint.lastSnapshotId == Some(SnapshotId(200L)))
      assert(checkpoint.scanSequence == 1L)
      assert(checkpoint.dataFileCount == 2L)
      assert(checkpoint.deleteFileCount == 1L)

      // Re-applying the same snapshot must not duplicate rows and must advance the sequence.
      assert(env.dao.applyScan(first).isRight)
      val second = env.dao.readCheckpoint(tableUuid).toOption.get.get
      assert(second.scanSequence == 2L)
      assert(second.dataFileCount == 2L)
      assert(env.dao.membershipOf(tableUuid, SnapshotId(200L)).toOption.get.size == 3)

      // A newer snapshot keeps the older membership intact.
      val third = fixtureWrite(
        info,
        snapshotId = 300L,
        files = Vector(file(tableUuid, "b"), delete(tableUuid, "d"))
      )
      assert(env.dao.applyScan(third).isRight)
      assert(env.dao.membershipOf(tableUuid, SnapshotId(300L)).toOption.get.size == 2)
      assert(env.dao.membershipOf(tableUuid, SnapshotId(200L)).toOption.get.size == 3)
      assert(env.dao.readCheckpoint(tableUuid).toOption.get.get.scanSequence == 3L)
    } finally {
      env.purgeTable(tableUuid)
      env.close()
    }
  }

  private def fixtureInfo(tableUuid: TableUuid): TableInfo =
    TableInfo(
      tableUuid = tableUuid,
      ref = TableRef("lakeindex_itest_fixture", s"table_${tableUuid.value}"),
      formatVersion = 2,
      location = "s3://warehouse/fixture",
      currentSnapshotId = Some(SnapshotId(200L)),
      schemas = Vector(
        SchemaInfo(SchemaId(0), Vector(FieldInfo(FieldId(1), "id", "long", optional = true)))
      ),
      currentSchemaId = SchemaId(0),
      partitionSpecs = Vector(PartitionSpecInfo(PartitionSpecId(0), Vector.empty)),
      sortOrders = Vector(lakeindex.catalog.SortOrderInfo(SortOrderId(0), Vector.empty)),
      defaultSortOrderId = SortOrderId(0),
      snapshotIds = Vector(SnapshotId(100L), SnapshotId(200L)),
      branches = Map(SnapshotId(200L) -> "main"),
      tags = Map.empty
    )

  private def snapshotRecord(tableUuid: TableUuid, snapshotId: Long): SnapshotRecord =
    SnapshotRecord(
      tableUuid = tableUuid,
      snapshotId = SnapshotId(snapshotId),
      parentId = if (snapshotId == 100L) None else Some(SnapshotId(snapshotId - 100L)),
      sequenceNumber = Some(snapshotId / 100L),
      schemaId = SchemaId(0),
      partitionSpecId = PartitionSpecId(0),
      sortOrderId = SortOrderId(0),
      timestampMillis = 1700000000000L + snapshotId,
      manifestListLocation = s"s3://warehouse/fixture/metadata/snap-$snapshotId.avro",
      branch = Some("main"),
      tag = None
    )

  private def fixtureWrite(
      info: TableInfo,
      snapshotId: Long,
      files: Vector[DataFileRecord]
  ): TableScanWrite = {
    val dataFiles = files.filter(_.content == FileContent.Data)
    val deleteFiles = files.filterNot(_.content == FileContent.Data)
    TableScanWrite(
      catalogName = "polaris",
      info = info.copy(currentSnapshotId = Some(SnapshotId(snapshotId))),
      snapshotRecords = Vector(100L, 200L, 300L)
        .filter(_ <= snapshotId)
        .map(id => snapshotRecord(info.tableUuid, id)),
      membership = lakeindex.catalog.FileMembership(
        dataFiles = dataFiles,
        deleteFiles = deleteFiles,
        manifestListBytesRead = 10L,
        manifestBytesRead = 20L
      ),
      checkpoint = CheckpointWrite(
        lastSnapshotId = Some(SnapshotId(snapshotId)),
        startedAt = Instant.parse("2026-12-15T00:00:00Z"),
        finishedAt = Instant.parse("2026-12-15T00:00:01Z"),
        durationMillis = 5L,
        metadataBytesRead = 30L,
        dataFileCount = dataFiles.size.toLong,
        deleteFileCount = deleteFiles.size.toLong,
        dataBytes = dataFiles.map(_.sizeBytes).sum,
        deleteBytes = deleteFiles.map(_.sizeBytes).sum,
        filesAdded = files.size.toLong,
        filesRemoved = 0L
      )
    )
  }

  private def file(tableUuid: TableUuid, name: String): DataFileRecord =
    record(tableUuid, name, FileContent.Data)

  private def delete(tableUuid: TableUuid, name: String): DataFileRecord =
    record(tableUuid, name, FileContent.PositionDelete)

  private def record(tableUuid: TableUuid, name: String, content: FileContent): DataFileRecord =
    DataFileRecord(
      tableUuid = tableUuid,
      fileId = DataFileId(s"s3://fixture/$name.parquet"),
      content = content,
      format = FileFormat.Parquet,
      sizeBytes = 100L,
      recordCount = 10L,
      partitionSpecId = PartitionSpecId(0),
      partition = Map(FieldId(1000) -> "2026-01-01"),
      sequenceNumber = Some(1L),
      sortOrderId = Some(SortOrderId(0)),
      metrics = Map(FieldId(1) -> ColumnMetrics(valueCount = Some(10L), nullCount = Some(0L)))
    )
}
