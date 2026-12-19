// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.it

import java.time.Instant
import java.util.UUID

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.index.{IndexBuilderVersion, IndexType}
import lakeindex.metadata.persistence._
import lakeindex.model.{DataFileId, FieldId, IndexFormatVersion, SnapshotId, TableUuid}

/** Live-PostgreSQL gate for the sidecar index registry (Phase 8, V3 migration).
  *
  * Exercises the real migration runner and SQL against `lakeindex_itest`; no fake database.
  */
final class IndexRegistryItSpec extends AnyFunSuite {

  private val namespace = "index_registry_itest"

  private def record(
      tableUuid: TableUuid,
      filePath: String,
      fieldId: Int,
      indexType: IndexType
  ): IndexArtifactRecord =
    IndexArtifactRecord(
      tableUuid = tableUuid,
      fileId = DataFileId(filePath),
      fileSizeBytes = 4096L,
      fieldId = FieldId(fieldId),
      indexType = indexType,
      formatVersion = IndexFormatVersion.Current.value,
      builderVersion = IndexBuilderVersion.Current,
      artifactPath = s"s3://warehouse/_lakeindex/indices/$filePath-${indexType.name}.lix",
      artifactBytes = 256L,
      artifactCrc32c = 12345L,
      rowCount = 100L
    )

  test(
    "artifacts are immutable/idempotent and coverage joins snapshot membership",
    IntegrationTag
  ) {
    val env = IntegrationEnv.open()
    val tableUuid = TableUuid.random()
    val tableName = s"t_${UUID.randomUUID().toString.take(8)}"
    val filePath = s"s3://warehouse/$namespace/$tableName/data-0.parquet"
    try {
      env.purgeNamespace("polaris", namespace)
      env.executeBound(
        """INSERT INTO iceberg_tables (
          |  table_uuid, catalog_name, namespace, table_name, format_version, location,
          |  current_snapshot_id, current_schema_id, default_sort_order_id, last_synced_at
          |) VALUES (?, 'polaris', ?, ?, 2, ?, 100, 0, 0, now())""".stripMargin
      ) { statement =>
        statement.setObject(1, tableUuid.value)
        statement.setString(2, namespace)
        statement.setString(3, tableName)
        statement.setString(4, s"s3://warehouse/$namespace/$tableName")
      }
      env.executeBound(
        """INSERT INTO iceberg_snapshots (
          |  table_uuid, snapshot_id, schema_id, partition_spec_id, sort_order_id,
          |  timestamp_millis, manifest_list_location
          |) VALUES (?, 100, 0, 0, 0, ?, 's3://warehouse/manifest.avro')""".stripMargin
      ) { statement =>
        statement.setObject(1, tableUuid.value)
        statement.setLong(2, Instant.now().toEpochMilli)
      }
      env.executeBound(
        """INSERT INTO iceberg_files (
          |  table_uuid, file_path, content, file_format, size_bytes, record_count, partition_spec_id
          |) VALUES (?, ?, 0, 'parquet', 4096, 100, 0)""".stripMargin
      ) { statement =>
        statement.setObject(1, tableUuid.value)
        statement.setString(2, filePath)
      }
      env.executeBound(
        """INSERT INTO iceberg_snapshot_files (table_uuid, snapshot_id, file_path, content)
          |VALUES (?, 100, ?, 0)""".stripMargin
      ) { statement =>
        statement.setObject(1, tableUuid.value)
        statement.setString(2, filePath)
      }

      val dao = new IndexRegistryDao(env.pool)
      val before = dao.coverageForSnapshot(tableUuid, SnapshotId(100L)).toOption.get.get
      assert(before.size == 1)
      assert(before.head.filePath == DataFileId(filePath))
      assert(before.head.artifacts.isEmpty)

      val records = Vector(
        record(tableUuid, filePath, 1, IndexType.RangeBlocks),
        record(tableUuid, filePath, 1, IndexType.Synopsis),
        record(tableUuid, filePath, 2, IndexType.Xray)
      )
      assert(dao.registerArtifacts(records) == Right(3))
      // Re-registering the same immutable identity is a idempotent no-op.
      assert(dao.registerArtifacts(records) == Right(0))

      val coverage = dao.coverageForSnapshot(tableUuid, SnapshotId(100L)).toOption.get.get
      assert(coverage.size == 1)
      assert(coverage.head.filePath == DataFileId(filePath))
      assert(coverage.head.fileSizeBytes == 4096L)
      assert(coverage.head.recordCount == 100L)
      assert(coverage.head.artifacts.size == 3)
      assert(
        coverage.head.artifacts.map(_.indexType).toSet == Set(
          IndexType.RangeBlocks,
          IndexType.Synopsis,
          IndexType.Xray
        )
      )

      // Unknown snapshots are distinct from a known snapshot with no files.
      assert(dao.coverageForSnapshot(tableUuid, SnapshotId(999L)) == Right(None))

      val state = IndexIngestState(
        tableUuid = tableUuid,
        lastSnapshotId = Some(SnapshotId(100L)),
        lastIngestedAt = Instant.now(),
        filesConsidered = 1L,
        filesIndexed = 1L,
        filesFailed = 0L,
        artifactsWritten = 3L,
        bytesRead = 512L
      )
      assert(dao.recordIngest(state) == Right(()))
      assert(
        dao
          .readIngestState(tableUuid)
          .toOption
          .get
          .contains(state.copy(lastIngestedAt = state.lastIngestedAt))
      )

      val status = dao.status(Some(namespace)).toOption.get
      assert(status.map(_.indexType).toSet == Set("range-blocks", "synopsis", "xray"))
      assert(status.map(_.artifacts).sum == 3L)
      assert(dao.listArtifacts(tableUuid).toOption.get.size == 3)
      assert(
        dao.ingestStatus(Some(namespace)).toOption.get.exists(_.tableUuid == tableUuid)
      )
      // A snapshot that exists in the inventory but has no walked membership returns None,
      // signalling the catalog-membership fallback used for branch/time-travel lookups.
      env.executeBound(
        """INSERT INTO iceberg_snapshots (
          |  table_uuid, snapshot_id, schema_id, partition_spec_id, sort_order_id,
          |  timestamp_millis, manifest_list_location
          |) VALUES (?, 101, 0, 0, 0, ?, 's3://warehouse/manifest-branch.avro')""".stripMargin
      ) { statement =>
        statement.setObject(1, tableUuid.value)
        statement.setLong(2, Instant.now().toEpochMilli)
      }
      assert(dao.coverageForSnapshot(tableUuid, SnapshotId(101L)) == Right(None))
    } finally {
      env.executeBound("DELETE FROM index_artifacts WHERE table_uuid = ?")(
        _.setObject(1, tableUuid.value)
      )
      env.executeBound("DELETE FROM index_ingest_state WHERE table_uuid = ?")(
        _.setObject(1, tableUuid.value)
      )
      env.purgeNamespace("polaris", namespace)
      env.close()
    }
  }

  test("lookup telemetry stores bounded probe metadata without literals", IntegrationTag) {
    val env = IntegrationEnv.open()
    val tableUuid = TableUuid.random()
    try {
      val dao = new LookupTelemetryDao(env.pool)
      val event = LookupProbeEvent(
        tableUuid = Some(tableUuid),
        tableRef = "idx_itest.tbl",
        snapshotId = SnapshotId(42L),
        probeId = Some("probe-1"),
        sessionId = Some("session-1"),
        probePhase = Some("metadata_exploration"),
        probeIntent = Some("schema_synopsis"),
        predicateShape = "f1=int",
        predicateHash = "sha256-of-shape",
        requestedFields = Vector(1, 2),
        outcome = "ok",
        errorCode = None,
        totalFiles = Some(3),
        indexedFiles = Some(2),
        fallbackFiles = Some(1),
        prunedFiles = Some(1),
        truncated = Some(false),
        cacheHit = true,
        latencyMicros = 123L,
        observedAt = Instant.now()
      )
      assert(dao.record(event) == Right(()))
      assert(dao.countEventsForSnapshot(tableUuid, SnapshotId(42L)).toOption.get == 1L)
    } finally {
      env.executeBound("DELETE FROM lookup_probe_events WHERE table_uuid = ?")(
        _.setObject(1, tableUuid.value)
      )
      env.close()
    }
  }
}
