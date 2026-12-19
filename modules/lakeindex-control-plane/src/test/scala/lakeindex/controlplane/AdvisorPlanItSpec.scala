// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import java.nio.{ByteBuffer, ByteOrder}
import java.nio.file.{Files, Path, Paths}
import java.time.Instant
import java.util.UUID

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.advisor.plan.RewriteAction
import lakeindex.advisor.policy.PolicyLoader
import lakeindex.catalog._
import lakeindex.metadata.it.{IntegrationEnv, IntegrationTag}
import lakeindex.metadata.persistence.{CheckpointWrite, TableScanWrite}
import lakeindex.model._
import lakeindex.workload._

/** Phase 5 integration gate: the new inventory read SQL feeds the pure advisor on real PostgreSQL.
  */
final class AdvisorPlanItSpec extends AnyFunSuite {

  private val namespace = "advisor_itest"
  private val tableName = "fixture_table"

  private def repoRoot: Path = {
    var current = Paths.get(sys.props("user.dir")).toAbsolutePath.normalize()
    while (current != null && !Files.exists(current.resolve("versions.env"))) {
      current = current.getParent
    }
    assert(current != null, "could not locate the repository root (versions.env)")
    current
  }

  private def dateHex(days: Int): String = {
    val buffer = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
    buffer.putInt(days)
    buffer.array().map(byte => f"${byte & 0xff}%02x").mkString
  }

  private def dataFile(
      tableUuid: TableUuid,
      index: Int,
      lowerDays: Int,
      upperDays: Int
  ): DataFileRecord =
    DataFileRecord(
      tableUuid = tableUuid,
      fileId = DataFileId(s"s3://warehouse/$namespace/$tableName/part-$index.parquet"),
      content = FileContent.Data,
      format = FileFormat.Parquet,
      sizeBytes = 40000000L,
      recordCount = 1000L,
      partitionSpecId = PartitionSpecId(0),
      partition = Map.empty,
      sequenceNumber = Some(1L),
      sortOrderId = Some(SortOrderId(0)),
      metrics = Map(
        FieldId(1) -> ColumnMetrics(
          valueCount = Some(1000L),
          nullCount = Some(0L),
          lowerBound = Some(dateHex(lowerDays)),
          upperBound = Some(dateHex(upperDays))
        )
      )
    )

  private def fixtureInfo(tableUuid: TableUuid): TableInfo =
    TableInfo(
      tableUuid = tableUuid,
      ref = TableRef(namespace, tableName),
      formatVersion = 2,
      location = s"s3://warehouse/$namespace",
      currentSnapshotId = Some(SnapshotId(100L)),
      schemas = Vector(
        SchemaInfo(
          SchemaId(0),
          Vector(FieldInfo(FieldId(1), "c_when", "date", optional = true))
        )
      ),
      currentSchemaId = SchemaId(0),
      partitionSpecs = Vector(PartitionSpecInfo(PartitionSpecId(0), Vector.empty)),
      sortOrders = Vector(SortOrderInfo(SortOrderId(0), Vector.empty)),
      defaultSortOrderId = SortOrderId(0),
      snapshotIds = Vector(SnapshotId(100L)),
      branches = Map.empty,
      tags = Map.empty
    )

  test("inventory read SQL feeds the advisor on the live database", IntegrationTag) {
    val env = IntegrationEnv.open()
    val tableUuid = TableUuid.random()
    val eventId = WorkloadEventId.completed("trino", s"advisor-itest-${UUID.randomUUID()}")
    try {
      env.purgeNamespace("polaris", namespace)
      val info = fixtureInfo(tableUuid)
      val files = Vector(
        dataFile(tableUuid, 0, 1, 20),
        dataFile(tableUuid, 1, 10, 30),
        dataFile(tableUuid, 2, 20, 40)
      )
      val now = Instant.now()
      val write = TableScanWrite(
        catalogName = "polaris",
        info = info,
        snapshotRecords = Vector(
          SnapshotRecord(
            tableUuid = tableUuid,
            snapshotId = SnapshotId(100L),
            parentId = None,
            sequenceNumber = Some(1L),
            schemaId = SchemaId(0),
            partitionSpecId = PartitionSpecId(0),
            sortOrderId = SortOrderId(0),
            timestampMillis = now.toEpochMilli,
            manifestListLocation = s"s3://warehouse/$namespace/metadata/snap-100.avro",
            branch = Some("main"),
            tag = None
          )
        ),
        membership = FileMembership(files, Vector.empty, 0L, 0L),
        checkpoint = CheckpointWrite(
          lastSnapshotId = Some(SnapshotId(100L)),
          startedAt = now,
          finishedAt = now,
          durationMillis = 1L,
          metadataBytesRead = 0L,
          dataFileCount = files.size.toLong,
          deleteFileCount = 0L,
          dataBytes = files.map(_.sizeBytes).sum,
          deleteBytes = 0L,
          filesAdded = files.size.toLong,
          filesRemoved = 0L
        )
      )
      assert(env.dao.applyScan(write).isRight)

      val observation = QueryObservation(
        eventId = eventId,
        engine = "trino",
        engineVersion = "484",
        queryId = "advisor-itest",
        fingerprint = QueryFingerprint("advisor-itest-fingerprint"),
        redactedSql = "select * from fixture_table where c_when <= date ?",
        queryState = "FINISHED",
        success = true,
        failureType = None,
        classification = QueryClassification.Classified(
          QueryAnalysis(
            tables = Vector(tableName),
            filters = Vector(FilterPredicate(ColumnRef("c_when", None), "<=", "date")),
            projectionColumns = Vector.empty,
            joinKeys = Vector.empty,
            aggregationColumns = Vector.empty,
            groupByColumns = Vector.empty
          )
        ),
        stats = EngineQueryStats(physicalInputBytes = Some(120000000L)),
        queryEndTime = now,
        observedAt = now
      )
      assert(env.telemetryDao.insertBatch(Vector(observation)).isRight)

      val rows = env.dao.readTableInventories(Some(namespace)) match {
        case Right(value) => value
        case Left(error)  => fail(s"readTableInventories failed: ${error.detail}")
      }
      assert(rows.size == 1)
      val row = rows.head
      assert(row.tableUuid == tableUuid)
      assert(row.currentSnapshotId.contains(SnapshotId(100L)))
      assert(row.currentSchema.exists(_.fields.exists(_.name == "c_when")))
      assert(row.dataFiles.size == 3)
      assert(
        row.dataFiles.forall(file =>
          file.metrics
            .get(FieldId(1))
            .exists(metric => metric.lowerBound.isDefined && metric.upperBound.isDefined)
        )
      )

      val policy = PolicyLoader.load(repoRoot.resolve("bench/tpch-sf1-quick/policy.yaml")) match {
        case Right(value) => value
        case Left(error)  => fail(s"policy failed to load: $error")
      }
      val loadedObservations = env.telemetryDao.loadObservations(None, None, 100) match {
        case Right(value) => value
        case Left(error)  => fail(s"loadObservations failed: ${error.detail}")
      }
      val plan = AdvisorPlanner.plan(
        policy,
        rows,
        loadedObservations.filter(_.eventId == eventId),
        None,
        Some(namespace)
      )

      assert(plan.decision == "recommend")
      assert(plan.actions.size == 1)
      val action = plan.actions.head match {
        case rewrite: RewriteAction => rewrite
        case other                  => fail(s"expected a rewrite action, got ${other.actionType}")
      }
      assert(action.estimate.tableUuid == tableUuid)
      assert(action.estimate.fieldId == FieldId(1))
      assert(action.estimate.rewriteBytes == 120000000L)
      assert(action.estimate.netValue > 0.0)
      assert(action.estimate.confidence == "medium")
    } finally {
      env.purgeNamespace("polaris", namespace)
      env.executeBound("DELETE FROM workload_query_events WHERE event_id = ?")(
        _.setString(1, eventId.value)
      )
      env.close()
    }
  }
}
