// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.it

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.catalog.{CurrentSnapshot, TableInfo}
import lakeindex.metadata.scan.{InventoryScanner, ScanStatus}
import lakeindex.model.{DataFileRecord, FileContent}

/** The Phase 2 exit gate against the real stack.
  *
  * Inventory for every seeded `bench_base` table must equal Iceberg's current snapshot membership,
  * confirmed by two independent readers: the Iceberg Java manifest walk and Trino's own `$files`
  * metadata table. Nothing here lists an object-store prefix; the only object reads are the
  * manifest list and manifests referenced by the table metadata.
  */
final class PolarisInventoryItSpec extends AnyFunSuite {

  private val namespace = "bench_base"

  test("inventory equals the current snapshot membership for every seeded table", IntegrationTag) {
    val env = IntegrationEnv.open()
    val trino = TrinoClient.fromEnvironment("iceberg", namespace)
    try {
      val refs = env.adapter.listTables(namespace) match {
        case Right(value) => value
        case Left(error)  => fail(s"listTables failed: ${error.operation}: ${error.detail}")
      }
      assert(refs.nonEmpty, "bench_base must be seeded")

      val infos = refs.map(ref => env.loadTableInfo(ref.namespace, ref.name))
      // Start from a clean inventory for these tables so this run performs a full scan.
      infos.foreach(info => env.purgeTable(info.tableUuid))
      val snapshotsBefore = infos.map(info => info.tableUuid -> info.currentSnapshotId).toMap

      val scanner = new InventoryScanner(env.adapter, env.dao, env.config)
      val report = scanner.syncNamespace(namespace)

      assert(report.failedCount == 0, report.render)
      assert(report.outcomes.size == refs.size)
      assert(report.outcomes.forall(_.status == ScanStatus.Scanned), report.render)

      infos.foreach { info =>
        val outcome = report.outcomes.find(_.ref == info.ref).get
        assert(outcome.currentSnapshotId == snapshotsBefore(info.tableUuid), info.ref.qualified)
        assert(
          outcome.metadataBytesRead.exists(_ > 0L),
          s"${info.ref.qualified}: no metadata bytes read"
        )

        val current = env.adapter.loadCurrentSnapshot(info) match {
          case Right(Some(value)) => value
          case other              => fail(s"${info.ref.qualified}: no current snapshot: $other")
        }

        val fromAdapter = membershipOf(current)
        val fromDatabase = databaseMembership(env, info)
        val fromTrino = trino.tableFiles(info.ref.name).toSet

        assert(
          fromDatabase == fromAdapter,
          s"${info.ref.qualified}: database membership differs from Iceberg manifest walk"
        )
        assert(
          fromTrino == fromAdapter,
          s"${info.ref.qualified}: Trino $$files differs from Iceberg manifest walk\n" +
            s"trino=${fromTrino.size} iceberg=${fromAdapter.size}"
        )
        assert(
          databaseSnapshotId(env, info) == snapshotsBefore(info.tableUuid).map(_.value),
          s"${info.ref.qualified}: sync must not change the table's snapshot"
        )
      }

      // Everything in bench_base is TPC-H data files written by Trino: no delete files expected.
      assert(report.outcomes.forall(_.deleteFileCount.contains(0L)))
    } finally env.close()
  }

  test("a second sync is a checkpoint no-op with zero object bytes read", IntegrationTag) {
    val env = IntegrationEnv.open()
    try {
      val scanner = new InventoryScanner(env.adapter, env.dao, env.config)
      // Self-contained: bring the inventory up to date, then the next sync must be a no-op.
      scanner.syncNamespace(namespace)
      val report = scanner.syncNamespace(namespace)

      assert(report.failedCount == 0, report.render)
      assert(report.outcomes.nonEmpty)
      assert(
        report.outcomes.forall(outcome =>
          outcome.status == ScanStatus.Unchanged && outcome.metadataBytesRead.contains(0L)
        ),
        report.render
      )
    } finally env.close()
  }

  test("lineitem filter-column bounds are persisted for every file", IntegrationTag) {
    val env = IntegrationEnv.open()
    try {
      new InventoryScanner(env.adapter, env.dao, env.config).syncNamespace(namespace)
      val info = env.loadTableInfo(namespace, "lineitem")
      val result = env.query(
        """SELECT count(*), count(*) FILTER (WHERE m.lower_bound_hex IS NULL),
          |       count(*) FILTER (WHERE m.upper_bound_hex IS NULL)
          |FROM iceberg_file_column_metrics m
          |JOIN iceberg_schemas s
          |  ON s.table_uuid = m.table_uuid AND s.field_id = m.field_id
          | AND s.schema_id = (SELECT current_schema_id FROM iceberg_tables WHERE table_uuid = m.table_uuid)
          |WHERE m.table_uuid = ? AND s.field_name = 'l_shipdate'""".stripMargin
      )(statement => statement.setObject(1, info.tableUuid.value)) { rows =>
        assert(rows.next())
        (rows.getLong(1), rows.getLong(2), rows.getLong(3))
      }

      val (total, missingLower, missingUpper) = result
      assert(total > 0L, "l_shipdate metrics must be persisted")
      assert(missingLower == 0L, "every file must have a lower bound for l_shipdate")
      assert(missingUpper == 0L, "every file must have an upper bound for l_shipdate")
    } finally env.close()
  }

  // --- helpers ---------------------------------------------------------------

  private def contentCode(content: FileContent): Short =
    content match {
      case FileContent.Data           => 0
      case FileContent.PositionDelete => 1
      case FileContent.EqualityDelete => 2
    }

  private def membershipOf(current: CurrentSnapshot): Set[(String, Short, Long, Long)] =
    current.membership.files
      .map((file: DataFileRecord) =>
        (file.path, contentCode(file.content), file.sizeBytes, file.recordCount)
      )
      .toSet

  private def databaseMembership(
      env: IntegrationEnv,
      info: TableInfo
  ): Set[(String, Short, Long, Long)] =
    info.currentSnapshotId match {
      case None => Set.empty
      case Some(snapshotId) =>
        env.query(
          """SELECT sf.file_path, sf.content, f.size_bytes, f.record_count
            |FROM iceberg_snapshot_files sf
            |JOIN iceberg_files f ON f.table_uuid = sf.table_uuid AND f.file_path = sf.file_path
            |WHERE sf.table_uuid = ? AND sf.snapshot_id = ?""".stripMargin
        ) { statement =>
          statement.setObject(1, info.tableUuid.value)
          statement.setLong(2, snapshotId.value)
        } { rows =>
          val builder = Set.newBuilder[(String, Short, Long, Long)]
          while (rows.next())
            builder += ((rows.getString(1), rows.getShort(2), rows.getLong(3), rows.getLong(4)))
          builder.result()
        }
    }

  private def databaseSnapshotId(env: IntegrationEnv, info: TableInfo): Option[Long] =
    env.query("SELECT current_snapshot_id FROM iceberg_tables WHERE table_uuid = ?")(statement =>
      statement.setObject(1, info.tableUuid.value)
    ) { rows =>
      assert(rows.next())
      val value = rows.getLong(1)
      if (rows.wasNull()) None else Some(value)
    }
}
