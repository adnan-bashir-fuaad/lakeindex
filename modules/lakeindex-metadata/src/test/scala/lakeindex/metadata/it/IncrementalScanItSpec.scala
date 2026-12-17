// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.it

import java.util.UUID

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.catalog.TableRef
import lakeindex.metadata.scan.{InventoryScanner, ScanStatus, TableScanOutcome}

/** Incremental detection across snapshots, on a scratch namespace written through Trino.
  *
  * The benchmark namespace is never mutated. Each run creates one table with a unique name, so a
  * stale checkpoint from an earlier run cannot influence the result.
  */
final class IncrementalScanItSpec extends AnyFunSuite {

  private val namespace = "lakeindex_it"

  test("appends, deletes and resets are detected incrementally and match Trino", IntegrationTag) {
    val env = IntegrationEnv.open()
    val trino = TrinoClient.fromEnvironment("iceberg", namespace)
    val table = s"incremental_${UUID.randomUUID().toString.replace("-", "").take(12)}"

    def scanner = new InventoryScanner(env.adapter, env.dao, env.config)

    def outcomeFor(sync: lakeindex.metadata.scan.ScanReport): TableScanOutcome =
      sync.outcomes.find(_.ref == TableRef(namespace, table)).getOrElse {
        fail(s"table $table missing from report:\n${sync.render}")
      }

    def trinoFiles: Set[String] = trino.tableFiles(table).map(_._1).toSet

    def databaseFiles(snapshotId: Long): Set[String] =
      env.query(
        """SELECT sf.file_path FROM iceberg_snapshot_files sf
          |WHERE sf.table_uuid = (SELECT table_uuid FROM iceberg_tables
          |                        WHERE namespace = ? AND table_name = ?)
          |  AND sf.snapshot_id = ?""".stripMargin
      ) { statement =>
        statement.setString(1, namespace)
        statement.setString(2, table)
        statement.setLong(3, snapshotId)
      } { rows =>
        val builder = Set.newBuilder[String]
        while (rows.next()) builder += rows.getString(1)
        builder.result()
      }

    try {
      trino.execute(s"CREATE SCHEMA IF NOT EXISTS iceberg.$namespace")
      env.purgeNamespace("polaris", namespace)

      // 1. Initial CTAS.
      trino.execute(
        s"""CREATE TABLE iceberg.$namespace.$table AS
           |SELECT orderkey, custkey, orderdate, totalprice
           |FROM tpch.sf1.orders WHERE orderkey <= 200""".stripMargin
      )

      val first = scanner.syncNamespace(namespace)
      val firstOutcome = outcomeFor(first)
      assert(firstOutcome.status == ScanStatus.Scanned, first.render)
      assert(firstOutcome.dataFileCount.exists(_ > 0L), first.render)
      val snapshot1 = firstOutcome.currentSnapshotId.get
      assert(databaseFiles(snapshot1.value) == trinoFiles)

      // 2. Append: only additions are expected.
      trino.execute(
        s"INSERT INTO iceberg.$namespace.$table VALUES (900001, 1, DATE '1992-01-01', 100.0)"
      )
      val second = scanner.syncNamespace(namespace)
      val secondOutcome = outcomeFor(second)
      assert(secondOutcome.status == ScanStatus.Scanned, second.render)
      assert(secondOutcome.previousSnapshotId.contains(snapshot1), second.render)
      val snapshot2 = secondOutcome.currentSnapshotId.get
      assert(snapshot2 != snapshot1)
      assert(secondOutcome.filesAdded.exists(_ > 0L), second.render)
      assert(databaseFiles(snapshot2.value) == trinoFiles)
      assert(trinoFiles.size >= 2)

      // 3. Delete every row: removal must be visible as removed data files or as delete files.
      trino.execute(s"DELETE FROM iceberg.$namespace.$table")
      val third = scanner.syncNamespace(namespace)
      val thirdOutcome = outcomeFor(third)
      assert(thirdOutcome.status == ScanStatus.Scanned, third.render)
      assert(thirdOutcome.previousSnapshotId.contains(snapshot2), third.render)
      val snapshot3 = thirdOutcome.currentSnapshotId.get
      assert(databaseFiles(snapshot3.value) == trinoFiles)
      val removalSignalled =
        thirdOutcome.filesRemoved.exists(_ > 0L) || thirdOutcome.deleteFileCount.exists(_ > 0L)
      assert(removalSignalled, s"delete was not detected:\n${third.render}")

      // 4. Re-populate after the delete.
      trino.execute(
        s"INSERT INTO iceberg.$namespace.$table VALUES (900002, 2, DATE '1992-02-02', 200.0)"
      )
      val fourth = scanner.syncNamespace(namespace)
      val fourthOutcome = outcomeFor(fourth)
      assert(fourthOutcome.status == ScanStatus.Scanned, fourth.render)
      val snapshot4 = fourthOutcome.currentSnapshotId.get
      assert(fourthOutcome.filesAdded.exists(_ > 0L), fourth.render)
      assert(databaseFiles(snapshot4.value) == trinoFiles)

      // Every scanned snapshot kept its own membership; the checkpoint advances one per scan.
      val scanSequence = env.query(
        """SELECT c.scan_sequence FROM scan_checkpoints c
          |JOIN iceberg_tables t ON t.table_uuid = c.table_uuid
          |WHERE t.namespace = ? AND t.table_name = ?""".stripMargin
      ) { statement =>
        statement.setString(1, namespace)
        statement.setString(2, table)
      } { rows =>
        assert(rows.next())
        rows.getLong(1)
      }
      assert(scanSequence == 4L)

      // 5. A further sync is a no-op.
      val fifth = scanner.syncNamespace(namespace)
      assert(outcomeFor(fifth).status == ScanStatus.Unchanged, fifth.render)

      // The persisted delete-file type stays distinguishable when present.
      val persistedDeletes = env.query(
        """SELECT count(*) FROM iceberg_files f
          |JOIN iceberg_tables t ON t.table_uuid = f.table_uuid
          |WHERE t.namespace = ? AND t.table_name = ? AND f.content <> 0""".stripMargin
      ) { statement =>
        statement.setString(1, namespace)
        statement.setString(2, table)
      } { rows =>
        assert(rows.next())
        rows.getLong(1)
      }
      val trinoDeletes = trino.tableFiles(table).count(_._2 != 0)
      assert(persistedDeletes == trinoDeletes.toLong)
    } finally {
      try trino.execute(s"DROP TABLE IF EXISTS iceberg.$namespace.$table")
      catch { case _: Exception => () }
      env.purgeNamespace("polaris", namespace)
      env.close()
    }
  }
}
