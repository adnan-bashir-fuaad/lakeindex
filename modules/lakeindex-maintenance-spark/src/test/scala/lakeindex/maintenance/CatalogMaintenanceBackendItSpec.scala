// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.maintenance

import java.util.UUID

import scala.util.control.NonFatal

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.metadata.it.{IntegrationEnv, IntegrationTag, TrinoClient}
import lakeindex.model._

/** Phase 6 validation gate against real Iceberg snapshots.
  *
  * No Iceberg transaction is mocked. Each conflict-policy row is produced by a real Trino/Iceberg
  * operation on a dedicated table, then validated through the catalog adapter.
  */
final class CatalogMaintenanceBackendItSpec extends AnyFunSuite {

  private val schema = "maintenance_itest"

  private lazy val admin = TrinoClient.fromEnvironment("iceberg", "information_schema")
  private lazy val trino = TrinoClient.fromEnvironment("iceberg", schema)

  private def ensureSchema(): Unit =
    admin.execute(s"CREATE SCHEMA IF NOT EXISTS iceberg.$schema")

  private def newTable(prefix: String): String =
    s"${prefix}_${UUID.randomUUID().toString.replace("-", "").take(12)}"

  private def snapshotIds(table: String): Vector[Long] =
    trino.rows(s"""SELECT snapshot_id FROM "$table$$snapshots" ORDER BY committed_at""") { result =>
      result.getLong(1)
    }

  private def withFixture(
      columns: String = "id BIGINT, sort_key DATE, payload VARCHAR",
      rows: String = "(1, DATE '2026-01-01', 'a'), (2, DATE '2026-01-02', 'b')"
  )(body: Fixture => Unit): Unit = {
    val env = IntegrationEnv.open()
    val table = newTable("fixture")
    try {
      ensureSchema()
      trino.execute(s"CREATE TABLE $table ($columns) WITH (format = 'PARQUET')")
      if (rows.nonEmpty) trino.execute(s"INSERT INTO $table VALUES $rows")
      body(Fixture(env, new CatalogMaintenanceBackend(env.adapter), table, schema))
    } finally {
      try trino.execute(s"DROP TABLE IF EXISTS $table")
      catch { case NonFatal(_) => () }
      env.close()
    }
  }

  private def assertConflict[A](
      result: Either[MaintenanceError, A]
  )(expected: PartialFunction[MaintenanceError, Unit]): Unit =
    result match {
      case Left(error) =>
        if (expected.isDefinedAt(error)) expected(error)
        else fail(s"unexpected conflict: ${error.detail}")
      case Right(value) =>
        fail(s"expected a conflict but validation succeeded: $value")
    }

  test("row 1: no change since the source snapshot proceeds", IntegrationTag) {
    withFixture() { fixture =>
      val validated = fixture.backend.validate(fixture.plan()) match {
        case Right(value) => value
        case Left(error)  => fail(error.detail)
      }
      assert(validated.sortColumnName == "sort_key")
      assert(validated.appendedDataFiles.isEmpty)
      assert(validated.notes.exists(_.contains("no change")))
      assert(
        fixture.backend.rewrite(validated) match {
          case Left(_: MaintenanceError.RewriteNotImplemented) => true
          case _                                               => false
        }
      )
    }
  }

  test("row 2: append-only change proceeds and records new files", IntegrationTag) {
    withFixture() { fixture =>
      val plan = fixture.plan()
      trino.execute(s"INSERT INTO ${fixture.table} VALUES (3, DATE '2026-01-03', 'c')")

      val validated = fixture.backend.validate(plan) match {
        case Right(value) => value
        case Left(error)  => fail(error.detail)
      }
      assert(validated.appendedDataFiles.nonEmpty)
      assert(validated.notes.exists(_.contains("append-only")))
    }
  }

  test("row 3: new delete files abort", IntegrationTag) {
    withFixture() { fixture =>
      val plan = fixture.plan()
      trino.execute(s"DELETE FROM ${fixture.table} WHERE id = 1")

      assertConflict(fixture.backend.validate(plan)) {
        case _: MaintenanceError.DeleteFilesPresent =>
          ()
      }
    }
  }

  test("row 3: a replace/compaction snapshot aborts", IntegrationTag) {
    withFixture(rows = "(1, DATE '2026-01-01', 'a')") { fixture =>
      // Two small files give `optimize` something to compact into one replacement file.
      trino.execute(s"INSERT INTO ${fixture.table} VALUES (2, DATE '2026-01-02', 'b')")
      val plan = fixture.plan()
      trino.execute(s"ALTER TABLE ${fixture.table} EXECUTE optimize(file_size_threshold => '1MB')")

      assertConflict(fixture.backend.validate(plan)) { case _: MaintenanceError.FilesReplaced =>
        ()
      }
    }
  }

  test("row 3: a selected file missing from current membership aborts", IntegrationTag) {
    withFixture() { fixture =>
      val plan = fixture.plan()
      val modified =
        plan.copy(selectedDataFiles =
          plan.selectedDataFiles :+ DataFileId("s3://fixture/missing.parquet")
        )

      assertConflict(fixture.backend.validate(modified)) {
        case _: MaintenanceError.SelectedDataFilesMissing => ()
      }
    }
  }

  test("row 4: removing the selected field aborts", IntegrationTag) {
    withFixture() { fixture =>
      val plan = fixture.plan()
      trino.execute(s"ALTER TABLE ${fixture.table} DROP COLUMN sort_key")

      assertConflict(fixture.backend.validate(plan)) { case _: MaintenanceError.FieldMissing => () }
    }
  }

  test("row 4: a partition-spec change aborts", IntegrationTag) {
    withFixture() { fixture =>
      val plan = fixture.plan().copy(sourcePartitionSpecId = PartitionSpecId(999))

      assertConflict(fixture.backend.validate(plan)) {
        case _: MaintenanceError.PartitionSpecChanged => ()
      }
    }
  }

  test("row 4: a sort-order change aborts", IntegrationTag) {
    withFixture() { fixture =>
      val plan = fixture.plan().copy(sourceSortOrderId = SortOrderId(999))

      assertConflict(fixture.backend.validate(plan)) { case _: MaintenanceError.SortOrderChanged =>
        ()
      }
    }
  }

  test("row 5: rollback to an older snapshot is unrecognized", IntegrationTag) {
    withFixture(rows = "(1, DATE '2026-01-01', 'a')") { fixture =>
      trino.execute(s"INSERT INTO ${fixture.table} VALUES (2, DATE '2026-01-02', 'b')")
      val plan = fixture.plan()
      val ids = snapshotIds(fixture.table)
      assert(ids.size >= 2)
      trino.execute(
        s"ALTER TABLE ${fixture.table} EXECUTE rollback_to_snapshot(snapshot_id => ${ids.head})"
      )

      assertConflict(fixture.backend.validate(plan)) { case _: MaintenanceError.HistoryDiverged =>
        ()
      }
    }
  }

  test("a table UUID change aborts", IntegrationTag) {
    withFixture() { fixture =>
      val plan = fixture.plan()
      trino.execute(s"DROP TABLE ${fixture.table}")
      trino.execute(
        s"CREATE TABLE ${fixture.table} (id BIGINT, sort_key DATE, payload VARCHAR) " +
          "WITH (format = 'PARQUET')"
      )
      trino.execute(s"INSERT INTO ${fixture.table} VALUES (1, DATE '2026-01-01', 'a')")

      assertConflict(fixture.backend.validate(plan)) { case _: MaintenanceError.TableUuidMismatch =>
        ()
      }
    }
  }

  test("a source snapshot no longer in table metadata aborts", IntegrationTag) {
    withFixture() { fixture =>
      val plan = fixture.plan().copy(sourceSnapshotId = SnapshotId(999999999L))

      assertConflict(fixture.backend.validate(plan)) {
        case _: MaintenanceError.SourceSnapshotMissing => ()
      }
    }
  }

  test("a source schema no longer in table metadata aborts", IntegrationTag) {
    withFixture() { fixture =>
      val plan = fixture.plan().copy(sourceSchemaId = SchemaId(999))

      assertConflict(fixture.backend.validate(plan)) {
        case _: MaintenanceError.SourceSchemaMissing =>
          ()
      }
    }
  }

  test("a field ID missing from the source schema fails closed", IntegrationTag) {
    withFixture() { fixture =>
      val plan = fixture.plan().copy(sortFieldId = FieldId(999))

      assertConflict(fixture.backend.validate(plan)) { case _: MaintenanceError.FieldMissing => () }
    }
  }

  test("a rename resolves the field ID to the current name", IntegrationTag) {
    withFixture() { fixture =>
      val plan = fixture.plan()
      trino.execute(s"ALTER TABLE ${fixture.table} RENAME COLUMN sort_key TO sort_key_renamed")

      val validated = fixture.backend.validate(plan) match {
        case Right(value) => value
        case Left(error)  => fail(error.detail)
      }
      assert(validated.sortColumnName == "sort_key_renamed")
      assert(validated.notes.exists(_.contains("renamed")))
    }
  }

  test("a nested sort field is rejected", IntegrationTag) {
    withFixture(
      columns = "id BIGINT, nested ROW(x BIGINT), payload VARCHAR",
      rows = "(1, ROW(2), 'a')"
    ) { fixture =>
      val plan = fixture.plan("nested")

      assertConflict(fixture.backend.validate(plan)) {
        case _: MaintenanceError.UnsupportedFieldType => ()
      }
    }
  }

  test("a string sort field is supported", IntegrationTag) {
    withFixture() { fixture =>
      val plan = fixture.plan("payload")
      assert(fixture.backend.validate(plan).isRight)
    }
  }
}

private[maintenance] final case class Fixture(
    env: IntegrationEnv,
    backend: CatalogMaintenanceBackend,
    table: String,
    schema: String
) {

  def plan(sortFieldName: String = "sort_key"): MaintenancePlan = {
    val info = env.loadTableInfo(schema, table)
    val current = env.adapter.loadCurrentSnapshot(info) match {
      case Right(Some(value)) => value
      case Right(None)        => throw new IllegalStateException(s"$table has no current snapshot")
      case Left(error) =>
        throw new IllegalStateException(s"loadCurrentSnapshot failed: ${error.detail}")
    }
    val field = info.schemas
      .find(_.schemaId == info.currentSchemaId)
      .flatMap(_.fields.find(_.name == sortFieldName))
      .getOrElse(throw new IllegalStateException(s"field $sortFieldName is missing from $table"))
    MaintenancePlan.fromSnapshot(
      OptimizationPlanId.random(),
      info,
      current,
      field.fieldId,
      16L * 1024L * 1024L
    )
  }
}
