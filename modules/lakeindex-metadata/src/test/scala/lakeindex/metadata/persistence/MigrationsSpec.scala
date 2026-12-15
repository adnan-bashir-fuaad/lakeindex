package lakeindex.metadata.persistence

import org.scalatest.funsuite.AnyFunSuite

final class MigrationsSpec extends AnyFunSuite {

  test("migration versions are positive, unique and ordered when applied") {
    val versions = Migrations.all.map(_.version)
    assert(versions.nonEmpty)
    assert(versions.forall(_ > 0))
    assert(versions.distinct.size == versions.size)
    assert(versions.sorted == versions)
  }

  test("every migration resource is present on the classpath") {
    Migrations.all.foreach { migration =>
      val sql = Migrations.load(migration)
      assert(sql.isRight, s"${migration.resource} missing")
      assert(sql.toOption.get.trim.nonEmpty)
    }
  }

  test("the inventory migration creates the expected tables") {
    val sql = Migrations.load(Migrations.all.head).toOption.get
    Vector(
      "iceberg_tables",
      "iceberg_schemas",
      "iceberg_partition_specs",
      "iceberg_sort_orders",
      "iceberg_snapshots",
      "iceberg_files",
      "iceberg_file_partition_values",
      "iceberg_file_column_metrics",
      "iceberg_snapshot_files",
      "scan_checkpoints"
    ).foreach(table => assert(sql.contains(s"CREATE TABLE IF NOT EXISTS $table"), table))
  }

  test("checksums are stable and content-sensitive") {
    val sql = "SELECT 1"
    assert(Migrations.checksum(sql) == Migrations.checksum(sql))
    assert(Migrations.checksum(sql) != Migrations.checksum(sql + " "))
    assert(Migrations.checksum(sql).length == 64)
  }
}
