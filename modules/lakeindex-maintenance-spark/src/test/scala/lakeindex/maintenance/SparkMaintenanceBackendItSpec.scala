// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.maintenance

import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID
import java.util.function.Function

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.iceberg.Table
import org.apache.iceberg.data.{GenericRecord, Record}
import org.apache.iceberg.data.parquet.GenericParquetWriter
import org.apache.iceberg.deletes.{EqualityDeleteWriter, PositionDelete, PositionDeleteWriter}
import org.apache.iceberg.parquet.{Parquet, ParquetValueWriter}
import org.apache.iceberg.spark.Spark3Util
import org.apache.parquet.schema.MessageType
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}
import org.apache.spark.sql.types.{LongType, StringType, StructField, StructType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import lakeindex.catalog.{
  CatalogAdapter,
  CatalogError,
  CurrentSnapshot,
  SnapshotRecordBatch,
  TableInfo,
  TableRef
}
import lakeindex.metadata.it.{IntegrationEnv, IntegrationTag, TrinoClient}
import lakeindex.model._

/** Phase 6 rewrite gate against the live stack: Spark action + Polaris + RustFS + Trino.
  *
  * The Spark session runs in the forked test JVM with the 3 GiB heap from `build.sbt`, `local[4]`,
  * the UI off and 8 shuffle partitions. No Iceberg transaction is mocked.
  */
final class SparkMaintenanceBackendItSpec extends AnyFunSuite with BeforeAndAfterAll {

  private val schema = "maintenance_rewrite_itest"
  private val catalogName = "lakeindex"
  private val targetFileSizeBytes = 32768L
  private val rowsPerFile = 2000
  private val fileCount = 8
  private val totalRows = rowsPerFile * fileCount

  private var env: IntegrationEnv = _
  private var spark: SparkSession = _
  private val trino = TrinoClient.fromEnvironment("iceberg", schema)

  override def beforeAll(): Unit = {
    env = IntegrationEnv.open()
    spark = SparkMaintenanceSession.create(env.config.polaris, SparkMaintenanceSettings())
    // All fixture writes happen in the host JVM. Trino stays a read-only witness, so an
    // unsynchronised container clock cannot place a Trino-written snapshot timestamp ahead of
    // the Spark commit and trip Iceberg's clock-skew guard.
    spark.sql(s"CREATE SCHEMA IF NOT EXISTS $catalogName.$schema")
  }

  override def afterAll(): Unit = {
    if (spark != null) spark.stop()
    if (env != null) env.close()
  }

  // --- fixtures --------------------------------------------------------------

  private def newTable(prefix: String): String =
    s"${prefix}_${UUID.randomUUID().toString.replace("-", "").take(12)}"

  private val rowType: StructType = StructType(
    Seq(
      StructField("id", LongType, nullable = false),
      StructField("sort_key", LongType, nullable = false),
      StructField("payload", StringType, nullable = false)
    )
  )

  private def qualified(table: String): String = s"$catalogName.$schema.$table"

  private def withTable(body: String => Unit): Unit = {
    val table = newTable("rewrite")
    val target = qualified(table)
    try {
      spark.sql(
        s"CREATE TABLE $target (id BIGINT, sort_key BIGINT, payload STRING) USING iceberg"
      )
      var file = 0
      while (file < fileCount) {
        val rows = (0 until rowsPerFile).map { row =>
          val id = file.toLong * rowsPerFile + row
          // Interleave the sort key across files so input files overlap and a rewrite has to
          // reorder rows rather than merely concatenate files.
          val key = file + fileCount * row
          Row(id, key.toLong, s"p$id")
        }
        // One partition per INSERT gives exactly one data file per iteration.
        val frame = spark.createDataFrame(spark.sparkContext.parallelize(rows, 1), rowType)
        frame.writeTo(target).append()
        file += 1
      }
      body(table)
    } finally {
      try spark.sql(s"DROP TABLE IF EXISTS $target")
      catch { case NonFatal(_) => () }
    }
  }

  private def trinoRows(sql: String): Vector[Vector[String]] =
    trino.rows(sql) { result =>
      val columns = result.getMetaData.getColumnCount
      Vector.tabulate(columns)(index =>
        Option(result.getObject(index + 1)).fold("<null>")(_.toString)
      )
    }

  private def sparkRows(sql: String): Vector[Vector[String]] =
    spark
      .sql(sql)
      .collect()
      .toVector
      .map(row =>
        Vector.tabulate(row.length)(index => Option(row.get(index)).fold("<null>")(_.toString))
      )

  private def selectAll(table: String): String =
    s"SELECT id, sort_key, payload FROM $table ORDER BY id"

  private def sparkSelectAll(table: String): String =
    s"SELECT id, sort_key, payload FROM $catalogName.$schema.$table ORDER BY id"

  private def planFor(
      table: String,
      rewriteMode: RewriteMode = RewriteMode.Sort,
      targetBytes: Long = targetFileSizeBytes
  ): MaintenancePlan = {
    val info = env.loadTableInfo(schema, table)
    val current = env.adapter.loadCurrentSnapshot(info) match {
      case Right(Some(value)) => value
      case Right(None)        => fail(s"$table has no current snapshot")
      case Left(error)        => fail(s"loadCurrentSnapshot failed: ${error.detail}")
    }
    val field = info.schemas
      .find(_.schemaId == info.currentSchemaId)
      .flatMap(_.fields.find(_.name == "sort_key"))
      .getOrElse(fail(s"sort_key is missing from $table"))
    MaintenancePlan.fromSnapshot(
      OptimizationPlanId.random(),
      info,
      current,
      field.fieldId,
      targetBytes,
      rewriteMode
    )
  }

  private def validated(plan: MaintenancePlan): ValidatedPlan =
    new CatalogMaintenanceBackend(env.adapter).validate(plan) match {
      case Right(value) => value
      case Left(error)  => fail(error.detail)
    }

  private def backend: SparkMaintenanceBackend =
    new SparkMaintenanceBackend(spark, env.adapter)

  private def loadTableInfo(table: String): TableInfo = env.loadTableInfo(schema, table)

  private def loadCurrent(table: String): CurrentSnapshot =
    env.adapter.loadCurrentSnapshot(loadTableInfo(table)) match {
      case Right(Some(value)) => value
      case Right(None)        => fail(s"$table has no current snapshot")
      case Left(error)        => fail(error.detail)
    }

  private def sparkIcebergTable(table: String): Table = {
    val catalog = spark.sessionState.catalogManager
      .catalog(catalogName)
      .asInstanceOf[TableCatalog]
    val iceberg =
      Spark3Util.toIcebergTable(catalog.loadTable(Identifier.of(Array(schema), table)))
    iceberg.refresh()
    iceberg
  }

  // --- delete fixture --------------------------------------------------------

  /** Write a position delete file with Iceberg's standard writer and commit it with `RowDelta`. The
    * chosen data file is the last written one, whose id range does not overlap the equality-delete
    * ids used below.
    */
  private def writePositionDeletes(table: String, positions: Int): Unit = {
    val iceberg = sparkIcebergTable(table)
    val files = iceberg.newScan().planFiles().iterator().asScala.toVector.map(_.file())
    assert(files.nonEmpty, "the fixture table has no data files")
    val dataFile = files.maxBy(_.location())
    val path = s"${iceberg.location()}/data/position-delete-${UUID.randomUUID()}.parquet"

    // Do not call `forTable`: it seeds a row schema, which the position-delete writer rejects.
    val writer: PositionDeleteWriter[Record] = Parquet
      .writeDeletes(iceberg.io().newOutputFile(path))
      .withSpec(iceberg.spec())
      .withPartition(dataFile.partition())
      .buildPositionWriter[Record]()

    try {
      val count = math.min(positions.toLong, dataFile.recordCount())
      var position = 0L
      while (position < count) {
        writer.write(PositionDelete.create[Record]().set(dataFile.location(), position))
        position += 1
      }
    } finally writer.close()

    iceberg
      .newRowDelta()
      .validateFromSnapshot(iceberg.currentSnapshot().snapshotId())
      .addDeletes(writer.toDeleteFile())
      .commit()
  }

  /** Write an equality delete file with Iceberg's standard writer and commit it with `RowDelta`.
    * This is a real Iceberg operation, not hand-edited metadata.
    */
  private def writeEqualityDeletes(table: String, ids: Vector[Long]): Unit = {
    val iceberg = sparkIcebergTable(table)
    val idField = iceberg.schema().findField("id")
    val deleteSchema = iceberg.schema().select(idField.name())
    val path = s"${iceberg.location()}/data/equality-delete-${UUID.randomUUID()}.parquet"
    val output = iceberg.io().newOutputFile(path)

    val writer: EqualityDeleteWriter[Record] = Parquet
      .writeDeletes(output)
      .forTable(iceberg)
      .rowSchema(deleteSchema)
      .equalityFieldIds(idField.fieldId())
      .createWriterFunc(new Function[MessageType, ParquetValueWriter[_]] {
        override def apply(messageType: MessageType): ParquetValueWriter[_] =
          GenericParquetWriter.create(deleteSchema, messageType)
      })
      .buildEqualityWriter[Record]()

    try {
      ids.foreach { id =>
        val record = GenericRecord.create(deleteSchema)
        record.setField("id", java.lang.Long.valueOf(id))
        writer.write(record)
      }
    } finally writer.close()

    iceberg
      .newRowDelta()
      .validateFromSnapshot(iceberg.currentSnapshot().snapshotId())
      .addDeletes(writer.toDeleteFile())
      .commit()
  }

  // --- assertions ------------------------------------------------------------

  private def assertNoOverlap(snapshot: CurrentSnapshot, fieldId: FieldId): Unit = {
    val ranges = snapshot.membership.dataFiles.flatMap { file =>
      val metrics = file.metrics.getOrElse(fieldId, ColumnMetrics())
      for {
        lower <- metrics.lowerBound.flatMap(decodeLong)
        upper <- metrics.upperBound.flatMap(decodeLong)
      } yield (lower, upper)
    }
    assert(ranges.nonEmpty, "no decodable sort-key bounds on the rewritten files")
    val sorted = ranges.sortBy(_._1)
    sorted.sliding(2).foreach {
      case Vector((_, previousUpper), (nextLower, _)) =>
        assert(
          previousUpper < nextLower,
          s"sorted output ranges overlap: upper $previousUpper >= next lower $nextLower"
        )
      case _ => ()
    }
  }

  private def decodeLong(hex: String): Option[Long] = {
    val bytes = java.util.HexFormat.of().parseHex(hex)
    if (bytes.length != java.lang.Long.BYTES) None
    else Some(ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getLong)
  }

  // --- tests -----------------------------------------------------------------

  test(
    "sorted rewrite commits a valid snapshot readable by Spark and Trino with identical results",
    IntegrationTag
  ) {
    withTable { table =>
      val beforeTrino = trinoRows(selectAll(table))
      val beforeSpark = sparkRows(sparkSelectAll(table))
      assert(beforeTrino.size == totalRows)
      assert(beforeTrino == beforeSpark, "Spark and Trino disagree before the rewrite")

      val plan = planFor(table)
      val validatedPlan = validated(plan)
      val before = loadCurrent(table)
      assert(before.membership.dataFiles.size == fileCount)
      assert(before.membership.deleteFiles.isEmpty)

      val result = backend.rewrite(validatedPlan) match {
        case Right(value) => value
        case Left(error)  => fail(error.detail)
      }
      info(
        s"sorted rewrite: ${result.rewrittenFileCount} files / ${result.rewrittenDataBytes} B " +
          s"-> ${result.addedDataFileCount} files in ${result.durationMillis} ms"
      )
      assert(result.rewriteMode == RewriteMode.Sort)
      assert(result.beforeSnapshotId == plan.sourceSnapshotId)
      assert(result.afterSnapshotId != plan.sourceSnapshotId)
      assert(result.rewrittenFileCount == fileCount)
      assert(result.rewrittenDataBytes > 0L)
      assert(result.durationMillis >= 0L)
      assert(result.addedDataFileCount > 1, "expected several output files at a 32 KiB target")
      assert(result.afterRecordCount == totalRows.toLong)
      assert(result.beforeRecordCount == totalRows.toLong)

      val after = loadCurrent(table)
      assert(after.snapshot.snapshotId == result.afterSnapshotId)
      assert(after.operation.exists(_.equalsIgnoreCase("replace")))
      assert(after.membership.deleteFiles.isEmpty)
      assert(after.membership.dataFiles.size == result.addedDataFileCount)
      assert(after.membership.dataFiles.iterator.map(_.recordCount).sum == totalRows.toLong)
      assert(
        after.membership.dataFiles
          .map(_.fileId)
          .toSet
          .intersect(plan.selectedDataFileSet)
          .isEmpty
      )
      assertNoOverlap(after, plan.sortFieldId)

      val afterTrino = trinoRows(selectAll(table))
      val afterSpark = sparkRows(sparkSelectAll(table))
      assert(afterTrino == beforeTrino, "Trino results changed after the rewrite")
      assert(afterSpark == beforeTrino, "Spark results changed after the rewrite")
    }
  }

  test("bin-pack rewrite honors the target size and preserves results", IntegrationTag) {
    withTable { table =>
      val beforeTrino = trinoRows(selectAll(table))
      val plan = planFor(table, rewriteMode = RewriteMode.BinPack)
      val validatedPlan = validated(plan)

      val result = backend.rewrite(validatedPlan) match {
        case Right(value) => value
        case Left(error)  => fail(error.detail)
      }
      info(
        s"bin-pack rewrite: ${result.rewrittenFileCount} files / ${result.rewrittenDataBytes} B " +
          s"-> ${result.addedDataFileCount} files in ${result.durationMillis} ms"
      )
      assert(result.rewriteMode == RewriteMode.BinPack)
      assert(result.addedDataFileCount > 1)
      assert(result.afterRecordCount == totalRows.toLong)

      val after = loadCurrent(table)
      assert(after.snapshot.snapshotId == result.afterSnapshotId)
      assert(after.membership.deleteFiles.isEmpty)
      assert(after.membership.dataFiles.iterator.map(_.recordCount).sum == totalRows.toLong)

      assert(trinoRows(selectAll(table)) == beforeTrino)
      assert(sparkRows(sparkSelectAll(table)) == beforeTrino)
    }
  }

  test("position and equality deletes remain correct after rewrite", IntegrationTag) {
    withTable { table =>
      // Real Iceberg writes on the host JVM: one position delete file and one equality delete
      // file. The run still needs host/container clocks inside Iceberg's tolerance (D31);
      // `make doctor` checks the skew.
      writePositionDeletes(table, positions = 3)
      val equalityIds = Vector(7L, 200L)
      writeEqualityDeletes(table, equalityIds)

      val source = loadCurrent(table)
      val contents = source.membership.deleteFiles.map(_.content).toSet
      assert(contents.contains(FileContent.PositionDelete), s"no position delete: $contents")
      assert(contents.contains(FileContent.EqualityDelete), s"no equality delete: $contents")
      info(
        s"source delete files: " +
          source.membership.deleteFiles
            .map(file => s"${file.content}:${file.sequenceNumber.getOrElse(-1L)}")
            .mkString(", ")
      )
      val deleted = equalityIds.toSet
      val liveRows = totalRows - deleted.size - 3

      val beforeTrino = trinoRows(selectAll(table))
      val beforeSpark = sparkRows(sparkSelectAll(table))
      assert(beforeTrino.size == liveRows)
      assert(beforeTrino == beforeSpark, "Spark and Trino disagree on the deleted rows")

      val plan = planFor(table)
      assert(plan.selectedDeleteFiles.nonEmpty)
      val validatedPlan = validated(plan)
      val result = backend.rewrite(validatedPlan) match {
        case Right(value) => value
        case Left(error)  => fail(error.detail)
      }
      info(
        s"delete rewrite: ${result.rewrittenFileCount} data files, " +
          s"${plan.selectedDeleteFiles.size} delete files, " +
          s"removed ${result.removedDeleteFileCount}, ${result.durationMillis} ms"
      )
      assert(result.rewrittenFileCount == fileCount)
      assert(result.afterRecordCount == liveRows.toLong)
      assert(result.removedDeleteFileCount >= 1)

      val after = loadCurrent(table)
      info(
        s"after delete files: " +
          after.membership.deleteFiles
            .map(file => s"${file.content}:${file.sequenceNumber.getOrElse(-1L)}")
            .mkString(", ") +
          s"; after data sequences: " +
          after.membership.dataFiles.flatMap(_.sequenceNumber).distinct.sorted.mkString(", ")
      )
      assert(after.snapshot.snapshotId == result.afterSnapshotId)
      assert(after.membership.deleteFiles.isEmpty, "applied delete files remained live")
      assert(
        after.membership.dataFiles.iterator.map(_.recordCount).sum == liveRows.toLong
      )

      val afterTrino = trinoRows(selectAll(table))
      val afterSpark = sparkRows(sparkSelectAll(table))
      assert(afterTrino == beforeTrino, "Trino results changed after the delete rewrite")
      assert(afterSpark == beforeTrino, "Spark results changed after the delete rewrite")
      deleted.foreach { id =>
        assert(!afterTrino.exists(row => row.head == id.toString), s"deleted id $id returned")
      }
    }
  }

  test("a pre-cancelled rewrite leaves the table untouched", IntegrationTag) {
    withTable { table =>
      val plan = planFor(table)
      val validatedPlan = validated(plan)
      val before = loadCurrent(table)
      val token = CancellationToken()
      token.cancel("deadline reached")

      val result = backend.rewrite(validatedPlan, token)
      assert(
        result match {
          case Left(_: MaintenanceError.RewriteCancelled) => true
          case _                                          => false
        },
        s"expected cancellation, got $result"
      )

      val after = loadCurrent(table)
      assert(after.snapshot.snapshotId == before.snapshot.snapshotId)
      assert(after.membership.dataFiles.map(_.fileId).toSet == plan.selectedDataFileSet)
    }
  }

  test(
    "cancellation while a rewrite job is running never leaves a partial snapshot",
    IntegrationTag
  ) {
    withTable { table =>
      val plan = planFor(table)
      val validatedPlan = validated(plan)
      val before = loadCurrent(table)
      val token = CancellationToken()

      // Cancel as soon as the action submits its first Spark job. The backend cancels the job
      // cooperatively; the Iceberg commit has not started, so the table stays on the old snapshot.
      val listener = new org.apache.spark.scheduler.SparkListener {
        override def onJobStart(
            event: org.apache.spark.scheduler.SparkListenerJobStart
        ): Unit = {
          val group = Option(event.properties)
            .flatMap(properties => Option(properties.getProperty("spark.jobGroup.id")))
            .getOrElse("")
          if (group.startsWith("REWRITE-DATA-FILES-")) token.cancel("test cancellation")
        }
      }
      spark.sparkContext.addSparkListener(listener)
      val result =
        try backend.rewrite(validatedPlan, token)
        finally spark.sparkContext.removeSparkListener(listener)

      val after = loadCurrent(table)
      result match {
        case Left(_: MaintenanceError.RewriteCancelled) =>
          assert(after.snapshot.snapshotId == before.snapshot.snapshotId)
        case Right(value) =>
          // Cancellation lost the race with a very fast rewrite. The commit must still be a
          // complete, valid snapshot; a partial table is never acceptable.
          assert(value.afterSnapshotId == after.snapshot.snapshotId)
          assert(
            after.membership.dataFiles
              .map(_.fileId)
              .toSet
              .intersect(plan.selectedDataFileSet)
              .isEmpty
          )
        case Left(other) => fail(other.detail)
      }
    }
  }

  test("execution refuses a plan whose current file set changed", IntegrationTag) {
    withTable { table =>
      val plan = planFor(table)
      val validatedPlan = validated(plan)
      // A real concurrent append after validation widens the action's scan beyond the plan.
      trino.execute(s"INSERT INTO $table VALUES (-1, -1, 'late')")

      val result = backend.rewrite(validatedPlan)
      assert(
        result match {
          case Left(_: MaintenanceError.RewriteScopeChanged) => true
          case _                                             => false
        },
        s"expected a scope change, got $result"
      )

      val after = loadCurrent(table)
      val liveFiles = after.membership.dataFiles.map(_.fileId).toSet
      assert(plan.selectedDataFileSet.subsetOf(liveFiles))
      assert(liveFiles.size == plan.selectedDataFileSet.size + 1)
    }
  }

  test(
    "cancellation arriving as the rewrite commit completes does not invalidate the snapshot",
    IntegrationTag
  ) {
    withTable { table =>
      val beforeTrino = trinoRows(selectAll(table))
      val plan = planFor(table)
      val validatedPlan = validated(plan)
      val before = loadCurrent(table)
      val token = CancellationToken()

      // Cancel when the post-commit snapshot read first observes the new snapshot. This models
      // the deadline firing as the Iceberg commit completes: the commit is atomic and must stay
      // valid and recorded as committed, never treated as cancelled or rolled back.
      val cancellingAdapter = new CatalogAdapter {
        override def listTables(namespace: String) = env.adapter.listTables(namespace)
        override def loadTableInfo(ref: TableRef) = env.adapter.loadTableInfo(ref)
        override def loadSnapshotRecords(
            info: TableInfo,
            snapshotIds: Set[SnapshotId]
        ): Either[CatalogError, SnapshotRecordBatch] =
          env.adapter.loadSnapshotRecords(info, snapshotIds)
        override def loadCurrentSnapshot(
            info: TableInfo
        ): Either[CatalogError, Option[CurrentSnapshot]] = {
          val result = env.adapter.loadCurrentSnapshot(info)
          result match {
            case Right(Some(snapshot)) if snapshot.snapshot.snapshotId != plan.sourceSnapshotId =>
              token.cancel("deadline reached as the rewrite commit completed")
            case _ => ()
          }
          result
        }
        override def tableIO(info: TableInfo) =
          env.adapter.tableIO(info)
        override def loadSnapshotMembership(
            info: TableInfo,
            snapshotId: SnapshotId
        ): Either[CatalogError, Option[lakeindex.catalog.FileMembership]] =
          env.adapter.loadSnapshotMembership(info, snapshotId)
        override def close(): Unit = ()
      }
      val cancellingBackend = new SparkMaintenanceBackend(spark, cancellingAdapter)

      val result = cancellingBackend.rewrite(validatedPlan, token) match {
        case Right(value) => value
        case Left(error)  => fail(s"expected the committed rewrite, got: ${error.detail}")
      }
      assert(token.isCancelled)
      assert(result.afterSnapshotId != before.snapshot.snapshotId)
      assert(result.cancellationRequested)
      assert(
        result.notes.exists(
          _.contains(
            "cancellation was requested but arrived after the rewrite committed"
          )
        )
      )

      val after = loadCurrent(table)
      assert(after.snapshot.snapshotId == result.afterSnapshotId)
      assert(after.membership.dataFiles.iterator.map(_.recordCount).sum == totalRows.toLong)
      assert(
        after.membership.dataFiles
          .map(_.fileId)
          .toSet
          .intersect(plan.selectedDataFileSet)
          .isEmpty
      )
      assert(trinoRows(selectAll(table)) == beforeTrino)
    }
  }

  test("a Trino-written table is visible to Spark through Polaris", IntegrationTag) {
    val table = newTable("trino_visible")
    try {
      trino.execute(
        s"CREATE TABLE $table (id BIGINT, sort_key BIGINT, payload VARCHAR) " +
          "WITH (format = 'PARQUET')"
      )
      trino.execute(s"INSERT INTO $table VALUES (1, 10, 'a'), (2, 20, 'b')")
      val expected = trinoRows(selectAll(table))
      assert(expected.size == 2)
      assert(sparkRows(sparkSelectAll(table)) == expected)
    } finally {
      try trino.execute(s"DROP TABLE IF EXISTS $table")
      catch { case NonFatal(_) => () }
    }
  }
}
