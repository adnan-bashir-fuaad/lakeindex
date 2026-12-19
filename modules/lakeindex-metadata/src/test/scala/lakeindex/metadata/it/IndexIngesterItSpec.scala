// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.it

import java.io.{File, RandomAccessFile}
import java.nio.file.{Files, Path}
import java.time.Instant
import java.util.UUID

import scala.concurrent.duration._

import org.apache.iceberg.io.{
  FileIO,
  InputFile,
  OutputFile,
  PositionOutputStream,
  SeekableInputStream
}
import org.scalatest.funsuite.AnyFunSuite

import lakeindex.catalog._
import lakeindex.index.{IndexType, SidecarCodec}
import lakeindex.metadata.index.{IndexIngestConfig, IndexIngester}
import lakeindex.metadata.persistence._
import lakeindex.model._
import lakeindex.parquet.ParquetFixtures

/** Live-database gate for the incremental sidecar ingester (Phase 8).
  *
  * The catalog/file fixture is a local temp directory so the test never depends on seeded data; the
  * registry writes go to the real `lakeindex_itest` PostgreSQL database through the V3 migration.
  * The ingester never commits or mutates Iceberg.
  */
final class IndexIngesterItSpec extends AnyFunSuite {

  test("ingest builds sidecars once, is idempotent, and never commits Iceberg", IntegrationTag) {
    val env = IntegrationEnv.open()
    val dir = Files.createTempDirectory("lakeindex-ingest-it")
    val tableUuid = TableUuid.random()
    val tableName = s"t_${UUID.randomUUID().toString.take(8)}"
    val dataPath = dir.resolve("data-0.parquet")
    val indexPrefix = dir.resolve("indices").toString
    try {
      ParquetFixtures.writeIds(dataPath, Vector(1, 2, 3, 4), rowsPerGroup = 2)
      val sizeBytes = Files.size(dataPath)
      val fileRecord = DataFileRecord(
        tableUuid = tableUuid,
        fileId = DataFileId(dataPath.toString),
        content = FileContent.Data,
        format = FileFormat.Parquet,
        sizeBytes = sizeBytes,
        recordCount = 4L,
        partitionSpecId = PartitionSpecId(0),
        partition = Map.empty,
        sequenceNumber = Some(1L),
        sortOrderId = Some(SortOrderId(0)),
        metrics = Map.empty
      )
      val snapshot = CurrentSnapshot(
        SnapshotRecord(
          tableUuid = tableUuid,
          snapshotId = SnapshotId(1L),
          parentId = None,
          sequenceNumber = Some(1L),
          schemaId = SchemaId(0),
          partitionSpecId = PartitionSpecId(0),
          sortOrderId = SortOrderId(0),
          timestampMillis = Instant.now().toEpochMilli,
          manifestListLocation = dir.resolve("snap-1.avro").toString,
          branch = Some("main"),
          tag = None
        ),
        FileMembership(Vector(fileRecord), Vector.empty, 0L, 0L)
      )
      val info = TableInfo(
        tableUuid = tableUuid,
        ref = TableRef("idx_itest", tableName),
        formatVersion = 2,
        location = dir.toString,
        currentSnapshotId = Some(SnapshotId(1L)),
        schemas = Vector(
          SchemaInfo(SchemaId(0), Vector(FieldInfo(FieldId(1), "id", "int", optional = true)))
        ),
        currentSchemaId = SchemaId(0),
        partitionSpecs = Vector(PartitionSpecInfo(PartitionSpecId(0), Vector.empty)),
        sortOrders = Vector(SortOrderInfo(SortOrderId(0), Vector.empty)),
        defaultSortOrderId = SortOrderId(0),
        snapshotIds = Vector(SnapshotId(1L)),
        branches = Map.empty,
        tags = Map.empty
      )
      val io = new LocalFileIO
      val adapter = new FixtureAdapter(info, Some(snapshot), io)
      val dao = new IndexRegistryDao(env.pool)
      val ingester = new IndexIngester(
        adapter,
        dao,
        IndexIngestConfig(
          indexTypes = IndexType.metadataTier,
          fieldsOverride = Some(Vector(FieldId(1))),
          parallelism = 1,
          perFileTimeout = 30.seconds,
          indexPrefix = Some(indexPrefix)
        )
      )

      val first = ingester.ingest(info).fold(error => fail(error.detail), identity)
      assert(first.filesConsidered == 1)
      assert(first.filesIndexed == 1)
      assert(first.filesSkipped == 0)
      assert(first.filesFailed == 0)
      assert(first.artifactsWritten == 3)
      assert(first.snapshotId.contains(SnapshotId(1L)))
      assert(first.outcomes.head.status == "indexed")

      val artifacts = dao.listArtifacts(tableUuid).toOption.get
      assert(artifacts.size == 3)
      assert(artifacts.map(_.indexType).toSet == IndexType.metadataTier.toSet)
      artifacts.foreach { artifact =>
        assert(artifact.artifactPath.startsWith(indexPrefix))
        assert(Files.exists(Path.of(artifact.artifactPath)))
        val bytes = Files.readAllBytes(Path.of(artifact.artifactPath))
        val decoded = SidecarCodec.decode(bytes).fold(error => fail(error.detail), identity)
        assert(decoded.identity.tableUuid == tableUuid)
        assert(decoded.identity.fieldId == FieldId(1))
        assert(SidecarCodec.crc32c(bytes) == artifact.artifactCrc32c)
      }

      // A second ingest over the same snapshot is a no-op: no new artifacts or sidecars.
      val second = ingester.ingest(info).fold(error => fail(error.detail), identity)
      assert(second.filesSkipped == 1)
      assert(second.filesIndexed == 0)
      assert(second.artifactsWritten == 0)
      assert(dao.listArtifacts(tableUuid).toOption.get.size == 3)
      assert(
        dao
          .readIngestState(tableUuid)
          .toOption
          .get
          .flatMap(_.lastSnapshotId)
          .contains(SnapshotId(1L))
      )

      // Adding a new index type over already-built files rewrites identical metadata-tier
      // sidecar locations and adds bloom artifacts without failing on existing locations.
      val bloomIngester = new IndexIngester(
        adapter,
        dao,
        IndexIngestConfig(
          indexTypes = IndexType.metadataTier :+ IndexType.BloomBlocks,
          fieldsOverride = Some(Vector(FieldId(1))),
          parallelism = 1,
          perFileTimeout = 30.seconds,
          indexPrefix = Some(indexPrefix)
        )
      )
      val upgraded = bloomIngester.ingest(info).fold(error => fail(error.detail), identity)
      assert(upgraded.filesIndexed == 1)
      assert(upgraded.filesFailed == 0)
      assert(upgraded.artifactsWritten == 4)
      assert(dao.listArtifacts(tableUuid).toOption.get.size == 4)

      // The fixture adapter's snapshot is unchanged; the ingester has no commit path.
      assert(adapter.currentSnapshotId == SnapshotId(1L))
    } finally {
      env.executeBound("DELETE FROM index_artifacts WHERE table_uuid = ?")(
        _.setObject(1, tableUuid.value)
      )
      env.executeBound("DELETE FROM index_ingest_state WHERE table_uuid = ?")(
        _.setObject(1, tableUuid.value)
      )
      Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete)
      env.close()
    }
  }

  test(
    "per-field bloom selection builds bloom only for selected fields and stays idempotent",
    IntegrationTag
  ) {
    val env = IntegrationEnv.open()
    val dir = Files.createTempDirectory("lakeindex-ingest-bloom-fields-it")
    val tableUuid = TableUuid.random()
    val tableName = s"t_${UUID.randomUUID().toString.take(8)}"
    val dataPath = dir.resolve("data-0.parquet")
    val indexPrefix = dir.resolve("indices").toString
    try {
      ParquetFixtures.writePlain(dataPath, rowsPerGroup = 2)
      val fileRecord = DataFileRecord(
        tableUuid = tableUuid,
        fileId = DataFileId(dataPath.toString),
        content = FileContent.Data,
        format = FileFormat.Parquet,
        sizeBytes = Files.size(dataPath),
        recordCount = ParquetFixtures.PlainRows.size.toLong,
        partitionSpecId = PartitionSpecId(0),
        partition = Map.empty,
        sequenceNumber = Some(1L),
        sortOrderId = Some(SortOrderId(0)),
        metrics = Map.empty
      )
      val snapshot = CurrentSnapshot(
        SnapshotRecord(
          tableUuid = tableUuid,
          snapshotId = SnapshotId(1L),
          parentId = None,
          sequenceNumber = Some(1L),
          schemaId = SchemaId(0),
          partitionSpecId = PartitionSpecId(0),
          sortOrderId = SortOrderId(0),
          timestampMillis = Instant.now().toEpochMilli,
          manifestListLocation = dir.resolve("snap-1.avro").toString,
          branch = Some("main"),
          tag = None
        ),
        FileMembership(Vector(fileRecord), Vector.empty, 0L, 0L)
      )
      val info = TableInfo(
        tableUuid = tableUuid,
        ref = TableRef("idx_itest", tableName),
        formatVersion = 2,
        location = dir.toString,
        currentSnapshotId = Some(SnapshotId(1L)),
        schemas = Vector(
          SchemaInfo(
            SchemaId(0),
            Vector(
              FieldInfo(FieldId(1), "id", "int", optional = true),
              FieldInfo(FieldId(2), "name", "string", optional = true)
            )
          )
        ),
        currentSchemaId = SchemaId(0),
        partitionSpecs = Vector(PartitionSpecInfo(PartitionSpecId(0), Vector.empty)),
        sortOrders = Vector(SortOrderInfo(SortOrderId(0), Vector.empty)),
        defaultSortOrderId = SortOrderId(0),
        snapshotIds = Vector(SnapshotId(1L)),
        branches = Map.empty,
        tags = Map.empty
      )
      val io = new LocalFileIO
      val adapter = new FixtureAdapter(info, Some(snapshot), io)
      val dao = new IndexRegistryDao(env.pool)
      val config = IndexIngestConfig(
        indexTypes = IndexType.metadataTier :+ IndexType.BloomBlocks,
        fieldsOverride = Some(Vector(FieldId(1), FieldId(2))),
        parallelism = 1,
        perFileTimeout = 30.seconds,
        indexPrefix = Some(indexPrefix),
        bloomFields = Some(Vector(FieldId(2)))
      )
      val ingester = new IndexIngester(adapter, dao, config)
      val first = ingester.ingest(info).fold(error => fail(error.detail), identity)
      assert(first.filesIndexed == 1)
      assert(first.filesFailed == 0)
      assert(first.artifactsWritten == 7)
      val artifacts = dao.listArtifacts(tableUuid).toOption.get
      assert(artifacts.size == 7)
      val field1Types = artifacts.filter(_.fieldId == FieldId(1)).map(_.indexType).toSet
      val field2Types = artifacts.filter(_.fieldId == FieldId(2)).map(_.indexType).toSet
      assert(field1Types == IndexType.metadataTier.toSet)
      assert(field2Types == (IndexType.metadataTier :+ IndexType.BloomBlocks).toSet)

      val second = ingester.ingest(info).fold(error => fail(error.detail), identity)
      assert(second.filesSkipped == 1)
      assert(second.artifactsWritten == 0)

      val invalid = new IndexIngester(
        adapter,
        dao,
        config.copy(bloomFields = Some(Vector(FieldId(99))))
      ).ingest(info)
      assert(invalid.left.exists(_.detail.contains("bloom fields")))
    } finally {
      env.executeBound("DELETE FROM index_artifacts WHERE table_uuid = ?")(
        _.setObject(1, tableUuid.value)
      )
      env.executeBound("DELETE FROM index_ingest_state WHERE table_uuid = ?")(
        _.setObject(1, tableUuid.value)
      )
      Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete)
      env.close()
    }
  }

  private final class FixtureAdapter(
      info: TableInfo,
      snapshot: Option[CurrentSnapshot],
      io: FileIO
  ) extends CatalogAdapter {
    def currentSnapshotId: SnapshotId = snapshot.get.snapshot.snapshotId
    override def listTables(namespace: String): Either[CatalogError, Vector[TableRef]] =
      Right(Vector(info.ref))
    override def loadTableInfo(ref: TableRef): Either[CatalogError, TableInfo] = Right(info)
    override def loadSnapshotRecords(
        info: TableInfo,
        snapshotIds: Set[SnapshotId]
    ): Either[CatalogError, SnapshotRecordBatch] =
      Right(SnapshotRecordBatch(Vector.empty, 0L))
    override def loadCurrentSnapshot(
        info: TableInfo
    ): Either[CatalogError, Option[CurrentSnapshot]] = Right(snapshot)
    override def tableIO(info: TableInfo): Either[CatalogError, FileIO] = Right(io)
    override def loadSnapshotMembership(
        info: TableInfo,
        snapshotId: SnapshotId
    ): Either[CatalogError, Option[FileMembership]] =
      Right(snapshot.filter(_.snapshot.snapshotId == snapshotId).map(_.membership))
    override def close(): Unit = ()
  }

  private final class LocalFileIO extends FileIO {
    override def newInputFile(path: String): InputFile = new LocalInput(path)
    override def newOutputFile(path: String): OutputFile = new LocalOutput(path)
    override def deleteFile(path: String): Unit = {
      Files.deleteIfExists(Path.of(path))
      ()
    }
    override def initialize(properties: java.util.Map[String, String]): Unit = ()
    override def close(): Unit = ()
  }

  private final class LocalInput(path: String) extends InputFile {
    private val file = new File(path)
    override def getLength: Long = file.length()
    override def newStream(): SeekableInputStream = new LocalStream(file)
    override def location(): String = path
    override def exists(): Boolean = file.exists()
  }

  private final class LocalStream(file: File) extends SeekableInputStream {
    private val random = new RandomAccessFile(file, "r")
    override def getPos: Long = random.getFilePointer
    override def seek(position: Long): Unit = random.seek(position)
    override def read(): Int = random.read()
    override def read(bytes: Array[Byte], offset: Int, length: Int): Int =
      random.read(bytes, offset, length)
    override def close(): Unit = random.close()
  }

  private final class LocalOutput(path: String) extends OutputFile {
    override def create(): PositionOutputStream = open()
    override def createOrOverwrite(): PositionOutputStream = open()
    override def location(): String = path
    override def toInputFile(): InputFile = new LocalInput(path)

    private def open(): PositionOutputStream = {
      val target = Path.of(path)
      Option(target.getParent).foreach(parent => Files.createDirectories(parent))
      val out = Files.newOutputStream(target)
      new PositionOutputStream {
        private var position = 0L
        override def getPos: Long = position
        override def write(value: Int): Unit = {
          out.write(value)
          position += 1L
        }
        override def write(bytes: Array[Byte], offset: Int, length: Int): Unit = {
          out.write(bytes, offset, length)
          position += length.toLong
        }
        override def flush(): Unit = out.flush()
        override def close(): Unit = out.close()
      }
    }
  }
}
