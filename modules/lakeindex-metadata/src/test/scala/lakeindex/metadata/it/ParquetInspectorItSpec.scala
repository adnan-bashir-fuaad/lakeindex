// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.it

import java.nio.ByteBuffer

import org.apache.iceberg.aws.s3.S3FileIO
import org.apache.iceberg.io.{
  InputFile => IcebergInputFile,
  SeekableInputStream => IcebergSeekableInputStream
}
import org.apache.parquet.io.{
  InputFile => ParquetInputFile,
  SeekableInputStream => ParquetSeekableInputStream
}
import org.scalatest.funsuite.AnyFunSuite

import lakeindex.catalog.{S3CredentialMode, S3Settings}
import lakeindex.model.{DataFileId, FieldId, TableUuid}
import lakeindex.parquet.{CachedParquetInspector, ParquetInspection, ParquetOracle}

/** Phase 3 exit gate: sampled seeded files, independent oracle and cache reuse. */
final class ParquetInspectorItSpec extends AnyFunSuite {

  test("sampled seeded files match the oracle and reuse the cache", IntegrationTag) {
    val env = IntegrationEnv.open()
    val fileIo = s3FileIO(IntegrationEnv.environment(), env.config.polaris.s3)
    val inspector = new CachedParquetInspector()
    try {
      val samples = Vector(
        ("lineitem", Vector("l_shipdate")),
        ("orders", Vector("o_orderdate")),
        ("customer", Vector("c_custkey"))
      )

      var compared = 0
      samples.foreach { case (table, filterColumns) =>
        val info = env.loadTableInfo("bench_base", table)
        val paths = sampledFiles(env, info, count = 3)
        assert(paths.nonEmpty, s"no data files found for bench_base.$table")

        paths.foreach { path =>
          val fileId = DataFileId(path)
          val input = new IcebergParquetInputFile(fileIo.newInputFile(path))

          val first = inspect(inspector, input, info.tableUuid, fileId)
          assert(!first.cacheHit, s"first inspection of $path unexpectedly hit the cache")
          val inspection = first.inspection
          assert(inspection.unmappedColumns.isEmpty, s"unmapped columns in $path")
          assert(inspection.issues.isEmpty, s"inspection issues for $path: ${inspection.issues}")

          val second = inspect(inspector, input, info.tableUuid, fileId)
          assert(second.cacheHit, s"repeated inspection of $path did not hit the cache")
          assert(second.inspection eq inspection)

          assertMatchesOracle(input, inspection)
          filterColumns.foreach(name => assertUsableFilterColumn(info, inspection, name))
          compared += 1
        }
      }

      assert(compared >= 6)
    } finally {
      fileIo.close()
      env.close()
    }
  }

  private def inspect(
      inspector: CachedParquetInspector,
      input: ParquetInputFile,
      tableUuid: TableUuid,
      fileId: DataFileId
  ) = inspector.inspect(input, tableUuid, fileId) match {
    case Right(value) => value
    case Left(error) =>
      fail(s"inspection failed for ${fileId.value}: ${error.operation}: ${error.detail}")
  }

  private def sampledFiles(
      env: IntegrationEnv,
      info: lakeindex.catalog.TableInfo,
      count: Int
  ): Vector[String] =
    env.adapter.loadCurrentSnapshot(info) match {
      case Left(error) => fail(s"loadCurrentSnapshot failed: ${error.operation}: ${error.detail}")
      case Right(None) => fail(s"table ${info.ref.qualified} has no current snapshot")
      case Right(Some(snapshot)) =>
        val paths = snapshot.membership.dataFiles.map(_.path).distinct.sorted
        if (paths.size <= count) paths
        else if (count <= 1) Vector(paths(paths.size / 2))
        else
          (0 until count)
            .map(index => paths((index.toLong * (paths.size - 1) / (count - 1)).toInt))
            .distinct
            .toVector
    }

  private def assertMatchesOracle(
      input: ParquetInputFile,
      inspection: ParquetInspection
  ): Unit = {
    val oracle = ParquetOracle.read(input, inspection.key.fileId) match {
      case Right(value) => value
      case Left(error)  => fail(s"oracle failed: ${error.operation}: ${error.detail}")
    }
    val oracleChunks = ParquetOracle.chunks(oracle.footer)
    val inspectorChunks = inspection.columnChunks

    assert(oracle.footer.getVersion == inspection.footer.version)
    assert(oracle.footer.getNum_rows == inspection.footer.numRows)
    assert(Option(oracle.footer.getCreated_by) == inspection.footer.createdBy)
    assert(oracleChunks.size == inspectorChunks.size)

    oracleChunks.zip(inspectorChunks).foreach { case (expected, actual) =>
      assert(expected.path == actual.path)
      assert(expected.physicalType == actual.physicalType)
      assert(expected.codec == actual.codec)
      assert(expected.encodings == actual.encodings)
      assert(expected.numValues == actual.numValues)
      assert(expected.compressedBytes == actual.totalCompressedBytes)
      assert(expected.uncompressedBytes == actual.totalUncompressedBytes)
      assert(expected.dataPageOffset == actual.dataPageOffset)
      assert(expected.dictionaryPageOffset == actual.dictionaryPageOffset)
      assert(
        expected.pageIndex.columnIndex ==
          actual.pageIndex.columnIndex.map(range => (range.offset, range.length))
      )
      assert(
        expected.pageIndex.offsetIndex ==
          actual.pageIndex.offsetIndex.map(range => (range.offset, range.length))
      )

      (expected.statistics, actual.statistics) match {
        case (None, None) => ()
        case (Some(oracleStats), Some(actualStats)) =>
          assert(oracleStats.nullCount == actualStats.nullCount)
          assert(oracleStats.distinctCount == actualStats.distinctCount)
          assert(oracleStats.nanCount == actualStats.nanCount)
          assert(oracleStats.minValue == actualStats.lower.map(_.rawBytes))
          assert(oracleStats.maxValue == actualStats.upper.map(_.rawBytes))
        case (oracleStats, actualStats) =>
          fail(s"statistics presence differs: oracle=$oracleStats inspector=$actualStats")
      }
    }
  }

  private def assertUsableFilterColumn(
      info: lakeindex.catalog.TableInfo,
      inspection: ParquetInspection,
      name: String
  ): Unit = {
    val fieldId: FieldId = info.schemas
      .find(_.schemaId == info.currentSchemaId)
      .flatMap(_.fields.find(_.name == name))
      .map(_.fieldId)
      .getOrElse(fail(s"field $name is missing from ${info.ref.qualified}"))

    assert(
      inspection.schemaLeaves.exists(_.fieldId.contains(fieldId)),
      s"field $name (id ${fieldId.value}) is not present in the Parquet schema"
    )
    val locality = inspection.fieldLocality.find(_.fieldId == fieldId)
    assert(
      locality.exists(_.usableRanges > 0),
      s"field $name (id ${fieldId.value}) has no usable row-group bounds"
    )
  }

  private def s3FileIO(environment: Map[String, String], settings: S3Settings): S3FileIO = {
    val properties = new java.util.HashMap[String, String]()
    properties.put(
      "s3.endpoint",
      settings.endpoint.getOrElse(
        environment.getOrElse("S3_HOST_ENDPOINT", "http://localhost:9000")
      )
    )
    properties.put("s3.path-style-access", settings.pathStyleAccess.toString)
    settings.region
      .orElse(environment.get("S3_REGION"))
      .foreach(region => properties.put("client.region", region))

    val staticCredentials = settings.credentialMode match {
      case S3CredentialMode.Static(accessKeyId, secretAccessKey) =>
        Some(accessKeyId -> secretAccessKey)
      case S3CredentialMode.Vended => None
    }
    // Vended credentials are table-scoped and the catalog adapter does not expose its FileIO.
    // The local RustFS keys are the documented fallback for direct test reads (PLAN D14).
    val credentials = staticCredentials
      .orElse {
        for {
          accessKeyId <- environment.get("RUSTFS_ACCESS_KEY")
          secretAccessKey <- environment.get("RUSTFS_SECRET_KEY")
        } yield accessKeyId -> secretAccessKey
      }
      .getOrElse(fail("no S3 credentials available for the Phase 3 exit gate"))

    properties.put("s3.access-key-id", credentials._1)
    properties.put("s3.secret-access-key", credentials._2)

    val fileIo = new S3FileIO()
    fileIo.initialize(properties)
    fileIo
  }

  /** Adapt Iceberg's range reader to the Parquet `InputFile` the inspector consumes. */
  private final class IcebergParquetInputFile(delegate: IcebergInputFile) extends ParquetInputFile {

    override def getLength: Long = delegate.getLength

    override def newStream(): ParquetSeekableInputStream = new ParquetSeekableInputStream {
      private val stream: IcebergSeekableInputStream = delegate.newStream()

      override def getPos: Long = stream.getPos

      override def seek(position: Long): Unit = stream.seek(position)

      override def readFully(bytes: Array[Byte]): Unit = readFully(bytes, 0, bytes.length)

      override def readFully(bytes: Array[Byte], offset: Int, length: Int): Unit = {
        var read = 0
        while (read < length) {
          val next = stream.read(bytes, offset + read, length - read)
          if (next < 0) throw new java.io.EOFException(s"expected $length bytes, got $read")
          read += next
        }
      }

      override def read(): Int = stream.read()

      override def read(bytes: Array[Byte], offset: Int, length: Int): Int =
        stream.read(bytes, offset, length)

      override def read(buffer: ByteBuffer): Int =
        if (!buffer.hasRemaining) 0
        else {
          val scratch = new Array[Byte](math.min(buffer.remaining(), 8192))
          val read = stream.read(scratch, 0, scratch.length)
          if (read > 0) buffer.put(scratch, 0, read)
          read
        }

      override def readFully(buffer: ByteBuffer): Unit = {
        val scratch = new Array[Byte](buffer.remaining())
        readFully(scratch, 0, scratch.length)
        buffer.put(scratch)
      }

      override def close(): Unit = stream.close()
    }
  }
}
