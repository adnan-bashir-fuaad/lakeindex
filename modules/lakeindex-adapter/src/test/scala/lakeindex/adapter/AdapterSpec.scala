// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.adapter

import java.io.{File, RandomAccessFile}
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import org.apache.iceberg.io.{FileIO, InputFile, OutputFile, SeekableInputStream}
import org.apache.parquet.column.ParquetProperties
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.ParquetFileWriter
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType, Types}
import org.scalatest.funsuite.AnyFunSuite

import lakeindex.index._
import lakeindex.model.FieldId

final class AdapterSpec extends AnyFunSuite {

  private val KeyField = FieldId(1)
  private val PayloadField = FieldId(2)

  test("protocol parser accepts requests and lookup responses") {
    val request = AdapterProtocol
      .parseRequest(
        """{"table":"ns.tbl","snapshotId":7,"predicate":{"fieldId":1,"op":"eq","literal":{"type":"int","value":5}},"fields":[1,2]}"""
          .getBytes(StandardCharsets.UTF_8)
      )
      .fold(error => fail(error), identity)
    assert(request.table.qualified == "ns.tbl")
    assert(request.snapshotId.value == 7L)
    assert(request.fields == Vector(KeyField, PayloadField))
    assert(
      request.expression == LookupExpr.Cmp(
        Comparison(KeyField, ComparisonOp.Eq, Literal.IntLit(5))
      )
    )
    val response = AdapterProtocol
      .parseResponse(
        """{"protocolVersion":1,"coverage":{"totalFiles":2,"indexedFiles":2,"fallbackFiles":0,"prunedFiles":1,"complete":true},"candidates":[{"file":"a.parquet","fileSizeBytes":10,"fallback":false,"rowRanges":[{"startRow":4,"rowCount":8}]}],"truncated":false}"""
          .getBytes(StandardCharsets.UTF_8)
      )
      .fold(error => fail(error), identity)
    assert(response.coverage.prunedFiles == 1)
    assert(response.candidates.head.rowRanges == Vector(RowRange(4L, 8L)))
    assert(!response.truncated)
  }

  test("row-range filtered scan reads only candidate pages and matches full scan digest") {
    val dir = Files.createTempDirectory("lakeindex-adapter-scan")
    val path = dir.resolve("fixture.parquet")
    try {
      writeFixture(path)
      val io = new LocalFileIo
      val expression =
        LookupExpr.Cmp(Comparison(KeyField, ComparisonOp.Eq, Literal.IntLit(20)))
      val projection = Vector(KeyField, PayloadField)
      val full = ParquetRangeScanner
        .scan(
          io,
          Vector(ScanFile(path.toString, Vector(RowRange(0L, 32L)))),
          expression,
          projection
        )
        .fold(error => fail(error), identity)
      val filtered = ParquetRangeScanner
        .scan(
          io,
          Vector(ScanFile(path.toString, Vector(RowRange(16L, 8L)))),
          expression,
          projection
        )
        .fold(error => fail(error), identity)
      assert(full.metrics.rowsMatched == 1L)
      assert(filtered.metrics.rowsMatched == 1L)
      assert(full.digest == filtered.digest)
      assert(filtered.metrics.rowsDecoded <= 8L)
      assert(filtered.metrics.bytesFetched < full.metrics.bytesFetched)
    } finally {
      Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete)
    }
  }

  private def schema: MessageType =
    Types
      .buildMessage()
      .optional(PrimitiveTypeName.INT32)
      .id(KeyField.value)
      .named("key")
      .optional(PrimitiveTypeName.BINARY)
      .as(LogicalTypeAnnotation.stringType())
      .id(PayloadField.value)
      .named("payload")
      .named("adapter_fixture")

  private def writeFixture(path: java.nio.file.Path): Unit = {
    val fileSchema = schema
    val factory = new SimpleGroupFactory(fileSchema)
    val writer = ExampleParquetWriter
      .builder(new LocalOutputFile(path))
      .withConf(new PlainParquetConfiguration())
      .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
      .withType(fileSchema)
      .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
      .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
      .withRowGroupRowCountLimit(32)
      .withPageRowCountLimit(8)
      .withMinRowCountForPageSizeCheck(8)
      .withDictionaryEncoding(false)
      .build()
    try {
      (0 until 32).foreach { key =>
        val group = factory.newGroup()
        group.append("key", key)
        group.append("payload", s"payload-$key-${"x" * 120}")
        writer.write(group)
      }
    } finally writer.close()
  }

  private final class LocalFileIo extends FileIO {
    override def newInputFile(path: String): InputFile = new LocalInput(path)
    override def newOutputFile(path: String): OutputFile =
      throw new UnsupportedOperationException("read-only test FileIO")
    override def deleteFile(path: String): Unit =
      throw new UnsupportedOperationException("read-only test FileIO")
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
}
