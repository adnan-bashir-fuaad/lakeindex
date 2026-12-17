// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research

import java.io.{File, RandomAccessFile}

import org.apache.iceberg.io.{FileIO, InputFile, OutputFile, SeekableInputStream}
import org.apache.parquet.column.ParquetProperties
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.ParquetFileWriter
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.{MessageType, Types}

/** Read-only local FileIO used by fixture tests (no catalog, no object store). */
final class LocalFileIo extends FileIO {
  override def newInputFile(path: String): InputFile = new LocalInput(path)
  override def newOutputFile(path: String): OutputFile =
    throw new UnsupportedOperationException("LocalFileIo is read-only")
  override def deleteFile(path: String): Unit =
    throw new UnsupportedOperationException("LocalFileIo is read-only")
  override def initialize(properties: java.util.Map[String, String]): Unit = ()
  override def close(): Unit = ()
}

private final class LocalInput(path: String) extends InputFile {
  private val file = new File(path)
  override def getLength: Long = file.length()
  override def newStream(): SeekableInputStream = new RandomAccessFileStream(file)
  override def location(): String = path
  override def exists(): Boolean = file.exists()
}

private final class RandomAccessFileStream(file: File) extends SeekableInputStream {
  private val raf = new RandomAccessFile(file, "r")
  override def getPos: Long = raf.getFilePointer
  override def seek(position: Long): Unit = raf.seek(position)
  override def read(): Int = raf.read()
  override def read(bytes: Array[Byte], offset: Int, length: Int): Int =
    raf.read(bytes, offset, length)
  override def close(): Unit = raf.close()
}

/** Fixture Parquet files with known page geometry and statistics.
  *
  * Defaults: one optional INT32 column `d` (field id 1, dates as epoch days) and optionally an
  * optional DOUBLE column `v` (field id 2).
  */
object ResearchFixtures {

  val DayField: Int = 1
  val ValueField: Int = 2

  def datesSchema: MessageType =
    Types
      .buildMessage()
      .optional(PrimitiveTypeName.INT32)
      .id(DayField)
      .named("d")
      .named("dates")

  def datesAndValuesSchema: MessageType =
    Types
      .buildMessage()
      .optional(PrimitiveTypeName.INT32)
      .id(DayField)
      .named("d")
      .optional(PrimitiveTypeName.DOUBLE)
      .id(ValueField)
      .named("v")
      .named("dates_values")

  def writeDates(
      path: String,
      days: Vector[Option[Int]],
      rowsPerGroup: Int,
      rowsPerPage: Int
  ): Unit = {
    val schema = datesSchema
    val factory = new SimpleGroupFactory(schema)
    val writer = ExampleParquetWriter
      .builder(new LocalOutputFile(new File(path).toPath))
      .withConf(new PlainParquetConfiguration())
      .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
      .withType(schema)
      .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
      .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
      .withRowGroupRowCountLimit(rowsPerGroup)
      .withPageRowCountLimit(rowsPerPage)
      .withMinRowCountForPageSizeCheck(rowsPerPage)
      .withDictionaryEncoding(false)
      .build()
    try {
      days.foreach { day =>
        val group = factory.newGroup()
        day.foreach(value => group.append("d", value))
        writer.write(group)
      }
    } finally writer.close()
  }

  def writeDatesAndValues(
      path: String,
      rows: Vector[(Option[Int], Option[Double])],
      rowsPerGroup: Int,
      rowsPerPage: Int
  ): Unit = {
    val schema = datesAndValuesSchema
    val factory = new SimpleGroupFactory(schema)
    val writer = ExampleParquetWriter
      .builder(new LocalOutputFile(new File(path).toPath))
      .withConf(new PlainParquetConfiguration())
      .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
      .withType(schema)
      .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
      .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
      .withRowGroupRowCountLimit(rowsPerGroup)
      .withPageRowCountLimit(rowsPerPage)
      .withMinRowCountForPageSizeCheck(rowsPerPage)
      .withDictionaryEncoding(false)
      .build()
    try {
      rows.foreach { case (day, value) =>
        val group: Group = factory.newGroup()
        day.foreach(d => group.append("d", d))
        value.foreach(v => group.append("v", v))
        writer.write(group)
      }
    } finally writer.close()
  }
}
