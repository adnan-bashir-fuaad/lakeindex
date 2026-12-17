// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import java.io.ByteArrayOutputStream
import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters._

import org.apache.parquet.column.ParquetProperties
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.format.{ColumnChunk, FileMetaData, Util}
import org.apache.parquet.hadoop.ParquetFileWriter
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType, Types}

import lakeindex.model.DataFileId

/** Fixtures written with parquet-mr; known values make statistics assertions explicit. */
object ParquetFixtures {

  final case class PlainRow(
      id: Int,
      name: Option[String],
      amount: Option[Double],
      flag: Option[Boolean],
      eventTime: Option[Long],
      price: Option[Long],
      unmapped: Int,
      noStats: Int
  )

  val PlainRows: Vector[PlainRow] = Vector(
    PlainRow(1, Some("alpha"), Some(10.5d), Some(true), Some(1000L), Some(12345L), 7, 1),
    PlainRow(2, Some("bravo"), Some(20.25d), Some(false), Some(2000L), Some(23456L), 8, 2),
    PlainRow(3, None, None, None, Some(3000L), Some(34567L), 9, 3),
    PlainRow(4, Some("delta"), Some(40.0d), Some(true), Some(4000L), Some(45678L), 10, 4),
    PlainRow(5, Some("echo"), Some(50.75d), Some(false), Some(5000L), Some(56789L), 11, 5),
    PlainRow(6, Some("foxtrot"), Some(60.0d), Some(true), Some(6000L), Some(67890L), 12, 6)
  )

  def plainSchema: MessageType =
    Types
      .buildMessage()
      .optional(PrimitiveTypeName.INT32)
      .id(1)
      .named("id")
      .optional(PrimitiveTypeName.BINARY)
      .as(LogicalTypeAnnotation.stringType())
      .id(2)
      .named("name")
      .optional(PrimitiveTypeName.DOUBLE)
      .id(3)
      .named("amount")
      .optional(PrimitiveTypeName.BOOLEAN)
      .id(4)
      .named("flag")
      .optional(PrimitiveTypeName.INT64)
      .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
      .id(5)
      .named("event_time")
      .optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
      .length(9)
      .as(LogicalTypeAnnotation.decimalType(2, 18))
      .id(6)
      .named("price")
      .optional(PrimitiveTypeName.INT32)
      .named("unmapped")
      .optional(PrimitiveTypeName.INT32)
      .id(8)
      .named("no_stats")
      .named("plain")

  def writePlain(path: Path, rows: Vector[PlainRow] = PlainRows, rowsPerGroup: Int = 2): Unit = {
    val schema = plainSchema
    val factory = new SimpleGroupFactory(schema)
    val writer = ExampleParquetWriter
      .builder(new LocalOutputFile(path))
      .withConf(new PlainParquetConfiguration())
      .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
      .withType(schema)
      .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
      .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
      .withRowGroupRowCountLimit(rowsPerGroup)
      .withStatisticsEnabled("no_stats", false)
      .build()
    try {
      rows.foreach { row =>
        val group = factory.newGroup()
        group.append("id", row.id)
        row.name.foreach(value => group.append("name", value))
        row.amount.foreach(value => group.append("amount", value))
        row.flag.foreach(value => group.append("flag", value))
        row.eventTime.foreach(value => group.append("event_time", value))
        row.price.foreach(value =>
          group.append("price", Binary.fromConstantByteArray(decimalBytes(value, 9)))
        )
        group.append("unmapped", row.unmapped)
        group.append("no_stats", row.noStats)
        writer.write(group)
      }
    } finally writer.close()
  }

  def writeIds(path: Path, values: Vector[Int], rowsPerGroup: Int = 2): Unit = {
    val schema = Types
      .buildMessage()
      .optional(PrimitiveTypeName.INT32)
      .id(1)
      .named("id")
      .named("ids")
    val factory = new SimpleGroupFactory(schema)
    val writer = ExampleParquetWriter
      .builder(new LocalOutputFile(path))
      .withConf(new PlainParquetConfiguration())
      .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
      .withType(schema)
      .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
      .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
      .withRowGroupRowCountLimit(rowsPerGroup)
      .build()
    try {
      values.foreach { value =>
        val group: Group = factory.newGroup()
        group.append("id", value)
        writer.write(group)
      }
    } finally writer.close()
  }

  def writeTruncatedNames(path: Path): Unit = {
    val schema = Types
      .buildMessage()
      .optional(PrimitiveTypeName.BINARY)
      .as(LogicalTypeAnnotation.stringType())
      .id(1)
      .named("name")
      .optional(PrimitiveTypeName.INT32)
      .id(2)
      .named("id")
      .named("truncated")
    val factory = new SimpleGroupFactory(schema)
    val writer = ExampleParquetWriter
      .builder(new LocalOutputFile(path))
      .withConf(new PlainParquetConfiguration())
      .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
      .withType(schema)
      .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
      .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
      .withRowGroupRowCountLimit(2)
      .withStatisticsTruncateLength(4)
      .build()
    try {
      Vector("alpha", "bravo", "charlie", "delta").zipWithIndex.foreach { case (name, index) =>
        val group = factory.newGroup()
        group.append("name", name)
        group.append("id", index + 1)
        writer.write(group)
      }
    } finally writer.close()
  }

  def writeWithoutStatistics(path: Path): Unit = {
    val schema = Types
      .buildMessage()
      .optional(PrimitiveTypeName.INT32)
      .id(1)
      .named("id")
      .optional(PrimitiveTypeName.DOUBLE)
      .id(2)
      .named("value")
      .named("no_statistics")
    val factory = new SimpleGroupFactory(schema)
    val writer = ExampleParquetWriter
      .builder(new LocalOutputFile(path))
      .withConf(new PlainParquetConfiguration())
      .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
      .withType(schema)
      .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
      .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
      .withRowGroupRowCountLimit(2)
      .withStatisticsEnabled(false)
      .build()
    try {
      (1 to 4).foreach { value =>
        val group = factory.newGroup()
        group.append("id", value)
        group.append("value", value.toDouble)
        writer.write(group)
      }
    } finally writer.close()
  }

  /** A statistics struct that exists but has only a null count: no bounds at all. */
  def writeAllNull(path: Path): Unit = {
    val schema = Types
      .buildMessage()
      .optional(PrimitiveTypeName.INT32)
      .id(1)
      .named("id")
      .optional(PrimitiveTypeName.INT32)
      .id(2)
      .named("always_null")
      .named("all_null")
    val factory = new SimpleGroupFactory(schema)
    val writer = ExampleParquetWriter
      .builder(new LocalOutputFile(path))
      .withConf(new PlainParquetConfiguration())
      .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
      .withType(schema)
      .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
      .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
      .withRowGroupRowCountLimit(2)
      .build()
    try {
      (1 to 4).foreach { value =>
        val group = factory.newGroup()
        group.append("id", value)
        writer.write(group)
      }
    } finally writer.close()
  }

  def writeNested(path: Path): Unit = {
    val schema = Types
      .buildMessage()
      .optionalGroup()
      .optional(PrimitiveTypeName.INT32)
      .id(11)
      .named("zip")
      .named("address")
      .optional(PrimitiveTypeName.INT32)
      .id(12)
      .named("id")
      .named("nested")
    val factory = new SimpleGroupFactory(schema)
    val writer = ExampleParquetWriter
      .builder(new LocalOutputFile(path))
      .withConf(new PlainParquetConfiguration())
      .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
      .withType(schema)
      .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
      .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
      .withRowGroupRowCountLimit(2)
      .build()
    try {
      (1 to 4).foreach { value =>
        val group = factory.newGroup()
        group.append("id", value)
        val address = group.addGroup("address")
        address.append("zip", 10000 + value)
        writer.write(group)
      }
    } finally writer.close()
  }

  /** Rewrite the footer with a mutation; useful for removing or corrupting page-index references.
    */
  def rewriteFooter(source: Path, target: Path)(mutate: FileMetaData => Unit): Unit = {
    val original = Files.readAllBytes(source)
    val fileId = DataFileId(source.toString)
    val oracle = ParquetOracle
      .read(new ByteArrayInputFile(original), fileId)
      .fold(
        error => throw new IllegalStateException(s"${error.operation}: ${error.detail}"),
        identity
      )
    mutate(oracle.footer)
    val output = new ByteArrayOutputStream()
    Util.writeFileMetaData(oracle.footer, output)
    val footer = output.toByteArray
    val rebuilt = ParquetTestSupport.replaceFooter(original, oracle.footerStartOffset, footer)
    Files.write(target, rebuilt)
  }

  def withoutPageIndex(footer: FileMetaData): Unit =
    allChunks(footer).foreach { chunk =>
      chunk.unsetColumn_index_offset()
      chunk.unsetColumn_index_length()
      chunk.unsetOffset_index_offset()
      chunk.unsetOffset_index_length()
    }

  def corruptPageIndex(footer: FileMetaData, offset: Long, length: Int): Unit =
    allChunks(footer).foreach { chunk =>
      chunk.setColumn_index_offset(offset)
      chunk.setColumn_index_length(length)
      chunk.setOffset_index_offset(offset)
      chunk.setOffset_index_length(length)
    }

  def allChunks(footer: FileMetaData): Vector[ColumnChunk] =
    Option(footer.getRow_groups)
      .map(_.asScala.toVector)
      .getOrElse(Vector.empty)
      .flatMap(rowGroup =>
        Option(rowGroup.getColumns).map(_.asScala.toVector).getOrElse(Vector.empty)
      )

  /** Big-endian two's complement, sign-extended to `length` bytes. */
  def decimalBytes(unscaled: Long, length: Int): Array[Byte] = {
    val source = java.math.BigInteger.valueOf(unscaled).toByteArray
    require(source.length <= length, s"decimal $unscaled does not fit in $length bytes")
    val padded = new Array[Byte](length)
    java.util.Arrays.fill(padded, if (unscaled < 0L) 0xff.toByte else 0x00.toByte)
    System.arraycopy(source, 0, padded, length - source.length, source.length)
    padded
  }

}
