// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import java.nio.file.{Files, Path}

import org.apache.parquet.column.ParquetProperties
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.ParquetFileWriter
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType, Types}

/** First-party Parquet fixtures for the sidecar index tests (known values and page geometry). */
object IndexFixtures {

  final case class Row(
      day: Option[Int],
      amount: Option[Double],
      name: Option[String],
      flag: Option[Boolean]
  )

  val DayField: Int = 1
  val AmountField: Int = 2
  val NameField: Int = 3
  val FlagField: Int = 4

  def schema: MessageType =
    Types
      .buildMessage()
      .optional(PrimitiveTypeName.INT32)
      .id(DayField)
      .named("day")
      .optional(PrimitiveTypeName.DOUBLE)
      .id(AmountField)
      .named("amount")
      .optional(PrimitiveTypeName.BINARY)
      .as(LogicalTypeAnnotation.stringType())
      .id(NameField)
      .named("name")
      .optional(PrimitiveTypeName.BOOLEAN)
      .id(FlagField)
      .named("flag")
      .named("index_fixture")

  def standardRows(count: Int = 32): Vector[Row] =
    (0 until count).toVector.map { index =>
      Row(
        day = Some(index),
        amount = Some((index % 8).toDouble),
        name = Some(s"n${index % 4}"),
        flag = Some(index % 2 == 0)
      )
    }

  def write(
      path: Path,
      rows: Vector[Row],
      rowsPerGroup: Int,
      rowsPerPage: Int,
      dictionaryEncoding: Boolean = false
  ): Unit = {
    val fileSchema = schema
    val factory = new SimpleGroupFactory(fileSchema)
    val writer = ExampleParquetWriter
      .builder(new LocalOutputFile(path))
      .withConf(new PlainParquetConfiguration())
      .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
      .withType(fileSchema)
      .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
      .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
      .withRowGroupRowCountLimit(rowsPerGroup)
      .withPageRowCountLimit(rowsPerPage)
      .withMinRowCountForPageSizeCheck(rowsPerPage)
      .withDictionaryEncoding(dictionaryEncoding)
      .build()
    try {
      rows.foreach { row =>
        val group: Group = factory.newGroup()
        row.day.foreach(value => group.append("day", value))
        row.amount.foreach(value => group.append("amount", value))
        row.name.foreach(value => group.append("name", value))
        row.flag.foreach(value => group.append("flag", value))
        writer.write(group)
      }
    } finally writer.close()
  }

  def tempDir(prefix: String): Path = Files.createTempDirectory(prefix)
}
