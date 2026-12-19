// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.parquet.ParquetReadOptions
import org.apache.parquet.column.ColumnDescriptor
import org.apache.parquet.column.impl.ColumnReadStoreImpl
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.ColumnPath
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName

import lakeindex.model.FieldId
import lakeindex.parquet.RangeValue

/** Reads every value of one top-level primitive field in row order, for bloom sidecar construction
  * (the only ingest tier that reads data pages). Failures are typed; a failed read means no bloom
  * artifact, so lookups keep the block.
  */
object ParquetValueReader {

  final case class ReadResult(values: Vector[Option[RangeValue]], dataBytesRead: Long)

  private val readOptions: ParquetReadOptions = ParquetReadOptions
    .builder()
    .useStatsFilter(false)
    .useDictionaryFilter(false)
    .useBloomFilter(false)
    .useRecordFilter(false)
    .useColumnIndexFilter(false)
    .build()

  def readAll(
      input: org.apache.parquet.io.InputFile,
      fieldId: FieldId
  ): Either[IndexError, ReadResult] =
    try {
      val reader = ParquetFileReader.open(input, readOptions)
      try readWith(reader, fieldId)
      finally reader.close()
    } catch {
      case NonFatal(error) =>
        Left(
          IndexError.IoFailure(
            s"read column values for field ${fieldId.value}",
            Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)
          )
        )
    }

  private def readWith(
      reader: ParquetFileReader,
      fieldId: FieldId
  ): Either[IndexError, ReadResult] = {
    val footer = reader.getFooter
    val schema = footer.getFileMetaData.getSchema
    val createdBy = Option(footer.getFileMetaData.getCreatedBy).getOrElse("")
    val columns = FileColumns.from(schema)
    columns.descriptor(fieldId) match {
      case None => Left(IndexError.MissingField(fieldId))
      case Some(descriptor) =>
        val path = ColumnPath.get(descriptor.getPath: _*)
        reader.setRequestedSchema(Vector(descriptor).asJava)
        val blocks = reader.getRowGroups.asScala.toVector
        val dataBytes = blocks
          .flatMap(_.getColumns.asScala.find(_.getPath == path))
          .map(_.getTotalSize)
          .sum
        val builder = Vector.newBuilder[Option[RangeValue]]
        var failure: Option[IndexError] = None
        var blockIndex = 0
        while (blockIndex < blocks.length && failure.isEmpty) {
          val store = reader.readRowGroup(blockIndex)
          if (store == null) {
            failure = Some(
              IndexError.IoFailure("read row group", s"row group $blockIndex returned null")
            )
          } else {
            try {
              readStore(store, schema, createdBy, descriptor, builder) match {
                case Left(error) => failure = Some(error)
                case Right(())   => ()
              }
            } finally store.close()
          }
          blockIndex += 1
        }
        failure match {
          case Some(error) => Left(error)
          case None        => Right(ReadResult(builder.result(), dataBytes))
        }
    }
  }

  private def readStore(
      store: org.apache.parquet.column.page.PageReadStore,
      schema: org.apache.parquet.schema.MessageType,
      createdBy: String,
      descriptor: ColumnDescriptor,
      builder: scala.collection.mutable.Builder[Option[RangeValue], Vector[Option[RangeValue]]]
  ): Either[IndexError, Unit] = {
    val rows = store.getRowCount
    if (rows <= 0L) return Right(())
    val readStore = new ColumnReadStoreImpl(
      store,
      new GroupRecordConverter(schema).getRootConverter(),
      schema,
      createdBy
    )
    val columnReader = readStore.getColumnReader(descriptor)
    val maxDefinition = descriptor.getMaxDefinitionLevel
    val physical = descriptor.getPrimitiveType.getPrimitiveTypeName
    var row = 0L
    while (row < rows) {
      val value: Option[RangeValue] =
        if (columnReader.getCurrentDefinitionLevel == maxDefinition) {
          physical match {
            case PrimitiveTypeName.INT32 =>
              Some(RangeValue.SignedIntegral(columnReader.getInteger.toLong))
            case PrimitiveTypeName.INT64 =>
              Some(RangeValue.SignedIntegral(columnReader.getLong))
            case PrimitiveTypeName.DOUBLE =>
              Some(RangeValue.Floating(columnReader.getDouble))
            case PrimitiveTypeName.FLOAT =>
              Some(RangeValue.Floating(columnReader.getFloat.toDouble))
            case PrimitiveTypeName.BOOLEAN =>
              Some(RangeValue.SignedIntegral(if (columnReader.getBoolean) 1L else 0L))
            case PrimitiveTypeName.BINARY | PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY =>
              Some(RangeValue.Bytes(columnReader.getBinary.getBytes.toVector))
            case other =>
              return Left(
                IndexError.UnsupportedValue(
                  s"physical type $other is not supported by bloom sidecar build"
                )
              )
          }
        } else None
      builder += value
      columnReader.consume()
      row += 1
    }
    Right(())
  }
}
