// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.adapter

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.concurrent.atomic.AtomicLong

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.iceberg.io.{
  FileIO,
  InputFile => IcebergInputFile,
  SeekableInputStream => IcebergSeekableInputStream
}
import org.apache.parquet.ParquetReadOptions
import org.apache.parquet.column.impl.ColumnReadStoreImpl
import org.apache.parquet.column.page.PageReadStore
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter
import org.apache.parquet.filter2.columnindex.RowRanges
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.io.{
  InputFile => ParquetInputFile,
  SeekableInputStream => ParquetSeekableInputStream
}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName

import lakeindex.index._
import lakeindex.model.FieldId
import lakeindex.parquet.RangeValue

/** One data file with the absolute row ranges the adapter is allowed to read. */
final case class ScanFile(path: String, rowRanges: Vector[RowRange])

final case class ScanMetrics(
    filesOpened: Long,
    rowGroupsTotal: Long,
    rowGroupsRead: Long,
    rowGroupsSkipped: Long,
    rowsDecoded: Long,
    rowsMatched: Long,
    bytesFetched: Long,
    streamReadCalls: Long
)

final case class ScanOutcome(metrics: ScanMetrics, digest: String)

/** First-party reference scan adapter: reads Parquet through Iceberg's FileIO, applies sidecar
  * candidate row ranges with parquet-mr's row-range filtered page reader, evaluates the lookup
  * predicate over decoded projection/predicate columns, and digests matched rows so an engine-side
  * caller can compare accelerated and full-scan results.
  *
  * This is a protocol consumer/reference adapter, not a SQL engine and not a Trino/DuckDB plugin.
  */
object ParquetRangeScanner {

  private val readOptions: ParquetReadOptions = ParquetReadOptions
    .builder()
    .useStatsFilter(false)
    .useDictionaryFilter(false)
    .useBloomFilter(false)
    .useRecordFilter(false)
    .useColumnIndexFilter(false)
    .build()

  def scan(
      io: FileIO,
      files: Vector[ScanFile],
      expression: LookupExpr,
      projection: Vector[FieldId]
  ): Either[String, ScanOutcome] = {
    val digest = MessageDigest.getInstance("SHA-256")
    var filesOpened = 0L
    var rowGroupsTotal = 0L
    var rowGroupsRead = 0L
    var rowGroupsSkipped = 0L
    var rowsDecoded = 0L
    var rowsMatched = 0L
    var bytesFetched = 0L
    var streamReadCalls = 0L
    var failure: Option[String] = None
    val ordered = files.filter(_.rowRanges.nonEmpty).sortBy(_.path)
    var index = 0
    while (index < ordered.length && failure.isEmpty) {
      scanFile(io, ordered(index), expression, projection, digest) match {
        case Left(error) => failure = Some(error)
        case Right(fileMetrics) =>
          filesOpened += 1L
          rowGroupsTotal += fileMetrics.rowGroupsTotal
          rowGroupsRead += fileMetrics.rowGroupsRead
          rowGroupsSkipped += fileMetrics.rowGroupsSkipped
          rowsDecoded += fileMetrics.rowsDecoded
          rowsMatched += fileMetrics.rowsMatched
          bytesFetched += fileMetrics.bytesFetched
          streamReadCalls += fileMetrics.streamReadCalls
      }
      index += 1
    }
    failure match {
      case Some(error) => Left(error)
      case None =>
        Right(
          ScanOutcome(
            ScanMetrics(
              filesOpened = filesOpened,
              rowGroupsTotal = rowGroupsTotal,
              rowGroupsRead = rowGroupsRead,
              rowGroupsSkipped = rowGroupsSkipped,
              rowsDecoded = rowsDecoded,
              rowsMatched = rowsMatched,
              bytesFetched = bytesFetched,
              streamReadCalls = streamReadCalls
            ),
            hex(digest.digest())
          )
        )
    }
  }

  private final case class FileMetrics(
      rowGroupsTotal: Long,
      rowGroupsRead: Long,
      rowGroupsSkipped: Long,
      rowsDecoded: Long,
      rowsMatched: Long,
      bytesFetched: Long,
      streamReadCalls: Long
  )

  private def scanFile(
      io: FileIO,
      file: ScanFile,
      expression: LookupExpr,
      projection: Vector[FieldId],
      digest: MessageDigest
  ): Either[String, FileMetrics] = {
    val counter = new ReadCounter
    var reader: ParquetFileReader = null
    try {
      val counting = new CountingParquetInputFile(io.newInputFile(file.path), counter)
      reader = ParquetFileReader.open(counting, readOptions)
      val footer = reader.getFooter
      val schema = footer.getFileMetaData.getSchema
      val createdBy = Option(footer.getFileMetaData.getCreatedBy).getOrElse("")
      val columns = FileColumns.from(schema)
      val requiredFields = (LookupExpr.fields(expression) ++ projection).distinct.sortBy(_.value)
      val available = requiredFields.flatMap(fieldId =>
        columns.descriptor(fieldId).map(descriptor => fieldId -> descriptor)
      )
      val fieldIds = available.map(_._1)
      val descriptors = available.map(_._2)
      if (descriptors.nonEmpty) reader.setRequestedSchema(descriptors.asJava)
      val blocks = reader.getRowGroups.asScala.toVector
      val starts = Vector.newBuilder[Long]
      var offset = 0L
      blocks.foreach { block =>
        starts += offset
        offset += block.getRowCount
      }
      val groupStarts = starts.result()

      var rowGroupsRead = 0L
      var rowsDecoded = 0L
      var rowsMatched = 0L
      var groupIndex = 0
      while (groupIndex < blocks.length) {
        val block = blocks(groupIndex)
        val groupStart = groupStarts(groupIndex)
        val relative = relativeRanges(file.rowRanges, groupStart, block.getRowCount)
        if (relative.nonEmpty) {
          val builder = RowRanges.builder()
          relative.foreach { case (from, to) => builder.addSelectedRange(from, to) }
          val filteredStore = reader.readFilteredRowGroup(groupIndex, builder.build())
          val store: PageReadStore =
            if (filteredStore == null) null else filteredStore.asInstanceOf[PageReadStore]
          if (store != null) {
            rowGroupsRead += 1L
            try {
              val rows = store.getRowCount
              rowsDecoded += rows
              if (rows > 0L) {
                val readStore = new ColumnReadStoreImpl(
                  store,
                  new GroupRecordConverter(schema).getRootConverter(),
                  schema,
                  createdBy
                )
                val columnReaders = descriptors.map(readStore.getColumnReader)
                val maxDefinitions = descriptors.map(_.getMaxDefinitionLevel)
                val physicalTypes = descriptors.map(_.getPrimitiveType.getPrimitiveTypeName)
                var row = 0L
                while (row < rows) {
                  val values = Map.newBuilder[FieldId, Option[RangeValue]]
                  var column = 0
                  while (column < columnReaders.length) {
                    val columnReader = columnReaders(column)
                    val value =
                      if (columnReader.getCurrentDefinitionLevel == maxDefinitions(column))
                        Some(readValue(columnReader, physicalTypes(column)))
                      else None
                    values += (fieldIds(column) -> value)
                    column += 1
                  }
                  val rowValues = values.result()
                  if (matches(expression, rowValues)) {
                    rowsMatched += 1L
                    updateDigest(digest, projection, rowValues)
                  }
                  var consume = 0
                  while (consume < columnReaders.length) {
                    columnReaders(consume).consume()
                    consume += 1
                  }
                  row += 1
                }
              }
            } finally store.close()
          }
        }
        groupIndex += 1
      }
      Right(
        FileMetrics(
          rowGroupsTotal = blocks.length.toLong,
          rowGroupsRead = rowGroupsRead,
          rowGroupsSkipped = blocks.length.toLong - rowGroupsRead,
          rowsDecoded = rowsDecoded,
          rowsMatched = rowsMatched,
          bytesFetched = counter.bytes.get(),
          streamReadCalls = counter.readCalls.get()
        )
      )
    } catch {
      case NonFatal(error) =>
        Left(
          s"scan failed for ${file.path}: " +
            Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)
        )
    } finally {
      if (reader != null) {
        try reader.close()
        catch { case NonFatal(_) => () }
      }
    }
  }

  /** Inclusive row ranges relative to one row group. */
  private def relativeRanges(
      ranges: Vector[RowRange],
      groupStart: Long,
      groupRows: Long
  ): Vector[(Long, Long)] = {
    val groupEnd = groupStart + groupRows
    ranges
      .flatMap { range =>
        val start = math.max(range.startRow, groupStart)
        val end = math.min(range.endRow, groupEnd)
        if (start < end) Some((start - groupStart, end - groupStart - 1L)) else None
      }
      .distinct
      .sortBy(_._1)
  }

  private def matches(
      expression: LookupExpr,
      values: Map[FieldId, Option[RangeValue]]
  ): Boolean = {
    def evaluate(expr: LookupExpr): Boolean = expr match {
      case LookupExpr.Cmp(comparison) =>
        values
          .get(comparison.fieldId)
          .flatten
          .exists(value => PredicateOps.matches(comparison, value))
      case LookupExpr.In(fieldId, literals) =>
        values.get(fieldId).flatten.exists { value =>
          literals.exists(literal =>
            PredicateOps.matches(Comparison(fieldId, ComparisonOp.Eq, literal), value)
          )
        }
      case LookupExpr.And(terms) => terms.forall(evaluate)
      case LookupExpr.Or(terms)  => terms.exists(evaluate)
    }
    evaluate(expression)
  }

  private def readValue(
      reader: org.apache.parquet.column.ColumnReader,
      physical: PrimitiveTypeName
  ): RangeValue =
    physical match {
      case PrimitiveTypeName.INT32   => RangeValue.SignedIntegral(reader.getInteger.toLong)
      case PrimitiveTypeName.INT64   => RangeValue.SignedIntegral(reader.getLong)
      case PrimitiveTypeName.DOUBLE  => RangeValue.Floating(reader.getDouble)
      case PrimitiveTypeName.FLOAT   => RangeValue.Floating(reader.getFloat.toDouble)
      case PrimitiveTypeName.BOOLEAN => RangeValue.SignedIntegral(if (reader.getBoolean) 1L else 0L)
      case PrimitiveTypeName.BINARY | PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY =>
        RangeValue.Bytes(reader.getBinary.getBytes.toVector)
      case other => throw new UnsupportedOperationException(s"unsupported physical type $other")
    }

  private def updateDigest(
      digest: MessageDigest,
      projection: Vector[FieldId],
      values: Map[FieldId, Option[RangeValue]]
  ): Unit = {
    if (projection.isEmpty) digest.update(Byte.MinValue)
    else
      projection.foreach { fieldId =>
        values.getOrElse(fieldId, None) match {
          case None => digest.update(Byte.MaxValue)
          case Some(value) =>
            value match {
              case RangeValue.SignedIntegral(number) =>
                digest.update(1.toByte)
                updateLong(digest, number)
              case RangeValue.UnsignedIntegral(bits) =>
                digest.update(2.toByte)
                updateLong(digest, bits)
              case RangeValue.Floating(number) =>
                digest.update(3.toByte)
                updateLong(digest, java.lang.Double.doubleToLongBits(number))
              case RangeValue.Bytes(bytes) =>
                digest.update(4.toByte)
                digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array())
                digest.update(bytes.toArray)
              case RangeValue.SignedBigInt(number) =>
                digest.update(5.toByte)
                val bytes = number.toString.getBytes(StandardCharsets.UTF_8)
                digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array())
                digest.update(bytes)
            }
        }
      }
    digest.update(0.toByte)
  }

  private def updateLong(digest: MessageDigest, value: Long): Unit =
    digest.update(ByteBuffer.allocate(8).putLong(value).array())

  private def hex(bytes: Array[Byte]): String =
    bytes.map(byte => f"${byte & 0xff}%02x").mkString

  private final class ReadCounter {
    val bytes = new AtomicLong(0L)
    val readCalls = new AtomicLong(0L)

    def record(count: Int): Unit =
      if (count > 0) {
        bytes.addAndGet(count.toLong)
        readCalls.incrementAndGet()
      }
  }

  private final class CountingParquetInputFile(inner: IcebergInputFile, counter: ReadCounter)
      extends ParquetInputFile {
    override def getLength: Long = inner.getLength
    override def newStream(): ParquetSeekableInputStream =
      new CountingStream(inner.newStream(), counter)
  }

  private final class CountingStream(inner: IcebergSeekableInputStream, counter: ReadCounter)
      extends ParquetSeekableInputStream {
    override def getPos: Long = inner.getPos
    override def seek(position: Long): Unit = inner.seek(position)

    override def read(): Int = {
      val value = inner.read()
      if (value >= 0) counter.record(1)
      value
    }

    override def read(bytes: Array[Byte], offset: Int, length: Int): Int = {
      val count = inner.read(bytes, offset, length)
      counter.record(count)
      count
    }

    override def readFully(bytes: Array[Byte]): Unit = readFully(bytes, 0, bytes.length)

    override def readFully(bytes: Array[Byte], start: Int, length: Int): Unit = {
      var remaining = length
      var position = start
      while (remaining > 0) {
        val count = read(bytes, position, remaining)
        if (count < 0) throw new java.io.EOFException("stream ended inside readFully")
        position += count
        remaining -= count
      }
    }

    override def read(buffer: ByteBuffer): Int = {
      val length = buffer.remaining()
      if (length <= 0) 0
      else {
        val temp = new Array[Byte](math.min(length, 64 * 1024))
        val count = inner.read(temp, 0, temp.length)
        if (count > 0) {
          buffer.put(temp, 0, count)
          counter.record(count)
        }
        count
      }
    }

    override def readFully(buffer: ByteBuffer): Unit =
      while (buffer.remaining() > 0) {
        val count = read(buffer)
        if (count < 0) throw new java.io.EOFException("stream ended inside readFully(ByteBuffer)")
      }

    override def close(): Unit = inner.close()
  }
}
