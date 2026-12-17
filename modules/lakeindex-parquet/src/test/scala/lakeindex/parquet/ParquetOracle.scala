// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.parquet.format.{FileMetaData, Statistics}
import org.apache.parquet.io.{InputFile, SeekableInputStream}

import shaded.parquet.org.apache.thrift.protocol.TCompactProtocol
import shaded.parquet.org.apache.thrift.transport.TMemoryBuffer

import lakeindex.model.DataFileId

/** Independent Parquet-metadata oracle (PLAN D9).
  *
  * This deliberately shares no framing or metadata-decoding code with [[ParquetInspector]]. It
  * reads the same bytes and decodes the footer with the generated Thrift structs and a compact
  * protocol directly, instead of the format utility the production inspector uses. It also exposes
  * the raw footer structs so tests can assert page-index offsets and statistics flags that the
  * inspector summarizes.
  */
object ParquetOracle {

  final case class OracleFooter(
      footer: FileMetaData,
      footerStartOffset: Long,
      footerLengthBytes: Long,
      fileLength: Long
  )

  final case class OraclePageIndex(
      columnIndex: Option[(Long, Int)],
      offsetIndex: Option[(Long, Int)]
  )

  final case class OracleStatistics(
      nullCount: Option[Long],
      distinctCount: Option[Long],
      nanCount: Option[Long],
      minValue: Option[Vector[Byte]],
      maxValue: Option[Vector[Byte]],
      minExact: Option[Boolean],
      maxExact: Option[Boolean],
      legacyMin: Option[Vector[Byte]],
      legacyMax: Option[Vector[Byte]]
  )

  final case class OracleChunk(
      rowGroup: Int,
      column: Int,
      path: Vector[String],
      physicalType: String,
      codec: String,
      encodings: Vector[String],
      numValues: Long,
      compressedBytes: Long,
      uncompressedBytes: Long,
      dataPageOffset: Long,
      dictionaryPageOffset: Option[Long],
      pageIndex: OraclePageIndex,
      statistics: Option[OracleStatistics]
  )

  private val Magic: Array[Byte] =
    "PAR1".getBytes(java.nio.charset.StandardCharsets.US_ASCII)

  def read(input: InputFile, fileId: DataFileId): Either[ParquetError, OracleFooter] =
    try {
      val stream = input.newStream()
      try {
        val length = input.getLength
        if (length < 12L) {
          Left(ParquetError.NotParquetFile(fileId, s"file is only $length bytes"))
        } else {
          val tail = readAt(stream, length - 8L, 8)
          if (!java.util.Arrays.equals(tail, 4, 8, Magic, 0, 4)) {
            Left(ParquetError.NotParquetFile(fileId, "oracle: missing trailing PAR1"))
          } else {
            val metadataLength =
              (tail(0) & 0xffL) |
                ((tail(1) & 0xffL) << 8) |
                ((tail(2) & 0xffL) << 16) |
                ((tail(3) & 0xffL) << 24)
            val start = length - 8L - metadataLength
            if (metadataLength <= 0L || start < 4L) {
              Left(ParquetError.CorruptFooter(fileId, "oracle: implausible footer length"))
            } else {
              val head = readAt(stream, 0L, 4)
              if (!java.util.Arrays.equals(head, 0, 4, Magic, 0, 4)) {
                Left(ParquetError.NotParquetFile(fileId, "oracle: missing leading PAR1"))
              } else {
                val bytes = readAt(stream, start, metadataLength.toInt)
                decode(bytes, fileId)
                  .map(footer => OracleFooter(footer, start, metadataLength, length))
              }
            }
          }
        }
      } finally stream.close()
    } catch {
      case NonFatal(error) =>
        Left(
          ParquetError.ReadFailed(
            fileId,
            "oracle read",
            Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)
          )
        )
    }

  /** Decode a footer struct with the compact protocol directly, bypassing `Util.readFileMetaData`.
    */
  def decode(metadataBytes: Array[Byte], fileId: DataFileId): Either[ParquetError, FileMetaData] =
    try {
      val buffer = new TMemoryBuffer(metadataBytes.length)
      buffer.write(metadataBytes, 0, metadataBytes.length)
      val protocol = new TCompactProtocol(buffer)
      val footer = new FileMetaData()
      footer.read(protocol)
      Right(footer)
    } catch {
      case NonFatal(error) =>
        Left(
          ParquetError.CorruptFooter(
            fileId,
            s"oracle decode: ${Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)}"
          )
        )
    }

  def chunks(footer: FileMetaData): Vector[OracleChunk] = {
    val rowGroups = Option(footer.getRow_groups).map(_.asScala.toVector).getOrElse(Vector.empty)
    rowGroups.zipWithIndex.flatMap { case (rowGroup, rowGroupIndex) =>
      val columns = Option(rowGroup.getColumns).map(_.asScala.toVector).getOrElse(Vector.empty)
      columns.zipWithIndex.map { case (columnChunk, columnIndex) =>
        val metadata = columnChunk.getMeta_data
        OracleChunk(
          rowGroup = rowGroupIndex,
          column = columnIndex,
          path = Option(metadata.getPath_in_schema).map(_.asScala.toVector).getOrElse(Vector.empty),
          physicalType = metadata.getType.name(),
          codec = Option(metadata.getCodec).map(_.name()).getOrElse("UNKNOWN"),
          encodings = Option(metadata.getEncodings)
            .map(_.asScala.map(_.name()).toVector)
            .getOrElse(Vector.empty),
          numValues = metadata.getNum_values,
          compressedBytes = metadata.getTotal_compressed_size,
          uncompressedBytes = metadata.getTotal_uncompressed_size,
          dataPageOffset = metadata.getData_page_offset,
          dictionaryPageOffset =
            if (metadata.isSetDictionary_page_offset) Some(metadata.getDictionary_page_offset)
            else None,
          pageIndex = OraclePageIndex(
            columnIndex =
              if (columnChunk.isSetColumn_index_offset && columnChunk.isSetColumn_index_length)
                Some((columnChunk.getColumn_index_offset, columnChunk.getColumn_index_length))
              else None,
            offsetIndex =
              if (columnChunk.isSetOffset_index_offset && columnChunk.isSetOffset_index_length)
                Some((columnChunk.getOffset_index_offset, columnChunk.getOffset_index_length))
              else None
          ),
          statistics =
            if (metadata.isSetStatistics) Option(metadata.getStatistics).map(oracleStatistics)
            else None
        )
      }
    }
  }

  private def oracleStatistics(statistics: Statistics): OracleStatistics =
    OracleStatistics(
      nullCount = if (statistics.isSetNull_count) Some(statistics.getNull_count) else None,
      distinctCount =
        if (statistics.isSetDistinct_count) Some(statistics.getDistinct_count) else None,
      nanCount = if (statistics.isSetNan_count) Some(statistics.getNan_count) else None,
      minValue = if (statistics.isSetMin_value) Some(statistics.getMin_value.toVector) else None,
      maxValue = if (statistics.isSetMax_value) Some(statistics.getMax_value.toVector) else None,
      minExact =
        if (statistics.isSetIs_min_value_exact) Some(statistics.isIs_min_value_exact) else None,
      maxExact =
        if (statistics.isSetIs_max_value_exact) Some(statistics.isIs_max_value_exact) else None,
      legacyMin = if (statistics.isSetMin) Some(statistics.getMin.toVector) else None,
      legacyMax = if (statistics.isSetMax) Some(statistics.getMax.toVector) else None
    )

  private def readAt(stream: SeekableInputStream, offset: Long, length: Int): Array[Byte] = {
    val bytes = new Array[Byte](length)
    stream.seek(offset)
    stream.readFully(bytes)
    bytes
  }
}
