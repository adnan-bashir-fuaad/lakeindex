// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import java.io.ByteArrayInputStream
import java.nio.file.Path
import java.util.Arrays

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.parquet.format.{ColumnChunk, FileMetaData, RowGroup, Type, Util}
import org.apache.parquet.io.{InputFile, LocalInputFile, SeekableInputStream}

import lakeindex.model.{DataFileId, FieldId, TableUuid}

/** Reads Parquet footer, row-group and column-chunk metadata. Never reads data pages. */
trait ParquetFileInspector {
  def inspect(input: InputFile, key: InspectionKey): Either[ParquetError, ParquetInspection]
}

object ParquetInspector {

  /** Refuse to allocate an implausible footer; real footers are orders of magnitude smaller. */
  val DefaultMaxFooterBytes: Int = 128 * 1024 * 1024

  private val MinFileBytes: Long = 12L
  private val ParquetMagic: Array[Byte] =
    "PAR1".getBytes(java.nio.charset.StandardCharsets.US_ASCII)
  private val EncryptedFooterMagic: Array[Byte] =
    "PARE".getBytes(java.nio.charset.StandardCharsets.US_ASCII)

  private final case class FooterFraming(
      footer: FileMetaData,
      footerStartOffset: Long,
      footerLengthBytes: Long,
      fileLength: Long
  )
}

/** Production inspector. Footer framing is read here; Thrift decoding uses the format utility.
  *
  * The independent test oracle decodes the same bytes through a separate Thrift compact-protocol
  * path, so the inspector is never validated against its own reader.
  */
final class ParquetInspector(maxFooterBytes: Int = ParquetInspector.DefaultMaxFooterBytes)
    extends ParquetFileInspector {

  import ParquetInspector._

  require(maxFooterBytes > 0, "maxFooterBytes must be positive")

  override def inspect(
      input: InputFile,
      key: InspectionKey
  ): Either[ParquetError, ParquetInspection] =
    readFooter(input, key.fileId).flatMap { framing =>
      // A malformed footer can make a generated getter throw; keep the failure typed at the boundary.
      attempt(key.fileId, "build inspection")(buildInspection(key, framing)).flatMap(identity)
    }

  /** Convenience for local fixtures and tools. S3/Iceberg callers pass an `InputFile`. */
  def inspectPath(
      path: Path,
      tableUuid: TableUuid,
      fileId: DataFileId
  ): Either[ParquetError, ParquetInspection] =
    inspect(new LocalInputFile(path), InspectionKey(tableUuid, fileId, InspectorVersion.Current))

  private def readFooter(
      input: InputFile,
      fileId: DataFileId
  ): Either[ParquetError, FooterFraming] =
    attempt(fileId, "open file")(input.newStream()).flatMap { stream =>
      try {
        for {
          fileLength <- attempt(fileId, "read file length")(input.getLength)
          _ <-
            if (fileLength < MinFileBytes)
              Left(
                ParquetError.NotParquetFile(
                  fileId,
                  s"file is $fileLength bytes; a Parquet file needs at least $MinFileBytes"
                )
              )
            else Right(())
          tail <- attempt(fileId, "read footer trailer")(readAt(stream, fileLength - 8L, 8))
          _ <-
            if (Arrays.equals(tail, 4, 8, EncryptedFooterMagic, 0, 4))
              Left(ParquetError.Unsupported(fileId, "encrypted footer (PARE) is not supported"))
            else if (!Arrays.equals(tail, 4, 8, ParquetMagic, 0, 4))
              Left(ParquetError.NotParquetFile(fileId, "missing trailing PAR1 magic"))
            else Right(())
          metadataLength <- footerLength(tail, fileId, fileLength)
          footerStart = fileLength - 8L - metadataLength
          _ <-
            if (footerStart < 4L)
              Left(
                ParquetError.CorruptFooter(
                  fileId,
                  s"footer length $metadataLength does not fit in a $fileLength-byte file"
                )
              )
            else Right(())
          head <- attempt(fileId, "read leading magic")(readAt(stream, 0L, 4))
          _ <-
            if (!Arrays.equals(head, 0, 4, ParquetMagic, 0, 4))
              Left(ParquetError.NotParquetFile(fileId, "missing leading PAR1 magic"))
            else Right(())
          metadataBytes <-
            attempt(fileId, "read footer metadata")(
              readAt(stream, footerStart, metadataLength.toInt)
            )
          footer <- decodeFooter(metadataBytes, fileId)
        } yield FooterFraming(footer, footerStart, metadataLength, fileLength)
      } finally closeQuietly(stream)
    }

  private def footerLength(
      tail: Array[Byte],
      fileId: DataFileId,
      fileLength: Long
  ): Either[ParquetError, Long] = {
    val length =
      (tail(0) & 0xffL) |
        ((tail(1) & 0xffL) << 8) |
        ((tail(2) & 0xffL) << 16) |
        ((tail(3) & 0xffL) << 24)
    if (length <= 0L) {
      Left(ParquetError.CorruptFooter(fileId, s"footer length $length is not positive"))
    } else if (length > maxFooterBytes.toLong) {
      Left(
        ParquetError.CorruptFooter(
          fileId,
          s"footer length $length exceeds the configured limit $maxFooterBytes"
        )
      )
    } else if (length > fileLength - MinFileBytes) {
      Left(
        ParquetError.CorruptFooter(
          fileId,
          s"footer length $length does not fit in a $fileLength-byte file"
        )
      )
    } else Right(length)
  }

  private def decodeFooter(
      metadataBytes: Array[Byte],
      fileId: DataFileId
  ): Either[ParquetError, FileMetaData] =
    attempt(fileId, "decode footer") {
      val decoded = Util.readFileMetaData(new ByteArrayInputStream(metadataBytes))
      if (decoded == null) throw new IllegalStateException("footer decoded to null")
      decoded
    }

  private def buildInspection(
      key: InspectionKey,
      framing: FooterFraming
  ): Either[ParquetError, ParquetInspection] = {
    val fileId = key.fileId
    val footer = framing.footer
    val issues = mutable.ArrayBuffer.empty[String]

    ParquetSchema
      .leaves(footer.getSchema)
      .left
      .map(detail => ParquetError.CorruptFooter(fileId, s"schema: $detail"))
      .flatMap { leaves =>
        val leafByPath: Map[Vector[String], SchemaLeaf] =
          leaves.map(leaf => leaf.path -> leaf).toMap

        val duplicateFieldIds: Set[FieldId] =
          leaves
            .flatMap(leaf => leaf.fieldId.map(id => id -> leaf))
            .groupBy(_._1)
            .collect { case (fieldId, group) if group.size > 1 => fieldId }
            .toSet

        duplicateFieldIds.toVector.sortBy(_.value).foreach { fieldId =>
          issues += s"field id ${fieldId.value} is declared by more than one leaf; locality is skipped"
        }

        val rowGroups = vectorOf(footer.getRow_groups)
        val rowGroupsEither = rowGroups.zipWithIndex.foldLeft[
          Either[ParquetError, Vector[RowGroupInspection]]
        ](Right(Vector.empty)) { case (accumulated, (rowGroup, ordinal)) =>
          for {
            built <- accumulated
            next <- buildRowGroup(
              fileId = fileId,
              rowGroup = rowGroup,
              ordinal = ordinal,
              leafByPath = leafByPath,
              footerStartOffset = framing.footerStartOffset,
              fileLength = framing.fileLength,
              issues = issues
            )
          } yield built :+ next
        }

        rowGroupsEither.flatMap { builtRowGroups =>
          val chunks = builtRowGroups.flatMap(_.columns)
          val declaredRows = footer.getNum_rows
          val actualRows = builtRowGroups.iterator.map(_.numRows).sum
          if (builtRowGroups.nonEmpty && declaredRows != actualRows) {
            issues += s"footer row count $declaredRows differs from row-group total $actualRows"
          }

          val chunkPaths = chunks.iterator.map(_.path).toSet
          val unmappedLeaves = leaves.filter(_.fieldId.isEmpty).map(_.path)
          val unknownChunkPaths = chunkPaths.filterNot(leafByPath.contains)
          val unmappedColumns =
            (unmappedLeaves ++ unknownChunkPaths).distinct.sortBy(path => path.mkString("."))

          val chunksByField =
            chunks.flatMap(chunk => chunk.fieldId.map(id => id -> chunk)).groupBy(_._1)
          val fieldLocality = chunksByField.toVector
            .sortBy(_._1.value)
            .flatMap { case (fieldId, fieldChunks) =>
              if (duplicateFieldIds.contains(fieldId)) None
              else {
                val chunkVector = fieldChunks.map(_._2).sortBy(_.rowGroupOrdinal)
                val leaf = chunkVector.headOption.flatMap(chunk => leafByPath.get(chunk.path))
                val observations = chunkVector.map { chunk =>
                  FieldRangeObservation(
                    rowGroupOrdinal = chunk.rowGroupOrdinal,
                    boundsPresent = chunk.statistics.exists(_.hasAnyBound),
                    usableRange = chunk.statistics.flatMap(_.usableRange)
                  )
                }
                Some(
                  LocalityMetrics.compute(
                    fieldId = fieldId,
                    path = leaf.map(_.path).getOrElse(chunkVector.head.path),
                    observations = observations
                  )
                )
              }
            }

          Right(
            ParquetInspection(
              key = key,
              fileSizeBytes = framing.fileLength,
              footer = FooterInfo(
                version = footer.getVersion,
                createdBy = if (footer.isSetCreated_by) Option(footer.getCreated_by) else None,
                numRows = declaredRows,
                rowGroupCount = builtRowGroups.size,
                keyValueMetadataKeys = vectorOf(footer.getKey_value_metadata)
                  .flatMap(entry => Option(entry).flatMap(value => Option(value.getKey)))
                  .sorted,
                columnOrdersPresent = footer.isSetColumn_orders,
                encryptionAlgorithmPresent = footer.isSetEncryption_algorithm,
                footerStartOffset = framing.footerStartOffset,
                footerLengthBytes = framing.footerLengthBytes
              ),
              schemaLeaves = leaves,
              rowGroups = builtRowGroups,
              fieldLocality = fieldLocality,
              smallFile = smallFileIndicators(
                fileSizeBytes = framing.fileLength,
                rowCount = declaredRows,
                rowGroups = builtRowGroups
              ),
              unmappedColumns = unmappedColumns,
              issues = issues.toVector.distinct
            )
          )
        }
      }
  }

  private def buildRowGroup(
      fileId: DataFileId,
      rowGroup: RowGroup,
      ordinal: Int,
      leafByPath: Map[Vector[String], SchemaLeaf],
      footerStartOffset: Long,
      fileLength: Long,
      issues: mutable.ArrayBuffer[String]
  ): Either[ParquetError, RowGroupInspection] = {
    val columns = vectorOf(rowGroup.getColumns)
    if (columns.isEmpty && rowGroup.getNum_rows > 0L) {
      Left(
        ParquetError.CorruptFooter(
          fileId,
          s"row group $ordinal has ${rowGroup.getNum_rows} rows but no column chunks"
        )
      )
    } else {
      val columnsEither = columns.zipWithIndex.foldLeft[
        Either[ParquetError, Vector[ColumnChunkInspection]]
      ](Right(Vector.empty)) { case (accumulated, (columnChunk, columnOrdinal)) =>
        for {
          built <- accumulated
          next <- buildColumnChunk(
            fileId = fileId,
            columnChunk = columnChunk,
            rowGroupOrdinal = ordinal,
            columnOrdinal = columnOrdinal,
            leafByPath = leafByPath,
            footerStartOffset = footerStartOffset,
            fileLength = fileLength,
            issues = issues
          )
        } yield built :+ next
      }

      columnsEither.map { builtColumns =>
        RowGroupInspection(
          ordinal = ordinal,
          declaredOrdinal = if (rowGroup.isSetOrdinal) Some(rowGroup.getOrdinal.toInt) else None,
          numRows = rowGroup.getNum_rows,
          totalUncompressedBytes = rowGroup.getTotal_byte_size,
          totalCompressedBytes =
            if (rowGroup.isSetTotal_compressed_size) Some(rowGroup.getTotal_compressed_size)
            else None,
          fileOffset = if (rowGroup.isSetFile_offset) Some(rowGroup.getFile_offset) else None,
          columns = builtColumns
        )
      }
    }
  }

  private def buildColumnChunk(
      fileId: DataFileId,
      columnChunk: ColumnChunk,
      rowGroupOrdinal: Int,
      columnOrdinal: Int,
      leafByPath: Map[Vector[String], SchemaLeaf],
      footerStartOffset: Long,
      fileLength: Long,
      issues: mutable.ArrayBuffer[String]
  ): Either[ParquetError, ColumnChunkInspection] = {
    val path = Option(columnChunk.getMeta_data)
      .flatMap(metadata => Option(metadata.getPath_in_schema))
      .map(_.asScala.toVector)
      .getOrElse(Vector.empty)
    val renderedPath = path.mkString(".")

    Option(columnChunk.getMeta_data) match {
      case None =>
        Left(
          ParquetError.Unsupported(
            fileId,
            s"column chunk $columnOrdinal of row group $rowGroupOrdinal has no plaintext metadata"
          )
        )
      case Some(metadata) if !metadata.isSetType || metadata.getType == null =>
        Left(
          ParquetError.CorruptFooter(
            fileId,
            s"column chunk '$renderedPath' of row group $rowGroupOrdinal has no physical type"
          )
        )
      case Some(metadata) =>
        val physicalType: Type = metadata.getType
        val leaf = leafByPath.get(path)
        if (leaf.isEmpty) {
          issues += s"column chunk '$renderedPath' is not a leaf of the footer schema"
        } else if (leaf.exists(_.physicalType != physicalType.name())) {
          issues +=
            s"column chunk '$renderedPath' declares ${physicalType.name()} but the schema leaf " +
              s"declares ${leaf.map(_.physicalType).getOrElse("?")}"
        }

        val statistics =
          if (metadata.isSetStatistics) {
            Option(metadata.getStatistics).map(values =>
              StatisticsDecoder.decode(values, physicalType, leaf)
            )
          } else None

        val pageIndexIssues = mutable.ArrayBuffer.empty[String]
        val pageIndex = PageIndexPresence(
          columnIndex = pageIndexRange(
            offsetSet = columnChunk.isSetColumn_index_offset,
            offset = columnChunk.getColumn_index_offset,
            lengthSet = columnChunk.isSetColumn_index_length,
            length = columnChunk.getColumn_index_length,
            footerStartOffset = footerStartOffset,
            fileLength = fileLength,
            column = renderedPath,
            name = "column index",
            issues = pageIndexIssues
          ),
          offsetIndex = pageIndexRange(
            offsetSet = columnChunk.isSetOffset_index_offset,
            offset = columnChunk.getOffset_index_offset,
            lengthSet = columnChunk.isSetOffset_index_length,
            length = columnChunk.getOffset_index_length,
            footerStartOffset = footerStartOffset,
            fileLength = fileLength,
            column = renderedPath,
            name = "offset index",
            issues = pageIndexIssues
          ),
          issues = pageIndexIssues.toVector
        )
        issues ++= pageIndexIssues

        val externalPath =
          if (columnChunk.isSetFile_path) Option(columnChunk.getFile_path) else None
        externalPath.filter(_.nonEmpty).foreach { value =>
          issues += s"column chunk '$renderedPath' points at external file '$value'"
        }

        Right(
          ColumnChunkInspection(
            rowGroupOrdinal = rowGroupOrdinal,
            path = path,
            fieldId = leaf.flatMap(_.fieldId),
            physicalType = physicalType.name(),
            codec = Option(metadata.getCodec).map(_.name()).getOrElse("UNKNOWN"),
            encodings = vectorOf(metadata.getEncodings).map(_.name()),
            numValues = metadata.getNum_values,
            totalCompressedBytes = metadata.getTotal_compressed_size,
            totalUncompressedBytes = metadata.getTotal_uncompressed_size,
            dataPageOffset = metadata.getData_page_offset,
            dictionaryPageOffset =
              if (metadata.isSetDictionary_page_offset) Some(metadata.getDictionary_page_offset)
              else None,
            indexPageOffset =
              if (metadata.isSetIndex_page_offset) Some(metadata.getIndex_page_offset) else None,
            bloomFilterOffset =
              if (metadata.isSetBloom_filter_offset) Some(metadata.getBloom_filter_offset)
              else None,
            bloomFilterLength =
              if (metadata.isSetBloom_filter_length) Some(metadata.getBloom_filter_length)
              else None,
            statistics = statistics,
            pageIndex = pageIndex,
            externalFilePath = externalPath
          )
        )
    }
  }

  private def pageIndexRange(
      offsetSet: Boolean,
      offset: Long,
      lengthSet: Boolean,
      length: Int,
      footerStartOffset: Long,
      fileLength: Long,
      column: String,
      name: String,
      issues: mutable.ArrayBuffer[String]
  ): Option[ByteRange] =
    if (offsetSet && lengthSet) {
      val range = ByteRange(offset, length)
      if (length <= 0) {
        issues += s"$name for '$column' has non-positive length $length"
        None
      } else if (offset < 4L || range.end > footerStartOffset || range.end > fileLength) {
        issues +=
          s"$name for '$column' spans [${range.offset}, ${range.end}) outside the data region"
        None
      } else Some(range)
    } else if (offsetSet || lengthSet) {
      issues += s"$name for '$column' is only partially specified; presence is not assumed"
      None
    } else None

  private def smallFileIndicators(
      fileSizeBytes: Long,
      rowCount: Long,
      rowGroups: Vector[RowGroupInspection]
  ): SmallFileIndicators = {
    val uncompressed = rowGroups.map(_.totalUncompressedBytes)
    val compressedValues = rowGroups.flatMap(_.totalCompressedBytes)
    val compressedTotal =
      if (rowGroups.nonEmpty && compressedValues.size == rowGroups.size)
        Some(compressedValues.sum)
      else None

    SmallFileIndicators(
      fileSizeBytes = fileSizeBytes,
      rowCount = rowCount,
      rowGroupCount = rowGroups.size,
      rowGroupUncompressedBytesMin = if (uncompressed.isEmpty) None else Some(uncompressed.min),
      rowGroupUncompressedBytesMax = if (uncompressed.isEmpty) None else Some(uncompressed.max),
      rowGroupUncompressedBytesAverage =
        if (uncompressed.isEmpty) None
        else Some(uncompressed.sum.toDouble / uncompressed.size.toDouble),
      rowGroupCompressedBytesTotal = compressedTotal,
      rowsPerRowGroupAverage =
        if (rowGroups.isEmpty) None
        else Some(rowGroups.map(_.numRows).sum.toDouble / rowGroups.size.toDouble),
      bytesPerRow = if (rowCount <= 0L) None else Some(fileSizeBytes.toDouble / rowCount.toDouble)
    )
  }

  private def readAt(stream: SeekableInputStream, offset: Long, length: Int): Array[Byte] = {
    val buffer = new Array[Byte](length)
    stream.seek(offset)
    stream.readFully(buffer)
    buffer
  }

  private def attempt[A](
      fileId: DataFileId,
      operation: String
  )(body: => A): Either[ParquetError, A] =
    try Right(body)
    catch {
      case NonFatal(error) =>
        Left(
          ParquetError.ReadFailed(
            fileId,
            operation,
            Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)
          )
        )
    }

  private def closeQuietly(stream: SeekableInputStream): Unit =
    try stream.close()
    catch { case NonFatal(_) => () }

  private def vectorOf[A](values: java.util.List[A]): Vector[A] =
    if (values == null) Vector.empty else values.asScala.toVector
}

/** Inspects once per (table UUID, file identity, inspector version) and reuses immutable results.
  *
  * Only successful inspections are cached. A change of inspector version changes the key, so the
  * old result is never returned for the new semantics.
  */
final case class InspectionOutcome(inspection: ParquetInspection, cacheHit: Boolean)

final class CachedParquetInspector(
    underlying: ParquetFileInspector = new ParquetInspector(),
    cache: InspectionCache = new InspectionCache.InMemory(),
    inspectorVersion: InspectorVersion = InspectorVersion.Current
) {

  def inspect(
      input: InputFile,
      tableUuid: TableUuid,
      fileId: DataFileId
  ): Either[ParquetError, InspectionOutcome] = {
    val key = InspectionKey(tableUuid, fileId, inspectorVersion)
    cache.get(key) match {
      case Some(hit) => Right(InspectionOutcome(hit, cacheHit = true))
      case None =>
        underlying.inspect(input, key).map { inspection =>
          cache.put(key, inspection)
          InspectionOutcome(inspection, cacheHit = false)
        }
    }
  }

  def inspectPath(
      path: Path,
      tableUuid: TableUuid,
      fileId: DataFileId
  ): Either[ParquetError, InspectionOutcome] =
    inspect(new LocalInputFile(path), tableUuid, fileId)
}
