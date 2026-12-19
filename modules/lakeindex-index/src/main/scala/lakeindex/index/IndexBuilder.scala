// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.parquet.ParquetReadOptions
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.ColumnPath

import lakeindex.model.{DataFileId, FieldId, IndexFormatVersion, TableUuid}
import lakeindex.parquet.{
  ColumnChunkInspection,
  InspectionKey,
  InspectorVersion,
  ParquetInspection,
  ParquetInspector,
  RangeValue,
  RowGroupInspection,
  ValueRange
}

/** Builds immutable sidecar index artifacts from one Parquet data file.
  *
  * The metadata tier (range blocks, xray, synopsis) reads only the footer and, when present, the
  * Parquet page index — never data pages. The bloom tier reads the indexed column's values once; it
  * is the only tier that touches data pages. Nothing here commits to Iceberg or mutates the data
  * file.
  */
object IndexBuilder {

  final case class MetadataBuild(
      artifacts: Vector[IndexArtifact],
      missingFields: Vector[FieldId],
      metadataBytesReadEstimate: Long
  )

  final case class BloomBuild(
      artifact: IndexArtifact,
      dataBytesRead: Long
  )

  private val readOptions: ParquetReadOptions = ParquetReadOptions
    .builder()
    .useStatsFilter(false)
    .useDictionaryFilter(false)
    .useBloomFilter(false)
    .useRecordFilter(false)
    .useColumnIndexFilter(false)
    .build()

  def buildMetadata(
      input: org.apache.iceberg.io.InputFile,
      tableUuid: TableUuid,
      fileId: DataFileId,
      fileSizeBytes: Long,
      fieldIds: Vector[FieldId],
      indexTypes: Vector[IndexType]
  ): Either[IndexError, MetadataBuild] =
    buildMetadata(
      ParquetInputAdapter.adapt(input),
      tableUuid,
      fileId,
      fileSizeBytes,
      fieldIds,
      indexTypes
    )

  def buildMetadata(
      input: org.apache.parquet.io.InputFile,
      tableUuid: TableUuid,
      fileId: DataFileId,
      fileSizeBytes: Long,
      fieldIds: Vector[FieldId],
      indexTypes: Vector[IndexType]
  ): Either[IndexError, MetadataBuild] = {
    val requestedTypes = indexTypes.distinct.filter(IndexType.metadataTier.contains)
    val requestedFields = fieldIds.distinct.sortBy(_.value)
    val inspector = new ParquetInspector()
    inspector.inspect(input, InspectionKey(tableUuid, fileId, InspectorVersion.Current)) match {
      case Left(error) => Left(IndexError.InspectFailure(error.detail))
      case Right(inspection) =>
        try {
          val pageIndexes = loadPageIndexes(input, inspection, requestedFields, requestedTypes)
          pageIndexes.flatMap { pagesByChunk =>
            buildFromInspection(
              inspection,
              pagesByChunk,
              tableUuid,
              fileId,
              fileSizeBytes,
              requestedFields,
              requestedTypes
            )
          }
        } catch {
          case NonFatal(error) =>
            Left(
              IndexError.IoFailure(
                "build metadata index",
                Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)
              )
            )
        }
    }
  }

  /** Build a bloom sidecar for one field using the block grid of its range-blocks artifact. */
  def buildBloom(
      input: org.apache.iceberg.io.InputFile,
      tableUuid: TableUuid,
      fileId: DataFileId,
      fileSizeBytes: Long,
      fieldId: FieldId,
      rangeBlocks: RangeBlocksPayload
  ): Either[IndexError, BloomBuild] =
    buildBloom(
      ParquetInputAdapter.adapt(input),
      tableUuid,
      fileId,
      fileSizeBytes,
      fieldId,
      rangeBlocks
    )

  def buildBloom(
      input: org.apache.parquet.io.InputFile,
      tableUuid: TableUuid,
      fileId: DataFileId,
      fileSizeBytes: Long,
      fieldId: FieldId,
      rangeBlocks: RangeBlocksPayload
  ): Either[IndexError, BloomBuild] =
    if (!rangeBlocks.complete)
      Left(
        IndexError.InvalidRequest("range blocks do not cover every row; refusing to build bloom")
      )
    else if (rangeBlocks.rowCount > Int.MaxValue.toLong)
      Left(
        IndexError.InvalidRequest(
          s"row count ${rangeBlocks.rowCount} exceeds the bloom builder's supported range"
        )
      )
    else
      ParquetValueReader.readAll(input, fieldId).flatMap { read =>
        if (read.values.length.toLong != rangeBlocks.rowCount)
          Left(
            IndexError.InvalidRequest(
              s"read ${read.values.length} values but the file declares ${rangeBlocks.rowCount} rows"
            )
          )
        else {
          val params = BloomParams.Default
          var kind: Option[String] = None
          val blocks = rangeBlocks.blocks.map { block =>
            val start = block.row.rowStart.toInt
            val end = block.row.rowEnd.toInt
            val values = read.values.slice(start, end)
            values.foreach {
              case Some(value) if kind.isEmpty =>
                kind = Some(BloomFilter.kindName(RangeValue.kind(value)))
              case _ => ()
            }
            BloomBlock(block.row, BloomFilter.build(params, values.flatten))
          }
          val artifact = IndexArtifact(
            IndexIdentity(
              tableUuid = tableUuid,
              fileId = fileId,
              fileSizeBytes = fileSizeBytes,
              fieldId = fieldId,
              indexType = IndexType.BloomBlocks,
              formatVersion = IndexFormatVersion.Current,
              builderVersion = IndexBuilderVersion.Current
            ),
            BloomPayload(rangeBlocks.rowCount, params, kind, blocks)
          )
          Right(BloomBuild(artifact, read.dataBytesRead))
        }
      }

  private def loadPageIndexes(
      input: org.apache.parquet.io.InputFile,
      inspection: ParquetInspection,
      fields: Vector[FieldId],
      types: Vector[IndexType]
  ): Either[IndexError, Map[(Int, Vector[String]), ChunkPageIndex]] =
    if (!types.contains(IndexType.RangeBlocks) && !types.contains(IndexType.Xray))
      Right(Map.empty)
    else {
      val needsParse = inspection.rowGroups.exists { rowGroup =>
        rowGroup.columns.exists(column =>
          column.fieldId.exists(fields.contains) && column.pageIndex.complete
        )
      }
      if (!needsParse) Right(Map.empty)
      else
        try {
          val reader = ParquetFileReader.open(input, readOptions)
          try {
            val blocks = reader.getRowGroups.asScala.toVector
            val parsed = Map.newBuilder[(Int, Vector[String]), ChunkPageIndex]
            inspection.rowGroups.foreach { rowGroup =>
              rowGroup.columns.foreach { column =>
                if (column.fieldId.exists(fields.contains) && column.pageIndex.complete) {
                  val parsedIndex = blocks.lift(rowGroup.ordinal).flatMap { block =>
                    val path = ColumnPath.get(column.path: _*)
                    block.getColumns.asScala.find(_.getPath == path).flatMap { metadata =>
                      PageIndexes.read(reader, metadata, rowGroup.numRows)
                    }
                  }
                  parsedIndex match {
                    case Some(value) => parsed += ((rowGroup.ordinal, column.path) -> value)
                    case None =>
                      throw new IllegalStateException(
                        s"page index for ${column.path.mkString(".")} in row group ${rowGroup.ordinal} could not be parsed"
                      )
                  }
                }
              }
            }
            Right(parsed.result())
          } finally reader.close()
        } catch {
          case _: IllegalStateException => Right(Map.empty)
          case NonFatal(error) =>
            Left(
              IndexError.IoFailure(
                "read page index",
                Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)
              )
            )
        }
    }

  private def buildFromInspection(
      inspection: ParquetInspection,
      pageIndexes: Map[(Int, Vector[String]), ChunkPageIndex],
      tableUuid: TableUuid,
      fileId: DataFileId,
      fileSizeBytes: Long,
      fields: Vector[FieldId],
      types: Vector[IndexType]
  ): Either[IndexError, MetadataBuild] = {
    val rowGroups = inspection.rowGroups
    val rowGroupStarts: Vector[Long] = {
      val starts = Vector.newBuilder[Long]
      var offset = 0L
      rowGroups.foreach { rowGroup =>
        starts += offset
        offset += rowGroup.numRows
      }
      starts.result()
    }

    val artifacts = Vector.newBuilder[IndexArtifact]
    val missing = Vector.newBuilder[FieldId]

    fields.foreach { fieldId =>
      val chunksByRowGroup: Vector[Option[ColumnChunkInspection]] = rowGroups.map { rowGroup =>
        rowGroup.columns.find(_.fieldId.contains(fieldId))
      }
      if (chunksByRowGroup.forall(_.isEmpty)) {
        missing += fieldId
      } else {
        if (types.contains(IndexType.RangeBlocks)) {
          val blocks: Vector[BlockBounds] = rowGroups.zipWithIndex.flatMap {
            case (rowGroup, ordinal) =>
              val rowStart = rowGroupStarts(ordinal)
              chunksByRowGroup(ordinal) match {
                case None =>
                  Vector(
                    BlockBounds(RowBlock(rowStart, rowGroup.numRows), allNull = false, None, None)
                  )
                case Some(chunk) =>
                  pageBlocks(
                    rowGroup,
                    chunk,
                    pageIndexes.get((rowGroup.ordinal, chunk.path)),
                    rowStart
                  ).getOrElse(Vector(rowGroupBlock(rowGroup, chunk, rowStart)))
              }
          }
          val payload = RangeBlocksPayload(inspection.footer.numRows, blocks)
          val artifact = IndexArtifact(
            identity(tableUuid, fileId, fileSizeBytes, fieldId, IndexType.RangeBlocks),
            payload
          )
          artifacts += artifact
        }

        if (types.contains(IndexType.Xray)) {
          val blocks = rowGroups.zipWithIndex.flatMap { case (rowGroup, ordinal) =>
            val rowStart = rowGroupStarts(ordinal)
            chunksByRowGroup(ordinal).toVector.flatMap { chunk =>
              xrayBlocks(
                rowGroup,
                chunk,
                pageIndexes.get((rowGroup.ordinal, chunk.path)),
                rowStart
              )
            }
          }
          artifacts += IndexArtifact(
            identity(tableUuid, fileId, fileSizeBytes, fieldId, IndexType.Xray),
            XrayPayload(inspection.footer.numRows, blocks)
          )
        }

        if (types.contains(IndexType.Synopsis)) {
          val chunkStatistics = chunksByRowGroup.map(_.flatMap(_.statistics))
          val nullCount =
            if (
              chunkStatistics.nonEmpty && chunkStatistics.forall(_.flatMap(_.nullCount).isDefined)
            )
              Some(chunkStatistics.flatMap(_.flatMap(_.nullCount)).sum)
            else None
          val distinctCount =
            if (rowGroups.size == 1) chunkStatistics.headOption.flatten.flatMap(_.distinctCount)
            else None
          val ranges = chunkStatistics.map(_.flatMap(_.usableRange))
          val fileRange =
            if (ranges.nonEmpty && ranges.forall(_.isDefined)) combinedRange(ranges.flatten)
            else None
          artifacts += IndexArtifact(
            identity(tableUuid, fileId, fileSizeBytes, fieldId, IndexType.Synopsis),
            SynopsisPayload(
              rowCount = inspection.footer.numRows,
              rowGroupCount = rowGroups.size,
              hasPageIndex = chunksByRowGroup.flatten.exists(_.pageIndex.complete),
              nullCount = nullCount,
              distinctCount = distinctCount,
              lower = fileRange.map(_.lower),
              upper = fileRange.map(_.upper)
            )
          )
        }
      }
    }

    val metadataBytes = inspection.footer.footerLengthBytes + 8L +
      inspection.columnChunks
        .flatMap(chunk =>
          chunk.pageIndex.columnIndex.toVector ++ chunk.pageIndex.offsetIndex.toVector
        )
        .map(_.length.toLong)
        .sum

    Right(MetadataBuild(artifacts.result(), missing.result(), metadataBytes))
  }

  /** Byte spans for one row group: page-level when the OffsetIndex supplies a complete, valid page
    * grid; otherwise one conservative span for the whole column chunk. The dictionary page (when
    * present) is included in every block so any selected page can decode its values; the planner
    * deduplicates repeated spans.
    */
  private def xrayBlocks(
      rowGroup: RowGroupInspection,
      chunk: ColumnChunkInspection,
      pageIndex: Option[ChunkPageIndex],
      rowGroupStart: Long
  ): Vector[XrayBlock] = {
    val dictionaryRanges = chunk.dictionaryPageOffset match {
      case Some(offset) if offset >= 0L && chunk.dataPageOffset > offset =>
        Vector(XrayRange(offset, chunk.dataPageOffset - offset))
      case _ => Vector.empty
    }
    val pageLevel = pageIndex.flatMap { index =>
      if (
        index.offsets.length != index.pageCount ||
        index.compressedSizes.length != index.pageCount ||
        index.offsets.exists(_ < 0L) ||
        index.compressedSizes.exists(_ <= 0) ||
        index.rowCounts.exists(_ <= 0)
      ) None
      else
        pageBlocks(rowGroup, chunk, Some(index), rowGroupStart).map { bounds =>
          bounds.zipWithIndex.map { case (bound, page) =>
            XrayBlock(
              bound.row,
              dictionaryRanges :+ XrayRange(
                index.offsets(page),
                index.compressedSizes(page).toLong
              )
            )
          }
        }
    }
    pageLevel.getOrElse {
      val start = chunk.dictionaryPageOffset.getOrElse(chunk.dataPageOffset)
      val ranges =
        if (start >= 0L && chunk.totalCompressedBytes > 0L)
          Vector(XrayRange(start, chunk.totalCompressedBytes))
        else Vector.empty
      Vector(XrayBlock(RowBlock(rowGroupStart, rowGroup.numRows), ranges))
    }
  }

  /** Page blocks when the page index exists and its row ranges tile the row group. */
  private def pageBlocks(
      rowGroup: RowGroupInspection,
      chunk: ColumnChunkInspection,
      pageIndex: Option[ChunkPageIndex],
      rowGroupStart: Long
  ): Option[Vector[BlockBounds]] =
    pageIndex.flatMap { index =>
      if (index.pageCount <= 0 || index.pageCount != index.rowCounts.length) None
      else {
        val blocks = (0 until index.pageCount).toVector.map { page =>
          val start = index.firstRowIndex(page)
          val count = index.rowCounts(page).toLong
          val bounds = index.pages(page)
          BlockBounds(
            RowBlock(rowGroupStart + start, count),
            allNull = bounds.nullPage,
            lower = bounds.lower,
            upper = bounds.upper
          )
        }
        if (RowBlocks.coverAll(blocks.map(_.row), rowGroup.numRows)) Some(blocks)
        else None
      }
    }

  private def rowGroupBlock(
      rowGroup: RowGroupInspection,
      chunk: ColumnChunkInspection,
      rowGroupStart: Long
  ): BlockBounds = {
    val allNull = chunk.statistics
      .flatMap(_.nullCount)
      .exists(nulls => rowGroup.numRows > 0L && nulls >= rowGroup.numRows)
    val range = if (allNull) None else chunk.statistics.flatMap(_.usableRange)
    BlockBounds(
      RowBlock(rowGroupStart, rowGroup.numRows),
      allNull = allNull,
      lower = range.map(_.lower),
      upper = range.map(_.upper)
    )
  }

  private def combinedRange(ranges: Vector[ValueRange]): Option[ValueRange] = {
    if (ranges.isEmpty) None
    else {
      var lower = ranges.head.lower
      var upper = ranges.head.upper
      var ok = true
      ranges.tail.foreach { range =>
        if (ok) {
          (RangeValue.compare(range.lower, lower), RangeValue.compare(range.upper, upper)) match {
            case (Some(lowOrder), Some(upOrder)) =>
              if (lowOrder < 0) lower = range.lower
              if (upOrder > 0) upper = range.upper
            case _ => ok = false
          }
        }
      }
      if (ok) ValueRange.between(lower, upper) else None
    }
  }

  private def identity(
      tableUuid: TableUuid,
      fileId: DataFileId,
      fileSizeBytes: Long,
      fieldId: FieldId,
      indexType: IndexType
  ): IndexIdentity =
    IndexIdentity(
      tableUuid = tableUuid,
      fileId = fileId,
      fileSizeBytes = fileSizeBytes,
      fieldId = fieldId,
      indexType = indexType,
      formatVersion = IndexFormatVersion.Current,
      builderVersion = IndexBuilderVersion.Current
    )
}
