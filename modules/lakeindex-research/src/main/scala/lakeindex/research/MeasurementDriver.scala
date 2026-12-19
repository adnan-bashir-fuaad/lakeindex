// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research

import scala.jdk.CollectionConverters._

import org.apache.iceberg.Table
import org.apache.iceberg.io.FileIO
import org.apache.parquet.ParquetReadOptions
import org.apache.parquet.column.ColumnDescriptor
import org.apache.parquet.column.impl.ColumnReadStoreImpl
import org.apache.parquet.column.page.PageReadStore
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.{BlockMetaData, ColumnChunkMetaData, ColumnPath}
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName

import lakeindex.index._
import lakeindex.model.FieldId
import lakeindex.parquet.RangeValue

/** Pruning levels of the I/O-accounting measurement driver (paper/BRIEF.md §4.1).
  *
  * Every level starts from the same Iceberg file plan; each level adds one pruning source:
  *   - `Files` (L1): Iceberg manifest/metrics file-level pruning only.
  *   - `RowGroups` (L2): + conservative Parquet row-group statistics pruning.
  *   - `Pages` (L3): + page pruning through ColumnIndex/OffsetIndex (parquet-mr ColumnIndexFilter).
  *   - `Full` (L0): no pruning at all — the correctness baseline (every file, row group and page).
  */
sealed trait ScanLevel extends Product with Serializable {
  def label: String
}

object ScanLevel {
  case object Full extends ScanLevel { val label: String = "L0-full" }
  case object Files extends ScanLevel { val label: String = "L1-files" }
  case object RowGroups extends ScanLevel { val label: String = "L2-rowgroups" }
  case object Pages extends ScanLevel { val label: String = "L3-pages" }

  val pruned: Vector[ScanLevel] = Vector(Files, RowGroups, Pages)
  val all: Vector[ScanLevel] = Full +: pruned

  def fromLabel(label: String): Option[ScanLevel] = all.find(_.label == label)
}

/** One data file selected by the Iceberg plan for the scan. */
final case class PlannedFile(path: String, sizeBytes: Long)

final case class FileScanResult(
    path: String,
    opened: Boolean,
    rowGroupsTotal: Int,
    rowGroupsRead: Int,
    rowGroupsStatsPruned: Int,
    rowGroupsIndexEmpty: Int,
    pagesTotal: Long,
    pagesRead: Long,
    rowsDecoded: Long,
    rowsMatched: Long,
    accounting: Accounting
)

final case class ScanResult(
    level: ScanLevel,
    filesPlanned: Int,
    filesOpened: Int,
    rowGroupsTotal: Long,
    rowGroupsRead: Long,
    rowGroupsStatsPruned: Long,
    rowGroupsIndexEmpty: Long,
    pagesTotal: Long,
    pagesRead: Long,
    rowsDecoded: Long,
    rowsMatched: Long,
    accounting: Accounting,
    perFile: Vector[FileScanResult]
)

/** I/O-accounting measurement driver: Iceberg planning supplies the file plan; this measurement
  * driver plans, reads and decodes Parquet through the toggles of [[ScanLevel]] while counting
  * every read.
  *
  * The measurement driver evaluates the predicate itself on decoded column values, so the row count
  * it returns is independent of any pruning decision; equality across levels and against the full
  * scan is the correctness gate.
  */
object MeasurementDriver {

  /** Measurement driver entry over an Iceberg table: the table supplies the file IO and the column
    * names used to build the parquet-mr filter predicate.
    */
  def scan(
      table: Table,
      files: Vector[PlannedFile],
      predicate: Predicate,
      level: ScanLevel
  ): ScanResult =
    scanWith(table.io(), Tables.fieldNameResolver(table), files, predicate, level)

  /** Measurement driver entry over an explicit FileIO and column-name resolver (used by fixture
    * tests).
    */
  def scanWith(
      io: FileIO,
      nameOf: FieldId => String,
      files: Vector[PlannedFile],
      predicate: Predicate,
      level: ScanLevel
  ): ScanResult = {
    val perFile = files.map(file => scanFile(io, file, predicate, level, nameOf))
    val opened = perFile.filter(_.opened)
    ScanResult(
      level = level,
      filesPlanned = files.length,
      filesOpened = opened.length,
      rowGroupsTotal = perFile.map(_.rowGroupsTotal.toLong).sum,
      rowGroupsRead = perFile.map(_.rowGroupsRead.toLong).sum,
      rowGroupsStatsPruned = perFile.map(_.rowGroupsStatsPruned.toLong).sum,
      rowGroupsIndexEmpty = perFile.map(_.rowGroupsIndexEmpty.toLong).sum,
      pagesTotal = perFile.map(_.pagesTotal).sum,
      pagesRead = perFile.map(_.pagesRead).sum,
      rowsDecoded = perFile.map(_.rowsDecoded).sum,
      rowsMatched = perFile.map(_.rowsMatched).sum,
      accounting = Accounting(
        bytesFetched = perFile.map(_.accounting.bytesFetched).sum,
        requests = perFile.map(_.accounting.requests).sum,
        footerBytes = perFile.map(_.accounting.footerBytes).sum,
        indexBytes = perFile.map(_.accounting.indexBytes).sum,
        dataBytes = perFile.map(_.accounting.dataBytes).sum
      ),
      perFile = perFile
    )
  }

  private def readOptions(
      predicate: Predicate,
      level: ScanLevel,
      nameOf: FieldId => String
  ): ParquetReadOptions = level match {
    case ScanLevel.Pages =>
      ParquetReadOptions
        .builder()
        .useStatsFilter(false)
        .useDictionaryFilter(false)
        .useBloomFilter(false)
        .useRecordFilter(false)
        .useColumnIndexFilter(true)
        .withRecordFilter(ParquetFilter.compatFilter(predicate, nameOf))
        .build()
    case _ =>
      ParquetReadOptions
        .builder()
        .useStatsFilter(false)
        .useDictionaryFilter(false)
        .useBloomFilter(false)
        .useRecordFilter(false)
        .useColumnIndexFilter(false)
        .build()
  }

  private def scanFile(
      io: FileIO,
      file: PlannedFile,
      predicate: Predicate,
      level: ScanLevel,
      nameOf: FieldId => String
  ): FileScanResult = {
    val log = new ReadLog
    val counting = new CountingInputFile(io.newInputFile(file.path), log)
    val reader = ParquetFileReader.open(counting, readOptions(predicate, level, nameOf))
    var eventsAtOpen = 0
    var indexRanges = Vector.empty[Accounting.Range]
    var rowGroupsTotal = 0
    var rowGroupsRead = 0
    var rowGroupsStatsPruned = 0
    var rowGroupsIndexEmpty = 0
    var rowsDecoded = 0L
    var rowsMatched = 0L
    try {
      eventsAtOpen = log.eventCount
      val footer = reader.getFooter
      val schema = footer.getFileMetaData.getSchema
      val createdBy = Option(footer.getFileMetaData.getCreatedBy).getOrElse("")
      val columns = FileColumns.from(schema)
      val fields = predicate.fields
      val descriptors: Vector[ColumnDescriptor] = fields.map { fieldId =>
        val descriptor = columns
          .descriptor(fieldId)
          .getOrElse(
            throw new IllegalArgumentException(
              s"field id ${fieldId.value} is not mapped in ${file.path}"
            )
          )
        val description = descriptor.getPath.mkString(".")
        predicate.comparisons
          .filter(_.fieldId == fieldId)
          .foreach(c =>
            PredicateValidation.requireFits(
              c,
              descriptor.getPrimitiveType.getPrimitiveTypeName,
              description
            )
          )
        descriptor
      }
      reader.setRequestedSchema(descriptors.asJava)
      val blocks = reader.getRowGroups.asScala.toVector
      val pathSet = descriptors.map(d => ColumnPath.get(d.getPath: _*)).toSet
      indexRanges = blocks
        .flatMap { block =>
          block.getColumns.asScala.filter(chunk => pathSet.contains(chunk.getPath))
        }
        .flatMap { chunk =>
          val columnIndex = chunk.getColumnIndexReference
          val offsetIndex = chunk.getOffsetIndexReference
          Vector(columnIndex, offsetIndex).filter(_ != null).map { reference =>
            Accounting.Range(reference.getOffset, reference.getLength.toLong)
          }
        }
      val comparisonsByField: Map[FieldId, Vector[Comparison]] =
        fields.map(fieldId => fieldId -> predicate.comparisons.filter(_.fieldId == fieldId)).toMap

      blocks.indices.foreach { rowGroup =>
        rowGroupsTotal += 1
        val block = blocks(rowGroup)
        val statsMayMatch = fields.forall { fieldId =>
          val descriptor = descriptors(fields.indexOf(fieldId))
          val chunk = chunkOf(block, descriptor)
          chunk match {
            case None => true // no chunk metadata: cannot prune (conservative)
            case Some(metadata) =>
              val bounds = StatsBounds.fromColumn(metadata, block.getRowCount)
              comparisonsByField(fieldId).forall(comparison =>
                PredicateOps.intervalMayMatch(
                  comparison,
                  bounds.lower,
                  bounds.upper,
                  bounds.allNull
                )
              )
          }
        }
        val shouldRead = level match {
          case ScanLevel.Full | ScanLevel.Files      => true
          case ScanLevel.RowGroups | ScanLevel.Pages => statsMayMatch
        }
        if (!shouldRead) rowGroupsStatsPruned += 1
        else {
          val store: PageReadStore = level match {
            case ScanLevel.Pages => reader.readFilteredRowGroup(rowGroup)
            case _               => reader.readRowGroup(rowGroup)
          }
          if (store == null) rowGroupsIndexEmpty += 1
          else {
            rowGroupsRead += 1
            try {
              val outcome = decodeStore(
                store,
                schema,
                createdBy,
                descriptors,
                fields,
                comparisonsByField
              )
              rowsDecoded += outcome._1
              rowsMatched += outcome._2
            } finally store.close()
          }
        }
      }
    } finally reader.close()

    val events = log.snapshot
    val accounting = Accounting.classify(events, eventsAtOpen, indexRanges)
    val layout = FileLayout.inspect(io, file.path, predicate.fields)
    val postOpenEvents = events.drop(eventsAtOpen)
    FileScanResult(
      path = file.path,
      opened = true,
      rowGroupsTotal = rowGroupsTotal,
      rowGroupsRead = rowGroupsRead,
      rowGroupsStatsPruned = rowGroupsStatsPruned,
      rowGroupsIndexEmpty = rowGroupsIndexEmpty,
      pagesTotal = layout.pagesTotal(predicate.fields),
      pagesRead = layout.pagesRead(predicate.fields, postOpenEvents),
      rowsDecoded = rowsDecoded,
      rowsMatched = rowsMatched,
      accounting = accounting
    )
  }

  private def chunkOf(
      block: BlockMetaData,
      descriptor: ColumnDescriptor
  ): Option[ColumnChunkMetaData] = {
    val path = ColumnPath.get(descriptor.getPath: _*)
    block.getColumns.asScala.find(_.getPath == path)
  }

  /** Decodes the predicate columns of one row group store and counts matching rows.
    *
    * `store.getRowCount` is the number of rows this store delivers: all rows of the row group for
    * unfiltered reads; the rows selected by the ColumnIndex-derived RowRanges for filtered reads
    * (the `SynchronizingColumnReader` inside `ColumnReadStoreImpl` skips rows in pruned pages).
    */
  private def decodeStore(
      store: PageReadStore,
      schema: MessageType,
      createdBy: String,
      descriptors: Vector[ColumnDescriptor],
      fields: Vector[FieldId],
      comparisonsByField: Map[FieldId, Vector[Comparison]]
  ): (Long, Long) = {
    val rows = store.getRowCount
    if (rows <= 0L) return (0L, 0L)
    val readStore = new ColumnReadStoreImpl(
      store,
      new GroupRecordConverter(schema).getRootConverter(),
      schema,
      createdBy
    )
    val readers = descriptors.map(readStore.getColumnReader)
    val maxDefinitions = descriptors.map(_.getMaxDefinitionLevel)
    val physicalTypes = descriptors.map(_.getPrimitiveType.getPrimitiveTypeName)
    val comparisons = fields.map(comparisonsByField)
    var matched = 0L
    var row = 0L
    while (row < rows) {
      var ok = true
      var column = 0
      while (column < readers.length) {
        val reader = readers(column)
        if (reader.getCurrentDefinitionLevel == maxDefinitions(column)) {
          val value = readValue(reader, physicalTypes(column))
          val cmps = comparisons(column)
          var c = 0
          while (c < cmps.length) {
            if (!PredicateOps.matches(cmps(c), value)) ok = false
            c += 1
          }
        } else {
          // NULL never satisfies a comparison (three-valued logic).
          ok = false
        }
        column += 1
      }
      if (ok) matched += 1
      var consume = 0
      while (consume < readers.length) {
        readers(consume).consume()
        consume += 1
      }
      row += 1
    }
    (rows, matched)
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
}
