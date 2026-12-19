// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research.pilot

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters._

import org.apache.iceberg.Table
import org.apache.parquet.ParquetReadOptions
import org.apache.parquet.column.ColumnDescriptor
import org.apache.parquet.hadoop.{ParquetFileReader => Reader}
import org.apache.parquet.hadoop.metadata.{ColumnChunkMetaData, ColumnPath}

import lakeindex.metadata.config.SyncConfig
import lakeindex.index._
import lakeindex.model.FieldId
import lakeindex.research._

/** SF10 metadata-only pruning-potential analysis (G4 gap; paper/BRIEF.md §4.2).
  *
  * Reads only footers and page indexes — never data pages — and estimates, per layout and
  * predicate: files kept by Iceberg planning, row groups kept by footer statistics, pages kept by
  * ColumnIndex, and the bytes an L1/L2/L3 scan would transfer from metadata arithmetic (footer +
  * chunk bytes / kept chunk bytes / index + compressed sizes of kept pages + dictionary pages). The
  * page-level estimate excludes page headers and is a slight underestimate; the measured SF1 sweep
  * remains the authoritative I/O accounting.
  */
object MetadataPotentialMain {

  final case class Config(tables: Vector[(String, String)], out: Path, tag: String)

  final case class Row(
      layout: String,
      table: String,
      predicate: String,
      filesPlanned: Long,
      rowGroupsTotal: Long,
      rowGroupsKept: Long,
      rowsTotal: Long,
      rowsKeptRowGroups: Long,
      rowsKeptPages: Long,
      pagesTotal: Long,
      pagesKept: Long,
      indexBytesKept: Long,
      bytesL1: Long,
      bytesL2: Long,
      bytesL3: Long
  )

  val CsvHeader: String =
    "layout,table,predicate,files_planned,row_groups_total,row_groups_kept,rows_total," +
      "rows_kept_rowgroups,rows_kept_pages,pages_total,pages_kept,index_bytes_kept," +
      "bytes_l1_est,bytes_l2_est,bytes_l3_est"

  def parse(args: List[String]): Either[String, Config] = {
    val tables = args.dropWhile(_ != "--tables").drop(1).headOption
    val out = args.dropWhile(_ != "--out").drop(1).headOption
    val tag = args.dropWhile(_ != "--tag").drop(1).headOption.getOrElse("metadata-potential")
    (tables, out) match {
      case (Some(specs), Some(outDir)) =>
        val parsed = specs.split(',').toVector.map(_.trim).filter(_.nonEmpty).map { entry =>
          val equals = entry.indexOf('=')
          if (equals <= 0 || equals == entry.length - 1)
            Left(s"table spec must be label=namespace.table, got '$entry'")
          else Right(entry.substring(0, equals) -> entry.substring(equals + 1))
        }
        parsed.collectFirst { case Left(error) => error } match {
          case Some(error) => Left(error)
          case None =>
            Right(Config(parsed.collect { case Right(v) => v }, Paths.get(outDir), tag))
        }
      case _ =>
        Left(
          "usage: MetadataPotentialMain --tables label=ns.table[,label2=...] --out dir " +
            "--tag label"
        )
    }
  }

  private val baseOptions: ParquetReadOptions = ParquetReadOptions
    .builder()
    .useStatsFilter(false)
    .useDictionaryFilter(false)
    .useBloomFilter(false)
    .useRecordFilter(false)
    .useColumnIndexFilter(false)
    .build()

  def main(args: Array[String]): Unit = {
    val config = parse(args.toList) match {
      case Left(error)  => Console.err.println(s"metadata-potential: $error"); sys.exit(2)
      case Right(value) => value
    }
    val settings = SyncConfig.fromEnv(key => sys.env.get(key), "polaris") match {
      case Left(error) =>
        Console.err.println(s"metadata-potential: configuration error: ${error.render}")
        sys.exit(2)
      case Right(value) => value.polaris
    }
    val session = new Tables.Session(settings)
    val rows = Vector.newBuilder[Row]
    try {
      config.tables.foreach { case (layout, reference) =>
        val table = session.table(reference)
        val schema = table.schema()
        def fieldId(name: String): FieldId =
          Option(schema.findField(name))
            .map(f => FieldId(f.fieldId()))
            .getOrElse(
              throw new IllegalArgumentException(s"column '$name' is not in $reference")
            )
        val predicates = SweepMain.sweepPredicates(
          fieldId("l_shipdate"),
          fieldId("l_receiptdate"),
          fieldId("l_discount")
        )
        predicates.foreach { predicate =>
          rows += analyze(layout, reference, table, predicate)
        }
      }
    } finally session.close()
    val collected = rows.result()
    Files.createDirectories(config.out)
    val csv = (CsvHeader +: collected.map(render)).mkString("", "\n", "\n") + "\n"
    Files.writeString(
      config.out.resolve("sf10-metadata-potential.csv"),
      csv,
      StandardCharsets.UTF_8
    )
    val metadata = RunMetadata.collect(
      config.tag,
      "tables" -> config.tables.map { case (label, ref) => s"$label=$ref" }.mkString(";"),
      "note" -> "metadata-only estimates; page bytes exclude page headers"
    )
    RunMetadata.write(metadata, config.out.resolve("sf10-metadata-potential-metadata.json"))
    collected.foreach(row => println(render(row)))
    println(s"metadata-potential: wrote ${collected.length} rows")
  }

  private def render(row: Row): String =
    Vector(
      row.layout,
      row.table,
      row.predicate,
      row.filesPlanned.toString,
      row.rowGroupsTotal.toString,
      row.rowGroupsKept.toString,
      row.rowsTotal.toString,
      row.rowsKeptRowGroups.toString,
      row.rowsKeptPages.toString,
      row.pagesTotal.toString,
      row.pagesKept.toString,
      row.indexBytesKept.toString,
      row.bytesL1.toString,
      row.bytesL2.toString,
      row.bytesL3.toString
    ).mkString(",")

  private def analyze(
      layout: String,
      reference: String,
      table: Table,
      predicate: Predicate
  ): Row = {
    val io = table.io()
    val files = Tables.planFiles(table, Some(Tables.icebergExpression(table, predicate)))
    val fields = predicate.fields
    val comparisonsByField: Map[FieldId, Vector[Comparison]] =
      fields.map(field => field -> predicate.comparisons.filter(_.fieldId == field)).toMap
    var rowGroupsTotal = 0L
    var rowGroupsKept = 0L
    var rowsTotal = 0L
    var rowsKeptRowGroups = 0L
    var rowsKeptPages = 0L
    var pagesTotal = 0L
    var pagesKept = 0L
    var indexBytesKept = 0L
    var bytesL1 = 0L
    var bytesL2 = 0L
    var bytesL3 = 0L

    files.foreach { file =>
      val log = new ReadLog
      val raw = new CountingInputFile(io.newInputFile(file.path), log)
      val reader = Reader.open(raw, baseOptions)
      try {
        val footerBytes = log.totalBytes
        val schema = reader.getFooter.getFileMetaData.getSchema
        val columns = FileColumns.from(schema)
        val descriptors: Vector[(FieldId, ColumnDescriptor)] = fields.map { fieldId =>
          fieldId -> columns
            .descriptor(fieldId)
            .getOrElse(
              throw new IllegalArgumentException(
                s"field id ${fieldId.value} is not mapped in ${file.path}"
              )
            )
        }
        val pathsByField: Map[FieldId, ColumnPath] = descriptors.map { case (fieldId, d) =>
          fieldId -> ColumnPath.get(d.getPath: _*)
        }.toMap
        val blocks = reader.getRowGroups.asScala.toVector
        blocks.foreach { block =>
          rowGroupsTotal += 1
          rowsTotal += block.getRowCount
          val chunks: Vector[(FieldId, Option[ColumnChunkMetaData])] = fields.map { fieldId =>
            fieldId -> block.getColumns.asScala.find(_.getPath == pathsByField(fieldId))
          }
          val chunkBytes = chunks.map(_._2.map(_.getTotalSize).getOrElse(0L)).sum
          bytesL1 += chunkBytes
          val statsKept = chunks.forall { case (fieldId, chunk) =>
            chunk match {
              case None => true
              case Some(metadata) =>
                val bounds = StatsBounds.fromColumn(metadata, block.getRowCount)
                comparisonsByField(fieldId).forall(comparison =>
                  PredicateOps
                    .intervalMayMatch(comparison, bounds.lower, bounds.upper, bounds.allNull)
                )
            }
          }
          if (statsKept) {
            rowGroupsKept += 1
            rowsKeptRowGroups += block.getRowCount
            bytesL2 += chunkBytes
            val indexed: Vector[(FieldId, ColumnChunkMetaData, Option[ChunkPageIndex])] =
              chunks.collect { case (fieldId, Some(chunk)) =>
                (fieldId, chunk, PageIndexes.read(reader, chunk, block.getRowCount))
              }
            var combined: Vector[(Long, Long)] = Vector((0L, block.getRowCount - 1L))
            indexed.foreach { case (fieldId, chunk, index) =>
              index.foreach { pages =>
                indexBytesKept += indexLengths(chunk)
                pagesTotal += pages.pageCount
                val kept = PageIndexes.mayMatchPages(pages, comparisonsByField(fieldId))
                val ranges = mergeRanges(kept.map { i =>
                  (pages.firstRowIndex(i), pages.firstRowIndex(i) + pages.rowCounts(i) - 1L)
                })
                combined = intersectRanges(combined, ranges)
              }
            }
            rowsKeptPages += rowsIn(combined)
            indexed.foreach { case (_, chunk, index) =>
              index match {
                case Some(pages) =>
                  val keptPages = pages.pages.indices.filter { i =>
                    val start = pages.firstRowIndex(i)
                    val end = start + pages.rowCounts(i) - 1L
                    combined.exists(range => start <= range._2 && end >= range._1)
                  }
                  pagesKept += keptPages.length
                  if (keptPages.nonEmpty) {
                    bytesL3 += dictionaryBytes(chunk)
                    bytesL3 += keptPages.map(pages.compressedSizes).sum
                  }
                case None =>
                  bytesL3 += chunk.getTotalSize // no page index: the whole chunk is read
              }
            }
          }
        }
        // The footer is read once per opened file at every level.
        bytesL1 += footerBytes
        bytesL2 += footerBytes
        bytesL3 += footerBytes
      } finally reader.close()
    }

    Row(
      layout = layout,
      table = reference,
      predicate = predicate.label,
      filesPlanned = files.length.toLong,
      rowGroupsTotal = rowGroupsTotal,
      rowGroupsKept = rowGroupsKept,
      rowsTotal = rowsTotal,
      rowsKeptRowGroups = rowsKeptRowGroups,
      rowsKeptPages = rowsKeptPages,
      pagesTotal = pagesTotal,
      pagesKept = pagesKept,
      indexBytesKept = indexBytesKept,
      bytesL1 = bytesL1,
      bytesL2 = bytesL2,
      bytesL3 = bytesL3
    )
  }

  private def indexLengths(chunk: ColumnChunkMetaData): Long = {
    val columnIndex = chunk.getColumnIndexReference
    val offsetIndex = chunk.getOffsetIndexReference
    (if (columnIndex == null) 0L else columnIndex.getLength.toLong) +
      (if (offsetIndex == null) 0L else offsetIndex.getLength.toLong)
  }

  private def dictionaryBytes(chunk: ColumnChunkMetaData): Long = {
    val dict = chunk.getDictionaryPageOffset
    val data = chunk.getFirstDataPageOffset
    if (dict > 0L && dict < data) data - dict else 0L
  }

  private def mergeRanges(ranges: Vector[(Long, Long)]): Vector[(Long, Long)] = {
    val sorted = ranges.filter { case (start, end) => end >= start }.sortBy(_._1)
    sorted.foldLeft(Vector.empty[(Long, Long)]) { case (acc, (start, end)) =>
      acc.lastOption match {
        case Some((lastStart, lastEnd)) if start <= lastEnd + 1L =>
          acc.init :+ ((lastStart, math.max(lastEnd, end)))
        case _ => acc :+ ((start, end))
      }
    }
  }

  private def intersectRanges(
      left: Vector[(Long, Long)],
      right: Vector[(Long, Long)]
  ): Vector[(Long, Long)] = {
    val result = Vector.newBuilder[(Long, Long)]
    var i = 0
    var j = 0
    while (i < left.length && j < right.length) {
      val start = math.max(left(i)._1, right(j)._1)
      val end = math.min(left(i)._2, right(j)._2)
      if (start <= end) result += ((start, end))
      if (left(i)._2 < right(j)._2) i += 1 else j += 1
    }
    result.result()
  }

  private def rowsIn(ranges: Vector[(Long, Long)]): Long =
    ranges.map { case (start, end) => end - start + 1L }.sum
}
