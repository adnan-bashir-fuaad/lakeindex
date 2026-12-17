// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research.pilot

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import lakeindex.metadata.config.SyncConfig
import lakeindex.model.{DataFileId, TableUuid}
import lakeindex.parquet.{InspectorVersion, InspectionKey, ParquetInspector}
import lakeindex.research._

/** Writer study (PLAN R3.5): do the files our stack writes carry Parquet ColumnIndex/OffsetIndex,
  * and how large are the index structures relative to the data chunks?
  *
  * Inspects a deterministic sample of live data files per table with the Phase 3 inspector (footer
  * read only; never data pages). One CSV row per (label, file) plus a metadata JSON.
  */
object WriterStudyMain {

  final case class TableSpec(label: String, reference: String)

  final case class Config(
      tables: Vector[TableSpec],
      sample: Int,
      out: Path,
      metadata: Path,
      tag: String
  )

  val CsvHeader: String =
    "label,table,file,file_bytes,row_groups,column_chunks_with_field_id,chunks_with_column_index," +
      "chunks_with_offset_index,column_index_bytes,offset_index_bytes,data_chunk_bytes," +
      "index_ratio"

  def parse(args: List[String]): Either[String, Config] = {
    val tables = args.dropWhile(_ != "--tables").drop(1).headOption
    val sample = args.dropWhile(_ != "--sample").drop(1).headOption.flatMap(_.toIntOption)
    val out = args.dropWhile(_ != "--out").drop(1).headOption
    val metadata = args.dropWhile(_ != "--metadata").drop(1).headOption
    val tag = args.dropWhile(_ != "--tag").drop(1).headOption.getOrElse("writer-study")
    (tables, sample, out, metadata) match {
      case (Some(specs), Some(n), Some(o), Some(m)) if n > 0 =>
        val parsed = specs.split(',').toVector.map(_.trim).filter(_.nonEmpty).map { spec =>
          val colon = spec.indexOf(':')
          if (colon <= 0) Left(s"table spec must be label:namespace.table, got '$spec'")
          else Right(TableSpec(spec.substring(0, colon), spec.substring(colon + 1)))
        }
        parsed.collectFirst { case Left(error) => error } match {
          case Some(error) => Left(error)
          case None =>
            Right(Config(parsed.collect { case Right(t) => t }, n, Paths.get(o), Paths.get(m), tag))
        }
      case _ =>
        Left(
          "usage: WriterStudyMain --tables label:ns.table[,label2:ns.table] --sample N --out csv " +
            "--metadata json [--tag label]"
        )
    }
  }

  def main(args: Array[String]): Unit = {
    val config = parse(args.toList) match {
      case Left(error)  => Console.err.println(s"writer-study: $error"); sys.exit(2)
      case Right(value) => value
    }
    val settings = SyncConfig.fromEnv(key => sys.env.get(key), "polaris") match {
      case Left(error) =>
        Console.err.println(s"writer-study: configuration error: ${error.render}")
        sys.exit(2)
      case Right(value) => value.polaris
    }
    val inspector = new ParquetInspector()
    val session = new Tables.Session(settings)
    val lines = Vector.newBuilder[String]
    try {
      config.tables.foreach { spec =>
        val table = session.table(spec.reference)
        val tableUuid = TableUuid(table.uuid())
        val files = Tables.planFiles(table, None).sortBy(_.path)
        val sampled = sampleEvenly(files, config.sample)
        sampled.foreach { file =>
          val input = new CountingInputFile(
            table.io().newInputFile(file.path),
            new ReadLog
          )
          val key = InspectionKey(tableUuid, DataFileId(file.path), InspectorVersion.Current)
          inspector.inspect(input, key) match {
            case Left(error) =>
              Console.err.println(s"writer-study: ${file.path}: ${error.detail}")
              sys.exit(1)
            case Right(inspection) =>
              val chunks = inspection.columnChunks.filter(_.fieldId.isDefined)
              val withColumnIndex = chunks.count(_.pageIndex.columnIndex.isDefined)
              val withOffsetIndex = chunks.count(_.pageIndex.offsetIndex.isDefined)
              val columnIndexBytes =
                chunks.flatMap(_.pageIndex.columnIndex).map(_.length.toLong).sum
              val offsetIndexBytes =
                chunks.flatMap(_.pageIndex.offsetIndex).map(_.length.toLong).sum
              val dataBytes = chunks.map(_.totalCompressedBytes).sum
              val ratio =
                if (dataBytes <= 0L) 0.0d
                else (columnIndexBytes + offsetIndexBytes).toDouble / dataBytes.toDouble
              lines += Vector(
                spec.label,
                spec.reference,
                file.path,
                inspection.fileSizeBytes.toString,
                inspection.rowGroups.length.toString,
                chunks.length.toString,
                withColumnIndex.toString,
                withOffsetIndex.toString,
                columnIndexBytes.toString,
                offsetIndexBytes.toString,
                dataBytes.toString,
                f"$ratio%.6f"
              ).mkString(",")
          }
        }
      }
    } finally session.close()

    val csv = (CsvHeader +: lines.result()).mkString("", "\n", "\n")
    Option(config.out.getParent).foreach(Files.createDirectories(_))
    Files.writeString(config.out, csv, StandardCharsets.UTF_8)
    val metadata = RunMetadata.collect(
      config.tag,
      "tables" -> config.tables.map(t => s"${t.label}=${t.reference}").mkString(";"),
      "sample_per_table" -> config.sample.toString
    )
    RunMetadata.write(metadata, config.metadata)
    println(s"writer-study: wrote ${config.out}")
  }

  private def sampleEvenly(files: Vector[PlannedFile], sample: Int): Vector[PlannedFile] =
    if (files.length <= sample) files
    else (0 until sample).toVector.map(i => files(i * files.length / sample))
}
