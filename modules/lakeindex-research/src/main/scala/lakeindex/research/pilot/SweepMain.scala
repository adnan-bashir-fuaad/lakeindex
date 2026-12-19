// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research.pilot

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.LocalDate

import lakeindex.metadata.config.SyncConfig
import lakeindex.index._
import lakeindex.model.FieldId
import lakeindex.research._

/** G4 factor sweep on TPC-H SF1 `lineitem` (Gate G4; paper/BRIEF.md §4.2–4.3).
  *
  * Layouts are prepared externally (unsorted Trino-written table; Spark/Iceberg rewrite variants:
  * sorted, different page-row limits, row-group size, file size, z-order), predicates span point
  * lookups, ranges at 0.1–50 % selectivity, a correlated column, and a two-column conjunction. For
  * every (layout, predicate) the measurement driver runs L1–L3; the full-scan baseline is computed
  * once per predicate on the first layout (all layouts hold the same rows).
  *
  * Outputs under `--out`: `sweep.csv`, `metadata.json`.
  */
object SweepMain {

  final case class Config(layouts: Vector[(String, String)], out: Path, tag: String)

  final case class Row(
      layout: String,
      table: String,
      predicate: String,
      result: ScanResult,
      rowsMatchedFull: Long,
      tableRows: Long,
      correctnessOk: Boolean,
      accountingOk: Boolean
  )

  val CsvHeader: String =
    "layout,table,predicate,level,files_planned,files_opened,row_groups_total,row_groups_read," +
      "row_groups_stats_pruned,row_groups_index_empty,pages_total,pages_read,rows_decoded," +
      "rows_matched,rows_matched_full,table_rows,correctness_ok,accounting_ok,bytes_fetched," +
      "requests,footer_bytes,index_bytes,data_bytes"

  def parse(args: List[String]): Either[String, Config] = {
    val layoutsText = args.dropWhile(_ != "--layouts").drop(1).headOption
    val out = args.dropWhile(_ != "--out").drop(1).headOption
    val tag = args.dropWhile(_ != "--tag").drop(1).headOption.getOrElse("sweep")
    (layoutsText, out) match {
      case (Some(spec), Some(outDir)) =>
        val parsed = spec.split(',').toVector.map(_.trim).filter(_.nonEmpty).map { entry =>
          val equals = entry.indexOf('=')
          if (equals <= 0 || equals == entry.length - 1)
            Left(s"layout spec must be name=namespace.table, got '$entry'")
          else Right(entry.substring(0, equals) -> entry.substring(equals + 1))
        }
        parsed.collectFirst { case Left(error) => error } match {
          case Some(error) => Left(error)
          case None => Right(Config(parsed.collect { case Right(v) => v }, Paths.get(outDir), tag))
        }
      case _ =>
        Left("usage: SweepMain --layouts name=ns.table[,name2=ns.table2] --out dir [--tag label]")
    }
  }

  def sweepPredicates(
      shipdate: FieldId,
      receiptdate: FieldId,
      discount: FieldId
  ): Vector[Predicate] = {
    def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt
    def dayPlus(text: String, days: Long): Int = day(text) + days.toInt
    val dateRange: (FieldId, String, Long) => Vector[Comparison] = (field, start, days) =>
      Vector(
        Comparison(field, ComparisonOp.Ge, Literal.DateLit(day(start))),
        Comparison(field, ComparisonOp.Lt, Literal.DateLit(dayPlus(start, days)))
      )
    Vector(
      Predicate(
        "shipdate-point",
        Vector(Comparison(shipdate, ComparisonOp.Eq, Literal.DateLit(day("1995-06-15"))))
      ),
      Predicate("shipdate-0.1pct", dateRange(shipdate, "1995-06-01", 3L)),
      Predicate("shipdate-1pct", dateRange(shipdate, "1995-06-01", 25L)),
      Predicate("shipdate-10pct", dateRange(shipdate, "1995-01-01", 254L)),
      Predicate("shipdate-50pct", dateRange(shipdate, "1993-07-01", 1268L)),
      Predicate("receipt-1pct", dateRange(receiptdate, "1995-06-10", 25L)),
      Predicate(
        "conj-10pct-discount",
        dateRange(shipdate, "1995-01-01", 254L) :+
          Comparison(discount, ComparisonOp.Eq, Literal.DoubleLit(0.05d))
      )
    )
  }

  def main(args: Array[String]): Unit = {
    val config = parse(args.toList) match {
      case Left(error)  => Console.err.println(s"sweep: $error"); sys.exit(2)
      case Right(value) => value
    }
    require(config.layouts.nonEmpty, "sweep: at least one layout is required")
    val settings = SyncConfig.fromEnv(key => sys.env.get(key), "polaris") match {
      case Left(error) =>
        Console.err.println(s"sweep: configuration error: ${error.render}")
        sys.exit(2)
      case Right(value) => value.polaris
    }
    val session = new Tables.Session(settings)
    try {
      val layouts = config.layouts.map { case (name, reference) =>
        (name, reference, session.table(reference))
      }
      def predicatesFor(table: org.apache.iceberg.Table): Vector[Predicate] = {
        val schema = table.schema()
        def fieldId(name: String): FieldId =
          Option(schema.findField(name))
            .map(f => FieldId(f.fieldId()))
            .getOrElse(
              throw new IllegalArgumentException(s"column '$name' is not in the table schema")
            )
        sweepPredicates(fieldId("l_shipdate"), fieldId("l_receiptdate"), fieldId("l_discount"))
      }
      // Baselines: one full scan per predicate on the first layout; all layouts hold the same rows.
      val (_, firstReference, firstTable) = layouts.head
      val firstAllFiles = Tables.planFiles(firstTable, None)
      val baselines = predicatesFor(firstTable).map { predicate =>
        val baseline = MeasurementDriver.scan(firstTable, firstAllFiles, predicate, ScanLevel.Full)
        predicate.label -> ((baseline.rowsMatched, baseline.rowsDecoded))
      }.toMap
      println(s"sweep: baselines from $firstReference: $baselines")

      val rows = Vector.newBuilder[Row]
      var correctnessOk = true
      var accountingOk = true
      layouts.foreach { case (layoutName, reference, table) =>
        val predicates = predicatesFor(table)
        predicates.foreach { predicate =>
          val (expectedMatches, tableRows) = baselines(predicate.label)
          val filteredFiles =
            Tables.planFiles(table, Some(Tables.icebergExpression(table, predicate)))
          ScanLevel.pruned.foreach { level =>
            val result = MeasurementDriver.scan(table, filteredFiles, predicate, level)
            val ok = result.rowsMatched == expectedMatches
            if (!ok) correctnessOk = false
            val expectedL1DataBytes =
              if (level == ScanLevel.Files)
                Some(
                  filteredFiles
                    .map(file =>
                      FileLayout
                        .inspect(table.io(), file.path, predicate.fields)
                        .compressedChunkBytes(predicate.fields)
                    )
                    .sum
                )
              else None
            val identityOk = result.accounting.bytesFetched ==
              result.accounting.footerBytes + result.accounting.indexBytes +
              result.accounting.dataBytes
            val levelAccountingOk =
              identityOk && expectedL1DataBytes.forall(_ == result.accounting.dataBytes)
            if (!levelAccountingOk) accountingOk = false
            rows += Row(
              layoutName,
              reference,
              predicate.label,
              result,
              expectedMatches,
              tableRows,
              ok,
              levelAccountingOk
            )
          }
        }
      }
      val collected = rows.result()
      writeCsv(collected, config.out.resolve("sweep.csv"))
      val metadata = RunMetadata.collect(
        config.tag,
        "layouts" -> config.layouts.map { case (name, ref) => s"$name=$ref" }.mkString(";"),
        "predicates" -> predicatesFor(firstTable).map(_.label).mkString(";"),
        "levels" -> ScanLevel.pruned.map(_.label).mkString(";"),
        "correctness_ok" -> correctnessOk.toString,
        "accounting_ok" -> accountingOk.toString
      )
      RunMetadata.write(metadata, config.out.resolve("metadata.json"))
      if (!correctnessOk) {
        Console.err.println("sweep: correctness gate FAILED")
        sys.exit(1)
      }
      if (!accountingOk) {
        Console.err.println("sweep: accounting cross-check FAILED")
        sys.exit(1)
      }
      println(s"sweep: wrote ${collected.length} rows to ${config.out.resolve("sweep.csv")}")
      println("sweep: correctness gate PASSED")
      println("sweep: accounting cross-check PASSED")
    } finally session.close()
  }

  private def writeCsv(rows: Vector[Row], path: Path): Unit = {
    Option(path.getParent).foreach(Files.createDirectories(_))
    val lines = CsvHeader +: rows.map { row =>
      val result = row.result
      val accounting = result.accounting
      Vector(
        row.layout,
        row.table,
        row.predicate,
        result.level.label,
        result.filesPlanned.toString,
        result.filesOpened.toString,
        result.rowGroupsTotal.toString,
        result.rowGroupsRead.toString,
        result.rowGroupsStatsPruned.toString,
        result.rowGroupsIndexEmpty.toString,
        result.pagesTotal.toString,
        result.pagesRead.toString,
        result.rowsDecoded.toString,
        result.rowsMatched.toString,
        row.rowsMatchedFull.toString,
        row.tableRows.toString,
        row.correctnessOk.toString,
        row.accountingOk.toString,
        accounting.bytesFetched.toString,
        accounting.requests.toString,
        accounting.footerBytes.toString,
        accounting.indexBytes.toString,
        accounting.dataBytes.toString
      ).mkString(",")
    }
    Files.writeString(path, lines.mkString("", "\n", "\n"), StandardCharsets.UTF_8)
  }
}
