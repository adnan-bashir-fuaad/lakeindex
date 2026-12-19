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

/** SF1 pilot runner (Gate G3; paper/BRIEF.md §4–5).
  *
  * For two layouts (unsorted `bench_base.lineitem` and the Spark-sorted copy) and the pilot
  * predicate set, runs the full-scan baseline and the three pruning levels (L1 file, L2 row-group,
  * L3 page) and writes one CSV row per (layout, predicate, level) plus a metadata JSON. The
  * correctness gate is enforced: a level whose row count differs from the full scan makes the
  * process exit non-zero.
  *
  * Outputs (under `--out`): `scans.csv`, `metadata.json`.
  */
object PilotMain {

  final case class Config(unsorted: String, sorted: String, out: Path, tag: String)

  final case class Row(
      layout: String,
      table: String,
      predicate: String,
      result: ScanResult,
      rowsMatchedFull: Long,
      correctnessOk: Boolean,
      accountingOk: Boolean
  )

  val CsvHeader: String =
    "layout,table,predicate,level,files_planned,files_opened,row_groups_total,row_groups_read," +
      "row_groups_stats_pruned,row_groups_index_empty,pages_total,pages_read,rows_decoded," +
      "rows_matched,rows_matched_full,correctness_ok,accounting_ok,bytes_fetched,requests," +
      "footer_bytes,index_bytes,data_bytes"

  def parse(args: List[String]): Either[String, Config] = {
    val unsorted = args.dropWhile(_ != "--unsorted").drop(1).headOption
    val sorted = args.dropWhile(_ != "--sorted").drop(1).headOption
    val out = args.dropWhile(_ != "--out").drop(1).headOption
    val tag = args.dropWhile(_ != "--tag").drop(1).headOption.getOrElse("pilot")
    (unsorted, sorted, out) match {
      case (Some(u), Some(s), Some(o)) => Right(Config(u, s, Paths.get(o), tag))
      case _ =>
        Left("usage: PilotMain --unsorted ns.table --sorted ns.table --out dir [--tag label]")
    }
  }

  def pilotPredicates(shipdate: FieldId, discount: FieldId): Vector[Predicate] = {
    def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt
    Vector(
      Predicate(
        "shipdate-day",
        Vector(Comparison(shipdate, ComparisonOp.Eq, Literal.DateLit(day("1995-06-15"))))
      ),
      Predicate(
        "shipdate-month",
        Vector(
          Comparison(shipdate, ComparisonOp.Ge, Literal.DateLit(day("1995-06-01"))),
          Comparison(shipdate, ComparisonOp.Lt, Literal.DateLit(day("1995-07-01")))
        )
      ),
      Predicate(
        "discount-eq",
        Vector(Comparison(discount, ComparisonOp.Eq, Literal.DoubleLit(0.05d)))
      )
    )
  }

  def main(args: Array[String]): Unit = {
    val config = parse(args.toList) match {
      case Left(error)  => Console.err.println(s"pilot: $error"); sys.exit(2)
      case Right(value) => value
    }
    val settings = SyncConfig.fromEnv(key => sys.env.get(key), "polaris") match {
      case Left(error) =>
        Console.err.println(s"pilot: configuration error: ${error.render}")
        sys.exit(2)
      case Right(value) => value.polaris
    }
    val session = new Tables.Session(settings)
    try {
      val layouts = Vector("unsorted" -> config.unsorted, "sorted" -> config.sorted).map {
        case (name, reference) => (name, reference, session.table(reference))
      }
      val rows = Vector.newBuilder[Row]
      var correctnessOk = true
      var accountingOk = true
      layouts.foreach { case (layoutName, reference, table) =>
        val schema = table.schema()
        def fieldId(name: String): FieldId = {
          val field = Option(schema.findField(name)).getOrElse(
            throw new IllegalArgumentException(s"column '$name' is not in $reference")
          )
          FieldId(field.fieldId())
        }
        val shipdate = fieldId("l_shipdate")
        val discount = fieldId("l_discount")
        val predicates = pilotPredicates(shipdate, discount)
        // Full-scan baseline: all live data files, no pruning of any kind.
        val allFiles = Tables.planFiles(table, None)
        predicates.foreach { predicate =>
          val baseline = MeasurementDriver.scan(table, allFiles, predicate, ScanLevel.Full)
          rows += Row(
            layoutName,
            reference,
            predicate.label,
            baseline,
            baseline.rowsMatched,
            true,
            true
          )
          val filteredFiles =
            Tables.planFiles(table, Some(Tables.icebergExpression(table, predicate)))
          ScanLevel.pruned.foreach { level =>
            val result = MeasurementDriver.scan(table, filteredFiles, predicate, level)
            val ok = result.rowsMatched == baseline.rowsMatched
            if (!ok) correctnessOk = false
            // Independent accounting cross-check (file-size arithmetic): at L1 every row group
            // of every planned file is read, so data bytes must equal the footer-declared
            // compressed chunk sizes of the predicate columns, summed over an uncounted layout
            // pass. The identity bytes = footer + index + data is checked for every row.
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
              baseline.rowsMatched,
              ok,
              levelAccountingOk
            )
          }
        }
      }
      val collected = rows.result()
      writeCsv(collected, config.out.resolve("scans.csv"))
      val metadata = RunMetadata.collect(
        config.tag,
        "layout_unsorted" -> config.unsorted,
        "layout_sorted" -> config.sorted,
        "predicates" -> "shipdate-day;shipdate-month;discount-eq",
        "levels" -> ScanLevel.all.map(_.label).mkString(";"),
        "correctness_ok" -> correctnessOk.toString,
        "accounting_ok" -> accountingOk.toString
      )
      RunMetadata.write(metadata, config.out.resolve("metadata.json"))
      if (!correctnessOk) {
        Console.err.println("pilot: correctness gate FAILED")
        sys.exit(1)
      }
      if (!accountingOk) {
        Console.err.println("pilot: accounting cross-check FAILED")
        sys.exit(1)
      }
      println(s"pilot: wrote ${collected.length} rows to ${config.out.resolve("scans.csv")}")
      println(s"pilot: correctness gate PASSED (all levels equal the full scan)")
      println(s"pilot: accounting cross-check PASSED (L1 data bytes equal footer chunk arithmetic)")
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
