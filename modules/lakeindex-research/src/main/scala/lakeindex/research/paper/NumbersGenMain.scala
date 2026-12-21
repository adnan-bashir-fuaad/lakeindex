// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research.paper

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

/** Generates the shared `evidence/numbers.tex` and `numbers.json`.
  *
  * Paper numbers are computed from the committed paper CSVs; system numbers come only from
  * `measured` rows in `evidence/measurements.csv`. No value is typed into an artifact by hand.
  * Regeneration is deterministic (fixed order, no timestamps), so a rerun is byte-identical.
  */
object NumbersGenMain {

  final case class Table(header: Vector[String], rows: Vector[Map[String, String]]) {
    def select(filters: (String, String)*): Map[String, String] = {
      val matches =
        rows.filter(row => filters.forall { case (key, value) => row.get(key).contains(value) })
      require(
        matches.length == 1,
        s"expected exactly one row for ${filters.mkString(", ")}; found ${matches.length}"
      )
      matches.head
    }

    def where(filters: (String, String)*): Vector[Map[String, String]] =
      rows.filter(row => filters.forall { case (key, value) => row.get(key).contains(value) })
  }

  def parseCsv(path: Path): Table = {
    val lines =
      Files.readAllLines(path, StandardCharsets.UTF_8).toArray(new Array[String](0)).toVector
    val nonEmpty = lines.map(_.trim).filter(_.nonEmpty)
    require(nonEmpty.nonEmpty, s"$path is empty")
    val header = nonEmpty.head.split(",", -1).toVector
    val rows = nonEmpty.tail.map { line =>
      val cells = line.split(",", -1).toVector
      require(cells.length == header.length, s"$path: malformed row: $line")
      header.zip(cells).toMap
    }
    Table(header, rows)
  }

  def main(args: Array[String]): Unit = {
    val dataDir = args
      .dropWhile(_ != "--data")
      .drop(1)
      .headOption
      .map(Paths.get(_))
      .getOrElse(
        Paths.get("paper/data")
      )
    val evidenceDir = args
      .dropWhile(_ != "--evidence")
      .drop(1)
      .headOption
      .map(Paths.get(_))
      .getOrElse(Paths.get("evidence"))
    val pilot = parseCsv(dataDir.resolve("pilot-summary.csv"))
    val sweep = parseCsv(dataDir.resolve("sweep-summary.csv"))
    val writer = parseCsv(dataDir.resolve("writer-study.csv"))

    val macros = Vector.newBuilder[(String, String)]

    // --- writer study ------------------------------------------------------
    val trinoRows = writer.where("label" -> "trino")
    val sparkRows = writer.where("label" -> "spark")
    val trinoChunks = trinoRows.map(row => int(row, "column_chunks_with_field_id")).sum
    val trinoWithColumn = trinoRows.map(row => int(row, "chunks_with_column_index")).sum
    val trinoWithOffset = trinoRows.map(row => int(row, "chunks_with_offset_index")).sum
    val sparkChunks = sparkRows.map(row => int(row, "column_chunks_with_field_id")).sum
    val sparkWithColumn = sparkRows.map(row => int(row, "chunks_with_column_index")).sum
    val sparkWithOffset = sparkRows.map(row => int(row, "chunks_with_offset_index")).sum
    val sparkRatios = sparkRows.map(row => dbl(row, "index_ratio") * 100.0d)
    macros += "WriterTrinoSampledFiles" -> trinoRows.length.toString
    macros += "WriterTrinoChunks" -> trinoChunks.toString
    macros += "WriterTrinoChunksWithColumnIndex" -> trinoWithColumn.toString
    macros += "WriterTrinoChunksWithOffsetIndex" -> trinoWithOffset.toString
    macros += "WriterSparkSampledFiles" -> sparkRows.length.toString
    macros += "WriterSparkChunks" -> sparkChunks.toString
    macros += "WriterSparkChunksWithColumnIndex" -> sparkWithColumn.toString
    macros += "WriterSparkChunksWithOffsetIndex" -> sparkWithOffset.toString
    macros += "WriterIndexRatioMinPct" -> f"${sparkRatios.min}%.3f"
    macros += "WriterIndexRatioMaxPct" -> f"${sparkRatios.max}%.3f"
    macros += "WriterSparkColumnIndexBytesMin" -> sparkRows
      .map(row => int(row, "column_index_bytes"))
      .min
      .toString
    macros += "WriterSparkColumnIndexBytesMax" -> sparkRows
      .map(row => int(row, "column_index_bytes"))
      .max
      .toString
    macros += "WriterSparkOffsetIndexBytesMin" -> sparkRows
      .map(row => int(row, "offset_index_bytes"))
      .min
      .toString
    macros += "WriterSparkOffsetIndexBytesMax" -> sparkRows
      .map(row => int(row, "offset_index_bytes"))
      .max
      .toString

    // --- pilot summary (SF1, unsorted vs sorted, L0-Pages) --------------------
    def pilotCell(layout: String, predicate: String, level: String, column: String): Long =
      int(pilot.select("layout" -> layout, "predicate" -> predicate, "level" -> level), column)

    macros += "PilotSortedPointFilesPlanned" -> pilotCell(
      "sorted",
      "shipdate-day",
      "L1-files",
      "files_planned"
    ).toString
    macros += "PilotSortedPointFilesBytes" -> pilotCell(
      "sorted",
      "shipdate-day",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "PilotSortedPointPagesBytes" -> pilotCell(
      "sorted",
      "shipdate-day",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "PilotSortedPointFilesPages" -> pilotCell(
      "sorted",
      "shipdate-day",
      "L1-files",
      "pages_read"
    ).toString
    macros += "PilotSortedPointPagesPages" -> pilotCell(
      "sorted",
      "shipdate-day",
      "L3-pages",
      "pages_read"
    ).toString
    macros += "PilotSortedPointFilesRows" -> pilotCell(
      "sorted",
      "shipdate-day",
      "L1-files",
      "rows_decoded"
    ).toString
    macros += "PilotSortedPointPagesRows" -> pilotCell(
      "sorted",
      "shipdate-day",
      "L3-pages",
      "rows_decoded"
    ).toString
    macros += "PilotSortedPointPagesIndexBytes" -> pilotCell(
      "sorted",
      "shipdate-day",
      "L3-pages",
      "index_bytes"
    ).toString
    macros += "PilotSortedPointPagesDataBytes" -> pilotCell(
      "sorted",
      "shipdate-day",
      "L3-pages",
      "data_bytes"
    ).toString
    macros += "PilotSortedPointPagesFooterBytes" -> pilotCell(
      "sorted",
      "shipdate-day",
      "L3-pages",
      "footer_bytes"
    ).toString
    macros += "PilotSortedPointMatches" -> pilotCell(
      "sorted",
      "shipdate-day",
      "L3-pages",
      "rows_matched"
    ).toString
    macros += "PilotSortedMonthPagesBytes" -> pilotCell(
      "sorted",
      "shipdate-month",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "PilotSortedMonthPagesPages" -> pilotCell(
      "sorted",
      "shipdate-month",
      "L3-pages",
      "pages_read"
    ).toString
    macros += "PilotSortedMonthPagesRows" -> pilotCell(
      "sorted",
      "shipdate-month",
      "L3-pages",
      "rows_decoded"
    ).toString
    macros += "PilotSortedDiscountFilesBytes" -> pilotCell(
      "sorted",
      "discount-eq",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "PilotSortedDiscountPagesBytes" -> pilotCell(
      "sorted",
      "discount-eq",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "PilotSortedDiscountPagesIndexBytes" -> pilotCell(
      "sorted",
      "discount-eq",
      "L3-pages",
      "index_bytes"
    ).toString
    macros += "PilotUnsortedPointBytes" -> pilotCell(
      "unsorted",
      "shipdate-day",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "PilotUnsortedPointRows" -> pilotCell(
      "unsorted",
      "shipdate-day",
      "L1-files",
      "rows_decoded"
    ).toString
    macros += "PilotUnsortedDiscountBytes" -> pilotCell(
      "unsorted",
      "discount-eq",
      "L1-files",
      "bytes_fetched"
    ).toString

    // --- G4 sweep ----------------------------------------------------------
    def sweepCell(layout: String, predicate: String, level: String, column: String): Long =
      int(sweep.select("layout" -> layout, "predicate" -> predicate, "level" -> level), column)

    macros += "SweepLayouts" -> sweep.rows.map(_.getOrElse("layout", "")).distinct.length.toString
    macros += "SweepPredicates" -> sweep.rows
      .map(_.getOrElse("predicate", ""))
      .distinct
      .length
      .toString
    macros += "SweepRows" -> sweep.rows.length.toString
    macros += "SweepTableRows" -> sweep.rows.head.getOrElse("table_rows", "0")
    macros += "SweepSortedPointFilesBytes" -> sweepCell(
      "sorted",
      "shipdate-point",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "SweepSortedPointPagesBytes" -> sweepCell(
      "sorted",
      "shipdate-point",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "SweepSortedPointPagesPages" -> sweepCell(
      "sorted",
      "shipdate-point",
      "L3-pages",
      "pages_read"
    ).toString
    macros += "SweepSortedPointPagesRows" -> sweepCell(
      "sorted",
      "shipdate-point",
      "L3-pages",
      "rows_decoded"
    ).toString
    macros += "SweepSortedTenPctFilesRows" -> sweepCell(
      "sorted",
      "shipdate-10pct",
      "L1-files",
      "rows_decoded"
    ).toString
    macros += "SweepSortedFiftyPctFilesRows" -> sweepCell(
      "sorted",
      "shipdate-50pct",
      "L1-files",
      "rows_decoded"
    ).toString
    macros += "SweepSortedOnePctFilesBytes" -> sweepCell(
      "sorted",
      "shipdate-1pct",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "SweepSortedOnePctPagesBytes" -> sweepCell(
      "sorted",
      "shipdate-1pct",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "SweepSortedOnePctPagesPages" -> sweepCell(
      "sorted",
      "shipdate-1pct",
      "L3-pages",
      "pages_read"
    ).toString
    macros += "SweepSortedOnePctPagesRows" -> sweepCell(
      "sorted",
      "shipdate-1pct",
      "L3-pages",
      "rows_decoded"
    ).toString
    macros += "SweepSortedTenPctFilesBytes" -> sweepCell(
      "sorted",
      "shipdate-10pct",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "SweepSortedTenPctPagesBytes" -> sweepCell(
      "sorted",
      "shipdate-10pct",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "SweepSortedTenPctPagesPages" -> sweepCell(
      "sorted",
      "shipdate-10pct",
      "L3-pages",
      "pages_read"
    ).toString
    macros += "SweepSortedTenPctPagesRows" -> sweepCell(
      "sorted",
      "shipdate-10pct",
      "L3-pages",
      "rows_decoded"
    ).toString
    macros += "SweepSortedFiftyPctFilesBytes" -> sweepCell(
      "sorted",
      "shipdate-50pct",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "SweepSortedFiftyPctPagesBytes" -> sweepCell(
      "sorted",
      "shipdate-50pct",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "SweepSortedFiftyPctPagesPages" -> sweepCell(
      "sorted",
      "shipdate-50pct",
      "L3-pages",
      "pages_read"
    ).toString
    macros += "SweepSortedFiftyPctPagesRows" -> sweepCell(
      "sorted",
      "shipdate-50pct",
      "L3-pages",
      "rows_decoded"
    ).toString
    macros += "SweepReceiptFilesBytes" -> sweepCell(
      "sorted",
      "receipt-1pct",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "SweepReceiptPagesBytes" -> sweepCell(
      "sorted",
      "receipt-1pct",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "SweepReceiptPagesPages" -> sweepCell(
      "sorted",
      "receipt-1pct",
      "L3-pages",
      "pages_read"
    ).toString
    macros += "SweepReceiptPagesRows" -> sweepCell(
      "sorted",
      "receipt-1pct",
      "L3-pages",
      "rows_decoded"
    ).toString
    macros += "SweepRgFourMPointFilesBytes" -> sweepCell(
      "sorted_rg4m",
      "shipdate-point",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "SweepRgFourMPointRgsBytes" -> sweepCell(
      "sorted_rg4m",
      "shipdate-point",
      "L2-rowgroups",
      "bytes_fetched"
    ).toString
    macros += "SweepRgFourMPointPagesBytes" -> sweepCell(
      "sorted_rg4m",
      "shipdate-point",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "SweepRgFourMReceiptRgsBytes" -> sweepCell(
      "sorted_rg4m",
      "receipt-1pct",
      "L2-rowgroups",
      "bytes_fetched"
    ).toString
    macros += "SweepRgFourMReceiptPagesBytes" -> sweepCell(
      "sorted_rg4m",
      "receipt-1pct",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "SweepBigFilePointFilesBytes" -> sweepCell(
      "sorted_128m",
      "shipdate-point",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "SweepBigFilePointPagesBytes" -> sweepCell(
      "sorted_128m",
      "shipdate-point",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "SweepBigFilePointPagesIndexBytes" -> sweepCell(
      "sorted_128m",
      "shipdate-point",
      "L3-pages",
      "index_bytes"
    ).toString
    macros += "SweepBigFileTenPctFilesBytes" -> sweepCell(
      "sorted_128m",
      "shipdate-10pct",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "SweepBigFileTenPctPagesBytes" -> sweepCell(
      "sorted_128m",
      "shipdate-10pct",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "SweepPrlFiveKPointFilesBytes" -> sweepCell(
      "sorted_prl5000",
      "shipdate-point",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "SweepPrlFiveKPointPagesBytes" -> sweepCell(
      "sorted_prl5000",
      "shipdate-point",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "SweepPrlFiveKPointPagesIndexBytes" -> sweepCell(
      "sorted_prl5000",
      "shipdate-point",
      "L3-pages",
      "index_bytes"
    ).toString
    macros += "SweepPrlTwoKPointFilesBytes" -> sweepCell(
      "sorted_prl2000",
      "shipdate-point",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "SweepPrlTwoKPointPagesBytes" -> sweepCell(
      "sorted_prl2000",
      "shipdate-point",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "SweepZorderPointFilesBytes" -> sweepCell(
      "zorder",
      "shipdate-point",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "SweepZorderPointPagesBytes" -> sweepCell(
      "zorder",
      "shipdate-point",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "SweepSortedConjFilesBytes" -> sweepCell(
      "sorted",
      "conj-10pct-discount",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "SweepSortedConjPagesBytes" -> sweepCell(
      "sorted",
      "conj-10pct-discount",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "SweepSortedConjPagesPages" -> sweepCell(
      "sorted",
      "conj-10pct-discount",
      "L3-pages",
      "pages_read"
    ).toString
    macros += "SweepSortedConjPagesRows" -> sweepCell(
      "sorted",
      "conj-10pct-discount",
      "L3-pages",
      "rows_decoded"
    ).toString
    macros += "SweepZorderConjFilesBytes" -> sweepCell(
      "zorder",
      "conj-10pct-discount",
      "L1-files",
      "bytes_fetched"
    ).toString
    macros += "SweepZorderConjPagesBytes" -> sweepCell(
      "zorder",
      "conj-10pct-discount",
      "L3-pages",
      "bytes_fetched"
    ).toString
    macros += "SweepUnsortedPointBytes" -> sweepCell(
      "unsorted",
      "shipdate-point",
      "L1-files",
      "bytes_fetched"
    ).toString

    // --- stock-Trino end-to-end reference ---------------------------------
    val trinoPath = dataDir.resolve("trino-reference.csv")
    if (Files.isRegularFile(trinoPath)) {
      val trino = parseCsv(trinoPath)
      def trinoBytes(label: String, query: String): Long =
        trino
          .select("table_label" -> label, "query" -> query, "rep" -> "1")
          .getOrElse("physical_input_bytes", "-1")
          .toLong
      def trinoRows(label: String, query: String): String =
        trino
          .where("table_label" -> label, "query" -> query)
          .headOption
          .flatMap(_.get("processed_input_rows"))
          .getOrElse("-1")
      def trinoMedianMs(label: String, query: String): String = {
        val values = trino
          .where("table_label" -> label, "query" -> query)
          .map(row => row("elapsed_ms").toDouble)
          .sorted
        val n = values.length
        val median =
          if (n == 0) 0.0d
          else if (n % 2 == 1) values(n / 2)
          else (values(n / 2 - 1) + values(n / 2)) / 2.0d
        f"$median%.1f"
      }
      val queries = Vector(
        ("Point", "shipdate-day"),
        ("Month", "shipdate-month"),
        ("Discount", "discount-eq")
      )
      queries.foreach { case (suffix, query) =>
        macros += s"TrinoSorted${suffix}Bytes" -> trinoBytes("sorted", query).toString
        macros += s"TrinoUnsorted${suffix}Bytes" -> trinoBytes("unsorted", query).toString
        macros += s"TrinoSorted${suffix}Rows" -> trinoRows("sorted", query)
        macros += s"TrinoUnsorted${suffix}Rows" -> trinoRows("unsorted", query)
        macros += s"TrinoSorted${suffix}MedianMs" -> trinoMedianMs("sorted", query)
        macros += s"TrinoUnsorted${suffix}MedianMs" -> trinoMedianMs("unsorted", query)
      }
      val unsortedBytes = trinoBytes("unsorted", "shipdate-day")
      val sortedBytes = trinoBytes("sorted", "shipdate-day")
      val savedPct =
        if (unsortedBytes <= 0L) 0.0d
        else 100.0d * (unsortedBytes - sortedBytes).toDouble / unsortedBytes.toDouble
      macros += "TrinoSortedPointSavedPct" -> f"$savedPct%.1f"
    }

    // --- SF10 metadata-only potential -------------------------------------
    val sf10Path = dataDir.resolve("sf10-metadata-potential.csv")
    if (Files.isRegularFile(sf10Path)) {
      val sf10 = parseCsv(sf10Path)
      def sf10Cell(layout: String, predicate: String, column: String): Long =
        sf10
          .select("layout" -> layout, "predicate" -> predicate)
          .getOrElse(column, "-1")
          .toLong
      macros += "SfTenSortedPointFiles" ->
        sf10Cell("sorted", "shipdate-point", "files_planned").toString
      macros += "SfTenSortedPointRowGroups" ->
        sf10Cell("sorted", "shipdate-point", "row_groups_total").toString
      macros += "SfTenSortedPointPagesTotal" ->
        sf10Cell("sorted", "shipdate-point", "pages_total").toString
      macros += "SfTenSortedPointPagesKept" ->
        sf10Cell("sorted", "shipdate-point", "pages_kept").toString
      macros += "SfTenSortedPointRowsTotal" ->
        sf10Cell("sorted", "shipdate-point", "rows_total").toString
      macros += "SfTenSortedPointRowsKept" ->
        sf10Cell("sorted", "shipdate-point", "rows_kept_pages").toString
      macros += "SfTenSortedPointBytesLOne" ->
        sf10Cell("sorted", "shipdate-point", "bytes_l1_est").toString
      macros += "SfTenSortedPointBytesLThree" ->
        sf10Cell("sorted", "shipdate-point", "bytes_l3_est").toString
      macros += "SfTenSortedOnePctPagesKept" ->
        sf10Cell("sorted", "shipdate-1pct", "pages_kept").toString
      macros += "SfTenSortedOnePctBytesLOne" ->
        sf10Cell("sorted", "shipdate-1pct", "bytes_l1_est").toString
      macros += "SfTenSortedOnePctBytesLThree" ->
        sf10Cell("sorted", "shipdate-1pct", "bytes_l3_est").toString
      macros += "SfTenSortedTenPctBytesLOne" ->
        sf10Cell("sorted", "shipdate-10pct", "bytes_l1_est").toString
      macros += "SfTenSortedTenPctBytesLThree" ->
        sf10Cell("sorted", "shipdate-10pct", "bytes_l3_est").toString
      macros += "SfTenUnsortedPointBytesLOne" ->
        sf10Cell("unsorted", "shipdate-point", "bytes_l1_est").toString
      macros += "SfTenUnsortedPointFiles" ->
        sf10Cell("unsorted", "shipdate-point", "files_planned").toString
      macros += "SfTenUnsortedPointRows" ->
        sf10Cell("unsorted", "shipdate-point", "rows_total").toString
    }

    // --- NYC TLC taxi real-dataset sweep ----------------------------------
    val taxiPath = dataDir.resolve("taxi-sweep.csv")
    if (Files.isRegularFile(taxiPath)) {
      val taxi = parseCsv(taxiPath)
      def taxiRow(layout: String, predicate: String, level: String): Map[String, String] =
        taxi.select("layout" -> layout, "predicate" -> predicate, "level" -> level)
      def taxiCell(layout: String, predicate: String, level: String, column: String): String =
        taxiRow(layout, predicate, level).getOrElse(column, "-1")
      macros += "TaxiRows" -> taxi.rows.headOption.flatMap(_.get("table_rows")).getOrElse("-1")
      val predicates = Vector(
        ("Minute", "pickup-minute"),
        ("TwoHours", "pickup-2h"),
        ("FourteenHours", "pickup-14h"),
        ("SixDays", "pickup-6d"),
        ("ThirtyDays", "pickup-30d"),
        ("Dropoff", "dropoff-14h"),
        ("ConjFare", "conj-6d-fare")
      )
      predicates.foreach { case (suffix, predicate) =>
        macros += s"TaxiSorted${suffix}FilesBytes" ->
          taxiCell("sorted", predicate, "L1-files", "bytes_fetched")
        macros += s"TaxiSorted${suffix}PagesBytes" ->
          taxiCell("sorted", predicate, "L3-pages", "bytes_fetched")
        macros += s"TaxiSorted${suffix}Matches" ->
          taxiCell("sorted", predicate, "L3-pages", "rows_matched")
      }
      macros += "TaxiSortedMinuteFilesRows" ->
        taxiCell("sorted", "pickup-minute", "L1-files", "rows_decoded")
      macros += "TaxiSortedMinutePagesRows" ->
        taxiCell("sorted", "pickup-minute", "L3-pages", "rows_decoded")
      macros += "TaxiUnsortedMinuteFilesBytes" ->
        taxiCell("unsorted", "pickup-minute", "L1-files", "bytes_fetched")
      macros += "TaxiUnsortedMinuteRows" ->
        taxiCell("unsorted", "pickup-minute", "L1-files", "rows_decoded")
      macros += "TaxiUnsortedMinutePagesBytes" ->
        taxiCell("unsorted", "pickup-minute", "L3-pages", "bytes_fetched")
    }

    // --- derived percentages ----------------------------------------------
    def pct(numerator: Long, denominator: Long): String =
      if (denominator == 0L) "0.0" else f"${100.0d * numerator / denominator}%.1f"

    val sortedPointFiles = sweepCell("sorted", "shipdate-point", "L1-files", "bytes_fetched")
    val sortedPointPages = sweepCell("sorted", "shipdate-point", "L3-pages", "bytes_fetched")
    macros += "SweepSortedPointSavedPct" -> pct(
      sortedPointFiles - sortedPointPages,
      sortedPointFiles
    )
    val pointRowsFiles = sweepCell("sorted", "shipdate-point", "L1-files", "rows_decoded")
    val pointRowsPages = sweepCell("sorted", "shipdate-point", "L3-pages", "rows_decoded")
    macros += "SweepSortedPointRowsReducedPct" -> pct(
      pointRowsFiles - pointRowsPages,
      pointRowsFiles
    )
    val receiptFiles = sweepCell("sorted", "receipt-1pct", "L1-files", "bytes_fetched")
    val receiptPages = sweepCell("sorted", "receipt-1pct", "L3-pages", "bytes_fetched")
    macros += "SweepReceiptSavedPct" -> pct(receiptFiles - receiptPages, receiptFiles)

    // Large integer counts read with thousands separators in prose (701235 -> 701,235);
    // decimals and sub-1000 counts are emitted unchanged.
    def grouped(value: String): String =
      if (value.matches("[0-9]{4,}")) value.reverse.grouped(3).mkString(",").reverse
      else value

    val evidencePath = evidenceDir.resolve("measurements.csv")
    val systemMacros =
      if (Files.exists(evidencePath)) {
        parseCsv(evidencePath).rows.flatMap { row =>
          row.getOrElse("macro", "").trim match {
            case "" => None
            case name =>
              val value = row.getOrElse("value", "").trim
              val kind = row.getOrElse("evidence_class", "")
              require(
                kind == "measured",
                s"macro $name must come from a measured row, not '$kind'"
              )
              require(value.nonEmpty, s"macro $name has no measured value")
              require(name.matches("[A-Za-z]+"), s"invalid macro name '$name'")
              require(value.matches("[0-9.,\\-]+"), s"invalid macro value '$value' for $name")
              Some(name -> value)
          }
        }
      } else Vector.empty

    val allMacros = macros.result() ++ systemMacros
    val duplicateNames =
      allMacros.groupBy(_._1).collect { case (name, rows) if rows.size > 1 => name }
    require(duplicateNames.isEmpty, s"duplicate macro names: ${duplicateNames.mkString(", ")}")
    val rendered = allMacros.map { case (name, value) =>
      require(name.matches("[A-Za-z]+"), s"invalid macro name '$name'")
      require(value.matches("[0-9A-Za-z.,\\-]+"), s"invalid macro value '$value' for $name")
      s"\\newcommand{\\$name}{${grouped(value)}}"
    }
    val content =
      "% Generated by lakeindex.research.paper.NumbersGenMain from paper/data/*.csv and measured evidence rows.\n" +
        "% Do not edit by hand; re-run the generator to refresh.\n" +
        rendered.mkString("\n") + "\n"
    Files.createDirectories(evidenceDir)
    val out = evidenceDir.resolve("numbers.tex")
    Files.writeString(out, content, StandardCharsets.UTF_8)
    val jsonEntries = allMacros
      .map { case (name, value) =>
        val safe = value.replace("\\", "\\\\").replace("\"", "\\\"")
        s"""  "$name": "$safe""""
      }
      .mkString(",\n")
    Files.writeString(
      evidenceDir.resolve("numbers.json"),
      "{\n" + jsonEntries + "\n}\n",
      StandardCharsets.UTF_8
    )
    val paperOut = dataDir.resolve("numbers.tex")
    if (Files.exists(paperOut)) Files.delete(paperOut)
    // Plot-ready CSV for the pgfplots figure: SF1 sorted layout, L1 vs L3 across selectivities.
    val sweepTable = parseCsv(dataDir.resolve("sweep-summary.csv"))
    val sortedRows = sweepTable.where("layout" -> "sorted")
    def sweepCellFor(predicate: String, level: String, column: String): String =
      sortedRows
        .find(row => row.get("predicate").contains(predicate) && row.get("level").contains(level))
        .flatMap(_.get(column))
        .getOrElse("0")
    val plotPredicates =
      Vector(
        "shipdate-point",
        "shipdate-0.1pct",
        "shipdate-1pct",
        "shipdate-10pct",
        "shipdate-50pct"
      )
    val plotLines =
      Vector("label,selectivity_pct,rows_matched,l1_bytes,l3_bytes,pages_l1,pages_l3") ++
        plotPredicates.map { predicate =>
          val matched = sweepCellFor(predicate, "L1-files", "rows_matched").toDouble
          val total = sweepCellFor(predicate, "L1-files", "table_rows").toDouble
          val pct = if (total == 0.0d) 0.0d else 100.0d * matched / total
          Vector(
            predicate,
            f"$pct%.3f",
            matched.toLong.toString,
            sweepCellFor(predicate, "L1-files", "bytes_fetched"),
            sweepCellFor(predicate, "L3-pages", "bytes_fetched"),
            sweepCellFor(predicate, "L1-files", "pages_read"),
            sweepCellFor(predicate, "L3-pages", "pages_read")
          ).mkString(",")
        }
    Files.writeString(
      dataDir.resolve("fig-sweep-sorted.csv"),
      plotLines.mkString("", "\n", "\n") + "\n",
      StandardCharsets.UTF_8
    )
    println(s"numbers: wrote ${rendered.length} macros to $out and fig-sweep-sorted.csv")
  }

  private def int(row: Map[String, String], column: String): Long =
    row.getOrElse(column, throw new NoSuchElementException(s"missing column $column")).toLong

  private def dbl(row: Map[String, String], column: String): Double =
    row.getOrElse(column, throw new NoSuchElementException(s"missing column $column")).toDouble
}
