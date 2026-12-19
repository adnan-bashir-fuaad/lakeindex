// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research.pilot

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.{LocalDateTime, ZoneOffset}

import lakeindex.metadata.config.SyncConfig
import lakeindex.index._
import lakeindex.model.FieldId
import lakeindex.research._
import lakeindex.research.pilot.SweepMain.{CsvHeader, Row}

/** G4 real-dataset sweep (D39): NYC TLC Yellow Taxi trip records (Jan–Feb 2024).
  *
  * Official source and terms are recorded in `paper/DATASETS.md`. Predicates use the pickup /
  * drop-off timestamps (TIMESTAMP as epoch microseconds) and fare amounts: a one-minute window,
  * ranges at roughly 0.1/1/10/50 % over the two-month span, a correlated drop-off window on the
  * pickup-sorted table, and a pickup-range + fare-range conjunction. Same correctness and
  * accounting gates as the SF1 sweep.
  */
object TaxiSweepMain {

  final case class Config(layouts: Vector[(String, String)], out: Path, tag: String)

  def parse(args: List[String]): Either[String, Config] = {
    val layoutsText = args.dropWhile(_ != "--layouts").drop(1).headOption
    val out = args.dropWhile(_ != "--out").drop(1).headOption
    val tag = args.dropWhile(_ != "--tag").drop(1).headOption.getOrElse("taxi-sweep")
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
          case None =>
            Right(Config(parsed.collect { case Right(v) => v }, Paths.get(outDir), tag))
        }
      case _ =>
        Left("usage: TaxiSweepMain --layouts name=ns.table[,name2=ns.table2] --out dir --tag l")
    }
  }

  def micros(text: String): Long =
    LocalDateTime.parse(text).toInstant(ZoneOffset.UTC).toEpochMilli * 1000L

  def taxiPredicates(pickup: FieldId, dropoff: FieldId, fare: FieldId): Vector[Predicate] = {
    def ts(text: String): Literal = Literal.TimestampLit(micros(text))
    def window(field: FieldId, start: String, hours: Int): Vector[Comparison] = Vector(
      Comparison(field, ComparisonOp.Ge, ts(start)),
      Comparison(
        field,
        ComparisonOp.Lt,
        ts(LocalDateTime.parse(start).plusHours(hours.toLong).toString)
      )
    )
    Vector(
      Predicate(
        "pickup-minute",
        window(pickup, "2024-01-15T12:00:00", 1)
      ),
      Predicate("pickup-2h", window(pickup, "2024-01-10T00:00:00", 2)),
      Predicate("pickup-14h", window(pickup, "2024-01-10T00:00:00", 14)),
      Predicate("pickup-6d", window(pickup, "2024-01-01T00:00:00", 6 * 24)),
      Predicate("pickup-30d", window(pickup, "2024-01-01T00:00:00", 30 * 24)),
      Predicate("dropoff-14h", window(dropoff, "2024-01-10T00:00:00", 14)),
      Predicate(
        "conj-6d-fare",
        window(pickup, "2024-01-01T00:00:00", 6 * 24) ++ Vector(
          Comparison(fare, ComparisonOp.Ge, Literal.DoubleLit(10.0d)),
          Comparison(fare, ComparisonOp.Lt, Literal.DoubleLit(30.0d))
        )
      )
    )
  }

  def main(args: Array[String]): Unit = {
    val config = parse(args.toList) match {
      case Left(error)  => Console.err.println(s"taxi-sweep: $error"); sys.exit(2)
      case Right(value) => value
    }
    require(config.layouts.nonEmpty, "taxi-sweep: at least one layout is required")
    val settings = SyncConfig.fromEnv(key => sys.env.get(key), "polaris") match {
      case Left(error) =>
        Console.err.println(s"taxi-sweep: configuration error: ${error.render}")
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
        taxiPredicates(
          fieldId("tpep_pickup_datetime"),
          fieldId("tpep_dropoff_datetime"),
          fieldId("fare_amount")
        )
      }
      val (_, firstReference, firstTable) = layouts.head
      val firstAllFiles = Tables.planFiles(firstTable, None)
      val baselines = predicatesFor(firstTable).map { predicate =>
        val baseline = MeasurementDriver.scan(firstTable, firstAllFiles, predicate, ScanLevel.Full)
        predicate.label -> ((baseline.rowsMatched, baseline.rowsDecoded))
      }.toMap
      println(s"taxi-sweep: baselines from $firstReference: $baselines")
      val rows = Vector.newBuilder[Row]
      var correctnessOk = true
      var accountingOk = true
      layouts.foreach { case (layoutName, reference, table) =>
        predicatesFor(table).foreach { predicate =>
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
      Files.createDirectories(config.out)
      val csv = (CsvHeader +: collected.map(writeRow)).mkString("", "\n", "\n") + "\n"
      Files.writeString(config.out.resolve("taxi-sweep.csv"), csv, StandardCharsets.UTF_8)
      val metadata = RunMetadata.collect(
        config.tag,
        "layouts" -> config.layouts.map { case (n, r) => s"$n=$r" }.mkString(";"),
        "predicates" -> predicatesFor(firstTable).map(_.label).mkString(";"),
        "levels" -> ScanLevel.pruned.map(_.label).mkString(";"),
        "dataset" -> "NYC TLC yellow_tripdata 2024-01 + 2024-02 (paper/DATASETS.md)",
        "correctness_ok" -> correctnessOk.toString,
        "accounting_ok" -> accountingOk.toString
      )
      RunMetadata.write(metadata, config.out.resolve("taxi-sweep-metadata.json"))
      if (!correctnessOk) {
        Console.err.println("taxi-sweep: correctness gate FAILED")
        sys.exit(1)
      }
      if (!accountingOk) {
        Console.err.println("taxi-sweep: accounting cross-check FAILED")
        sys.exit(1)
      }
      println(
        s"taxi-sweep: wrote ${collected.length} rows to ${config.out.resolve("taxi-sweep.csv")}"
      )
      println("taxi-sweep: correctness gate PASSED")
      println("taxi-sweep: accounting cross-check PASSED")
    } finally session.close()
  }

  private def writeRow(row: Row): String = {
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
}
