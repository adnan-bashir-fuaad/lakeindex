// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research.pilot

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.sql.Connection
import java.util.concurrent.atomic.AtomicReference

import io.trino.jdbc.{QueryStats, TrinoStatement}

import lakeindex.research.RunMetadata

/** Stock-Trino end-to-end reference (G4 gap): runs the pilot predicates through the pinned Trino
  * 484 against the unsorted (Trino-written, no page indexes) and sorted (Spark-written, with page
  * indexes) tables, recording wall time and engine bytes from the trino-jdbc progress monitor. One
  * warm-up per (table, query), then `--reps` measured executions with the table order alternated
  * per repetition.
  */
object TrinoReferenceMain {

  final case class TableSpec(label: String, trinoTable: String)
  final case class QuerySpec(label: String, where: String, expectedMatches: Long)
  final case class Config(tables: Vector[TableSpec], out: Path, reps: Int, tag: String)

  val Queries: Vector[QuerySpec] = Vector(
    QuerySpec("shipdate-day", "l_shipdate = DATE '1995-06-15'", 2550L),
    QuerySpec(
      "shipdate-month",
      "l_shipdate >= DATE '1995-06-01' AND l_shipdate < DATE '1995-07-01'",
      75292L
    ),
    QuerySpec("discount-eq", "l_discount = 0.05", 546395L)
  )

  val CsvHeader: String =
    "table_label,table,query,rep,elapsed_ms,physical_input_bytes,processed_input_bytes," +
      "processed_input_rows,cpu_ms,count_result,correctness_ok,state"

  def parse(args: List[String]): Either[String, Config] = {
    def value(flag: String): Option[String] = args.dropWhile(_ != flag).drop(1).headOption
    (value("--tables"), value("--out")) match {
      case (Some(specs), Some(out)) =>
        val parsed = specs.split(',').toVector.map(_.trim).filter(_.nonEmpty).map { entry =>
          val equals = entry.indexOf('=')
          if (equals <= 0 || equals == entry.length - 1)
            Left(s"table spec must be label=cat.ns.table, got '$entry'")
          else Right(TableSpec(entry.substring(0, equals), entry.substring(equals + 1)))
        }
        parsed.collectFirst { case Left(error) => error } match {
          case Some(error) => Left(error)
          case None =>
            Right(
              Config(
                parsed.collect { case Right(v) => v },
                Paths.get(out),
                value("--reps").flatMap(_.toIntOption).filter(_ > 0).getOrElse(5),
                value("--tag").getOrElse("trino-reference")
              )
            )
        }
      case _ =>
        Left(
          "usage: TrinoReferenceMain --tables label=cat.ns.table[,label2=...] --out dir " +
            "[--reps 5] [--tag label]"
        )
    }
  }

  private def execute(connection: Connection, sql: String): (Long, Double, Option[QueryStats]) = {
    val statement = connection.createStatement()
    try {
      val monitor = new AtomicReference[QueryStats](null)
      statement match {
        case trino: TrinoStatement =>
          trino.setProgressMonitor((stats: QueryStats) => monitor.set(stats))
        case _ => ()
      }
      val started = System.nanoTime()
      val resultSet = statement.executeQuery(sql)
      try {
        resultSet.next()
        val count = resultSet.getLong(1)
        val elapsedMs = (System.nanoTime() - started).toDouble / 1000000.0
        (count, elapsedMs, Option(monitor.get()))
      } finally resultSet.close()
    } finally statement.close()
  }

  private def sqlFor(table: TableSpec, query: QuerySpec): String =
    s"SELECT count(*) FROM ${table.trinoTable} WHERE ${query.where}"

  def main(args: Array[String]): Unit = {
    val config = parse(args.toList) match {
      case Left(error)  => Console.err.println(s"trino-reference: $error"); sys.exit(2)
      case Right(value) => value
    }
    val trinoUrl =
      sys.env
        .getOrElse("TRINO_URL", "http://localhost:8080")
        .stripPrefix("http://")
        .stripPrefix("https://")
    val catalog = sys.env.getOrElse("TRINO_CATALOG", "iceberg")
    val user = sys.env.getOrElse("TRINO_USER", "lakeindex-paper")
    val jdbcUrl = s"jdbc:trino://$trinoUrl/$catalog"
    val connection = java.sql.DriverManager.getConnection(jdbcUrl, user, null)
    val lines = Vector.newBuilder[String]
    var correctnessOk = true
    try {
      // Warm-up (discarded): one execution per (table, query).
      config.tables.foreach { table =>
        Queries.foreach { query =>
          val (count, _, _) = execute(connection, sqlFor(table, query))
          if (count != query.expectedMatches) correctnessOk = false
        }
      }
      var rep = 1
      while (rep <= config.reps) {
        val ordered = if (rep % 2 == 0) config.tables else config.tables.reverse
        ordered.foreach { table =>
          Queries.foreach { query =>
            val (count, elapsedMs, stats) = execute(connection, sqlFor(table, query))
            val ok = count == query.expectedMatches
            if (!ok) correctnessOk = false
            lines += Vector(
              table.label,
              table.trinoTable,
              query.label,
              rep.toString,
              f"$elapsedMs%.1f",
              stats.map(_.getPhysicalInputBytes.toLong).getOrElse(-1L).toString,
              stats.map(_.getProcessedBytes.toLong).getOrElse(-1L).toString,
              stats.map(_.getProcessedRows.toLong).getOrElse(-1L).toString,
              stats.map(_.getCpuTimeMillis).getOrElse(-1.0d).toString,
              count.toString,
              ok.toString,
              stats.map(_.getState).getOrElse("unavailable")
            ).mkString(",")
          }
        }
        rep += 1
      }
    } finally connection.close()

    val rows = lines.result()
    val csv = (CsvHeader +: rows).mkString("", "\n", "\n") + "\n"
    Option(config.out.getParent).foreach(Files.createDirectories(_))
    Files.createDirectories(config.out)
    Files.writeString(config.out.resolve("trino-reference.csv"), csv, StandardCharsets.UTF_8)
    val metadata = RunMetadata.collect(
      config.tag,
      "jdbc_url" -> jdbcUrl,
      "reps" -> config.reps.toString,
      "tables" -> config.tables.map(t => s"${t.label}=${t.trinoTable}").mkString(";"),
      "correctness_ok" -> correctnessOk.toString
    )
    RunMetadata.write(metadata, config.out.resolve("trino-reference-metadata.json"))
    // Per (table, query) median summary printed for the report.
    rows.foreach(println)
    if (!correctnessOk) {
      Console.err.println("trino-reference: correctness gate FAILED")
      sys.exit(1)
    }
    println(
      s"trino-reference: wrote ${rows.length} rows to ${config.out.resolve("trino-reference.csv")}"
    )
  }
}
