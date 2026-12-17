// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import scala.util.control.NonFatal

sealed trait CopyTableError extends Product with Serializable {
  def detail: String
}

object CopyTableError {
  final case class Io(path: String, reason: String) extends CopyTableError {
    override def detail: String = s"cannot read $path: $reason"
  }
  final case class InvalidLine(line: Int, reason: String) extends CopyTableError {
    override def detail: String = s"line $line: $reason"
  }
  final case object Empty extends CopyTableError {
    override def detail: String = "no tables defined"
  }
  final case class Duplicate(name: String) extends CopyTableError {
    override def detail: String = s"table '$name' is listed more than once"
  }
  final case class InvalidIdentifier(name: String) extends CopyTableError {
    override def detail: String = s"invalid table identifier '$name'"
  }
}

/** Stage 4: idempotent reset of `bench_opt` and the physical CTAS copy (ARCHITECTURE §4.6, D2/D3).
  *
  * The four query tables are listed in a resource file (`opt-tables.conf`), mirroring the seed's
  * `seed-tables.conf`. Generated DDL is fully qualified and deterministic: running the same plan
  * twice emits byte-identical statements, and every statement is safe to re-run (drop-if-exists
  * then recreate).
  */
object StageCopySql {

  private val IdentifierPattern = "[a-z][a-z0-9_]*".r

  def loadTableNames(path: Path): Either[CopyTableError, Vector[String]] =
    try parseTableNames(Files.readString(path, StandardCharsets.UTF_8))
    catch {
      case NonFatal(error) => Left(CopyTableError.Io(path.toString, describe(error)))
    }

  /** Pipe-separated lines; the first field is the table name, anything after `|` is a note. */
  def parseTableNames(content: String): Either[CopyTableError, Vector[String]] = {
    val names = Vector.newBuilder[String]
    var problem: Option[CopyTableError] = None
    content.linesIterator.zipWithIndex.foreach { case (rawLine, index) =>
      if (problem.isEmpty) {
        val line = rawLine.takeWhile(_ != '#').trim
        if (line.nonEmpty) {
          val bar = line.indexOf('|')
          val name = (if (bar >= 0) line.substring(0, bar) else line).trim
          if (name.isEmpty)
            problem = Some(CopyTableError.InvalidLine(index + 1, "empty table name"))
          else if (!IdentifierPattern.pattern.matcher(name).matches())
            problem = Some(CopyTableError.InvalidIdentifier(name))
          else names += name
        }
      }
    }
    problem match {
      case Some(error) => Left(error)
      case None =>
        val collected = names.result()
        if (collected.isEmpty) Left(CopyTableError.Empty)
        else if (collected.distinct.size != collected.size)
          Left(
            CopyTableError.Duplicate(collected.diff(collected.distinct).headOption.getOrElse(""))
          )
        else Right(collected)
    }
  }

  /** Statements in execution order: create the schema once, then drop + CTAS per table. */
  def ddl(
      tables: Vector[String],
      catalog: String,
      baseSchema: String,
      optSchema: String,
      targetFileSizeBytes: Long
  ): Vector[String] = {
    require(tables.nonEmpty, "at least one table must be copied")
    require(targetFileSizeBytes > 0L, "target file size must be positive")
    require(
      IdentifierPattern.pattern.matcher(baseSchema).matches(),
      s"invalid schema '$baseSchema'"
    )
    require(IdentifierPattern.pattern.matcher(optSchema).matches(), s"invalid schema '$optSchema'")
    require(IdentifierPattern.pattern.matcher(catalog).matches(), s"invalid catalog '$catalog'")
    tables.foreach { table =>
      require(
        IdentifierPattern.pattern.matcher(table).matches(),
        s"invalid table identifier '$table'"
      )
    }

    val schema = s"$catalog.$optSchema"
    val createSchema = s"CREATE SCHEMA IF NOT EXISTS $schema"
    val perTable = tables.flatMap { table =>
      val target = s"$schema.$table"
      val source = s"$catalog.$baseSchema.$table"
      Vector(
        s"DROP TABLE IF EXISTS $target",
        s"""CREATE TABLE $target WITH (
           |  format = 'PARQUET',
           |  format_version = 2,
           |  target_max_file_size = '${targetFileSizeBytes}B'
           |) AS SELECT * FROM $source""".stripMargin
      )
    }
    createSchema +: perTable
  }

  private def describe(error: Throwable): String =
    Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)
}
