// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import java.io.IOException
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import scala.annotation.tailrec
import scala.util.control.NonFatal

/** Optional agentic probe annotation (arXiv:2509.00997v2). Only built-in labels are accepted; no
  * query literals or free text are stored.
  */
sealed trait ProbePhase extends Product with Serializable {
  def label: String
}

object ProbePhase {
  case object MetadataExploration extends ProbePhase {
    val label: String = "metadata_exploration"
  }
  case object SolutionFormulation extends ProbePhase {
    val label: String = "solution_formulation"
  }

  val all: Vector[ProbePhase] = Vector(MetadataExploration, SolutionFormulation)

  def fromLabel(value: String): Option[ProbePhase] = all.find(_.label == value.trim.toLowerCase)
}

object ProbeAnnotation {
  private val IntentPattern = "^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$".r
  private val IdentifierPattern = "^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$".r

  def validIntent(value: String): Boolean = IntentPattern.pattern.matcher(value).matches()

  /** Bounded probe/session identifier (no spaces or query text). */
  def validIdentifier(value: String): Boolean = IdentifierPattern.pattern.matcher(value).matches()
}

final case class WorkloadQuerySpec(
    id: String,
    file: String,
    hasLimit: Boolean,
    orderIsTotal: Boolean,
    note: Option[String],
    probePhase: Option[ProbePhase] = None,
    probeIntent: Option[String] = None
)

final case class Workload(name: String, queries: Vector[WorkloadQuerySpec])

sealed trait WorkloadError extends Product with Serializable

object WorkloadError {
  final case class MissingKey(key: String) extends WorkloadError
  final case class UnknownKey(key: String) extends WorkloadError
  final case class DuplicateKey(key: String) extends WorkloadError
  final case class ParseError(line: Int, reason: String) extends WorkloadError
  final case class InvalidValue(key: String, reason: String) extends WorkloadError
  final case class IoError(path: String, reason: String) extends WorkloadError
}

/** Loads the flat-YAML workload descriptor used by the quick benchmark.
  *
  * Shape: `name: ...`, `queries: q01,q03,...`, then `<id>.file`, `<id>.has_limit`,
  * `<id>.order_is_total` and an optional `<id>.note`. Unknown keys are rejected so a typo cannot
  * silently drop a query.
  */
object WorkloadLoader {

  private val TopLevelKeys = Set("name", "queries")
  private val QueryFields =
    Set("file", "has_limit", "order_is_total", "note", "probe_phase", "probe_intent")

  def load(path: Path): Either[WorkloadError, Workload] =
    try parse(Files.readString(path, StandardCharsets.UTF_8))
    catch {
      case error: IOException => Left(WorkloadError.IoError(path.toString, reason(error)))
      case NonFatal(error)    => Left(WorkloadError.IoError(path.toString, reason(error)))
    }

  def parse(content: String): Either[WorkloadError, Workload] =
    for {
      entries <- parseEntries(content)
      name <- required(entries, "name")
      queryIds <- parseQueryIds(entries)
      _ <- rejectUnknown(entries, queryIds)
      queries <- buildQueries(entries, queryIds)
    } yield Workload(name, queries)

  private def reason(error: Throwable): String =
    Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)

  private def parseEntries(content: String): Either[WorkloadError, Map[String, String]] =
    loop(content.linesIterator.toVector, 0, Map.empty)

  @tailrec
  private def loop(
      lines: Vector[String],
      index: Int,
      entries: Map[String, String]
  ): Either[WorkloadError, Map[String, String]] =
    if (index >= lines.length) Right(entries)
    else
      parseLine(lines(index), index + 1) match {
        case Left(error) => Left(error)
        case Right(None) => loop(lines, index + 1, entries)
        case Right(Some((key, value))) =>
          if (entries.contains(key)) Left(WorkloadError.DuplicateKey(key))
          else loop(lines, index + 1, entries + (key -> value))
      }

  private def parseLine(
      line: String,
      lineNumber: Int
  ): Either[WorkloadError, Option[(String, String)]] = {
    val stripped = stripComment(line).trim
    if (stripped.isEmpty) Right(None)
    else {
      val colon = stripped.indexOf(':')
      if (colon <= 0) Left(WorkloadError.ParseError(lineNumber, "expected 'key: value'"))
      else {
        val key = stripped.substring(0, colon).trim
        val rawValue = stripped.substring(colon + 1).trim
        if (key.isEmpty) Left(WorkloadError.ParseError(lineNumber, "empty key"))
        else if (rawValue.isEmpty)
          Left(WorkloadError.ParseError(lineNumber, s"missing value for '$key'"))
        else
          unquote(rawValue) match {
            case Left(message) => Left(WorkloadError.ParseError(lineNumber, message))
            case Right(value)  => Right(Some(key -> value))
          }
      }
    }
  }

  private def stripComment(line: String): String = {
    var inSingle = false
    var inDouble = false
    var index = 0
    while (index < line.length) {
      line.charAt(index) match {
        case '\'' if !inDouble             => inSingle = !inSingle
        case '"' if !inSingle              => inDouble = !inDouble
        case '#' if !inSingle && !inDouble => return line.substring(0, index)
        case _                             => ()
      }
      index += 1
    }
    line
  }

  private def unquote(value: String): Either[String, String] = {
    val quotedWithDouble = value.length >= 2 && value.head == '"' && value.last == '"'
    val quotedWithSingle = value.length >= 2 && value.head == '\'' && value.last == '\''
    if (quotedWithDouble || quotedWithSingle) Right(value.substring(1, value.length - 1))
    else if (
      value.startsWith("\"") || value.endsWith("\"") || value.startsWith("'") || value.endsWith("'")
    )
      Left(s"unbalanced quotes in value '$value'")
    else Right(value)
  }

  private def required(entries: Map[String, String], key: String): Either[WorkloadError, String] =
    entries.get(key).toRight(WorkloadError.MissingKey(key))

  private def parseQueryIds(entries: Map[String, String]): Either[WorkloadError, Vector[String]] =
    required(entries, "queries").flatMap { raw =>
      val ids = raw.split(',').toVector.map(_.trim).filter(_.nonEmpty)
      if (ids.isEmpty) Left(WorkloadError.InvalidValue("queries", "must list at least one query"))
      else if (ids.distinct.size != ids.size)
        Left(WorkloadError.InvalidValue("queries", "query IDs must be unique"))
      else Right(ids)
    }

  private def rejectUnknown(
      entries: Map[String, String],
      queryIds: Vector[String]
  ): Either[WorkloadError, Unit] = {
    val ids = queryIds.toSet
    val unknown = entries.keySet
      .filterNot { key =>
        TopLevelKeys.contains(key) || {
          key.split("\\.", 2).toList match {
            case id :: field :: Nil => ids.contains(id) && QueryFields.contains(field)
            case _                  => false
          }
        }
      }
      .toVector
      .sorted

    unknown.headOption match {
      case Some(key) => Left(WorkloadError.UnknownKey(key))
      case None      => Right(())
    }
  }

  private def buildQueries(
      entries: Map[String, String],
      queryIds: Vector[String]
  ): Either[WorkloadError, Vector[WorkloadQuerySpec]] = {
    val built = queryIds.map { id =>
      for {
        file <- required(entries, s"$id.file")
        _ <-
          if (file.nonEmpty) Right(())
          else Left(WorkloadError.InvalidValue(s"$id.file", "must be non-empty"))
        hasLimit <- boolean(entries, s"$id.has_limit")
        orderIsTotal <- boolean(entries, s"$id.order_is_total")
        probePhase <- probePhase(entries, s"$id.probe_phase")
        probeIntent <- probeIntent(entries, s"$id.probe_intent")
      } yield WorkloadQuerySpec(
        id = id,
        file = file,
        hasLimit = hasLimit,
        orderIsTotal = orderIsTotal,
        note = entries.get(s"$id.note"),
        probePhase = probePhase,
        probeIntent = probeIntent
      )
    }

    built.foldLeft[Either[WorkloadError, Vector[WorkloadQuerySpec]]](Right(Vector.empty)) {
      case (Left(error), _)       => Left(error)
      case (Right(acc), Left(e))  => Left(e)
      case (Right(acc), Right(q)) => Right(acc :+ q)
    }
  }

  private def probePhase(
      entries: Map[String, String],
      key: String
  ): Either[WorkloadError, Option[ProbePhase]] =
    entries.get(key) match {
      case None => Right(None)
      case Some(raw) =>
        ProbePhase.fromLabel(raw) match {
          case Some(phase) => Right(Some(phase))
          case None =>
            Left(
              WorkloadError.InvalidValue(
                key,
                s"expected one of ${ProbePhase.all.map(_.label).mkString(", ")}"
              )
            )
        }
    }

  private def probeIntent(
      entries: Map[String, String],
      key: String
  ): Either[WorkloadError, Option[String]] =
    entries.get(key) match {
      case None                                          => Right(None)
      case Some(raw) if ProbeAnnotation.validIntent(raw) => Right(Some(raw))
      case Some(_) =>
        Left(
          WorkloadError.InvalidValue(
            key,
            "must be a bounded label ([A-Za-z0-9_-], at most 64 chars)"
          )
        )
    }

  private def boolean(entries: Map[String, String], key: String): Either[WorkloadError, Boolean] =
    required(entries, key).flatMap { raw =>
      raw.toLowerCase match {
        case "true"  => Right(true)
        case "false" => Right(false)
        case _ =>
          Left(WorkloadError.InvalidValue(key, s"expected 'true' or 'false' but was '$raw'"))
      }
    }
}
