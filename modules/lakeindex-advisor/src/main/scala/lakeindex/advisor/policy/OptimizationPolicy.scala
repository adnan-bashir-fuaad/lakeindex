// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.advisor.policy

import java.io.IOException
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import scala.annotation.tailrec
import scala.concurrent.duration.{FiniteDuration, MILLISECONDS}
import scala.util.control.NonFatal

/** Advisor thresholds (ARCHITECTURE §6.2).
  *
  * The advisor contains no table or column names; every threshold comes from a policy file.
  */
final case class OptimizationPolicy(
    minTableBytes: Long,
    minExpectedFilePruneFraction: Double,
    targetFileSizeBytes: Long,
    rewriteByteBudget: Long,
    rewriteWallClockBudget: FiniteDuration,
    maxTablesPerRun: Int,
    benefitAmortizationWindows: Int,
    /** Index-first default: rewrites are manual maintenance tools unless this policy opts in (the
      * TPC-H quick benchmark policy does, preserving the Phase 7 contract).
      */
    recommendRewrites: Boolean = false,
    /** Limited rewrite mode: emit sidecar index actions and only bounded, gated rewrite
      * recommendations (unsorted candidates, positive net value, policy budgets).
      */
    limitedRewrites: Boolean = false,
    sidecarIndexEnabled: Boolean = true,
    indexByteBudget: Long = 53687091200L,
    indexWallClockBudget: FiniteDuration = FiniteDuration(30L * 60L * 1000L, MILLISECONDS),
    minExpectedIndexPruneFraction: Double = 0.10,
    maxIndexedFieldsPerTable: Int = 32
)

sealed trait PolicyError extends Product with Serializable

object PolicyError {
  final case class MissingKey(key: String) extends PolicyError
  final case class UnknownKey(key: String) extends PolicyError
  final case class DuplicateKey(key: String) extends PolicyError
  final case class ParseError(line: Int, reason: String) extends PolicyError
  final case class InvalidValue(key: String, reason: String) extends PolicyError
  final case class IoError(path: String, reason: String) extends PolicyError
}

/** Loads the flat-YAML policy subset used by LakeIndex.
  *
  * Supported shape: one `key: value` pair per line, `#` comments, optional single or double quotes.
  * Nesting, lists and anchors are rejected rather than guessed. Unknown keys are errors so a typo
  * cannot silently fall back to a default.
  */
object PolicyLoader {

  private val RequiredKeys: Vector[String] = Vector(
    "min_table_bytes",
    "min_expected_file_prune_fraction",
    "target_file_size_bytes",
    "rewrite_byte_budget",
    "rewrite_wall_clock_budget",
    "max_tables_per_run",
    "benefit_amortization_windows",
    "recommend_rewrites",
    "limited_rewrites",
    "sidecar_index_enabled",
    "index_byte_budget",
    "index_wall_clock_budget",
    "min_expected_index_prune_fraction",
    "max_indexed_fields_per_table"
  )

  def load(path: Path): Either[PolicyError, OptimizationPolicy] =
    try parse(Files.readString(path, StandardCharsets.UTF_8))
    catch {
      case error: IOException =>
        Left(PolicyError.IoError(path.toString, reason(error)))
      case NonFatal(error) =>
        Left(PolicyError.IoError(path.toString, reason(error)))
    }

  def parse(content: String): Either[PolicyError, OptimizationPolicy] =
    for {
      entries <- parseEntries(content)
      _ <- rejectUnknown(entries)
      policy <- build(entries)
    } yield policy

  private def reason(error: Throwable): String =
    Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)

  private def parseEntries(content: String): Either[PolicyError, Map[String, String]] =
    loop(content.linesIterator.toVector, 0, Map.empty)

  @tailrec
  private def loop(
      lines: Vector[String],
      index: Int,
      entries: Map[String, String]
  ): Either[PolicyError, Map[String, String]] =
    if (index >= lines.length) Right(entries)
    else
      parseLine(lines(index), index + 1) match {
        case Left(error) => Left(error)
        case Right(None) => loop(lines, index + 1, entries)
        case Right(Some((key, value))) =>
          if (entries.contains(key)) Left(PolicyError.DuplicateKey(key))
          else loop(lines, index + 1, entries + (key -> value))
      }

  private def parseLine(
      line: String,
      lineNumber: Int
  ): Either[PolicyError, Option[(String, String)]] = {
    val stripped = stripComment(line).trim
    if (stripped.isEmpty) Right(None)
    else {
      val colon = stripped.indexOf(':')
      if (colon <= 0) Left(PolicyError.ParseError(lineNumber, "expected 'key: value'"))
      else {
        val key = stripped.substring(0, colon).trim
        val rawValue = stripped.substring(colon + 1).trim
        if (key.isEmpty) Left(PolicyError.ParseError(lineNumber, "empty key"))
        else if (rawValue.isEmpty)
          Left(PolicyError.ParseError(lineNumber, s"missing value for '$key'"))
        else
          unquote(rawValue) match {
            case Left(message) => Left(PolicyError.ParseError(lineNumber, message))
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

  private def rejectUnknown(entries: Map[String, String]): Either[PolicyError, Unit] = {
    val unknown = entries.keySet.diff(RequiredKeys.toSet).toVector.sorted
    unknown.headOption match {
      case Some(key) => Left(PolicyError.UnknownKey(key))
      case None      => Right(())
    }
  }

  private def build(entries: Map[String, String]): Either[PolicyError, OptimizationPolicy] =
    for {
      minTable <- longValue(entries, "min_table_bytes")
      pruneFraction <- doubleValue(entries, "min_expected_file_prune_fraction")
      targetFileSize <- longValue(entries, "target_file_size_bytes")
      byteBudget <- longValue(entries, "rewrite_byte_budget")
      wallClock <- durationValue(entries, "rewrite_wall_clock_budget")
      maxTables <- intValue(entries, "max_tables_per_run")
      amortization <- intValue(entries, "benefit_amortization_windows")
      recommendRewrites <- booleanValue(entries, "recommend_rewrites")
      limitedRewrites <- booleanValue(entries, "limited_rewrites")
      sidecarEnabled <- booleanValue(entries, "sidecar_index_enabled")
      indexByteBudget <- longValue(entries, "index_byte_budget")
      indexWallClock <- durationValue(entries, "index_wall_clock_budget")
      minIndexPrune <- doubleValue(entries, "min_expected_index_prune_fraction")
      maxIndexedFields <- intValue(entries, "max_indexed_fields_per_table")
      _ <- validate(
        minTable,
        pruneFraction,
        targetFileSize,
        byteBudget,
        wallClock,
        maxTables,
        amortization
      )
      _ <- validateIndex(
        indexByteBudget,
        indexWallClock,
        minIndexPrune,
        maxIndexedFields
      )
      _ <-
        if (recommendRewrites && limitedRewrites)
          Left(
            PolicyError.InvalidValue(
              "limited_rewrites",
              "cannot be enabled together with recommend_rewrites"
            )
          )
        else Right(())
    } yield OptimizationPolicy(
      minTableBytes = minTable,
      minExpectedFilePruneFraction = pruneFraction,
      targetFileSizeBytes = targetFileSize,
      rewriteByteBudget = byteBudget,
      rewriteWallClockBudget = wallClock,
      maxTablesPerRun = maxTables,
      benefitAmortizationWindows = amortization,
      recommendRewrites = recommendRewrites,
      limitedRewrites = limitedRewrites,
      sidecarIndexEnabled = sidecarEnabled,
      indexByteBudget = indexByteBudget,
      indexWallClockBudget = indexWallClock,
      minExpectedIndexPruneFraction = minIndexPrune,
      maxIndexedFieldsPerTable = maxIndexedFields
    )

  private def booleanValue(
      entries: Map[String, String],
      key: String
  ): Either[PolicyError, Boolean] =
    rawValue(entries, key).flatMap { raw =>
      raw.trim.toLowerCase match {
        case "true"  => Right(true)
        case "false" => Right(false)
        case _ =>
          Left(PolicyError.InvalidValue(key, s"expected 'true' or 'false' but was '$raw'"))
      }
    }

  private def validateIndex(
      indexByteBudget: Long,
      indexWallClockBudget: FiniteDuration,
      minExpectedIndexPruneFraction: Double,
      maxIndexedFieldsPerTable: Int
  ): Either[PolicyError, Unit] =
    if (indexByteBudget <= 0L)
      Left(PolicyError.InvalidValue("index_byte_budget", "must be > 0"))
    else if (indexWallClockBudget.toMillis <= 0L)
      Left(PolicyError.InvalidValue("index_wall_clock_budget", "must be > 0"))
    else if (!(minExpectedIndexPruneFraction >= 0.0 && minExpectedIndexPruneFraction <= 1.0))
      Left(
        PolicyError.InvalidValue(
          "min_expected_index_prune_fraction",
          "must be between 0.0 and 1.0"
        )
      )
    else if (maxIndexedFieldsPerTable < 1)
      Left(PolicyError.InvalidValue("max_indexed_fields_per_table", "must be >= 1"))
    else Right(())

  private def rawValue(entries: Map[String, String], key: String): Either[PolicyError, String] =
    entries.get(key).toRight(PolicyError.MissingKey(key))

  private def longValue(entries: Map[String, String], key: String): Either[PolicyError, Long] =
    rawValue(entries, key).flatMap { raw =>
      raw.toLongOption.toRight(PolicyError.InvalidValue(key, s"expected an integer but was '$raw'"))
    }

  private def intValue(entries: Map[String, String], key: String): Either[PolicyError, Int] =
    rawValue(entries, key).flatMap { raw =>
      raw.toIntOption.toRight(PolicyError.InvalidValue(key, s"expected an integer but was '$raw'"))
    }

  private def doubleValue(entries: Map[String, String], key: String): Either[PolicyError, Double] =
    rawValue(entries, key).flatMap { raw =>
      raw.toDoubleOption.toRight(PolicyError.InvalidValue(key, s"expected a number but was '$raw'"))
    }

  private val DurationPattern = """^(\d+)(ms|s|m|h)$""".r

  private def durationValue(
      entries: Map[String, String],
      key: String
  ): Either[PolicyError, FiniteDuration] =
    rawValue(entries, key).flatMap {
      case DurationPattern(amount, unit) =>
        val multiplier = unit match {
          case "ms" => 1L
          case "s"  => 1000L
          case "m"  => 60000L
          case "h"  => 3600000L
        }
        try Right(FiniteDuration(Math.multiplyExact(amount.toLong, multiplier), MILLISECONDS))
        catch {
          case _: ArithmeticException =>
            Left(PolicyError.InvalidValue(key, s"duration '$amount$unit' is too large"))
        }
      case raw =>
        Left(
          PolicyError.InvalidValue(
            key,
            s"expected a duration like '30s', '6m' or '1h' but was '$raw'"
          )
        )
    }

  private def validate(
      minTableBytes: Long,
      pruneFraction: Double,
      targetFileSizeBytes: Long,
      rewriteByteBudget: Long,
      rewriteWallClockBudget: FiniteDuration,
      maxTablesPerRun: Int,
      benefitAmortizationWindows: Int
  ): Either[PolicyError, Unit] =
    if (minTableBytes < 0L)
      Left(PolicyError.InvalidValue("min_table_bytes", "must be >= 0"))
    else if (!(pruneFraction >= 0.0 && pruneFraction <= 1.0))
      Left(
        PolicyError.InvalidValue(
          "min_expected_file_prune_fraction",
          "must be between 0.0 and 1.0"
        )
      )
    else if (targetFileSizeBytes <= 0L)
      Left(PolicyError.InvalidValue("target_file_size_bytes", "must be > 0"))
    else if (rewriteByteBudget <= 0L)
      Left(PolicyError.InvalidValue("rewrite_byte_budget", "must be > 0"))
    else if (rewriteWallClockBudget.toMillis <= 0L)
      Left(PolicyError.InvalidValue("rewrite_wall_clock_budget", "must be > 0"))
    else if (maxTablesPerRun < 1)
      Left(PolicyError.InvalidValue("max_tables_per_run", "must be >= 1"))
    else if (benefitAmortizationWindows < 1)
      Left(PolicyError.InvalidValue("benefit_amortization_windows", "must be >= 1"))
    else Right(())
}
