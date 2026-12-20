// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.adapter

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}

import lakeindex.catalog.TableRef
import lakeindex.index._
import lakeindex.model.{FieldId, SnapshotId}

/** Parsed lookup request used by the reference scan adapter. The raw request bytes are forwarded
  * unchanged to the engine-neutral HTTP lookup service; this parsed form is used locally to drive
  * predicate evaluation and projection.
  */
final case class AdapterRequest(
    table: TableRef,
    snapshotId: SnapshotId,
    expression: LookupExpr,
    fields: Vector[FieldId],
    maxBlocks: Option[Int],
    maxBytes: Option[Long]
)

final case class AdapterCoverage(
    totalFiles: Int,
    indexedFiles: Int,
    fallbackFiles: Int,
    prunedFiles: Int,
    complete: Boolean
)

final case class CandidateFile(
    file: String,
    fileSizeBytes: Long,
    fallback: Boolean,
    rowRanges: Vector[RowRange]
)

final case class AdapterResponse(
    coverage: AdapterCoverage,
    candidates: Vector[CandidateFile],
    truncated: Boolean
)

/** Minimal parser for the engine-neutral lookup protocol v1. */
object AdapterProtocol {
  private val mapper = new ObjectMapper()

  def parseRequest(bytes: Array[Byte]): Either[String, AdapterRequest] =
    if (bytes == null || bytes.isEmpty) Left("request body is empty")
    else
      try {
        val root = mapper.readTree(bytes)
        if (root == null || !root.isObject) Left("request body must be a JSON object")
        else parseRequestRoot(root)
      } catch {
        case _: JsonProcessingException => Left("request body is not valid JSON")
        case NonFatal(error) =>
          Left(s"request could not be parsed (${error.getClass.getSimpleName})")
      }

  private def parseRequestRoot(root: JsonNode): Either[String, AdapterRequest] = {
    def field(name: String): Option[JsonNode] =
      Option(root.get(name)).filterNot(_.isNull)
    for {
      tableText <- field("table")
        .filter(_.isTextual)
        .map(_.asText())
        .toRight("table (namespace.name) is required")
      table <- parseTableRef(tableText)
      snapshot <- field("snapshotId") match {
        case Some(node) if node.isIntegralNumber && node.canConvertToLong =>
          Right(SnapshotId(node.asLong()))
        case _ => Left("snapshotId (integer) is required")
      }
      expression <- field("predicate") match {
        case None       => Right(LookupExpr.And(Vector.empty))
        case Some(node) => parseExpression(node)
      }
      fields <- field("fields") match {
        case None       => Right(Vector.empty)
        case Some(node) => parseFieldIds(node)
      }
      maxBlocks <- field("maxBlocks") match {
        case None => Right(None)
        case Some(node) if node.isIntegralNumber && node.canConvertToInt && node.asInt() > 0 =>
          Right(Some(node.asInt()))
        case Some(_) => Left("maxBlocks must be a positive integer")
      }
      maxBytes <- field("maxBytes") match {
        case None => Right(None)
        case Some(node) if node.isIntegralNumber && node.canConvertToLong && node.asLong() > 0L =>
          Right(Some(node.asLong()))
        case Some(_) => Left("maxBytes must be a positive integer")
      }
    } yield AdapterRequest(table, snapshot, expression, fields, maxBlocks, maxBytes)
  }

  def parseResponse(bytes: Array[Byte]): Either[String, AdapterResponse] =
    if (bytes == null || bytes.isEmpty) Left("response body is empty")
    else
      try {
        val root = mapper.readTree(bytes)
        if (root == null || !root.isObject) Left("response body must be a JSON object")
        else parseResponseRoot(root)
      } catch {
        case _: JsonProcessingException => Left("response body is not valid JSON")
        case NonFatal(error) =>
          Left(s"response could not be parsed (${error.getClass.getSimpleName})")
      }

  private def parseResponseRoot(root: JsonNode): Either[String, AdapterResponse] = {
    val version = Option(root.get("protocolVersion"))
    val versionOk = version.forall(node => node.isIntegralNumber && node.asInt() == 1)
    if (!versionOk) Left("unsupported protocolVersion")
    else {
      val coverageNode = Option(root.get("coverage")).filter(_.isObject)
      val candidatesNode = Option(root.get("candidates")).filter(_.isArray)
      for {
        coverage <- coverageNode.toRight("coverage object is required").flatMap(parseCoverage)
        candidatesRaw <- candidatesNode.toRight("candidates array is required")
        candidates <- parseCandidates(candidatesRaw.elements().asScala.toVector)
      } yield {
        val truncated =
          Option(root.get("truncated")).exists(node => node.isBoolean && node.asBoolean())
        AdapterResponse(coverage, candidates, truncated)
      }
    }
  }

  private def parseCoverage(node: JsonNode): Either[String, AdapterCoverage] = {
    def intField(name: String): Either[String, Int] =
      Option(node.get(name)) match {
        case Some(value) if value.isIntegralNumber && value.canConvertToInt && value.asInt() >= 0 =>
          Right(value.asInt())
        case _ => Left(s"coverage.$name must be a non-negative integer")
      }
    for {
      total <- intField("totalFiles")
      indexed <- intField("indexedFiles")
      fallback <- intField("fallbackFiles")
      pruned <- intField("prunedFiles")
    } yield {
      val complete = Option(node.get("complete")).exists(v => v.isBoolean && v.asBoolean())
      AdapterCoverage(total, indexed, fallback, pruned, complete)
    }
  }

  private def parseCandidates(nodes: Vector[JsonNode]): Either[String, Vector[CandidateFile]] = {
    val parsed = nodes.map { node =>
      if (!node.isObject) Left("candidate must be an object")
      else {
        val fileNode = Option(node.get("file")).filter(_.isTextual)
        fileNode.map(_.asText()).filter(_.nonEmpty) match {
          case None => Left("candidate.file must be a non-empty string")
          case Some(file) =>
            val fileSize = Option(node.get("fileSizeBytes"))
              .filter(n => n.isIntegralNumber && n.canConvertToLong && n.asLong() >= 0L)
              .map(_.asLong())
              .getOrElse(0L)
            val fallback =
              Option(node.get("fallback")).exists(v => v.isBoolean && v.asBoolean())
            val ranges = Option(node.get("rowRanges")).filter(_.isArray) match {
              case None => Right(Vector.empty[RowRange])
              case Some(array) =>
                val values = array.elements().asScala.toVector.map { range =>
                  val start = Option(range.get("startRow"))
                    .filter(n => n.isIntegralNumber && n.canConvertToLong && n.asLong() >= 0L)
                    .map(_.asLong())
                  val count = Option(range.get("rowCount"))
                    .filter(n => n.isIntegralNumber && n.canConvertToLong && n.asLong() >= 0L)
                    .map(_.asLong())
                  (start, count) match {
                    case (Some(s), Some(c)) if s <= Long.MaxValue - c => Right(RowRange(s, c))
                    case _                                            => Left("invalid row range")
                  }
                }
                val firstError = values.collectFirst { case Left(error) => error }
                firstError match {
                  case Some(error) => Left(error)
                  case None        => Right(values.collect { case Right(value) => value })
                }
            }
            ranges.map(r => CandidateFile(file, fileSize, fallback, r))
        }
      }
    }
    parsed.collectFirst { case Left(error) => error } match {
      case Some(error) => Left(error)
      case None        => Right(parsed.collect { case Right(value) => value })
    }
  }

  private def parseTableRef(text: String): Either[String, TableRef] = {
    val dot = text.lastIndexOf('.')
    if (dot <= 0 || dot == text.length - 1) Left("table must be namespace.name")
    else {
      val namespace = text.substring(0, dot).trim
      val name = text.substring(dot + 1).trim
      if (namespace.isEmpty || name.isEmpty) Left("table must be namespace.name")
      else Right(TableRef(namespace, name))
    }
  }

  private def parseFieldIds(node: JsonNode): Either[String, Vector[FieldId]] =
    if (!node.isArray) Left("fields must be an array of positive integers")
    else {
      val values = node.elements().asScala.toVector.map { element =>
        if (element.isIntegralNumber && element.canConvertToInt && element.asInt() > 0)
          Right(FieldId(element.asInt()))
        else Left("fields must be an array of positive integers")
      }
      values.collectFirst { case Left(error) => error } match {
        case Some(error) => Left(error)
        case None        => Right(values.collect { case Right(value) => value })
      }
    }

  private def parseExpression(node: JsonNode): Either[String, LookupExpr] =
    if (!node.isObject) Left("predicate must be a JSON object")
    else {
      val andNode = Option(node.get("and")).filterNot(_.isNull)
      val orNode = Option(node.get("or")).filterNot(_.isNull)
      if (andNode.isDefined || orNode.isDefined) {
        val (value, isAnd) = andNode.map((_, true)).orElse(orNode.map((_, false))).get
        if (!value.isArray) Left("predicate junction must be an array")
        else {
          val terms = value.elements().asScala.toVector
          if (terms.isEmpty) Left("predicate junction must not be empty")
          else {
            val parsed = terms.map(parseExpression)
            parsed.collectFirst { case Left(error) => error } match {
              case Some(error) => Left(error)
              case None =>
                val values = parsed.collect { case Right(v) => v }
                Right(if (isAnd) LookupExpr.And(values) else LookupExpr.Or(values))
            }
          }
        }
      } else parseLeaf(node)
    }

  private def parseLeaf(node: JsonNode): Either[String, LookupExpr] = {
    val fieldId = Option(node.get("fieldId"))
      .filter(n => n.isIntegralNumber && n.canConvertToInt && n.asInt() > 0)
      .map(n => FieldId(n.asInt()))
    fieldId.toRight("predicate.fieldId must be a positive integer").flatMap { id =>
      val opText = Option(node.get("op"))
        .filter(_.isTextual)
        .map(_.asText().trim.toLowerCase)
        .getOrElse("")
      if (opText == "in") {
        Option(node.get("literals")).filter(_.isArray) match {
          case None => Left("in predicate requires a literals array")
          case Some(array) =>
            val parsed = array.elements().asScala.toVector.map(parseLiteral)
            parsed.collectFirst { case Left(error) => error } match {
              case Some(error)            => Left(error)
              case None if parsed.isEmpty => Left("in predicate requires at least one literal")
              case None =>
                Right(LookupExpr.In(id, parsed.collect { case Right(value) => value }))
            }
        }
      } else {
        parseOp(opText).toRight("predicate.op must be one of lt, le, gt, ge, eq, in").flatMap {
          op =>
            Option(node.get("literal"))
              .filterNot(_.isNull)
              .toRight("predicate.literal is required")
              .flatMap(parseLiteral)
              .map(literal => LookupExpr.Cmp(Comparison(id, op, literal)))
        }
      }
    }
  }

  private def parseOp(text: String): Option[ComparisonOp] = text match {
    case "lt" | "<"  => Some(ComparisonOp.Lt)
    case "le" | "<=" => Some(ComparisonOp.Le)
    case "gt" | ">"  => Some(ComparisonOp.Gt)
    case "ge" | ">=" => Some(ComparisonOp.Ge)
    case "eq" | "="  => Some(ComparisonOp.Eq)
    case _           => None
  }

  private def parseLiteral(node: JsonNode): Either[String, Literal] = {
    if (!node.isObject) Left("literal must be a JSON object")
    else {
      val typeText = Option(node.get("type"))
        .filter(_.isTextual)
        .map(_.asText().trim.toLowerCase)
      val valueNode = Option(node.get("value")).filterNot(_.isNull)
      (typeText, valueNode) match {
        case (None, _) => Left("literal.type is required")
        case (_, None) => Left("literal.value is required")
        case (Some(t), Some(value)) =>
          t match {
            case "int" =>
              if (value.isIntegralNumber && value.canConvertToInt)
                Right(Literal.IntLit(value.asInt()))
              else Left("int literal value must be a 32-bit integer")
            case "long" =>
              if (value.isIntegralNumber && value.canConvertToLong)
                Right(Literal.LongLit(value.asLong()))
              else Left("long literal value must be a 64-bit integer")
            case "double" =>
              if (value.isNumber) {
                val parsed = value.asDouble()
                if (parsed.isNaN || parsed.isInfinite) Left("double literal value must be finite")
                else Right(Literal.DoubleLit(parsed))
              } else Left("double literal value must be a number")
            case "date" =>
              if (value.isIntegralNumber && value.canConvertToInt)
                Right(Literal.DateLit(value.asInt()))
              else if (value.isTextual) {
                try
                  Right(
                    Literal.DateLit(java.time.LocalDate.parse(value.asText()).toEpochDay.toInt)
                  )
                catch {
                  case _: java.time.format.DateTimeParseException =>
                    Left("date literal value must be epoch days or yyyy-MM-dd")
                }
              } else Left("date literal value must be integer epoch days or yyyy-MM-dd")
            case "timestamp" =>
              if (value.isIntegralNumber && value.canConvertToLong)
                Right(Literal.TimestampLit(value.asLong()))
              else Left("timestamp literal value must be integer epoch microseconds")
            case "string" =>
              if (value.isTextual) Right(Literal.BytesLit(BloomFilter.utf8(value.asText())))
              else Left("string literal value must be a string")
            case _ =>
              Left("literal.type must be one of int, long, double, date, timestamp, string")
          }
      }
    }
  }
}
