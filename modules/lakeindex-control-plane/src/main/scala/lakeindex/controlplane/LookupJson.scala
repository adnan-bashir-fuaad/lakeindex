// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import java.net.URLDecoder
import java.util.Base64

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}

import lakeindex.catalog.TableRef
import lakeindex.index._
import lakeindex.metadata.persistence.{IndexIngestSummary, IndexStatusRow}
import lakeindex.model.{FieldId, SnapshotId, TableUuid}
import lakeindex.parquet.RangeValue
import lakeindex.workload.ProbeAnnotation

final case class ParsedLookupRequest(
    request: LookupServiceRequest,
    phase: Option[String],
    intent: Option[String]
)

/** JSON wire format for the engine-neutral lookup/synopsis protocol v1.
  *
  * Error messages never echo request literals or query text. Unknown fields are ignored so the
  * protocol can grow additively; malformed values are rejected with a typed invalid_request.
  */
object LookupJson {

  val ProtocolVersion: Int = 1

  private val mapper = new ObjectMapper()

  private val AllowedPhases = Set("metadata_exploration", "solution_formulation")
  private val IntentPattern = "^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$".r

  def parseLookupRequest(body: Array[Byte]): Either[LookupServiceError, ParsedLookupRequest] =
    if (body == null || body.isEmpty)
      Left(LookupServiceError.InvalidRequest("request body is empty"))
    else
      try {
        val root = mapper.readTree(body)
        if (root == null || !root.isObject)
          Left(LookupServiceError.InvalidRequest("request body must be a JSON object"))
        else parseLookupRoot(root)
      } catch {
        case _: JsonProcessingException =>
          Left(LookupServiceError.InvalidRequest("request body is not valid JSON"))
        case NonFatal(error) =>
          Left(
            LookupServiceError.InvalidRequest(
              s"request could not be parsed (${error.getClass.getSimpleName})"
            )
          )
      }

  private def parseLookupRoot(root: JsonNode): Either[LookupServiceError, ParsedLookupRequest] = {
    def field(name: String): Option[JsonNode] = {
      val value = root.get(name)
      if (value == null || value.isNull) None else Some(value)
    }
    val table = field("table").flatMap(node => if (node.isTextual) Some(node.asText()) else None)
    val tableUuidNode = field("tableUuid")
    val snapshotNode = field("snapshotId")
    for {
      tableText <- table.toRight(
        LookupServiceError.InvalidRequest("table (namespace.name) is required")
      )
      ref <- parseTableRef(tableText)
      tableUuid <- tableUuidNode match {
        case None => Right(None)
        case Some(node) if node.isTextual =>
          TableUuid
            .parse(node.asText())
            .left
            .map(_ => LookupServiceError.InvalidRequest("tableUuid is not a valid UUID"))
            .map(Some(_))
        case Some(_) =>
          Left(LookupServiceError.InvalidRequest("tableUuid must be a UUID string"))
      }
      snapshotId <- snapshotNode match {
        case Some(node) if node.isIntegralNumber && node.canConvertToLong =>
          Right(SnapshotId(node.asLong()))
        case _ =>
          Left(LookupServiceError.InvalidRequest("snapshotId (integer) is required"))
      }
      expression <- field("predicate") match {
        case None       => Right(LookupExpr.And(Vector.empty))
        case Some(node) => parseExpression(node).left.map(LookupServiceError.InvalidRequest.apply)
      }
      fields <- field("fields") match {
        case None       => Right(Vector.empty)
        case Some(node) => parseFieldIds(node).left.map(LookupServiceError.InvalidRequest.apply)
      }
      maxBlocks <- field("maxBlocks") match {
        case None => Right(None)
        case Some(node) if node.isIntegralNumber && node.canConvertToInt && node.asInt() > 0 =>
          Right(Some(node.asInt()))
        case Some(_) =>
          Left(LookupServiceError.InvalidRequest("maxBlocks must be a positive integer"))
      }
      maxBytes <- field("maxBytes") match {
        case None => Right(None)
        case Some(node) if node.isIntegralNumber && node.canConvertToLong && node.asLong() > 0L =>
          Right(Some(node.asLong()))
        case Some(_) =>
          Left(LookupServiceError.InvalidRequest("maxBytes must be a positive integer"))
      }
      phase <- field("phase") match {
        case None => Right(None)
        case Some(node) if node.isTextual && AllowedPhases.contains(node.asText()) =>
          Right(Some(node.asText()))
        case Some(_) =>
          Left(
            LookupServiceError.InvalidRequest(
              "phase must be metadata_exploration or solution_formulation"
            )
          )
      }
      intent <- field("intent") match {
        case None => Right(None)
        case Some(node)
            if node.isTextual && IntentPattern.pattern.matcher(node.asText()).matches() =>
          Right(Some(node.asText()))
        case Some(_) =>
          Left(
            LookupServiceError.InvalidRequest(
              "intent must be a bounded label ([A-Za-z0-9_-], at most 64 chars)"
            )
          )
      }
      probeId <- field("probeId") match {
        case None => Right(None)
        case Some(node) if node.isTextual && ProbeAnnotation.validIdentifier(node.asText()) =>
          Right(Some(node.asText()))
        case Some(_) =>
          Left(
            LookupServiceError.InvalidRequest(
              "probeId must be a bounded identifier ([A-Za-z0-9._:-], at most 128 chars)"
            )
          )
      }
      sessionId <- field("sessionId") match {
        case None => Right(None)
        case Some(node) if node.isTextual && ProbeAnnotation.validIdentifier(node.asText()) =>
          Right(Some(node.asText()))
        case Some(_) =>
          Left(
            LookupServiceError.InvalidRequest(
              "sessionId must be a bounded identifier ([A-Za-z0-9._:-], at most 128 chars)"
            )
          )
      }
    } yield ParsedLookupRequest(
      LookupServiceRequest(
        ref,
        tableUuid,
        snapshotId,
        expression,
        fields,
        maxBlocks,
        maxBytes,
        phase = phase,
        intent = intent,
        probeId = probeId,
        sessionId = sessionId
      ),
      phase,
      intent
    )
  }

  def parseSynopsisQuery(
      rawQuery: String
  ): Either[LookupServiceError, (TableRef, Option[TableUuid], SnapshotId, Vector[FieldId])] = {
    val params = parseQueryParams(rawQuery)
    for {
      tableText <- params
        .get("table")
        .toRight(LookupServiceError.InvalidRequest("table query parameter is required"))
      ref <- parseTableRef(tableText)
      tableUuid <- params.get("tableUuid") match {
        case None => Right(None)
        case Some(value) =>
          TableUuid
            .parse(value)
            .left
            .map(_ => LookupServiceError.InvalidRequest("tableUuid is not a valid UUID"))
            .map(Some(_))
      }
      snapshot <- params.get("snapshotId") match {
        case Some(value) if value.toLongOption.isDefined => Right(SnapshotId(value.toLong))
        case _ => Left(LookupServiceError.InvalidRequest("snapshotId query parameter is required"))
      }
      fields <- params.get("fields") match {
        case None => Right(Vector.empty)
        case Some(raw) =>
          val parts = raw.split(',').toVector.map(_.trim).filter(_.nonEmpty)
          val parsed = parts.map(part =>
            part.toIntOption
              .filter(_ > 0)
              .map(FieldId.apply)
              .toRight(
                LookupServiceError.InvalidRequest("fields must be comma-separated positive ids")
              )
          )
          parsed.collectFirst { case Left(error) => error } match {
            case Some(error) => Left(error)
            case None        => Right(parsed.collect { case Right(value) => value })
          }
      }
    } yield (ref, tableUuid, snapshot, fields)
  }

  private def parseQueryParams(raw: String): Map[String, String] =
    Option(raw)
      .filter(_.nonEmpty)
      .map(_.split('&').toVector.filter(_.nonEmpty))
      .getOrElse(Vector.empty)
      .flatMap { pair =>
        val equals = pair.indexOf('=')
        if (equals <= 0) None
        else
          Some(
            URLDecoder.decode(pair.substring(0, equals), "UTF-8") ->
              URLDecoder.decode(pair.substring(equals + 1), "UTF-8")
          )
      }
      .toMap

  private def parseTableRef(text: String): Either[LookupServiceError, TableRef] = {
    val dot = text.lastIndexOf('.')
    if (dot <= 0 || dot == text.length - 1)
      Left(LookupServiceError.InvalidRequest("table must be namespace.name"))
    else {
      val namespace = text.substring(0, dot).trim
      val name = text.substring(dot + 1).trim
      if (namespace.isEmpty || name.isEmpty)
        Left(LookupServiceError.InvalidRequest("table must be namespace.name"))
      else Right(TableRef(namespace, name))
    }
  }

  private def parseFieldIds(node: JsonNode): Either[String, Vector[FieldId]] = {
    if (!node.isArray) Left("fields must be an array of positive integers")
    else {
      val values = node.elements().asScala.toVector
      val parsed = values.map { element =>
        if (element.isIntegralNumber && element.canConvertToInt && element.asInt() > 0)
          Right(FieldId(element.asInt()))
        else Left("fields must be an array of positive integers")
      }
      parsed.collectFirst { case Left(error) => error } match {
        case Some(error) => Left(error)
        case None        => Right(parsed.collect { case Right(value) => value })
      }
    }
  }

  private def parseExpression(node: JsonNode): Either[String, LookupExpr] = {
    if (!node.isObject) Left("predicate must be a JSON object")
    else {
      val andNode = node.get("and")
      val orNode = node.get("or")
      if (andNode != null && !andNode.isNull) parseJunction(andNode, isAnd = true)
      else if (orNode != null && !orNode.isNull) parseJunction(orNode, isAnd = false)
      else parsePredicateLeaf(node)
    }
  }

  private def parseJunction(node: JsonNode, isAnd: Boolean): Either[String, LookupExpr] = {
    if (!node.isArray)
      Left(if (isAnd) "predicate.and must be an array" else "predicate.or must be an array")
    else {
      val terms = node.elements().asScala.toVector
      if (terms.isEmpty)
        Left(if (isAnd) "predicate.and must not be empty" else "predicate.or must not be empty")
      else {
        val parsed = terms.map(parseExpression)
        parsed.collectFirst { case Left(error) => error } match {
          case Some(error) => Left(error)
          case None =>
            val values = parsed.collect { case Right(value) => value }
            Right(if (isAnd) LookupExpr.And(values) else LookupExpr.Or(values))
        }
      }
    }
  }

  private def parsePredicateLeaf(node: JsonNode): Either[String, LookupExpr] = {
    val fieldNode = node.get("fieldId")
    val fieldId =
      if (fieldNode != null && fieldNode.isIntegralNumber && fieldNode.asInt() > 0)
        Right(FieldId(fieldNode.asInt()))
      else Left("predicate.fieldId must be a positive integer")
    fieldId.flatMap { id =>
      val opNode = node.get("op")
      val opText = if (opNode != null && opNode.isTextual) opNode.asText().trim.toLowerCase else ""
      if (opText == "in") {
        val literalsNode = node.get("literals")
        if (literalsNode == null || !literalsNode.isArray)
          Left("in predicate requires a literals array")
        else {
          val parsed = literalsNode.elements().asScala.toVector.map(parseLiteral)
          parsed.collectFirst { case Left(error) => error } match {
            case Some(error) => Left(error)
            case None if parsed.isEmpty =>
              Left("in predicate requires at least one literal")
            case None => Right(LookupExpr.In(id, parsed.collect { case Right(v) => v }))
          }
        }
      } else {
        val op = parseOp(opText)
        val literalNode = node.get("literal")
        for {
          comparisonOp <- op.toRight("predicate.op must be one of lt, le, gt, ge, eq, in")
          literal <-
            if (literalNode == null || literalNode.isNull)
              Left("predicate.literal is required")
            else parseLiteral(literalNode)
        } yield LookupExpr.Cmp(Comparison(id, comparisonOp, literal))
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
      val typeNode = node.get("type")
      val valueNode = node.get("value")
      if (typeNode == null || !typeNode.isTextual)
        Left("literal.type is required")
      else if (valueNode == null || valueNode.isNull)
        Left("literal.value is required")
      else
        typeNode.asText().trim.toLowerCase match {
          case "int" =>
            if (valueNode.isIntegralNumber && valueNode.canConvertToInt)
              Right(Literal.IntLit(valueNode.asInt()))
            else Left("int literal value must be a 32-bit integer")
          case "long" =>
            if (valueNode.isIntegralNumber && valueNode.canConvertToLong)
              Right(Literal.LongLit(valueNode.asLong()))
            else Left("long literal value must be a 64-bit integer")
          case "double" =>
            if (valueNode.isNumber) {
              val value = valueNode.asDouble()
              if (value.isNaN || value.isInfinite) Left("double literal value must be finite")
              else Right(Literal.DoubleLit(value))
            } else Left("double literal value must be a number")
          case "date" =>
            if (valueNode.isIntegralNumber && valueNode.canConvertToInt)
              Right(Literal.DateLit(valueNode.asInt()))
            else if (valueNode.isTextual) {
              try
                Right(
                  Literal.DateLit(java.time.LocalDate.parse(valueNode.asText()).toEpochDay.toInt)
                )
              catch {
                case _: java.time.format.DateTimeParseException =>
                  Left("date literal value must be epoch days or yyyy-MM-dd")
              }
            } else Left("date literal value must be integer epoch days or yyyy-MM-dd")
          case "timestamp" =>
            if (valueNode.isIntegralNumber && valueNode.canConvertToLong)
              Right(Literal.TimestampLit(valueNode.asLong()))
            else Left("timestamp literal value must be integer epoch microseconds")
          case "string" =>
            if (valueNode.isTextual)
              Right(Literal.BytesLit(BloomFilter.utf8(valueNode.asText())))
            else Left("string literal value must be a string")
          case _ =>
            Left("literal.type must be one of int, long, double, date, timestamp, string")
        }
    }
  }

  // --- rendering ---------------------------------------------------------------

  def renderLookup(response: LookupServiceResponse): String = {
    val root = mapper.createObjectNode()
    root.put("protocolVersion", ProtocolVersion)
    root.put("tableUuid", response.tableUuid.value.toString)
    root.put("snapshotId", response.snapshotId.value)
    val coverage = mapper.createObjectNode()
    coverage.put("totalFiles", response.result.coverage.totalFiles)
    coverage.put("indexedFiles", response.result.coverage.indexedFiles)
    coverage.put("fallbackFiles", response.result.coverage.fallbackFiles)
    coverage.put("prunedFiles", response.result.coverage.prunedFiles)
    coverage.put("complete", response.result.coverage.complete)
    root.set[ObjectNode]("coverage", coverage)
    val candidates = mapper.createArrayNode()
    response.result.candidates.foreach { candidate =>
      val node = mapper.createObjectNode()
      node.put("file", candidate.fileId.value)
      node.put("fileSizeBytes", candidate.fileSizeBytes)
      node.put("fallback", candidate.fallback)
      val rowRanges = mapper.createArrayNode()
      candidate.rowRanges.foreach { range =>
        val item = mapper.createObjectNode()
        item.put("startRow", range.startRow)
        item.put("rowCount", range.rowCount)
        rowRanges.add(item)
      }
      node.set[ArrayNode]("rowRanges", rowRanges)
      val byteRanges = mapper.createArrayNode()
      candidate.byteRanges.foreach { range =>
        val item = mapper.createObjectNode()
        item.put("offset", range.offset)
        item.put("length", range.length)
        byteRanges.add(item)
      }
      node.set[ArrayNode]("byteRanges", byteRanges)
      node.put("estimatedRows", candidate.estimatedRows)
      candidates.add(node)
    }
    root.set[ArrayNode]("candidates", candidates)
    root.put("truncated", response.result.truncated)
    mapper.writeValueAsString(root)
  }

  def renderSynopsis(response: SynopsisResponse): String = {
    val root = mapper.createObjectNode()
    root.put("protocolVersion", ProtocolVersion)
    root.put("tableUuid", response.tableUuid.value.toString)
    root.put("snapshotId", response.snapshotId.value)
    root.put("totalFiles", response.totalFiles)
    val files = mapper.createArrayNode()
    response.files.foreach { file =>
      val node = mapper.createObjectNode()
      node.put("file", file.fileId.value)
      node.put("fileSizeBytes", file.fileSizeBytes)
      val entries = mapper.createArrayNode()
      file.entries.foreach { entry =>
        val item = mapper.createObjectNode()
        item.put("fieldId", entry.fieldId.value)
        item.put("rowCount", entry.payload.rowCount)
        item.put("rowGroupCount", entry.payload.rowGroupCount)
        item.put("hasPageIndex", entry.payload.hasPageIndex)
        putOptionalLong(item, "nullCount", entry.payload.nullCount)
        putOptionalLong(item, "distinctCount", entry.payload.distinctCount)
        entry.payload.lower match {
          case Some(value) => item.set[ObjectNode]("lower", renderValue(value))
          case None        => item.putNull("lower")
        }
        entry.payload.upper match {
          case Some(value) => item.set[ObjectNode]("upper", renderValue(value))
          case None        => item.putNull("upper")
        }
        entries.add(item)
      }
      node.set[ArrayNode]("synopses", entries)
      files.add(node)
    }
    root.set[ArrayNode]("files", files)
    mapper.writeValueAsString(root)
  }

  def renderStatus(rows: Vector[IndexStatusRow]): String =
    renderStatus(rows, Vector.empty)

  def renderStatus(
      rows: Vector[IndexStatusRow],
      ingest: Vector[IndexIngestSummary]
  ): String = {
    val root = mapper.createObjectNode()
    root.put("protocolVersion", ProtocolVersion)
    val array = mapper.createArrayNode()
    rows.foreach { row =>
      val node = mapper.createObjectNode()
      node.put("namespace", row.namespace)
      node.put("tableName", row.tableName)
      node.put("indexType", row.indexType)
      node.put("artifacts", row.artifacts)
      node.put("artifactBytes", row.artifactBytes)
      array.add(node)
    }
    root.set[ArrayNode]("tables", array)
    val ingestArray = mapper.createArrayNode()
    ingest.foreach { state =>
      val node = mapper.createObjectNode()
      node.put("tableUuid", state.tableUuid.value.toString)
      node.put("namespace", state.namespace)
      node.put("tableName", state.tableName)
      state.lastSnapshotId match {
        case Some(snapshotId) => node.put("lastSnapshotId", snapshotId.value)
        case None             => node.putNull("lastSnapshotId")
      }
      node.put("lastIngestedAt", state.lastIngestedAt.toString)
      node.put("filesConsidered", state.filesConsidered)
      node.put("filesIndexed", state.filesIndexed)
      node.put("filesFailed", state.filesFailed)
      node.put("artifactsWritten", state.artifactsWritten)
      node.put("bytesRead", state.bytesRead)
      ingestArray.add(node)
    }
    root.set[ArrayNode]("ingest", ingestArray)
    mapper.writeValueAsString(root)
  }

  def renderError(code: String, message: String): String = {
    val root = mapper.createObjectNode()
    val error = mapper.createObjectNode()
    error.put("code", code)
    error.put("message", message)
    root.set[ObjectNode]("error", error)
    mapper.writeValueAsString(root)
  }

  private def putOptionalLong(node: ObjectNode, name: String, value: Option[Long]): Unit =
    value match {
      case Some(number) => node.put(name, number)
      case None         => node.putNull(name)
    }

  private def renderValue(value: RangeValue): ObjectNode = {
    val node = mapper.createObjectNode()
    value match {
      case RangeValue.SignedIntegral(number) =>
        node.put("kind", "signed-integral")
        node.put("value", number)
      case RangeValue.UnsignedIntegral(bits) =>
        node.put("kind", "unsigned-integral")
        node.put("value", java.lang.Long.toUnsignedString(bits))
      case RangeValue.Floating(number) =>
        node.put("kind", "floating")
        node.put("value", number)
      case RangeValue.Bytes(bytes) =>
        node.put("kind", "bytes")
        node.put("base64", Base64.getEncoder.encodeToString(bytes.toArray))
      case RangeValue.SignedBigInt(number) =>
        node.put("kind", "signed-big-int")
        node.put("value", number.toString)
    }
    node
  }
}
