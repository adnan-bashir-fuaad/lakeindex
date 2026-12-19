// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.agentic

import java.nio.file.{Files, Path}
import java.time.{LocalDate, LocalDateTime, ZoneOffset}

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}

import lakeindex.index._
import lakeindex.model.FieldId

/** Column-name predicate used by the real-dataset agentic experiment configuration.
  *
  * Field IDs are resolved from the live Iceberg schema at run time (names are configuration; field
  * IDs are the authoritative identity). Literals are parsed into the same `Literal` domain used by
  * the protocol and the conservative planner.
  */
sealed trait PredicateSpec extends Product with Serializable

object PredicateSpec {
  final case class Cmp(column: String, op: ComparisonOp, literal: Literal) extends PredicateSpec
  final case class In(column: String, literals: Vector[Literal]) extends PredicateSpec
  final case class And(terms: Vector[PredicateSpec]) extends PredicateSpec
  final case class Or(terms: Vector[PredicateSpec]) extends PredicateSpec

  /** Resolve column names to field IDs from a live schema, then build the protocol expression. */
  def resolve(
      spec: PredicateSpec,
      fieldId: String => Either[String, FieldId]
  ): Either[String, LookupExpr] =
    spec match {
      case Cmp(column, op, literal) =>
        fieldId(column).map(id => LookupExpr.Cmp(Comparison(id, op, literal)))
      case In(column, literals) =>
        fieldId(column).map(id => LookupExpr.In(id, literals))
      case And(terms) =>
        traverse(terms, fieldId).map(LookupExpr.And.apply)
      case Or(terms) =>
        traverse(terms, fieldId).map(LookupExpr.Or.apply)
    }

  private def traverse(
      terms: Vector[PredicateSpec],
      fieldId: String => Either[String, FieldId]
  ): Either[String, Vector[LookupExpr]] = {
    val resolved = terms.map(resolve(_, fieldId))
    resolved.collectFirst { case Left(error) => error } match {
      case Some(error) => Left(error)
      case None        => Right(resolved.collect { case Right(value) => value })
    }
  }
}

/** One probe in a real-dataset agentic trace. */
final case class RealProbeSpec(
    label: String,
    kind: String,
    phase: Option[String],
    intent: Option[String],
    repeats: Int,
    columns: Vector[String],
    predicate: Option[PredicateSpec],
    maxBlocks: Option[Int],
    maxBytes: Option[Long],
    expectedFallback: Boolean,
    expectedTruncated: Boolean
)

/** One real Iceberg table/dataset together with its index fields and probe trace. */
final case class RealDatasetSpec(
    label: String,
    table: String,
    indexFields: Vector[String],
    bloomFields: Option[Vector[String]],
    parallelism: Int,
    perFileTimeoutSeconds: Int,
    probes: Vector[RealProbeSpec]
)

final case class RealDatasetWorkload(
    name: String,
    datasets: Vector[RealDatasetSpec]
)

/** Parses `bench/agentic/real-datasets.json` (configuration, not source-embedded probes). */
object RealDatasetWorkload {

  private val mapper = new ObjectMapper()
  private val NamePattern = "^[a-z][a-z0-9_-]{0,63}$".r
  private val ColumnPattern = "^[A-Za-z_][A-Za-z0-9_]*$".r
  private val IntentPattern = "^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$".r
  private val AllowedPhases = Set("metadata_exploration", "solution_formulation")
  private val AllowedKinds = Set("lookup", "synopsis")

  def load(path: Path): Either[String, RealDatasetWorkload] =
    try parse(Files.readAllBytes(path))
    catch {
      case error: java.io.IOException =>
        Left(s"cannot read workload $path: ${error.getClass.getSimpleName}")
    }

  def parse(bytes: Array[Byte]): Either[String, RealDatasetWorkload] =
    try {
      val root = mapper.readTree(bytes)
      if (root == null || !root.isObject) Left("workload must be a JSON object")
      else parseRoot(root)
    } catch {
      case _: com.fasterxml.jackson.core.JsonProcessingException =>
        Left("workload is not valid JSON")
      case error: RuntimeException =>
        Left(s"invalid workload (${error.getClass.getSimpleName})")
    }

  private def parseRoot(root: JsonNode): Either[String, RealDatasetWorkload] = {
    val nameNode = root.get("name")
    val name =
      if (nameNode != null && nameNode.isTextual && nameNode.asText().trim.nonEmpty)
        Right(nameNode.asText().trim)
      else Left("'name' must be a non-empty string")
    val datasetsNode = root.get("datasets")
    name.flatMap { parsedName =>
      if (datasetsNode == null || !datasetsNode.isArray || datasetsNode.size() == 0)
        Left("'datasets' must be a non-empty array")
      else {
        val parsed =
          datasetsNode.elements().asScala.toVector.zipWithIndex.map { case (node, index) =>
            parseDataset(node).left.map(error => s"datasets[$index]: $error")
          }
        parsed.collectFirst { case Left(error) => error } match {
          case Some(error) => Left(error)
          case None =>
            val datasets = parsed.collect { case Right(value) => value }
            if (datasets.map(_.label).distinct.size != datasets.size)
              Left("dataset labels must be unique")
            else if (datasets.map(_.table).distinct.size != datasets.size)
              Left("dataset tables must be unique")
            else Right(RealDatasetWorkload(parsedName, datasets))
        }
      }
    }
  }

  private def parseDataset(node: JsonNode): Either[String, RealDatasetSpec] = {
    if (!node.isObject) return Left("dataset must be an object")
    def text(name: String): Option[String] = {
      val value = node.get(name)
      if (value != null && value.isTextual && value.asText().trim.nonEmpty)
        Some(value.asText().trim)
      else None
    }
    def positiveInt(name: String, default: Int): Either[String, Int] = {
      val value = node.get(name)
      if (value == null || value.isNull) Right(default)
      else if (value.isIntegralNumber && value.canConvertToInt && value.asInt() > 0)
        Right(value.asInt())
      else Left(s"'$name' must be a positive integer")
    }
    val label = text("label").getOrElse("")
    val table = text("table").getOrElse("")
    val indexFieldsNode = node.get("indexFields")
    val probesNode = node.get("probes")
    for {
      _ <-
        if (NamePattern.pattern.matcher(label).matches())
          Right(())
        else Left("label must match [a-z][a-z0-9_-]{0,63}")
      _ <-
        if (validTableName(table)) Right(())
        else Left("table must be namespace.name")
      indexFields <- parseColumnsNode(indexFieldsNode, "indexFields")
      bloomFields <- node.get("bloomFields") match {
        case null => Right(None)
        case value =>
          parseColumnsNode(value, "bloomFields").map(Some(_))
      }
      _ <-
        if (bloomFields.forall(fields => fields.forall(indexFields.contains)))
          Right(())
        else Left("'bloomFields' must be a subset of 'indexFields'")
      parallelism <- positiveInt("parallelism", 2)
      timeout <- positiveInt("perFileTimeoutSeconds", 300)
      _ <-
        if (probesNode != null && probesNode.isArray && probesNode.size() > 0) Right(())
        else Left("'probes' must be a non-empty array")
      probes <- parseProbes(probesNode.elements().asScala.toVector)
      _ <-
        if (probes.map(_.label).distinct.size == probes.size) Right(())
        else Left("probe labels must be unique within a dataset")
    } yield RealDatasetSpec(label, table, indexFields, bloomFields, parallelism, timeout, probes)
  }

  private def validTableName(text: String): Boolean = {
    val dot = text.lastIndexOf('.')
    dot > 0 && dot < text.length - 1 &&
    text.substring(0, dot).trim.nonEmpty && text.substring(dot + 1).trim.nonEmpty
  }

  private def parseProbes(nodes: Vector[JsonNode]): Either[String, Vector[RealProbeSpec]] = {
    val parsed = nodes.zipWithIndex.map { case (node, index) =>
      parseProbe(node).left.map(error => s"probe[$index]: $error")
    }
    parsed.collectFirst { case Left(error) => error } match {
      case Some(error) => Left(error)
      case None        => Right(parsed.collect { case Right(value) => value })
    }
  }

  private def parseProbe(node: JsonNode): Either[String, RealProbeSpec] = {
    if (!node.isObject) return Left("probe must be an object")
    def text(name: String): Option[String] = {
      val value = node.get(name)
      if (value != null && value.isTextual && value.asText().trim.nonEmpty)
        Some(value.asText().trim)
      else None
    }
    val label = text("label").getOrElse("")
    val kind = text("kind").getOrElse("")
    val phase = text("phase")
    val intent = text("intent")
    val repeats = Option(node.get("repeats")).filter(_.isIntegralNumber).map(_.asInt()).getOrElse(1)
    for {
      _ <-
        if (NamePattern.pattern.matcher(label).matches())
          Right(())
        else Left("label must match [a-z][a-z0-9_-]{0,63}")
      _ <-
        if (AllowedKinds.contains(kind)) Right(())
        else Left("kind must be lookup or synopsis")
      _ <-
        if (repeats > 0 && repeats <= 100000) Right(())
        else Left("repeats must be positive and at most 100000")
      _ <-
        if (phase.forall(AllowedPhases.contains)) Right(())
        else Left("phase must be metadata_exploration or solution_formulation")
      _ <-
        if (intent.forall(value => IntentPattern.pattern.matcher(value).matches())) Right(())
        else Left("intent must be a bounded label")
      columns <- optionalColumns(node.get("columns"))
      maxBlocks <- optionalPositiveInt(node, "maxBlocks")
      maxBytes <- optionalPositiveLong(node, "maxBytes")
      predicate <-
        if (kind == "lookup")
          Option(node.get("predicate"))
            .toRight("lookup probe requires a predicate object")
            .flatMap(parsePredicate)
            .map(Some(_))
        else if (node.get("predicate") != null && !node.get("predicate").isNull)
          Left("synopsis probe must not have a predicate")
        else Right(None)
      _ <-
        if (kind == "synopsis" && columns.isEmpty)
          Left("synopsis probe requires a non-empty columns array")
        else Right(())
    } yield RealProbeSpec(
      label = label,
      kind = kind,
      phase = phase,
      intent = intent,
      repeats = repeats,
      columns = columns,
      predicate = predicate,
      maxBlocks = maxBlocks,
      maxBytes = maxBytes,
      expectedFallback = booleanFlag(node, "expectedFallback"),
      expectedTruncated = booleanFlag(node, "expectedTruncated")
    )
  }

  private def optionalColumns(node: JsonNode): Either[String, Vector[String]] =
    if (node == null || node.isNull) Right(Vector.empty)
    else if (!node.isArray) Left("'columns' must be an array of column names")
    else {
      val values = node.elements().asScala.toVector
      val parsed = values.map { element =>
        if (element.isTextual && ColumnPattern.pattern.matcher(element.asText()).matches())
          Right(element.asText())
        else Left("columns must contain valid column names")
      }
      parsed.collectFirst { case Left(error) => error } match {
        case Some(error) => Left(error)
        case None =>
          val columns = parsed.collect { case Right(value) => value }
          if (columns.distinct.size != columns.size) Left("columns must not contain duplicates")
          else Right(columns)
      }
    }

  private def parseColumnsNode(node: JsonNode, name: String): Either[String, Vector[String]] =
    if (node == null || !node.isArray || node.size() == 0)
      Left(s"'$name' must be a non-empty array of column names")
    else
      optionalColumns(node) match {
        case Left(error)                     => Left(s"'$name': $error")
        case Right(values) if values.isEmpty => Left(s"'$name' must not be empty")
        case Right(values)                   => Right(values)
      }

  private def optionalPositiveInt(node: JsonNode, name: String): Either[String, Option[Int]] = {
    val value = node.get(name)
    if (value == null || value.isNull) Right(None)
    else if (value.isIntegralNumber && value.canConvertToInt && value.asInt() > 0)
      Right(Some(value.asInt()))
    else Left(s"'$name' must be a positive integer")
  }

  private def optionalPositiveLong(node: JsonNode, name: String): Either[String, Option[Long]] = {
    val value = node.get(name)
    if (value == null || value.isNull) Right(None)
    else if (value.isIntegralNumber && value.canConvertToLong && value.asLong() > 0L)
      Right(Some(value.asLong()))
    else Left(s"'$name' must be a positive integer")
  }

  private def parsePredicate(node: JsonNode): Either[String, PredicateSpec] =
    if (!node.isObject) Left("predicate must be a JSON object")
    else {
      val andNode = node.get("and")
      val orNode = node.get("or")
      if (andNode != null && !andNode.isNull) parseJunction(andNode, isAnd = true)
      else if (orNode != null && !orNode.isNull) parseJunction(orNode, isAnd = false)
      else parseLeaf(node)
    }

  private def parseJunction(node: JsonNode, isAnd: Boolean): Either[String, PredicateSpec] = {
    if (!node.isArray)
      Left(if (isAnd) "predicate.and must be an array" else "predicate.or must be an array")
    else {
      val terms = node.elements().asScala.toVector
      if (terms.isEmpty)
        Left(if (isAnd) "predicate.and must not be empty" else "predicate.or must not be empty")
      else {
        val parsed = terms.map(parsePredicate)
        parsed.collectFirst { case Left(error) => error } match {
          case Some(error) => Left(error)
          case None =>
            val specs = parsed.collect { case Right(value) => value }
            if (isAnd) Right(PredicateSpec.And(specs)) else Right(PredicateSpec.Or(specs))
        }
      }
    }
  }

  private def parseLeaf(node: JsonNode): Either[String, PredicateSpec] = {
    val columnNode = node.get("column")
    val opNode = node.get("op")
    val column =
      if (
        columnNode != null && columnNode.isTextual &&
        ColumnPattern.pattern.matcher(columnNode.asText()).matches()
      ) Right(columnNode.asText())
      else Left("predicate.column must be a column name")
    val opText =
      if (opNode != null && opNode.isTextual) opNode.asText().trim.toLowerCase else ""
    column.flatMap { columnName =>
      if (opText == "in") {
        val literalsNode = node.get("literals")
        if (literalsNode == null || !literalsNode.isArray)
          Left("in predicate requires a literals array")
        else {
          val parsed = literalsNode.elements().asScala.toVector.map(parseLiteral)
          parsed.collectFirst { case Left(error) => error } match {
            case Some(error)            => Left(error)
            case None if parsed.isEmpty => Left("in predicate requires at least one literal")
            case None =>
              Right(PredicateSpec.In(columnName, parsed.collect { case Right(value) => value }))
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
        } yield PredicateSpec.Cmp(columnName, comparisonOp, literal)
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

  private def parseLiteral(node: JsonNode): Either[String, Literal] =
    if (!node.isObject) Left("literal must be a JSON object")
    else {
      val typeNode = node.get("type")
      val valueNode = node.get("value")
      if (typeNode == null || !typeNode.isTextual) Left("literal.type is required")
      else if (valueNode == null || valueNode.isNull) Left("literal.value is required")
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
            else if (valueNode.isTextual) parseDate(valueNode.asText())
            else Left("date literal value must be epoch days or yyyy-MM-dd")
          case "timestamp" =>
            if (valueNode.isIntegralNumber && valueNode.canConvertToLong)
              Right(Literal.TimestampLit(valueNode.asLong()))
            else if (valueNode.isTextual) parseTimestamp(valueNode.asText())
            else
              Left("timestamp literal value must be epoch microseconds or yyyy-MM-ddTHH:mm:ss")
          case "string" =>
            if (valueNode.isTextual)
              Right(Literal.BytesLit(BloomFilter.utf8(valueNode.asText())))
            else Left("string literal value must be a string")
          case _ =>
            Left("literal.type must be one of int, long, double, date, timestamp, string")
        }
    }

  private def parseDate(text: String): Either[String, Literal] =
    try Right(Literal.DateLit(LocalDate.parse(text).toEpochDay.toInt))
    catch {
      case _: java.time.format.DateTimeParseException =>
        Left("date literal value must be epoch days or yyyy-MM-dd")
    }

  private def parseTimestamp(text: String): Either[String, Literal] =
    try {
      val instant = LocalDateTime.parse(text).toInstant(ZoneOffset.UTC)
      val micros =
        Math.addExact(Math.multiplyExact(instant.getEpochSecond, 1000000L), instant.getNano / 1000L)
      Right(Literal.TimestampLit(micros))
    } catch {
      case _: java.time.format.DateTimeParseException =>
        Left("timestamp literal value must be epoch microseconds or yyyy-MM-ddTHH:mm:ss")
      case _: ArithmeticException =>
        Left("timestamp literal value is out of range")
    }

  private def booleanFlag(node: JsonNode, name: String): Boolean = {
    val value = node.get(name)
    value != null && value.isBoolean && value.booleanValue()
  }
}
