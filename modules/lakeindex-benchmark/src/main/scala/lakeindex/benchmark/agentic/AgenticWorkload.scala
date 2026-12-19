// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.agentic

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode

import lakeindex.controlplane.{LookupJson, LookupServiceRequest}
import lakeindex.model.FieldId

/** One probe in a deterministic agentic evaluation trace. */
final case class AgenticProbe(
    label: String,
    kind: String,
    phase: Option[String],
    intent: Option[String],
    repeats: Int,
    fields: Vector[FieldId],
    lookupRequestJson: Option[Array[Byte]],
    lookupRequest: Option[LookupServiceRequest],
    synopsisPath: Option[String],
    expectedFallback: Boolean,
    expectedTruncated: Boolean
)

final case class AgenticWorkload(
    name: String,
    rows: Int,
    rowsPerGroup: Int,
    rowsPerPage: Int,
    indexedFields: Vector[FieldId],
    bloomFields: Vector[FieldId],
    probes: Vector[AgenticProbe]
)

/** Parses the agentic benchmark workload descriptor (JSON under `bench/agentic/`).
  *
  * The descriptor is configuration, not hidden benchmark logic: every probe references field IDs
  * and typed literals, and requests are validated through the same protocol parser the service
  * uses. Probe labels are bounded; no query text is embedded in source.
  */
object AgenticWorkload {

  private val mapper = new ObjectMapper()
  private val LabelPattern = "^[a-z][a-z0-9_-]{0,63}$".r
  private val AllowedPhases = Set("metadata_exploration", "solution_formulation")
  private val AllowedKinds = Set("lookup", "synopsis")
  val DefaultTable = "fixture.agentic"
  val DefaultSnapshotId = 1L
  val DefaultSessionId = "session-agentic-eval"

  def load(path: Path): Either[String, AgenticWorkload] =
    try parse(Files.readAllBytes(path))
    catch {
      case error: java.io.IOException =>
        Left(s"cannot read workload $path: ${error.getClass.getSimpleName}")
    }

  def parse(bytes: Array[Byte]): Either[String, AgenticWorkload] =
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

  private def parseRoot(root: JsonNode): Either[String, AgenticWorkload] = {
    def requiredText(name: String): Either[String, String] = {
      val node = root.get(name)
      if (node != null && node.isTextual && node.asText().trim.nonEmpty)
        Right(node.asText().trim)
      else Left(s"'$name' must be a non-empty string")
    }
    def positiveInt(name: String, default: Option[Int]): Either[String, Int] = {
      val node = root.get(name)
      if (node == null || node.isNull)
        default.toRight(s"'$name' must be a positive integer")
      else if (node.isIntegralNumber && node.canConvertToInt && node.asInt() > 0)
        Right(node.asInt())
      else Left(s"'$name' must be a positive integer")
    }
    def fieldArray(name: String, required: Boolean): Either[String, Vector[FieldId]] = {
      val node = root.get(name)
      if (node == null || node.isNull) {
        if (required) Left(s"'$name' must be a non-empty integer array")
        else Right(Vector.empty)
      } else parseFieldIds(node).left.map(error => s"'$name': $error")
    }
    for {
      name <- requiredText("name")
      rows <- positiveInt("rows", Some(10000))
      rowsPerGroup <- positiveInt("rowsPerGroup", Some(1000))
      rowsPerPage <- positiveInt("rowsPerPage", Some(200))
      indexedFields <- fieldArray("indexedFields", required = true)
      _ <-
        if (indexedFields.distinct.size == indexedFields.size) Right(())
        else Left("'indexedFields' must not contain duplicates")
      bloomFields <- fieldArray("bloomFields", required = false)
      _ <-
        if (bloomFields.forall(indexedFields.contains)) Right(())
        else Left("'bloomFields' must be a subset of 'indexedFields'")
      probesNode = root.get("probes")
      _ <-
        if (probesNode != null && probesNode.isArray && probesNode.size() > 0) Right(())
        else Left("'probes' must be a non-empty array")
      probes <- parseProbes(probesNode.elements().asScala.toVector)
      _ <-
        if (probes.map(_.label).distinct.size == probes.size) Right(())
        else Left("probe labels must be unique")
    } yield AgenticWorkload(
      name,
      rows,
      rowsPerGroup,
      rowsPerPage,
      indexedFields,
      bloomFields,
      probes
    )
  }

  private def parseProbes(nodes: Vector[JsonNode]): Either[String, Vector[AgenticProbe]] = {
    val parsed = nodes.zipWithIndex.map { case (node, index) =>
      parseProbe(node).left.map(error => s"probe[$index]: $error")
    }
    parsed.collectFirst { case Left(error) => error } match {
      case Some(error) => Left(error)
      case None        => Right(parsed.collect { case Right(value) => value })
    }
  }

  private def parseProbe(node: JsonNode): Either[String, AgenticProbe] = {
    if (!node.isObject) return Left("probe must be an object")
    def text(name: String): Option[String] = {
      val value = node.get(name)
      if (value != null && value.isTextual && value.asText().trim.nonEmpty)
        Some(value.asText().trim)
      else None
    }
    val label = text("label").getOrElse("")
    val kind = text("kind").getOrElse("")
    val repeats = Option(node.get("repeats")).filter(_.isIntegralNumber).map(_.asInt()).getOrElse(1)
    val phase = text("phase")
    val intent = text("intent")
    for {
      _ <-
        if (LabelPattern.pattern.matcher(label).matches())
          Right(())
        else Left("label must match [a-z][a-z0-9_-]{0,63}")
      _ <-
        if (AllowedKinds.contains(kind)) Right(())
        else Left("kind must be lookup or synopsis")
      _ <- if (repeats > 0 && repeats <= 100000) Right(()) else Left("repeats must be positive")
      _ <-
        if (phase.forall(AllowedPhases.contains)) Right(())
        else Left("phase must be metadata_exploration or solution_formulation")
      _ <-
        if (intent.forall(value => value.matches("^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")))
          Right(())
        else Left("intent must be a bounded label")
      probe <- kind match {
        case "lookup"   => parseLookupProbe(node, label, kind, phase, intent, repeats)
        case "synopsis" => parseSynopsisProbe(node, label, kind, phase, intent, repeats)
        case _          => Left("unsupported probe kind")
      }
    } yield probe
  }

  private def parseLookupProbe(
      node: JsonNode,
      label: String,
      kind: String,
      phase: Option[String],
      intent: Option[String],
      repeats: Int
  ): Either[String, AgenticProbe] = {
    val requestNode = node.get("request")
    if (requestNode == null || !requestNode.isObject)
      return Left("lookup probe requires a request object")
    val copy = requestNode.deepCopy[ObjectNode]()
    if (!copy.hasNonNull("table")) copy.put("table", DefaultTable)
    if (!copy.hasNonNull("snapshotId")) copy.put("snapshotId", DefaultSnapshotId)
    phase.foreach(value => copy.put("phase", value))
    intent.foreach(value => copy.put("intent", value))
    if (!copy.hasNonNull("probeId")) copy.put("probeId", s"probe-$label")
    if (!copy.hasNonNull("sessionId")) copy.put("sessionId", DefaultSessionId)
    val bytes = mapper.writeValueAsString(copy).getBytes(StandardCharsets.UTF_8)
    LookupJson.parseLookupRequest(bytes) match {
      case Left(error) => Left(s"invalid lookup request: ${error.message}")
      case Right(parsed) =>
        val fields = parsed.request.fields.distinct
        Right(
          AgenticProbe(
            label = label,
            kind = kind,
            phase = phase,
            intent = intent,
            repeats = repeats,
            fields = fields,
            lookupRequestJson = Some(bytes),
            lookupRequest = Some(parsed.request),
            synopsisPath = None,
            expectedFallback = booleanFlag(node, "expectedFallback"),
            expectedTruncated = booleanFlag(node, "expectedTruncated")
          )
        )
    }
  }

  private def parseSynopsisProbe(
      node: JsonNode,
      label: String,
      kind: String,
      phase: Option[String],
      intent: Option[String],
      repeats: Int
  ): Either[String, AgenticProbe] = {
    val fieldsNode = node.get("fields")
    if (fieldsNode == null || !fieldsNode.isArray || fieldsNode.size() == 0)
      return Left("synopsis probe requires a non-empty fields array")
    parseFieldIds(fieldsNode).map { fields =>
      val table =
        Option(node.get("table")).filter(_.isTextual).map(_.asText()).getOrElse(DefaultTable)
      val snapshot =
        Option(node.get("snapshotId"))
          .filter(_.isIntegralNumber)
          .map(_.asLong())
          .getOrElse(DefaultSnapshotId)
      val query =
        s"table=${encode(table)}&snapshotId=$snapshot&fields=${fields.map(_.value).mkString(",")}"
      AgenticProbe(
        label = label,
        kind = kind,
        phase = phase,
        intent = intent,
        repeats = repeats,
        fields = fields,
        lookupRequestJson = None,
        lookupRequest = None,
        synopsisPath = Some(s"/v1/synopsis?$query"),
        expectedFallback = false,
        expectedTruncated = false
      )
    }
  }

  private def parseFieldIds(node: JsonNode): Either[String, Vector[FieldId]] = {
    if (!node.isArray) Left("must be an array of positive integers")
    else {
      val values = node.elements().asScala.toVector
      if (values.isEmpty) Left("must not be empty")
      else {
        val parsed = values.map { element =>
          if (element.isIntegralNumber && element.canConvertToInt && element.asInt() > 0)
            Right(FieldId(element.asInt()))
          else Left("must be an array of positive integers")
        }
        parsed.collectFirst { case Left(error) => error } match {
          case Some(error) => Left(error)
          case None        => Right(parsed.collect { case Right(value) => value })
        }
      }
    }
  }

  private def booleanFlag(node: JsonNode, name: String): Boolean = {
    val value = node.get(name)
    value != null && value.isBoolean && value.booleanValue()
  }

  private def encode(value: String): String =
    java.net.URLEncoder.encode(value, StandardCharsets.UTF_8.name())
}
