// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import java.time.Instant

import scala.util.control.NonFatal

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}

/** Decodes the JSON body posted by Trino's `http` event listener.
  *
  * Trino 484 posts one `QueryCompletedEvent` (or `QueryCreatedEvent`) object per request. The body
  * also contains the plan, JSON plan and payload; those fields can contain literals and are never
  * read into a persisted value. Only the query ID, query text (immediately redacted), metadata,
  * context and the engine statistics are inspected.
  *
  * Malformed input produces a [[TelemetryError.MalformedEvent]] whose detail names the failing
  * field or the JSON position; it never contains the body or the raw SQL.
  */
object TrinoEventDecoder {

  private val mapper = new ObjectMapper()

  private val engine = "trino"

  def decode(body: Array[Byte], observedAt: Instant): Either[TelemetryError, DecodedEvent] = {
    if (body == null || body.isEmpty) Left(TelemetryError.MalformedEvent("empty request body"))
    else
      try {
        val root = mapper.readTree(body)
        if (root == null || !root.isObject)
          Left(TelemetryError.MalformedEvent("event body must be a JSON object"))
        else decodeRoot(root, observedAt)
      } catch {
        case error: JsonProcessingException =>
          Left(TelemetryError.MalformedEvent(jsonPosition(error)))
        case NonFatal(error) =>
          Left(TelemetryError.MalformedEvent(error.getClass.getSimpleName))
      }
  }

  private def decodeRoot(
      root: JsonNode,
      observedAt: Instant
  ): Either[TelemetryError, DecodedEvent] = {
    val metadata = root.path("metadata")
    if (metadata.isMissingNode || !metadata.isObject)
      Left(TelemetryError.MalformedEvent("missing metadata object"))
    else
      for {
        queryId <- requiredText(metadata, "queryId")
        query <- requiredText(metadata, "query")
        statistics = root.path("statistics")
        decoded <-
          if (statistics.isObject) decodeCompleted(root, metadata, queryId, query, observedAt)
          else if (!root.path("createTime").isMissingNode)
            Right(DecodedEvent.Created(queryId))
          else Left(TelemetryError.MalformedEvent("event has neither statistics nor createTime"))
      } yield decoded
  }

  private def decodeCompleted(
      root: JsonNode,
      metadata: JsonNode,
      queryId: String,
      rawQuery: String,
      observedAt: Instant
  ): Either[TelemetryError, DecodedEvent] = {
    val statistics = root.path("statistics")
    val context = root.path("context")
    val queryState = text(metadata, "queryState").getOrElse("UNKNOWN")
    val failureType =
      text(root.path("failureInfo"), "failureType").map(sanitizeToken).filter(_.nonEmpty)
    val engineVersion = text(context, "serverVersion").getOrElse("unknown")

    val probeAnnotation = decodeProbeAnnotation(root)
    eventEndTime(root, observedAt).flatMap { endTime =>
      SqlRedactor.normalize(rawQuery) match {
        case Left(error) => Left(TelemetryError.MalformedEvent(error.detail))
        case Right(normalized) =>
          val classification = CalciteQueryParser.analyze(rawQuery) match {
            case Right(analysis) => QueryClassification.Classified(analysis)
            case Left(reason)    => QueryClassification.Unclassified(reason)
          }
          for {
            annotation <- probeAnnotation
            observation = QueryObservation(
              eventId = WorkloadEventId.completed(engine, queryId),
              engine = engine,
              engineVersion = engineVersion,
              queryId = queryId,
              fingerprint = normalized.fingerprint,
              redactedSql = normalized.redactedSql,
              queryState = queryState,
              success = queryState.equalsIgnoreCase("FINISHED"),
              failureType = failureType,
              classification = classification,
              stats = engineStats(statistics),
              queryEndTime = endTime,
              observedAt = observedAt,
              probePhase = annotation._1,
              probeIntent = annotation._2,
              probeId = annotation._3,
              sessionId = annotation._4
            )
          } yield DecodedEvent.Completed(observation)
      }
    }
  }

  /** Optional root-level probe annotations (`probePhase`, `probeIntent`). Validated as bounded
    * built-in labels; malformed annotations reject the event rather than being guessed.
    */
  private def decodeProbeAnnotation(
      root: JsonNode
  ): Either[
    TelemetryError,
    (Option[ProbePhase], Option[String], Option[String], Option[String])
  ] = {
    val phase = text(root, "probePhase") match {
      case None => Right(None)
      case Some(raw) =>
        ProbePhase.fromLabel(raw) match {
          case Some(value) => Right(Some(value))
          case None =>
            Left(TelemetryError.MalformedEvent("invalid probePhase"))
        }
    }
    val intent = text(root, "probeIntent") match {
      case None                                          => Right(None)
      case Some(raw) if ProbeAnnotation.validIntent(raw) => Right(Some(raw))
      case Some(_) =>
        Left(TelemetryError.MalformedEvent("invalid probeIntent"))
    }
    def identifier(field: String): Either[TelemetryError, Option[String]] =
      text(root, field) match {
        case None                                              => Right(None)
        case Some(raw) if ProbeAnnotation.validIdentifier(raw) => Right(Some(raw))
        case Some(_) => Left(TelemetryError.MalformedEvent(s"invalid $field"))
      }
    for {
      parsedPhase <- phase
      parsedIntent <- intent
      parsedProbeId <- identifier("probeId")
      parsedSessionId <- identifier("sessionId")
    } yield (parsedPhase, parsedIntent, parsedProbeId, parsedSessionId)
  }

  private def eventEndTime(root: JsonNode, observedAt: Instant): Either[TelemetryError, Instant] =
    text(root, "endTime") match {
      case None => Right(observedAt)
      case Some(raw) =>
        try Right(Instant.parse(raw))
        catch {
          case _: java.time.format.DateTimeParseException =>
            Left(TelemetryError.MalformedEvent("invalid endTime"))
        }
    }

  private def engineStats(statistics: JsonNode): EngineQueryStats =
    EngineQueryStats(
      // Trino 484 exposes wallTime (elapsed) and cpuTime. elapsedTime is accepted for engines that
      // report it under that name; the value is always the engine's own measurement.
      elapsedMillis = secondsToMillis(first(statistics, "elapsedTime", "wallTime")),
      cpuMillis = secondsToMillis(first(statistics, "cpuTime")),
      physicalInputBytes = longValue(statistics.get("physicalInputBytes")),
      physicalInputRows = longValue(statistics.get("physicalInputRows")),
      processedInputBytes = longValue(statistics.get("processedInputBytes")),
      processedInputRows = longValue(statistics.get("processedInputRows")),
      outputBytes = longValue(statistics.get("outputBytes")),
      outputRows = longValue(statistics.get("outputRows")),
      peakMemoryBytes = longValue(statistics.get("peakUserMemoryBytes"))
    )

  private def requiredText(node: JsonNode, field: String): Either[TelemetryError, String] =
    text(node, field) match {
      case Some(value) if value.nonEmpty => Right(value)
      case _ => Left(TelemetryError.MalformedEvent(s"missing or empty metadata.$field"))
    }

  private def text(node: JsonNode, field: String): Option[String] = {
    if (node == null) None
    else {
      val value = node.get(field)
      if (value == null || value.isNull || !value.isTextual) None
      else Some(value.asText())
    }
  }

  private def first(node: JsonNode, fields: String*): Option[JsonNode] =
    fields.iterator.map(node.get).find(value => value != null && !value.isNull)

  private def longValue(node: JsonNode): Option[Long] = {
    if (node == null || node.isNull) None
    else if (node.isIntegralNumber) Some(node.asLong()).filter(_ >= 0L)
    else if (node.isNumber) {
      val value = math.round(node.asDouble())
      Some(value).filter(_ >= 0L)
    } else if (node.isTextual) {
      val raw = node.asText().trim
      raw.toLongOption.filter(_ >= 0L).orElse {
        try Some(math.round(raw.toDouble)).filter(_ >= 0L)
        catch { case _: NumberFormatException => None }
      }
    } else None
  }

  /** Trino serializes `java.time.Duration` as fractional seconds; accept duration strings too. */
  private def secondsToMillis(node: Option[JsonNode]): Option[Long] =
    node.flatMap { value =>
      if (value.isNull) None
      else if (value.isNumber) millis(value.asDouble() * 1000.0)
      else if (value.isTextual) parseDurationMillis(value.asText().trim)
      else None
    }

  private def parseDurationMillis(raw: String): Option[Long] = {
    val pattern = """^([0-9]+(?:\.[0-9]+)?)\s*(ns|us|µs|ms|s|m|h|d)$""".r
    raw match {
      case pattern(number, unit) =>
        val amount = number.toDouble
        val factor = unit match {
          case "ns"        => 1.0 / 1000000.0
          case "us" | "µs" => 1.0 / 1000.0
          case "ms"        => 1.0
          case "s"         => 1000.0
          case "m"         => 60000.0
          case "h"         => 3600000.0
          case "d"         => 86400000.0
          case _           => 1.0
        }
        millis(amount * factor)
      case _ =>
        raw.toDoubleOption.flatMap(seconds => millis(seconds * 1000.0))
    }
  }

  private def millis(value: Double): Option[Long] =
    if (value.isNaN || value.isInfinite || value < 0.0) None
    else Some(math.round(value))

  private def sanitizeToken(value: String): String = {
    val filtered = value.filter(character =>
      character.isLetterOrDigit || character == '.' || character == '_' || character == '$'
    )
    filtered.take(200)
  }

  private def jsonPosition(error: JsonProcessingException): String = {
    val location = error.getLocation
    if (location == null) "malformed JSON event"
    else s"malformed JSON event at line ${location.getLineNr}, column ${location.getColumnNr}"
  }
}
