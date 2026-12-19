// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import java.time.Instant

import lakeindex.model.QueryFingerprint

/** Idempotency key for one engine event.
  *
  * A completed query has exactly one completed event; Trino retries delivery of the same event, so
  * the key is derived from the engine identity, query ID and event kind. Two deliveries of the same
  * event map to the same key and the second is a no-op.
  */
final case class WorkloadEventId(value: String)

object WorkloadEventId {
  def completed(engine: String, queryId: String): WorkloadEventId =
    WorkloadEventId(s"$engine:$queryId:completed")
}

/** Engine-reported query metrics. Every field is optional because an older engine or a failed query
  * may not report it; a missing value is never replaced by an estimate from the SQL text.
  */
final case class EngineQueryStats(
    elapsedMillis: Option[Long] = None,
    cpuMillis: Option[Long] = None,
    physicalInputBytes: Option[Long] = None,
    physicalInputRows: Option[Long] = None,
    processedInputBytes: Option[Long] = None,
    processedInputRows: Option[Long] = None,
    outputBytes: Option[Long] = None,
    outputRows: Option[Long] = None,
    peakMemoryBytes: Option[Long] = None
)

/** One completed query as LakeIndex persists it.
  *
  * `redactedSql` is literal-free. The raw query text is used only in memory for the Calcite parse
  * and is never stored, logged or placed in an error message.
  */
final case class QueryObservation(
    eventId: WorkloadEventId,
    engine: String,
    engineVersion: String,
    queryId: String,
    fingerprint: QueryFingerprint,
    redactedSql: String,
    queryState: String,
    success: Boolean,
    failureType: Option[String],
    classification: QueryClassification,
    stats: EngineQueryStats,
    queryEndTime: Instant,
    observedAt: Instant,
    probePhase: Option[ProbePhase] = None,
    probeIntent: Option[String] = None,
    probeId: Option[String] = None,
    sessionId: Option[String] = None
)
