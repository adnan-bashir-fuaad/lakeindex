// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import lakeindex.model.{FieldId, SnapshotId, TableUuid}

/** Cache key for one snapshot-scoped lookup answer. Redundant agent probes with the same
  * fingerprint/predicate reuse the entry; a different snapshot can never hit another snapshot's
  * answer.
  */
final case class LookupCacheKey(
    tableUuid: TableUuid,
    snapshotId: SnapshotId,
    expression: String,
    requestedFields: Vector[Int],
    maxBlocks: Option[Int],
    maxBytes: Option[Long],
    artifactSignature: String
)

object LookupCacheKey {
  def from(
      tableUuid: TableUuid,
      snapshotId: SnapshotId,
      expr: LookupExpr,
      requestedFields: Vector[FieldId],
      maxBlocks: Option[Int],
      maxBytes: Option[Long],
      artifactSignature: String
  ): LookupCacheKey =
    LookupCacheKey(
      tableUuid = tableUuid,
      snapshotId = snapshotId,
      expression = LookupExpr.canonical(expr),
      requestedFields = requestedFields.distinct.map(_.value).sorted,
      maxBlocks = maxBlocks,
      maxBytes = maxBytes,
      artifactSignature = artifactSignature
    )
}

/** Bounded, thread-safe LRU cache for lookup results (snapshot-scoped). */
final class LookupCache(maxEntries: Int = 512) {
  require(maxEntries > 0, "maxEntries must be positive")

  private val entries = new java.util.LinkedHashMap[LookupCacheKey, LookupResult](16, 0.75f, true)

  def get(key: LookupCacheKey): Option[LookupResult] =
    synchronized(Option(entries.get(key)))

  def put(key: LookupCacheKey, value: LookupResult): Unit =
    synchronized {
      entries.put(key, value)
      while (entries.size() > maxEntries) {
        val iterator = entries.entrySet().iterator()
        if (iterator.hasNext) {
          iterator.next()
          iterator.remove()
        }
      }
    }

  def size: Int = synchronized(entries.size())

  def clear(): Unit = synchronized(entries.clear())
}
