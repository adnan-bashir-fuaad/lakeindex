// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.agentic

import java.util.concurrent.atomic.AtomicLong

import lakeindex.controlplane.{
  LookupService,
  LookupServiceError,
  LookupServiceRequest,
  LookupServiceResponse,
  SynopsisEntry,
  SynopsisFile,
  SynopsisResponse
}
import lakeindex.index.{LookupCache, LookupCacheKey, LookupPlanner}
import lakeindex.model.{FieldId, SnapshotId, TableUuid}

/** In-process fixture implementation of the lookup protocol used by `bench-agentic`.
  *
  * It exercises the real `LookupPlanner`, `LookupCache` and `LookupJson`/HTTP server without
  * requiring Polaris/PostgreSQL/RustFS. Cache hit/miss counters make redundant-probe behavior
  * measurable.
  */
final class FixtureLookupService(
    val tableUuid: TableUuid,
    acceptedSnapshots: Set[SnapshotId],
    fixture: AgenticFixture
) extends LookupService {

  private val cache = new LookupCache(1024)
  private val cacheHits = new AtomicLong(0L)
  private val cacheMisses = new AtomicLong(0L)

  def hits: Long = cacheHits.get()
  def misses: Long = cacheMisses.get()

  override def lookup(
      request: LookupServiceRequest
  ): Either[LookupServiceError, LookupServiceResponse] =
    if (request.maxBlocks.exists(_ <= 0))
      Left(LookupServiceError.InvalidRequest("maxBlocks must be a positive integer"))
    else if (request.maxBytes.exists(_ <= 0L))
      Left(LookupServiceError.InvalidRequest("maxBytes must be a positive integer"))
    else if (!acceptedSnapshots.contains(request.snapshotId))
      Left(LookupServiceError.UnknownSnapshot(request.snapshotId))
    else {
      val key = LookupCacheKey.from(
        tableUuid = tableUuid,
        snapshotId = request.snapshotId,
        expr = request.expression,
        requestedFields = request.fields,
        maxBlocks = request.maxBlocks,
        maxBytes = request.maxBytes,
        artifactSignature = fixture.artifactSignature
      )
      cache.get(key) match {
        case Some(result) =>
          cacheHits.incrementAndGet()
          Right(LookupServiceResponse(tableUuid, request.snapshotId, result))
        case None =>
          cacheMisses.incrementAndGet()
          val result = LookupPlanner.plan(
            request.expression,
            Vector(fixture.lookupFile),
            request.fields,
            request.maxBlocks,
            request.maxBytes
          )
          cache.put(key, result)
          Right(LookupServiceResponse(tableUuid, request.snapshotId, result))
      }
    }

  override def synopsis(
      table: lakeindex.catalog.TableRef,
      tableUuid: Option[TableUuid],
      snapshotId: SnapshotId,
      fields: Vector[FieldId]
  ): Either[LookupServiceError, SynopsisResponse] =
    if (!acceptedSnapshots.contains(snapshotId))
      Left(LookupServiceError.UnknownSnapshot(snapshotId))
    else {
      val wanted =
        if (fields.isEmpty) fixture.synopses.keySet.toVector else fields.distinct
      val entries = wanted.sortBy(_.value).flatMap { fieldId =>
        fixture.synopses.get(fieldId).map(payload => SynopsisEntry(fieldId, payload))
      }
      val files =
        if (entries.isEmpty) Vector.empty
        else
          Vector(
            SynopsisFile(
              fixture.lookupFile.fileId,
              fixture.lookupFile.sizeBytes,
              entries
            )
          )
      Right(SynopsisResponse(tableUuid.getOrElse(this.tableUuid), snapshotId, 1, files))
    }
}
