// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import java.io.ByteArrayOutputStream
import java.time.Instant

import scala.util.control.NonFatal

import org.apache.iceberg.io.FileIO

import lakeindex.catalog.{CatalogAdapter, TableInfo, TableRef}
import lakeindex.index._
import lakeindex.metadata.persistence.{
  IndexRegistryDao,
  LookupProbeEvent,
  LookupTelemetrySink,
  SnapshotFileArtifact
}
import lakeindex.model.{DataFileId, FieldId, IndexFormatVersion, SnapshotId, TableUuid}

sealed trait LookupServiceError extends Product with Serializable {
  def statusCode: Int
  def code: String
  def message: String
}

object LookupServiceError {
  final case class TableNotFound(detail: String) extends LookupServiceError {
    val statusCode: Int = 404
    val code: String = "table_not_found"
    def message: String = detail
  }
  final case class UnknownSnapshot(snapshotId: SnapshotId) extends LookupServiceError {
    val statusCode: Int = 404
    val code: String = "unknown_snapshot"
    def message: String =
      s"snapshot ${snapshotId.value} is not present in the LakeIndex inventory; run sync first"
  }
  final case class TableUuidMismatch(expected: TableUuid, actual: TableUuid)
      extends LookupServiceError {
    val statusCode: Int = 400
    val code: String = "table_uuid_mismatch"
    def message: String =
      s"requested table UUID ${expected.value} does not match catalog UUID ${actual.value}"
  }
  final case class InvalidRequest(detail: String) extends LookupServiceError {
    val statusCode: Int = 400
    val code: String = "invalid_request"
    def message: String = detail
  }
  final case class ServiceFailure(operation: String, detail: String) extends LookupServiceError {
    val statusCode: Int = 500
    val code: String = "service_failure"
    def message: String = s"$operation failed: $detail"
  }
}

final case class LookupServiceRequest(
    table: TableRef,
    tableUuid: Option[TableUuid],
    snapshotId: SnapshotId,
    expression: LookupExpr,
    fields: Vector[FieldId],
    maxBlocks: Option[Int],
    maxBytes: Option[Long],
    phase: Option[String] = None,
    intent: Option[String] = None,
    probeId: Option[String] = None,
    sessionId: Option[String] = None
)

final case class LookupServiceResponse(
    tableUuid: TableUuid,
    snapshotId: SnapshotId,
    result: LookupResult
)

final case class SynopsisEntry(fieldId: FieldId, payload: SynopsisPayload)

final case class SynopsisFile(
    fileId: DataFileId,
    fileSizeBytes: Long,
    entries: Vector[SynopsisEntry]
)

final case class SynopsisResponse(
    tableUuid: TableUuid,
    snapshotId: SnapshotId,
    totalFiles: Int,
    files: Vector[SynopsisFile]
)

/** Engine-neutral lookup/synopsis operations served by the HTTP layer. */
trait LookupService {
  def lookup(request: LookupServiceRequest): Either[LookupServiceError, LookupServiceResponse]
  def synopsis(
      table: TableRef,
      tableUuid: Option[TableUuid],
      snapshotId: SnapshotId,
      fields: Vector[FieldId]
  ): Either[LookupServiceError, SynopsisResponse]
}

/** Loads registered sidecar artifacts and answers conservative lookup/synopsis requests.
  *
  * Missing, stale, corrupt, wrong-version or unreadable artifacts are silently treated as absent:
  * the planner then returns that file as a fallback candidate or omits the optional xray/bloom
  * refinement. No error path ever drops a file or row.
  */
final class IndexLookupEngine(
    adapter: CatalogAdapter,
    dao: IndexRegistryDao,
    resultCache: LookupCache = new LookupCache(),
    maxArtifactBytes: Int = 64 * 1024 * 1024,
    artifactCacheEntries: Int = 256,
    sidecarIO: Option[FileIO] = None,
    telemetry: Option[LookupTelemetrySink] = None
) extends LookupService {

  private val artifactCache =
    new java.util.LinkedHashMap[String, IndexArtifact](16, 0.75f, true)

  def lookup(request: LookupServiceRequest): Either[LookupServiceError, LookupServiceResponse] = {
    val startedNanos = System.nanoTime()
    var cacheHit = false
    val outcome =
      for {
        _ <- validateLimits(request.maxBlocks, request.maxBytes)
        info <- resolve(request.table, request.tableUuid)
        coverage <- coverageFor(info, request.snapshotId)
        response <- coverage match {
          case None => Left(LookupServiceError.UnknownSnapshot(request.snapshotId))
          case Some(files) =>
            val signature = artifactSignature(files)
            val selection = IndexLookupEngine.requiredArtifacts(request.expression, request.fields)
            val cacheKey = LookupCacheKey.from(
              tableUuid = info.tableUuid,
              snapshotId = request.snapshotId,
              expr = request.expression,
              requestedFields = request.fields,
              maxBlocks = request.maxBlocks,
              maxBytes = request.maxBytes,
              artifactSignature = signature
            )
            resultCache.get(cacheKey) match {
              case Some(cached) =>
                cacheHit = true
                Right(LookupServiceResponse(info.tableUuid, request.snapshotId, cached))
              case None =>
                for {
                  io <- sidecarFileIO(info)
                  lookupFiles <- loadLookupFiles(
                    info.tableUuid,
                    files,
                    io,
                    selection.fields,
                    selection.types
                  )
                } yield {
                  val result = LookupPlanner.plan(
                    request.expression,
                    lookupFiles,
                    request.fields,
                    request.maxBlocks,
                    request.maxBytes
                  )
                  resultCache.put(cacheKey, result)
                  LookupServiceResponse(info.tableUuid, request.snapshotId, result)
                }
            }
        }
      } yield response
    recordLookupTelemetry(request, outcome, cacheHit, (System.nanoTime() - startedNanos) / 1000L)
    outcome
  }

  def synopsis(
      table: TableRef,
      tableUuid: Option[TableUuid],
      snapshotId: SnapshotId,
      fields: Vector[FieldId]
  ): Either[LookupServiceError, SynopsisResponse] =
    for {
      info <- resolve(table, tableUuid)
      coverage <- coverageFor(info, snapshotId)
      response <- coverage match {
        case None => Left(LookupServiceError.UnknownSnapshot(snapshotId))
        case Some(files) =>
          val wanted = fields.distinct
          val perFieldFilter: Int => Boolean =
            if (wanted.isEmpty) _ => true else field => wanted.exists(_.value == field)
          for {
            io <- sidecarFileIO(info)
            synopses <- loadSynopses(info.tableUuid, files, io, perFieldFilter)
          } yield SynopsisResponse(info.tableUuid, snapshotId, files.size, synopses)
      }
    } yield response

  private def recordLookupTelemetry(
      request: LookupServiceRequest,
      outcome: Either[LookupServiceError, LookupServiceResponse],
      cacheHit: Boolean,
      latencyMicros: Long
  ): Unit =
    telemetry.foreach { sink =>
      val shape = LookupExpr.shape(request.expression)
      val event = LookupProbeEvent(
        tableUuid = outcome.toOption.map(_.tableUuid),
        tableRef = s"${request.table.namespace}.${request.table.name}",
        snapshotId = request.snapshotId,
        probeId = request.probeId,
        sessionId = request.sessionId,
        probePhase = request.phase,
        probeIntent = request.intent,
        predicateShape = shape,
        predicateHash = SidecarPaths.sha256Hex(shape),
        requestedFields = request.fields.map(_.value).distinct.sorted,
        outcome = if (outcome.isRight) "ok" else "error",
        errorCode = outcome.left.toOption.map(_.code),
        totalFiles = outcome.toOption.map(_.result.coverage.totalFiles),
        indexedFiles = outcome.toOption.map(_.result.coverage.indexedFiles),
        fallbackFiles = outcome.toOption.map(_.result.coverage.fallbackFiles),
        prunedFiles = outcome.toOption.map(_.result.coverage.prunedFiles),
        truncated = outcome.toOption.map(_.result.truncated),
        cacheHit = cacheHit,
        latencyMicros = math.max(0L, latencyMicros),
        observedAt = Instant.now()
      )
      sink.record(event)
      ()
    }

  def cacheSize: Int = resultCache.size

  private def validateLimits(
      maxBlocks: Option[Int],
      maxBytes: Option[Long]
  ): Either[LookupServiceError, Unit] =
    if (maxBlocks.exists(_ <= 0))
      Left(LookupServiceError.InvalidRequest("maxBlocks must be a positive integer"))
    else if (maxBytes.exists(_ <= 0L))
      Left(LookupServiceError.InvalidRequest("maxBytes must be a positive integer"))
    else Right(())

  private def resolve(
      table: TableRef,
      expectedUuid: Option[TableUuid]
  ): Either[LookupServiceError, TableInfo] =
    adapter.loadTableInfo(table) match {
      case Left(error) =>
        Left(LookupServiceError.TableNotFound(s"${error.operation}: ${error.detail}"))
      case Right(info) =>
        expectedUuid match {
          case Some(expected) if expected != info.tableUuid =>
            Left(LookupServiceError.TableUuidMismatch(expected, info.tableUuid))
          case _ => Right(info)
        }
    }

  /** Snapshot file membership comes from the inventory when present; otherwise (a branch/tag or
    * time-travel snapshot not walked by inventory sync) it is resolved read-only through the
    * catalog. Registry artifacts are keyed by immutable file identity, so the same sidecars serve
    * every snapshot that references the file.
    */
  private def coverageFor(
      info: TableInfo,
      snapshotId: SnapshotId
  ): Either[LookupServiceError, Option[Vector[SnapshotFileArtifact]]] =
    dao.coverageForSnapshot(info.tableUuid, snapshotId) match {
      case Left(error)        => Left(LookupServiceError.ServiceFailure("coverage", error.detail))
      case Right(Some(files)) => Right(Some(files))
      case Right(None) =>
        adapter.loadSnapshotMembership(info, snapshotId) match {
          case Left(error) =>
            Left(
              LookupServiceError.ServiceFailure(
                "snapshotMembership",
                s"${error.operation}: ${error.detail}"
              )
            )
          case Right(None) => Right(None)
          case Right(Some(membership)) =>
            dao.listArtifacts(info.tableUuid) match {
              case Left(error) =>
                Left(LookupServiceError.ServiceFailure("artifacts", error.detail))
              case Right(artifacts) =>
                val byFile = artifacts.groupBy(_.fileId.value)
                val files = membership.dataFiles.map { file =>
                  val records = byFile
                    .getOrElse(file.path, Vector.empty)
                    .filter(_.fileSizeBytes == file.sizeBytes)
                  SnapshotFileArtifact(file.fileId, file.sizeBytes, file.recordCount, records)
                }
                Right(Some(files))
            }
        }
    }

  /** Sidecars live outside the table location, so table-vended Polaris credentials cannot read
    * them. Use the LakeIndex-owned sidecar FileIO when supplied; tests/fixtures may fall back to
    * the table IO.
    */
  private def sidecarFileIO(info: TableInfo): Either[LookupServiceError, FileIO] =
    sidecarIO match {
      case Some(io) => Right(io)
      case None =>
        adapter.tableIO(info) match {
          case Left(error) =>
            Left(
              LookupServiceError.ServiceFailure("tableIO", s"${error.operation}: ${error.detail}")
            )
          case Right(io) => Right(io)
        }
    }

  private def loadLookupFiles(
      tableUuid: TableUuid,
      files: Vector[SnapshotFileArtifact],
      io: FileIO,
      requiredFields: Set[FieldId],
      requiredTypes: Set[IndexType]
  ): Either[LookupServiceError, Vector[LookupFile]] = {
    val builder = Vector.newBuilder[LookupFile]
    files.foreach { file =>
      val byField = scala.collection.mutable.Map.empty[FieldId, FieldIndexes]
      file.artifacts.foreach { record =>
        if (
          isCurrent(record.formatVersion, record.builderVersion) &&
          requiredFields.contains(record.fieldId) &&
          requiredTypes.contains(record.indexType)
        ) {
          loadArtifact(tableUuid, file, record, io).foreach { artifact =>
            val field = artifact.identity.fieldId
            val current = byField.getOrElse(field, FieldIndexes())
            val updated = artifact.payload match {
              case payload: RangeBlocksPayload => current.copy(ranges = Some(payload))
              case payload: XrayPayload        => current.copy(xray = Some(payload))
              case payload: BloomPayload       => current.copy(bloom = Some(payload))
              case _: SynopsisPayload          => current
            }
            byField.update(field, updated)
          }
        }
      }
      builder += LookupFile(
        fileId = file.filePath,
        sizeBytes = file.fileSizeBytes,
        recordCount = Some(file.recordCount),
        indexes = byField.toMap
      )
    }
    Right(builder.result())
  }

  private def loadSynopses(
      tableUuid: TableUuid,
      files: Vector[SnapshotFileArtifact],
      io: FileIO,
      accept: Int => Boolean
  ): Either[LookupServiceError, Vector[SynopsisFile]] = {
    val builder = Vector.newBuilder[SynopsisFile]
    files.foreach { file =>
      val entries = file.artifacts
        .flatMap { record =>
          if (
            record.indexType == IndexType.Synopsis &&
            isCurrent(record.formatVersion, record.builderVersion) &&
            accept(record.fieldId.value)
          )
            loadArtifact(tableUuid, file, record, io).collect {
              case IndexArtifact(identity, payload: SynopsisPayload) =>
                SynopsisEntry(identity.fieldId, payload)
            }
          else None
        }
        .sortBy(_.fieldId.value)
      if (entries.nonEmpty)
        builder += SynopsisFile(file.filePath, file.fileSizeBytes, entries)
    }
    Right(builder.result())
  }

  private def isCurrent(formatVersion: Int, builderVersion: Int): Boolean =
    formatVersion == IndexFormatVersion.Current.value && builderVersion == IndexBuilderVersion.Current

  /** Load and validate one artifact. Any failure returns `None` (fallback), never an error. */
  private def loadArtifact(
      tableUuid: TableUuid,
      file: SnapshotFileArtifact,
      record: lakeindex.metadata.persistence.IndexArtifactRecord,
      io: FileIO
  ): Option[IndexArtifact] =
    if (record.fileSizeBytes != file.fileSizeBytes) None
    else {
      val cacheKey = s"${record.artifactPath}:${record.artifactCrc32c}:${record.artifactBytes}"
      cachedArtifact(cacheKey) match {
        case Some(value) => Some(value)
        case None =>
          readArtifactBytes(io, record.artifactPath, record.artifactBytes).flatMap { bytes =>
            if (SidecarCodec.crc32c(bytes) != record.artifactCrc32c) None
            else
              SidecarCodec
                .decode(bytes)
                .toOption
                .filter { artifact =>
                  val identity = artifact.identity
                  identity.tableUuid == tableUuid &&
                  identity.fileId == file.filePath &&
                  identity.fileSizeBytes == file.fileSizeBytes &&
                  identity.fieldId == record.fieldId &&
                  identity.indexType == record.indexType
                }
                .map { artifact =>
                  cacheArtifact(cacheKey, artifact)
                  artifact
                }
          }
      }
    }

  private def readArtifactBytes(io: FileIO, path: String, expected: Long): Option[Array[Byte]] =
    if (expected < 0L || expected > maxArtifactBytes.toLong) None
    else
      try {
        val input = io.newInputFile(path)
        val length = input.getLength
        if (length < 0L || length > maxArtifactBytes.toLong) None
        else {
          val stream = input.newStream()
          try {
            val out = new ByteArrayOutputStream(length.toInt.min(maxArtifactBytes))
            val buffer = new Array[Byte](64 * 1024)
            var count = stream.read(buffer)
            while (count >= 0) {
              out.write(buffer, 0, count)
              count = stream.read(buffer)
            }
            Some(out.toByteArray)
          } finally stream.close()
        }
      } catch {
        case NonFatal(_) => None
      }

  private def cachedArtifact(key: String): Option[IndexArtifact] =
    synchronized(Option(artifactCache.get(key)))

  private def cacheArtifact(key: String, artifact: IndexArtifact): Unit =
    synchronized {
      artifactCache.put(key, artifact)
      while (artifactCache.size() > artifactCacheEntries) {
        val iterator = artifactCache.entrySet().iterator()
        if (iterator.hasNext) {
          iterator.next()
          iterator.remove()
        }
      }
    }

  private def artifactSignature(files: Vector[SnapshotFileArtifact]): String = {
    val rendered = files
      .sortBy(_.filePath.value)
      .flatMap { file =>
        file.artifacts.map { record =>
          s"${file.filePath.value}|${record.fieldId.value}|${record.indexType.name}|" +
            s"${record.formatVersion}|${record.builderVersion}|${record.artifactCrc32c}"
        }
      }
      .mkString("\n")
    SidecarPaths.sha256Hex(rendered)
  }
}

object IndexLookupEngine {

  /** Minimal artifact set needed to answer one lookup request.
    *
    * Loading is lazy at the registry-record level: artifacts for unrelated fields or index types
    * are never fetched or decoded. Synopsis artifacts are never needed by lookup (only by the
    * synopsis endpoint), and bloom blocks are only consulted for equality / IN expressions.
    */
  final case class RequiredArtifacts(fields: Set[FieldId], types: Set[IndexType])

  def requiredArtifacts(
      expression: LookupExpr,
      requestedFields: Vector[FieldId]
  ): RequiredArtifacts = {
    val expressionFields = LookupExpr.fields(expression).toSet
    val fields = expressionFields ++ requestedFields
    val types = Set.newBuilder[IndexType]
    if (expressionFields.nonEmpty) types += IndexType.RangeBlocks
    if (expressionFields.nonEmpty && usesBloom(expression)) types += IndexType.BloomBlocks
    if (fields.nonEmpty) types += IndexType.Xray
    RequiredArtifacts(fields, types.result())
  }

  private def usesBloom(expression: LookupExpr): Boolean = expression match {
    case LookupExpr.Cmp(comparison) => comparison.op == ComparisonOp.Eq
    case LookupExpr.In(_, _)        => true
    case LookupExpr.And(terms)      => terms.exists(usesBloom)
    case LookupExpr.Or(terms)       => terms.exists(usesBloom)
  }
}
