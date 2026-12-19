// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import java.io.ByteArrayOutputStream

import scala.util.control.NonFatal

import org.apache.iceberg.io.FileIO

import lakeindex.catalog.{CatalogAdapter, TableInfo, TableRef}
import lakeindex.index._
import lakeindex.metadata.persistence.{IndexRegistryDao, SnapshotFileArtifact}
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
    maxBytes: Option[Long]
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
    sidecarIO: Option[FileIO] = None
) extends LookupService {

  private val artifactCache =
    new java.util.LinkedHashMap[String, IndexArtifact](16, 0.75f, true)

  def lookup(request: LookupServiceRequest): Either[LookupServiceError, LookupServiceResponse] =
    for {
      _ <- validateLimits(request.maxBlocks, request.maxBytes)
      info <- resolve(request.table, request.tableUuid)
      coverage <- loadCoverage(info.tableUuid, request.snapshotId)
      response <- coverage match {
        case None => Left(LookupServiceError.UnknownSnapshot(request.snapshotId))
        case Some(files) =>
          val signature = artifactSignature(files)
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
              Right(LookupServiceResponse(info.tableUuid, request.snapshotId, cached))
            case None =>
              for {
                io <- sidecarFileIO(info)
                lookupFiles <- loadLookupFiles(info.tableUuid, files, io)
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

  def synopsis(
      table: TableRef,
      tableUuid: Option[TableUuid],
      snapshotId: SnapshotId,
      fields: Vector[FieldId]
  ): Either[LookupServiceError, SynopsisResponse] =
    for {
      info <- resolve(table, tableUuid)
      coverage <- loadCoverage(info.tableUuid, snapshotId)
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

  private def loadCoverage(
      tableUuid: TableUuid,
      snapshotId: SnapshotId
  ): Either[LookupServiceError, Option[Vector[SnapshotFileArtifact]]] =
    dao.coverageForSnapshot(tableUuid, snapshotId) match {
      case Left(error)  => Left(LookupServiceError.ServiceFailure("coverage", error.detail))
      case Right(value) => Right(value)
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
      io: FileIO
  ): Either[LookupServiceError, Vector[LookupFile]] = {
    val builder = Vector.newBuilder[LookupFile]
    files.foreach { file =>
      val byField = scala.collection.mutable.Map.empty[FieldId, FieldIndexes]
      file.artifacts.foreach { record =>
        if (isCurrent(record.formatVersion, record.builderVersion)) {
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
