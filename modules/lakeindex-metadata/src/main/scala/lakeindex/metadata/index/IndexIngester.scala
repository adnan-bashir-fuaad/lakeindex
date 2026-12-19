// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.index

import java.time.Instant
import java.util.concurrent.Callable

import scala.concurrent.duration._
import scala.util.control.NonFatal

import org.apache.iceberg.io.FileIO

import lakeindex.catalog.{CatalogAdapter, TableInfo, TableRef}
import lakeindex.index._
import lakeindex.metadata.persistence.{IndexArtifactRecord, IndexIngestState, IndexRegistryDao}
import lakeindex.metadata.scan.BoundedScanRunner
import lakeindex.model.{DataFileId, FieldId, IndexFormatVersion, SnapshotId, TableUuid}

final case class IndexIngestConfig(
    indexTypes: Vector[IndexType] = IndexType.metadataTier,
    fieldsOverride: Option[Vector[FieldId]] = None,
    parallelism: Int = 2,
    perFileTimeout: FiniteDuration = 120.seconds,
    indexPrefix: Option[String] = None,
    /** When set (and `BloomBlocks` is requested or implied), bloom sidecars are built only for
      * these indexed fields. `None` keeps the legacy all-indexed-fields behavior.
      */
    bloomFields: Option[Vector[FieldId]] = None
) {
  require(parallelism >= 1, "index ingest parallelism must be at least 1")
  require(perFileTimeout.toNanos > 0L, "index ingest timeout must be positive")
}

final case class FileIngestOutcome(
    filePath: String,
    status: String,
    artifactsWritten: Int,
    bytesRead: Long,
    error: Option[String]
)

final case class TableIngestReport(
    tableUuid: TableUuid,
    tableRef: TableRef,
    snapshotId: Option[SnapshotId],
    filesConsidered: Int,
    filesIndexed: Int,
    filesSkipped: Int,
    filesFailed: Int,
    artifactsWritten: Int,
    bytesRead: Long,
    outcomes: Vector[FileIngestOutcome]
)

/** Incremental sidecar index ingester.
  *
  * Reads only the current snapshot's data files that lack current-version coverage, builds
  * immutable sidecars (metadata tier plus optional bloom tier), writes them under the
  * LakeIndex-owned prefix and registers immutable rows in PostgreSQL. It never commits, rewrites or
  * deletes Iceberg data files. Per-file failures are isolated and leave that file uncovered, so
  * lookups fall back to a normal scan.
  */
object IndexIngester {
  private final case class ExistingKey(
      filePath: String,
      fieldId: Int,
      indexType: IndexType,
      formatVersion: Int,
      builderVersion: Int,
      fileSizeBytes: Long
  )

  private final case class TaskFile(
      outcome: FileIngestOutcome,
      records: Vector[IndexArtifactRecord]
  )
}

final class IndexIngester(
    adapter: CatalogAdapter,
    dao: IndexRegistryDao,
    config: IndexIngestConfig,
    sidecarIO: Option[FileIO] = None,
    wallClock: java.time.Clock = java.time.Clock.systemUTC()
) {
  import IndexIngester.{ExistingKey, TaskFile}

  def ingestTable(ref: TableRef): Either[IndexError, TableIngestReport] =
    for {
      info <- adapter
        .loadTableInfo(ref)
        .left
        .map(error => IndexError.IoFailure("loadTableInfo", error.detail))
      report <- ingest(info)
    } yield report

  def ingest(info: TableInfo): Either[IndexError, TableIngestReport] =
    for {
      existing <- dao
        .listArtifacts(info.tableUuid)
        .left
        .map(error => IndexError.IoFailure("listIndexArtifacts", error.detail))
      snapshot <- adapter
        .loadCurrentSnapshot(info)
        .left
        .map(error => IndexError.IoFailure("loadCurrentSnapshot", error.detail))
      report <- snapshot match {
        case None =>
          Right(
            TableIngestReport(
              info.tableUuid,
              info.ref,
              None,
              0,
              0,
              0,
              0,
              0,
              0L,
              Vector.empty
            )
          )
        case Some(current) =>
          ingestFiles(info, current.snapshot.snapshotId, current.membership.dataFiles, existing)
      }
    } yield report

  private def ingestFiles(
      info: TableInfo,
      snapshotId: SnapshotId,
      files: Vector[lakeindex.model.DataFileRecord],
      existing: Vector[IndexArtifactRecord]
  ): Either[IndexError, TableIngestReport] = {
    val fields = config.fieldsOverride
      .map(_.distinct.sortBy(_.value))
      .getOrElse {
        info.schemas
          .find(_.schemaId == info.currentSchemaId)
          .toVector
          .flatMap(_.fields.map(_.fieldId))
          .distinct
          .sortBy(_.value)
      }
    if (fields.isEmpty)
      Left(IndexError.InvalidRequest("no fields were resolved for sidecar indexing"))
    else {
      val requestedTypes = config.indexTypes.distinct
      if (requestedTypes.isEmpty)
        Left(IndexError.InvalidRequest("no index types were requested"))
      else {
        val bloomRequested = requestedTypes.contains(IndexType.BloomBlocks) ||
          config.bloomFields.exists(_.nonEmpty)
        val withBloom =
          if (bloomRequested && !requestedTypes.contains(IndexType.BloomBlocks))
            requestedTypes :+ IndexType.BloomBlocks
          else requestedTypes
        val normalizedTypes =
          if (
            withBloom.contains(IndexType.BloomBlocks) &&
            !withBloom.contains(IndexType.RangeBlocks)
          )
            withBloom :+ IndexType.RangeBlocks
          else withBloom
        val bloomTargets: Either[IndexError, Vector[FieldId]] =
          if (!normalizedTypes.contains(IndexType.BloomBlocks)) Right(Vector.empty)
          else
            config.bloomFields match {
              case None => Right(fields)
              case Some(selected) =>
                val selectedDistinct = selected.distinct
                val unknown = selectedDistinct.filterNot(fields.contains).sortBy(_.value)
                if (unknown.nonEmpty)
                  Left(
                    IndexError.InvalidRequest(
                      "bloom fields are not in the indexed field set: " +
                        unknown.map(_.value).mkString(",")
                    )
                  )
                else Right(fields.filter(selectedDistinct.contains))
            }

        for {
          targets <- bloomTargets
          io <- adapter
            .tableIO(info)
            .left
            .map(error => IndexError.IoFailure("tableIO", error.detail))
          report <- runIngest(
            info,
            snapshotId,
            files,
            existing,
            fields,
            normalizedTypes,
            targets,
            io,
            sidecarIO.getOrElse(io)
          )
        } yield report
      }
    }
  }

  private def runIngest(
      info: TableInfo,
      snapshotId: SnapshotId,
      files: Vector[lakeindex.model.DataFileRecord],
      existing: Vector[IndexArtifactRecord],
      fields: Vector[FieldId],
      effectiveTypes: Vector[IndexType],
      bloomTargets: Vector[FieldId],
      io: FileIO,
      sidecarIO: FileIO
  ): Either[IndexError, TableIngestReport] = {
    val currentFormat = IndexFormatVersion.Current.value
    val currentBuilder = IndexBuilderVersion.Current
    val existingKeys = existing.map { record =>
      ExistingKey(
        record.fileId.value,
        record.fieldId.value,
        record.indexType,
        record.formatVersion,
        record.builderVersion,
        record.fileSizeBytes
      )
    }.toSet
    val basePrefix =
      SidecarPaths.resolveBasePrefix(info.location, config.indexPrefix)

    val tasks = files.sortBy(_.path).map { file =>
      new Callable[TaskFile] {
        override def call(): TaskFile =
          processFile(
            info.tableUuid,
            file,
            fields,
            effectiveTypes,
            bloomTargets,
            existingKeys,
            currentFormat,
            currentBuilder,
            basePrefix,
            io,
            sidecarIO
          )
      }
    }

    val results =
      BoundedScanRunner.run(tasks, config.parallelism, config.perFileTimeout, "lakeindex-index")
    val taskFiles = files.sortBy(_.path).zip(results).map {
      case (file, Right(result)) => result
      case (file, Left(timeout: java.util.concurrent.TimeoutException)) =>
        TaskFile(
          FileIngestOutcome(
            file.path,
            "failed",
            0,
            0L,
            Some(s"timed out after ${config.perFileTimeout}: ${timeout.getMessage}")
          ),
          Vector.empty
        )
      case (file, Left(cause)) =>
        TaskFile(
          FileIngestOutcome(
            file.path,
            "failed",
            0,
            0L,
            Some(Option(cause.getMessage).getOrElse(cause.getClass.getSimpleName))
          ),
          Vector.empty
        )
    }

    val records = taskFiles.flatMap(_.records)
    val outcomes = taskFiles.map(_.outcome)
    val filesIndexed = outcomes.count(_.status == "indexed")
    val filesSkipped = outcomes.count(_.status == "skipped")
    val filesFailed = outcomes.count(_.status == "failed")
    val artifactsWritten = records.size
    val bytesRead = outcomes.map(_.bytesRead).sum

    val registration = dao
      .registerArtifacts(records)
      .left
      .map(error => IndexError.IoFailure("registerIndexArtifacts", error.detail))
    val stateWrite = dao
      .recordIngest(
        IndexIngestState(
          tableUuid = info.tableUuid,
          lastSnapshotId = Some(snapshotId),
          lastIngestedAt = Instant.now(wallClock),
          filesConsidered = files.size.toLong,
          filesIndexed = filesIndexed.toLong,
          filesFailed = filesFailed.toLong,
          artifactsWritten = registration.toOption.getOrElse(0).toLong,
          bytesRead = bytesRead
        )
      )
      .left
      .map(error => IndexError.IoFailure("recordIndexIngest", error.detail))

    for {
      _ <- registration
      _ <- stateWrite
    } yield TableIngestReport(
      tableUuid = info.tableUuid,
      tableRef = info.ref,
      snapshotId = Some(snapshotId),
      filesConsidered = files.size,
      filesIndexed = filesIndexed,
      filesSkipped = filesSkipped,
      filesFailed = filesFailed,
      artifactsWritten = artifactsWritten,
      bytesRead = bytesRead,
      outcomes = outcomes
    )
  }

  private def processFile(
      tableUuid: TableUuid,
      file: lakeindex.model.DataFileRecord,
      fields: Vector[FieldId],
      effectiveTypes: Vector[IndexType],
      bloomTargets: Vector[FieldId],
      existingKeys: Set[ExistingKey],
      currentFormat: Int,
      currentBuilder: Int,
      basePrefix: String,
      io: FileIO,
      sidecarIO: FileIO
  ): TaskFile = {
    try {
      val bloomTargetSet = bloomTargets.toSet
      def typesForField(fieldId: FieldId): Vector[IndexType] =
        effectiveTypes.filter(indexType =>
          indexType != IndexType.BloomBlocks || bloomTargetSet.contains(fieldId)
        )
      val covered = fields.forall { fieldId =>
        typesForField(fieldId).forall { indexType =>
          existingKeys.contains(
            ExistingKey(
              file.path,
              fieldId.value,
              indexType,
              currentFormat,
              currentBuilder,
              file.sizeBytes
            )
          )
        }
      }
      if (covered)
        TaskFile(
          FileIngestOutcome(file.path, "skipped", 0, 0L, None),
          Vector.empty
        )
      else {
        val fileId = DataFileId(file.path)
        val input = io.newInputFile(file.path)
        val metadataTypes = effectiveTypes.filter(_ != IndexType.BloomBlocks)
        IndexBuilder.buildMetadata(
          input,
          tableUuid,
          fileId,
          file.sizeBytes,
          fields,
          metadataTypes
        ) match {
          case Left(error) =>
            TaskFile(
              FileIngestOutcome(file.path, "failed", 0, 0L, Some(error.detail)),
              Vector.empty
            )
          case Right(metadata) =>
            val rangePayloads: Map[FieldId, RangeBlocksPayload] = metadata.artifacts.collect {
              case IndexArtifact(identity, payload: RangeBlocksPayload) =>
                identity.fieldId -> payload
            }.toMap
            val bloomResults: Vector[Either[IndexError, (IndexArtifact, Long)]] =
              if (!effectiveTypes.contains(IndexType.BloomBlocks)) Vector.empty
              else
                bloomTargets.flatMap { fieldId =>
                  rangePayloads.get(fieldId).map { rangePayload =>
                    IndexBuilder
                      .buildBloom(
                        input,
                        tableUuid,
                        fileId,
                        file.sizeBytes,
                        fieldId,
                        rangePayload
                      )
                      .map(build => (build.artifact, build.dataBytesRead))
                  }
                }
            bloomResults.collectFirst { case Left(error) => error } match {
              case Some(error) =>
                TaskFile(
                  FileIngestOutcome(
                    file.path,
                    "failed",
                    0,
                    metadata.metadataBytesReadEstimate,
                    Some(error.detail)
                  ),
                  Vector.empty
                )
              case None =>
                val bloomArtifacts = bloomResults.collect { case Right((artifact, _)) => artifact }
                val bloomBytes = bloomResults.collect { case Right((_, bytesRead)) =>
                  bytesRead
                }.sum
                val artifacts = metadata.artifacts ++ bloomArtifacts
                val records = artifacts.map { artifact =>
                  val bytes = SidecarCodec.encode(artifact)
                  val path = SidecarPaths.artifactPath(basePrefix, artifact.identity)
                  writeSidecar(sidecarIO, path, bytes)
                  IndexArtifactRecord(
                    tableUuid = tableUuid,
                    fileId = fileId,
                    fileSizeBytes = file.sizeBytes,
                    fieldId = artifact.identity.fieldId,
                    indexType = artifact.identity.indexType,
                    formatVersion = artifact.identity.formatVersion.value,
                    builderVersion = artifact.identity.builderVersion,
                    artifactPath = path,
                    artifactBytes = bytes.length.toLong,
                    artifactCrc32c = SidecarCodec.crc32c(bytes),
                    rowCount = payloadRowCount(artifact.payload)
                  )
                }
                TaskFile(
                  FileIngestOutcome(
                    file.path,
                    "indexed",
                    records.size,
                    metadata.metadataBytesReadEstimate + bloomBytes,
                    None
                  ),
                  records
                )
            }
        }
      }
    } catch {
      case NonFatal(error) =>
        TaskFile(
          FileIngestOutcome(
            file.path,
            "failed",
            0,
            0L,
            Some(
              Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)
            )
          ),
          Vector.empty
        )
    }
  }

  private def writeSidecar(io: FileIO, path: String, bytes: Array[Byte]): Unit = {
    // Artifact locations are deterministic; a prior build may already have written an earlier
    // tier of the same file (for example metadata artifacts before bloom coverage is added).
    // Overwriting with the identical immutable payload keeps an interrupted or partial ingest
    // idempotent instead of failing the whole file on an existing location.
    val output = io.newOutputFile(path)
    val stream = output.createOrOverwrite()
    try stream.write(bytes)
    finally stream.close()
  }

  private def payloadRowCount(payload: IndexPayload): Long = payload match {
    case p: RangeBlocksPayload => p.rowCount
    case p: XrayPayload        => p.rowCount
    case p: BloomPayload       => p.rowCount
    case p: SynopsisPayload    => p.rowCount
  }
}
