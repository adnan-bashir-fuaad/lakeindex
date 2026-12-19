// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.agentic

import java.nio.file.{Files, Path}

import org.apache.parquet.column.ParquetProperties
import org.apache.parquet.conf.PlainParquetConfiguration
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.ParquetFileWriter
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType, Types}

import lakeindex.index._
import lakeindex.model.{DataFileId, FieldId}
import lakeindex.parquet.RangeValue

final case class FixtureRow(day: Int, amount: Double, name: String, flag: Boolean)

final case class AgenticFixture(
    rows: Vector[FixtureRow],
    lookupFile: LookupFile,
    synopses: Map[FieldId, SynopsisPayload],
    sidecarBytesByType: Map[String, Long],
    sidecarTotalBytes: Long,
    artifactCount: Int,
    metadataBytesReadEstimate: Long,
    bloomDataBytesRead: Long,
    metadataBuildMillis: Long,
    bloomBuildMillis: Long,
    artifactSignature: String
)

/** Deterministic local fixture for the agentic evaluation profile. Independent of infrastructure so
  * the profile can run in CI; real-dataset runs remain separate evidence.
  */
object AgenticFixture {

  val DayField: FieldId = FieldId(1)
  val AmountField: FieldId = FieldId(2)
  val NameField: FieldId = FieldId(3)
  val FlagField: FieldId = FieldId(4)

  private def schema: MessageType =
    Types
      .buildMessage()
      .optional(PrimitiveTypeName.INT32)
      .id(DayField.value)
      .named("day")
      .optional(PrimitiveTypeName.DOUBLE)
      .id(AmountField.value)
      .named("amount")
      .optional(PrimitiveTypeName.BINARY)
      .as(LogicalTypeAnnotation.stringType())
      .id(NameField.value)
      .named("name")
      .optional(PrimitiveTypeName.BOOLEAN)
      .id(FlagField.value)
      .named("flag")
      .named("agentic_fixture")

  def rows(count: Int): Vector[FixtureRow] =
    (0 until count).toVector.map { index =>
      FixtureRow(
        day = index,
        amount = (index % 97).toDouble / 7.0d,
        name = s"b-${(index / 10) % 500}",
        flag = index % 2 == 0
      )
    }

  def valueOf(row: FixtureRow, fieldId: FieldId): Option[RangeValue] = fieldId match {
    case DayField    => Some(RangeValue.SignedIntegral(row.day.toLong))
    case AmountField => Some(RangeValue.Floating(row.amount))
    case NameField   => Some(RangeValue.Bytes(BloomFilter.utf8(row.name)))
    case FlagField   => Some(RangeValue.SignedIntegral(if (row.flag) 1L else 0L))
    case _           => None
  }

  private def writeParquet(
      path: Path,
      rows: Vector[FixtureRow],
      rowsPerGroup: Int,
      rowsPerPage: Int
  ): Unit = {
    val fileSchema = schema
    val factory = new SimpleGroupFactory(fileSchema)
    val writer = ExampleParquetWriter
      .builder(new LocalOutputFile(path))
      .withConf(new PlainParquetConfiguration())
      .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
      .withType(fileSchema)
      .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
      .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
      .withRowGroupRowCountLimit(rowsPerGroup)
      .withPageRowCountLimit(rowsPerPage)
      .withMinRowCountForPageSizeCheck(rowsPerPage)
      .withDictionaryEncoding(false)
      .build()
    try {
      rows.foreach { row =>
        val group: Group = factory.newGroup()
        group.append("day", row.day)
        group.append("amount", row.amount)
        group.append("name", row.name)
        group.append("flag", row.flag)
        writer.write(group)
      }
    } finally writer.close()
  }

  def build(workload: AgenticWorkload, dir: Path): Either[String, AgenticFixture] = {
    val path = dir.resolve("agentic-fixture.parquet")
    val fixtureRows = rows(workload.rows)
    try {
      writeParquet(path, fixtureRows, workload.rowsPerGroup, workload.rowsPerPage)
      val fileId = DataFileId(path.toString)
      val sizeBytes = Files.size(path)
      val fields = workload.indexedFields.distinct.sortBy(_.value)
      val metadataStart = System.nanoTime()
      val metadata = IndexBuilder
        .buildMetadata(
          new org.apache.parquet.io.LocalInputFile(path),
          fixtureTableUuid,
          fileId,
          sizeBytes,
          fields,
          IndexType.metadataTier
        )
        .left
        .map(_.detail)
      metadata.flatMap { build =>
        val metadataMillis = (System.nanoTime() - metadataStart) / 1000000L
        val ranges: Map[FieldId, RangeBlocksPayload] = build.artifacts.collect {
          case IndexArtifact(identity, payload: RangeBlocksPayload) => identity.fieldId -> payload
        }.toMap
        val bloomStart = System.nanoTime()
        val bloomBuilds = workload.bloomFields.distinct.sortBy(_.value).map { fieldId =>
          ranges
            .get(fieldId)
            .toRight(s"bloom field ${fieldId.value} has no range artifact")
            .flatMap { range =>
              IndexBuilder
                .buildBloom(
                  new org.apache.parquet.io.LocalInputFile(path),
                  fixtureTableUuid,
                  fileId,
                  sizeBytes,
                  fieldId,
                  range
                )
                .left
                .map(_.detail)
            }
        }
        val firstBloomError = bloomBuilds.collectFirst { case Left(error) => error }
        firstBloomError match {
          case Some(error) => Left(error)
          case None =>
            val bloomMillis = (System.nanoTime() - bloomStart) / 1000000L
            val bloomArtifacts = bloomBuilds.collect { case Right(bloomBuild) =>
              bloomBuild.artifact
            }
            val bloomBytesRead = bloomBuilds.collect { case Right(bloomBuild) =>
              bloomBuild.dataBytesRead
            }.sum
            val artifacts = build.artifacts ++ bloomArtifacts
            val encoded = artifacts.map { artifact =>
              val bytes = SidecarCodec.encode(artifact)
              SidecarCodec
                .decode(bytes)
                .left
                .foreach(error =>
                  throw new IllegalStateException(
                    s"artifact codec round-trip failed: ${error.detail}"
                  )
                )
              artifact.identity.indexType.name -> bytes.length.toLong
            }
            val bytesByType = encoded.groupBy(_._1).view.mapValues(_.map(_._2).sum).toMap
            val sidecarTotal = encoded.map(_._2).sum
            val synopses = build.artifacts.collect {
              case IndexArtifact(identity, payload: SynopsisPayload) =>
                identity.fieldId -> payload
            }.toMap
            val indexes = fields.flatMap { fieldId =>
              val fieldArtifacts = artifacts.filter(_.identity.fieldId == fieldId)
              val range = fieldArtifacts.collectFirst {
                case IndexArtifact(_, payload: RangeBlocksPayload) => payload
              }
              val xray = fieldArtifacts.collectFirst {
                case IndexArtifact(_, payload: XrayPayload) =>
                  payload
              }
              val bloom = fieldArtifacts.collectFirst {
                case IndexArtifact(_, payload: BloomPayload) =>
                  payload
              }
              Some(
                fieldId -> FieldIndexes(ranges = range, xray = xray, bloom = bloom)
              )
            }.toMap
            val lookupFile = LookupFile(fileId, sizeBytes, Some(fixtureRows.size.toLong), indexes)
            val signature = SidecarPaths.sha256Hex(
              artifacts.map(_.identity.toString).mkString("|") + s"|$sidecarTotal"
            )
            Right(
              AgenticFixture(
                rows = fixtureRows,
                lookupFile = lookupFile,
                synopses = synopses,
                sidecarBytesByType = bytesByType,
                sidecarTotalBytes = sidecarTotal,
                artifactCount = artifacts.size,
                metadataBytesReadEstimate = build.metadataBytesReadEstimate,
                bloomDataBytesRead = bloomBytesRead,
                metadataBuildMillis = metadataMillis,
                bloomBuildMillis = bloomMillis,
                artifactSignature = signature
              )
            )
        }
      }
    } catch {
      case error: RuntimeException =>
        Left(s"fixture build failed: ${error.getClass.getSimpleName}")
    }
  }

  private val fixtureTableUuid =
    lakeindex.model.TableUuid
      .parse("00000000-0000-0000-0000-0000000000f1")
      .toOption
      .get
}
