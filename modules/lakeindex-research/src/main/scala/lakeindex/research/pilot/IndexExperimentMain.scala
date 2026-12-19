// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research.pilot

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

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
import lakeindex.model.{DataFileId, FieldId, TableUuid}
import lakeindex.parquet.RangeValue

/** Local, no-infrastructure sidecar-index experiment (Phase 8, out-of-band; not the 30-minute `make
  * bench-quick` contract).
  *
  * Builds metadata-tier and bloom-tier sidecars for a deterministic Parquet fixture, then compares
  * the conservative lookup candidate sets with exact row-level evaluation (the no-false-negative
  * gate) and reports pruning, build cost and lookup latency. The object store is the local
  * filesystem, so object-store RTT is reported as unavailable, never guessed.
  */
object IndexExperimentMain {

  private val DayField = FieldId(1)
  private val AmountField = FieldId(2)
  private val NameField = FieldId(3)
  private val FlagField = FieldId(4)

  final case class Config(
      rows: Int,
      rowsPerGroup: Int,
      rowsPerPage: Int,
      repeats: Int,
      out: Option[Path]
  )

  final case class FixtureRow(day: Int, amount: Double, name: String, flag: Boolean)

  private def parse(args: List[String]): Either[String, Config] = {
    def intFlag(flag: String, default: Int): Int =
      args
        .dropWhile(_ != flag)
        .drop(1)
        .headOption
        .flatMap(_.toIntOption)
        .filter(_ > 0)
        .getOrElse(default)
    val out = args.dropWhile(_ != "--out").drop(1).headOption.map(Paths.get(_))
    Right(
      Config(
        rows = intFlag("--rows", 10000),
        rowsPerGroup = intFlag("--rows-per-group", 1000),
        rowsPerPage = intFlag("--rows-per-page", 200),
        repeats = intFlag("--repeats", 200),
        out = out
      )
    )
  }

  private def schema: MessageType =
    Types
      .buildMessage()
      .optional(PrimitiveTypeName.INT32)
      .id(1)
      .named("day")
      .optional(PrimitiveTypeName.DOUBLE)
      .id(2)
      .named("amount")
      .optional(PrimitiveTypeName.BINARY)
      .as(LogicalTypeAnnotation.stringType())
      .id(3)
      .named("name")
      .optional(PrimitiveTypeName.BOOLEAN)
      .id(4)
      .named("flag")
      .named("index_experiment")

  private def writeFixture(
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

  private def fixtureRows(count: Int): Vector[FixtureRow] =
    (0 until count).toVector.map { index =>
      FixtureRow(
        day = index,
        amount = (index % 97).toDouble / 7.0d,
        name = s"b-${index % 500}",
        flag = index % 2 == 0
      )
    }

  private final case class PredicateCase(label: String, expr: LookupExpr)

  private def cases: Vector[PredicateCase] =
    Vector(
      PredicateCase(
        "eq-point-day",
        LookupExpr.Cmp(Comparison(DayField, ComparisonOp.Eq, Literal.IntLit(5000)))
      ),
      PredicateCase(
        "in-two-days",
        LookupExpr.In(DayField, Vector(Literal.IntLit(100), Literal.IntLit(200)))
      ),
      PredicateCase(
        "range-1pct-day",
        LookupExpr.And(
          Vector(
            LookupExpr.Cmp(Comparison(DayField, ComparisonOp.Ge, Literal.IntLit(1000))),
            LookupExpr.Cmp(Comparison(DayField, ComparisonOp.Lt, Literal.IntLit(1100)))
          )
        )
      ),
      PredicateCase(
        "eq-uncorrelated-name",
        LookupExpr.Cmp(
          Comparison(NameField, ComparisonOp.Eq, Literal.BytesLit(BloomFilter.utf8("b-42")))
        )
      ),
      PredicateCase(
        "range-amount",
        LookupExpr.And(
          Vector(
            LookupExpr.Cmp(Comparison(AmountField, ComparisonOp.Ge, Literal.DoubleLit(5.0d))),
            LookupExpr.Cmp(Comparison(AmountField, ComparisonOp.Lt, Literal.DoubleLit(6.0d)))
          )
        )
      ),
      PredicateCase(
        "or-day-amount",
        LookupExpr.Or(
          Vector(
            LookupExpr.Cmp(Comparison(DayField, ComparisonOp.Eq, Literal.IntLit(10))),
            LookupExpr.Cmp(Comparison(AmountField, ComparisonOp.Ge, Literal.DoubleLit(0.0d)))
          )
        )
      )
    )

  private def valuesOf(row: FixtureRow): Map[FieldId, RangeValue] =
    Map(
      DayField -> RangeValue.SignedIntegral(row.day.toLong),
      AmountField -> RangeValue.Floating(row.amount),
      NameField -> RangeValue.Bytes(BloomFilter.utf8(row.name)),
      FlagField -> RangeValue.SignedIntegral(if (row.flag) 1L else 0L)
    )

  private def evaluatePredicate(
      testCase: PredicateCase,
      row: FixtureRow
  ): Boolean = {
    val values = valuesOf(row)
    def eval(expr: LookupExpr): Boolean = expr match {
      case LookupExpr.Cmp(comparison) =>
        values.get(comparison.fieldId).exists(value => PredicateOps.matches(comparison, value))
      case LookupExpr.In(fieldId, literals) =>
        values
          .get(fieldId)
          .exists(value =>
            literals.exists(literal =>
              PredicateOps.matches(Comparison(fieldId, ComparisonOp.Eq, literal), value)
            )
          )
      case LookupExpr.And(terms) => terms.forall(eval)
      case LookupExpr.Or(terms)  => terms.exists(eval)
    }
    eval(testCase.expr)
  }

  private def medianMicros(values: Vector[Long]): Double = {
    val sorted = values.sorted
    val middle = sorted.length / 2
    if (sorted.length % 2 == 1) sorted(middle).toDouble / 1000.0d
    else (sorted(middle - 1) + sorted(middle)).toDouble / 2000.0d
  }

  def main(args: Array[String]): Unit = {
    val config = parse(args.toList) match {
      case Left(error)  => Console.err.println(s"index-experiment: $error"); sys.exit(2)
      case Right(value) => value
    }
    val dir = Files.createTempDirectory("lakeindex-index-experiment")
    val path = dir.resolve("fixture.parquet")
    val tableUuid = TableUuid.parse("00000000-0000-0000-0000-0000000000e1").toOption.get
    try {
      val rows = fixtureRows(config.rows)
      writeFixture(path, rows, config.rowsPerGroup, config.rowsPerPage)
      val fileId = DataFileId(path.toString)
      val sizeBytes = Files.size(path)
      val fields = Vector(DayField, AmountField, NameField, FlagField)

      val metadataStart = System.nanoTime()
      val metadata = IndexBuilder
        .buildMetadata(
          new org.apache.parquet.io.LocalInputFile(path),
          tableUuid,
          fileId,
          sizeBytes,
          fields,
          IndexType.metadataTier
        )
        .fold(
          error => { Console.err.println(s"index-experiment: ${error.detail}"); sys.exit(1) },
          identity
        )
      val metadataNanos = System.nanoTime() - metadataStart
      val ranges: Map[FieldId, RangeBlocksPayload] = metadata.artifacts.collect {
        case IndexArtifact(identity, payload: RangeBlocksPayload) => identity.fieldId -> payload
      }.toMap

      val bloomStart = System.nanoTime()
      val bloomBuilds = Vector(DayField, NameField).flatMap { fieldId =>
        ranges.get(fieldId).map { range =>
          IndexBuilder
            .buildBloom(
              new org.apache.parquet.io.LocalInputFile(path),
              tableUuid,
              fileId,
              sizeBytes,
              fieldId,
              range
            )
            .fold(
              error => { Console.err.println(s"index-experiment: ${error.detail}"); sys.exit(1) },
              identity
            )
        }
      }
      val bloomNanos = System.nanoTime() - bloomStart
      val bloom = bloomBuilds.map(build => build.artifact.identity.fieldId -> build.artifact).toMap

      val artifactBytes = (metadata.artifacts ++ bloom.values).map { artifact =>
        artifact.identity.indexType.name -> SidecarCodec.encode(artifact).length.toLong
      }
      val sidecarTotals = artifactBytes.groupBy(_._1).view.mapValues(_.map(_._2).sum).toMap
      val totalSidecarBytes = artifactBytes.map(_._2).sum

      val indexes = fields.map { fieldId =>
        val rangeArtifact = metadata.artifacts.collectFirst {
          case IndexArtifact(identity, payload: RangeBlocksPayload)
              if identity.fieldId == fieldId =>
            payload
        }
        val xrayArtifact = metadata.artifacts.collectFirst {
          case IndexArtifact(identity, payload: XrayPayload) if identity.fieldId == fieldId =>
            payload
        }
        val bloomPayload =
          bloom.get(fieldId).collect { case IndexArtifact(_, p: BloomPayload) => p }
        fieldId -> FieldIndexes(ranges = rangeArtifact, xray = xrayArtifact, bloom = bloomPayload)
      }.toMap
      val lookupFile = LookupFile(fileId, sizeBytes, Some(rows.size.toLong), indexes)

      val lines = Vector.newBuilder[String]
      lines += "section,key,value"
      lines += s"build,rows,${rows.size}"
      lines += s"build,file_bytes,$sizeBytes"
      lines += s"build,metadata_bytes_read_estimate,${metadata.metadataBytesReadEstimate}"
      lines += s"build,bloom_data_bytes_read,${bloomBuilds.map(_.dataBytesRead).sum}"
      lines += s"build,metadata_build_millis,${metadataNanos / 1000000L}"
      lines += s"build,bloom_build_millis,${bloomNanos / 1000000L}"
      lines += s"build,sidecar_total_bytes,$totalSidecarBytes"
      sidecarTotals.toVector.sortBy(_._1).foreach { case (kind, bytes) =>
        lines += s"build,sidecar_bytes_$kind,$bytes"
      }
      lines += "build,object_store_rtt_ms,unavailable (local filesystem)"

      var allCorrect = true
      cases.foreach { testCase =>
        val matched = rows.zipWithIndex
          .filter { case (row, _) => evaluatePredicate(testCase, row) }
          .map(_._2.toLong)
        val started = System.nanoTime()
        var result = LookupPlanner.plan(
          testCase.expr,
          Vector(lookupFile),
          requestedFields = Vector(DayField, NameField)
        )
        val firstNanos = System.nanoTime() - started
        // Warm-up already happened; measure repeated lookup planning on the in-memory index.
        val samples = (0 until config.repeats).map { _ =>
          val start = System.nanoTime()
          result = LookupPlanner.plan(
            testCase.expr,
            Vector(lookupFile),
            requestedFields = Vector(DayField, NameField)
          )
          System.nanoTime() - start
        }.toVector
        val rangesOut = result.candidates.flatMap(_.rowRanges)
        val matchedUncovered = matched.count(row =>
          !rangesOut.exists(range => range.startRow <= row && range.endRow > row)
        )
        val correct = matchedUncovered == 0
        allCorrect = allCorrect && correct
        val candidateRows = rangesOut.map(_.rowCount).sum
        val candidateBlocks = rangesOut.size
        val candidateBytes = result.candidates.flatMap(_.byteRanges).map(_.length).sum
        lines += s"predicate,${testCase.label}_matched_rows,${matched.size}"
        lines += s"predicate,${testCase.label}_candidate_rows,$candidateRows"
        lines += s"predicate,${testCase.label}_candidate_row_ranges,$candidateBlocks"
        lines += s"predicate,${testCase.label}_candidate_byte_ranges_bytes,$candidateBytes"
        lines += s"predicate,${testCase.label}_no_false_negatives,$correct"
        lines += s"predicate,${testCase.label}_lookup_first_micros,${firstNanos / 1000.0d}"
        lines += s"predicate,${testCase.label}_lookup_median_micros,${medianMicros(samples)}"
      }
      lines += s"summary,all_no_false_negatives,$allCorrect"

      val rendered = lines.result().mkString("\n") + "\n"
      config.out match {
        case Some(out) =>
          Option(out.toAbsolutePath.getParent).foreach(parent => Files.createDirectories(parent))
          Files.writeString(out, rendered, StandardCharsets.UTF_8)
          println(s"index-experiment: wrote $out")
        case None => print(rendered)
      }
      if (!allCorrect) sys.exit(1)
    } finally {
      Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete)
    }
  }
}
