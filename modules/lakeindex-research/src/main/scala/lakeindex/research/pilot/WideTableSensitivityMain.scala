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

/** Local wide-table point-projection experiment (Phase 8.8b; out-of-band, not `bench-quick`).
  *
  * Builds a first-party Parquet fixture with one sorted key column and many deterministic payload
  * columns, builds metadata-tier sidecars (range-blocks, page-level xray, synopsis), and compares
  * narrow vs wide projection candidate byte spans for a point predicate. The fixture filesystem has
  * no object-store RTT; the report therefore marks RTT unavailable and leaves the live object-store
  * sensitivity model to `bench-agentic-real`.
  */
object WideTableSensitivityMain {

  final case class Config(
      rows: Int,
      payloadColumns: Int,
      rowsPerGroup: Int,
      rowsPerPage: Int,
      repeats: Int,
      out: Option[Path],
      fixtureOut: Option[Path] = None
  )

  final case class WideRow(key: Int, payload: Vector[String])

  val KeyField: FieldId = FieldId(1)

  def payloadField(index: Int): FieldId = FieldId(index + 2)

  def payloadName(index: Int): String = f"payload_$index%03d"

  private def parse(args: List[String]): Either[String, Config] = {
    def intFlag(flag: String, default: Int): Either[String, Int] =
      args.dropWhile(_ != flag).drop(1).headOption match {
        case None => Right(default)
        case Some(raw) =>
          raw.toIntOption.filter(_ > 0).toRight(s"$flag must be a positive integer")
      }
    val out = args.dropWhile(_ != "--out").drop(1).headOption.map(Paths.get(_))
    val fixtureOut = args.dropWhile(_ != "--fixture-out").drop(1).headOption.map(Paths.get(_))
    for {
      rows <- intFlag("--rows", 2048)
      payloads <- intFlag("--payload-columns", 128)
      rowsPerGroup <- intFlag("--rows-per-group", rows)
      rowsPerPage <- intFlag("--rows-per-page", 64)
      repeats <- intFlag("--repeats", 20)
      _ <-
        if (rowsPerPage <= rowsPerGroup) Right(())
        else Left("--rows-per-page must not exceed --rows-per-group")
    } yield Config(rows, payloads, rowsPerGroup, rowsPerPage, repeats, out, fixtureOut)
  }

  def schema(payloadColumns: Int): MessageType = {
    val builder = Types
      .buildMessage()
      .optional(PrimitiveTypeName.INT32)
      .id(KeyField.value)
      .named("key")
    (0 until payloadColumns).foreach { index =>
      builder
        .optional(PrimitiveTypeName.BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .id(payloadField(index).value)
        .named(payloadName(index))
    }
    builder.named("wide_point_fixture")
  }

  def rows(count: Int, payloadColumns: Int): Vector[WideRow] =
    (0 until count).toVector.map { row =>
      WideRow(
        key = row,
        payload = (0 until payloadColumns).toVector.map { column =>
          s"r${row}/c${column}/${(row * 31 + column * 17) % 100000}"
        }
      )
    }

  private def writeFixture(
      path: Path,
      data: Vector[WideRow],
      config: Config
  ): Unit = {
    val fileSchema = schema(config.payloadColumns)
    val factory = new SimpleGroupFactory(fileSchema)
    val writer = ExampleParquetWriter
      .builder(new LocalOutputFile(path))
      .withConf(new PlainParquetConfiguration())
      .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
      .withType(fileSchema)
      .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
      .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
      .withRowGroupRowCountLimit(config.rowsPerGroup)
      .withPageRowCountLimit(config.rowsPerPage)
      .withMinRowCountForPageSizeCheck(config.rowsPerPage)
      .withDictionaryEncoding(false)
      .build()
    try {
      data.foreach { row =>
        val group: Group = factory.newGroup()
        group.append("key", row.key)
        row.payload.zipWithIndex.foreach { case (value, index) =>
          group.append(payloadName(index), value)
        }
        writer.write(group)
      }
    } finally writer.close()
  }

  private final case class ProbeCase(label: String, expr: LookupExpr, fields: Vector[FieldId])

  private def cases(config: Config, allFields: Vector[FieldId]): Vector[ProbeCase] = {
    val target = config.rows / 2
    val keyEq = LookupExpr.Cmp(Comparison(KeyField, ComparisonOp.Eq, Literal.IntLit(target)))
    val rangeStart = config.rows / 4
    val rangeEnd = math.min(config.rows, rangeStart + math.max(1, config.rows / 20))
    val range = LookupExpr.And(
      Vector(
        LookupExpr.Cmp(Comparison(KeyField, ComparisonOp.Ge, Literal.IntLit(rangeStart))),
        LookupExpr.Cmp(Comparison(KeyField, ComparisonOp.Lt, Literal.IntLit(rangeEnd)))
      )
    )
    val payloadFields = (0 until config.payloadColumns).map(payloadField).toVector
    Vector(
      ProbeCase("point-narrow-key", keyEq, Vector(KeyField)),
      ProbeCase(
        "point-eight-payloads",
        keyEq,
        KeyField +: payloadFields.take(math.min(8, payloadFields.size))
      ),
      ProbeCase("point-wide-all", keyEq, allFields),
      ProbeCase("range-wide-all", range, allFields)
    )
  }

  private def evaluate(expr: LookupExpr, key: Int): Boolean = {
    val value = RangeValue.SignedIntegral(key.toLong)
    expr match {
      case LookupExpr.Cmp(comparison) => PredicateOps.matches(comparison, value)
      case LookupExpr.In(fieldId, literals) if fieldId == KeyField =>
        literals.exists(literal =>
          PredicateOps.matches(Comparison(KeyField, ComparisonOp.Eq, literal), value)
        )
      case LookupExpr.And(terms) => terms.forall(evaluate(_, key))
      case LookupExpr.Or(terms)  => terms.exists(evaluate(_, key))
      case _                     => false
    }
  }

  private def medianMicros(values: Vector[Long]): Double = {
    val sorted = values.sorted
    val middle = sorted.length / 2
    if (sorted.length % 2 == 1) sorted(middle).toDouble / 1000.0d
    else (sorted(middle - 1) + sorted(middle)).toDouble / 2000.0d
  }

  private def format(value: Double): String =
    if (value.isNaN || value.isInfinite) "unavailable"
    else String.format(java.util.Locale.ROOT, "%.3f", Double.box(value))

  def run(config: Config): (Vector[String], Boolean, Path) = {
    val dir = Files.createTempDirectory("lakeindex-wide-sensitivity")
    val path = dir.resolve("wide-fixture.parquet")
    val tableUuid = TableUuid.parse("00000000-0000-0000-0000-0000000000e2").toOption.get
    val allFields = KeyField +: (0 until config.payloadColumns).map(payloadField).toVector
    val data = rows(config.rows, config.payloadColumns)
    writeFixture(path, data, config)
    config.fixtureOut.foreach { target =>
      Option(target.toAbsolutePath.getParent).foreach(parent => Files.createDirectories(parent))
      Files.copy(
        path,
        target,
        java.nio.file.StandardCopyOption.REPLACE_EXISTING
      )
    }
    val fileId = DataFileId(path.toString)
    val sizeBytes = Files.size(path)
    val lines = Vector.newBuilder[String]
    lines += "section,key,value"
    lines += s"build,rows,${config.rows}"
    lines += s"build,columns,${allFields.size}"
    lines += s"build,payload_columns,${config.payloadColumns}"
    lines += s"build,file_bytes,$sizeBytes"
    lines += s"build,rows_per_group,${config.rowsPerGroup}"
    lines += s"build,rows_per_page,${config.rowsPerPage}"

    val buildStarted = System.nanoTime()
    val build = IndexBuilder
      .buildMetadata(
        new org.apache.parquet.io.LocalInputFile(path),
        tableUuid,
        fileId,
        sizeBytes,
        allFields,
        IndexType.metadataTier
      )
      .fold(
        error => throw new IllegalStateException(s"wide fixture build failed: ${error.detail}"),
        identity
      )
    val buildMillis = (System.nanoTime() - buildStarted) / 1000000L
    val sidecarBytes = build.artifacts.map(artifact => SidecarCodec.encode(artifact).length.toLong)
    val sidecarByType = build.artifacts
      .zip(sidecarBytes)
      .groupBy(_._1.identity.indexType.name)
      .map { case (kind, entries) => kind -> entries.map(_._2).sum }
    lines += s"build,artifacts,${build.artifacts.size}"
    lines += s"build,metadata_bytes_read_estimate,${build.metadataBytesReadEstimate}"
    lines += s"build,metadata_build_millis,$buildMillis"
    lines += s"build,sidecar_total_bytes,${sidecarBytes.sum}"
    sidecarByType.toVector.sortBy(_._1).foreach { case (kind, bytes) =>
      lines += s"build,sidecar_bytes_$kind,$bytes"
    }
    lines += "build,object_store_rtt_ms,unavailable (local filesystem)"

    val keyRangeBlocks = build.artifacts
      .collectFirst {
        case IndexArtifact(identity, payload: RangeBlocksPayload) if identity.fieldId == KeyField =>
          payload.blocks.size
      }
      .getOrElse(0)
    lines += s"build,key_range_blocks,$keyRangeBlocks"

    val indexes = allFields.map { fieldId =>
      val artifacts = build.artifacts.filter(_.identity.fieldId == fieldId)
      val range = artifacts.collectFirst { case IndexArtifact(_, payload: RangeBlocksPayload) =>
        payload
      }
      val xray = artifacts.collectFirst { case IndexArtifact(_, payload: XrayPayload) => payload }
      fieldId -> FieldIndexes(ranges = range, xray = xray)
    }.toMap
    val lookupFile = LookupFile(fileId, sizeBytes, Some(data.size.toLong), indexes)

    var allCorrect = true
    cases(config, allFields).foreach { probe =>
      val matched = data.filter(row => evaluate(probe.expr, row.key)).map(_.key.toLong)
      val started = System.nanoTime()
      var result = LookupPlanner.plan(probe.expr, Vector(lookupFile), probe.fields)
      val firstMicros = (System.nanoTime() - started) / 1000L
      val samples = (0 until config.repeats).map { _ =>
        val start = System.nanoTime()
        result = LookupPlanner.plan(probe.expr, Vector(lookupFile), probe.fields)
        System.nanoTime() - start
      }.toVector
      val ranges = result.candidates.flatMap(_.rowRanges)
      val uncovered =
        matched.count(row => !ranges.exists(range => range.startRow <= row && range.endRow > row))
      val correct = uncovered == 0L
      allCorrect = allCorrect && correct
      val candidateRows = ranges.map(_.rowCount).sum
      val spans = result.candidates.flatMap(_.byteRanges)
      val candidateBytes = spans.map(_.length).sum
      val fraction = candidateBytes.toDouble / math.max(1L, sizeBytes).toDouble
      lines += s"probe,${probe.label}_projected_fields,${probe.fields.size}"
      lines += s"probe,${probe.label}_matched_rows,${matched.size}"
      lines += s"probe,${probe.label}_candidate_rows,$candidateRows"
      lines += s"probe,${probe.label}_candidate_row_ranges,${ranges.size}"
      lines += s"probe,${probe.label}_candidate_xray_spans,${spans.size}"
      lines += s"probe,${probe.label}_candidate_bytes,$candidateBytes"
      lines += s"probe,${probe.label}_candidate_bytes_fraction_of_file,${format(fraction)}"
      lines += s"probe,${probe.label}_no_false_negatives,$correct"
      lines += s"probe,${probe.label}_lookup_first_micros,$firstMicros"
      lines += s"probe,${probe.label}_lookup_median_micros,${format(medianMicros(samples))}"
    }
    lines += s"summary,all_no_false_negatives,$allCorrect"
    (lines.result(), allCorrect, dir)
  }

  def main(args: Array[String]): Unit = {
    val config = parse(args.toList) match {
      case Left(error) =>
        Console.err.println(s"wide-sensitivity: $error")
        sys.exit(2)
      case Right(value) => value
    }
    val (lines, allCorrect, tempDir) = run(config)
    try {
      val rendered = lines.mkString("\n") + "\n"
      config.out match {
        case Some(out) =>
          Option(out.toAbsolutePath.getParent).foreach(parent => Files.createDirectories(parent))
          Files.writeString(out, rendered, StandardCharsets.UTF_8)
          println(s"wide-sensitivity: wrote $out all_no_false_negatives=$allCorrect")
        case None => print(rendered)
      }
      if (!allCorrect) sys.exit(1)
    } finally {
      Files.walk(tempDir).sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete)
    }
  }
}
