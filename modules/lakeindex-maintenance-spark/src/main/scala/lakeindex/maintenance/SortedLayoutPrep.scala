// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.maintenance

import org.apache.iceberg.{NullOrder, SortOrder}
import org.apache.iceberg.actions.{RewriteDataFiles, SizeBasedFileRewritePlanner}
import org.apache.iceberg.spark.Spark3Util
import org.apache.iceberg.spark.actions.SparkActions
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}

import lakeindex.metadata.config.SyncConfig

/** Paper-experiment layout preparation (Phase R): create a rewritten copy of a source table with
  * Iceberg's Spark `RewriteDataFiles` action — sort order, z-order, or plain copy — configured like
  * the product maintenance backend (PLAN D27: partial progress off, rewrite-all, target file size,
  * 4 concurrent groups).
  *
  * Writer-layout table properties can be set on the copy before the rewrite so the same action
  * writes the files with a different page/row-group geometry: `--page-row-limit N`
  * (`write.parquet.page-row-limit`), `--page-size-bytes N` (`write.parquet.page-size-bytes`),
  * `--row-group-size-bytes N` (`write.parquet.row-group-size-bytes`).
  *
  * Spark stays in this module; the measurement driver lives in `lakeindex-research` and never
  * depends on Spark.
  */
object SortedLayoutPrep {

  final case class Options(
      source: String,
      target: String,
      sortColumn: Option[String],
      zorderColumns: Vector[String],
      targetFileSizeBytes: Long,
      extraTableProps: Vector[(String, String)],
      sourceParquet: Option[String] = None
  ) {
    def requiresRewrite: Boolean = sortColumn.isDefined || zorderColumns.nonEmpty
  }

  def parse(args: List[String]): Either[String, Options] = {
    def value(flag: String): Option[String] = args.dropWhile(_ != flag).drop(1).headOption
    def positiveLong(flag: String): Either[String, Option[Long]] =
      value(flag) match {
        case None => Right(None)
        case Some(text) =>
          text.toLongOption
            .filter(_ > 0L)
            .map(v => Right(Some(v)))
            .getOrElse(
              Left(s"$flag must be a positive integer (was '$text')")
            )
      }
    val source = value("--source")
    val sourceParquet = value("--source-parquet")
    val target = value("--target")
    val sortColumn = value("--sort-column")
    val zorder = value("--zorder")
      .map(_.split(',').toVector.map(_.trim).filter(_.nonEmpty))
      .getOrElse(Vector.empty)
    val size = value("--target-file-size-bytes").map(_.toLong).getOrElse(16L * 1024L * 1024L)
    val props = Vector.newBuilder[(String, String)]
    val parsed: Either[String, Option[Long]] = for {
      pageRowLimit <- positiveLong("--page-row-limit")
      pageSizeBytes <- positiveLong("--page-size-bytes")
      rowGroupSizeBytes <- positiveLong("--row-group-size-bytes")
    } yield {
      pageRowLimit.foreach(v => props += ("write.parquet.page-row-limit" -> v.toString))
      pageSizeBytes.foreach(v => props += ("write.parquet.page-size-bytes" -> v.toString))
      rowGroupSizeBytes.foreach(v => props += ("write.parquet.row-group-size-bytes" -> v.toString))
      None
    }
    parsed match {
      case Left(error) => Left(error)
      case Right(_)
          if (source.isDefined == sourceParquet.isDefined) || target.isEmpty || size <= 0L =>
        Left(
          "usage: SortedLayoutPrep (--source ns.table | --source-parquet path) --target ns.table " +
            "[--sort-column column | --zorder col1,col2] [--target-file-size-bytes N] " +
            "[--page-row-limit N] [--page-size-bytes N] [--row-group-size-bytes N]"
        )
      case Right(_) =>
        Right(
          Options(
            source.getOrElse(""),
            target.get,
            sortColumn,
            zorder,
            size,
            props.result(),
            sourceParquet
          )
        )
    }
  }

  /** Copy statements run through the Spark catalog `catalog` mapped to Polaris: idempotent drop and
    * a CTAS copy with the benchmark small-file target and optional writer properties.
    */
  def copyStatements(catalog: String, options: Options): Vector[String] = {
    val target = s"$catalog.${options.target}"
    val source = options.sourceParquet match {
      case Some(path) => s"parquet.`$path`"
      case None       => s"$catalog.${options.source}"
    }
    val properties =
      Vector(
        "format-version" -> "2",
        "write.target-file-size-bytes" -> options.targetFileSizeBytes.toString
      ) ++ options.extraTableProps
    val propsSql = properties.map { case (key, value) => s"'$key'='$value'" }.mkString(", ")
    Vector(
      s"DROP TABLE IF EXISTS $target",
      s"CREATE TABLE $target USING iceberg TBLPROPERTIES ($propsSql) AS SELECT * FROM $source"
    )
  }

  /** Iceberg's rewrite action through the Java API (no SQL procedure parser involved). */
  def runRewrite(spark: SparkSession, catalog: String, options: Options): (Long, Long) = {
    val dot = options.target.indexOf('.')
    val namespace = options.target.substring(0, dot)
    val tableName = options.target.substring(dot + 1)
    val sparkCatalog = spark.sessionState.catalogManager.catalog(catalog) match {
      case plugin: TableCatalog => plugin
      case other =>
        throw new IllegalStateException(s"catalog '$catalog' is not a table catalog: $other")
    }
    val table =
      Spark3Util.toIcebergTable(sparkCatalog.loadTable(Identifier.of(Array(namespace), tableName)))
    table.refresh()
    val base = SparkActions
      .get(spark)
      .rewriteDataFiles(table)
      .option(RewriteDataFiles.PARTIAL_PROGRESS_ENABLED, "false")
      .option(RewriteDataFiles.TARGET_FILE_SIZE_BYTES, options.targetFileSizeBytes.toString)
      .option(RewriteDataFiles.MAX_CONCURRENT_FILE_GROUP_REWRITES, "4")
      .option(RewriteDataFiles.REWRITE_JOB_ORDER, RewriteDataFiles.REWRITE_JOB_ORDER_DEFAULT)
      .option(SizeBasedFileRewritePlanner.REWRITE_ALL, "true")
      .option(RewriteDataFiles.USE_STARTING_SEQUENCE_NUMBER, "false")
      .option(RewriteDataFiles.REMOVE_DANGLING_DELETES, "true")
    val action =
      if (options.zorderColumns.nonEmpty) base.zOrder(options.zorderColumns: _*)
      else
        options.sortColumn match {
          case Some(column) =>
            val order = SortOrder
              .builderFor(table.schema())
              .asc(column, NullOrder.NULLS_LAST)
              .build()
            base.sort(order)
          case None => base
        }
    val result = action.execute()
    (result.rewrittenDataFilesCount(), result.rewrittenBytesCount())
  }

  def main(args: Array[String]): Unit = {
    val options = parse(args.toList) match {
      case Left(error)  => Console.err.println(s"sorted-layout-prep: $error"); sys.exit(2)
      case Right(value) => value
    }
    val config = SyncConfig.fromEnv(key => sys.env.get(key), "polaris") match {
      case Left(error) =>
        Console.err.println(s"sorted-layout-prep: configuration error: ${error.render}")
        sys.exit(2)
      case Right(value) => value
    }
    val settings = SparkMaintenanceSettings()
    val spark: SparkSession = SparkMaintenanceSession.create(config.polaris, settings)
    try {
      copyStatements(settings.catalogName, options).foreach { sql =>
        val rows = spark.sql(sql).collect()
        rows.take(1).foreach(row => println(s"sorted-layout-prep: ${row.toString}"))
      }
      if (options.requiresRewrite) {
        val (rewrittenFiles, rewrittenBytes) =
          runRewrite(spark, settings.catalogName, options)
        val description =
          options.sortColumn
            .map(c => s"sorted by $c")
            .getOrElse(
              s"z-ordered by ${options.zorderColumns.mkString(",")}"
            )
        println(
          s"sorted-layout-prep: ${options.target} $description " +
            s"($rewrittenFiles input files rewritten, $rewrittenBytes rewritten bytes)"
        )
      } else println(s"sorted-layout-prep: ${options.target} copied without rewrite")
    } finally spark.stop()
  }
}
