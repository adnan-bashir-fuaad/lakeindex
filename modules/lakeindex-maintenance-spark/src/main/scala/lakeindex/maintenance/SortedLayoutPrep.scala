package lakeindex.maintenance

import org.apache.iceberg.{NullOrder, SortOrder}
import org.apache.iceberg.actions.{RewriteDataFiles, SizeBasedFileRewritePlanner}
import org.apache.iceberg.spark.Spark3Util
import org.apache.iceberg.spark.actions.SparkActions
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}

import lakeindex.metadata.config.SyncConfig

/** Paper-experiment preparation (Phase R, B1): create a sorted copy of a source table using
  * Iceberg's Spark `RewriteDataFiles` action with a sort order.
  *
  * This runs Iceberg's own Spark action configured like the product maintenance backend (PLAN D27:
  * partial progress off, rewrite-all, target file size, 4 concurrent groups) for the paper's
  * sorted-layout baseline. Spark stays in this module; the scan harness lives in
  * `lakeindex-research` and never depends on Spark.
  */
object SortedLayoutPrep {

  final case class Options(
      source: String,
      target: String,
      sortColumn: String,
      targetFileSizeBytes: Long
  )

  def parse(args: List[String]): Either[String, Options] = {
    def value(flag: String): Option[String] = args.dropWhile(_ != flag).drop(1).headOption
    val source = value("--source")
    val target = value("--target")
    val sortColumn = value("--sort-column")
    val size = value("--target-file-size-bytes").map(_.toLong).getOrElse(16L * 1024L * 1024L)
    (source, target, sortColumn) match {
      case (Some(sourceRef), Some(targetRef), Some(column)) if size > 0L =>
        Right(Options(sourceRef, targetRef, column, size))
      case _ =>
        Left(
          "usage: SortedLayoutPrep --source ns.table --target ns.table --sort-column column " +
            "[--target-file-size-bytes N]"
        )
    }
  }

  /** Copy statements run through the Spark catalog `catalog` mapped to Polaris: idempotent drop and
    * a CTAS copy with the benchmark small-file target.
    */
  def copyStatements(catalog: String, options: Options): Vector[String] = {
    val target = s"$catalog.${options.target}"
    val source = s"$catalog.${options.source}"
    Vector(
      s"DROP TABLE IF EXISTS $target",
      s"""CREATE TABLE $target USING iceberg
         |TBLPROPERTIES ('format-version'='2', 'write.target-file-size-bytes'='${options.targetFileSizeBytes}')
         |AS SELECT * FROM $source""".stripMargin
    )
  }

  /** Iceberg's sort rewrite through the Java action (no SQL procedure parser involved). */
  def runSortRewrite(spark: SparkSession, catalog: String, options: Options): (Long, Long) = {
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
    val order = SortOrder
      .builderFor(table.schema())
      .asc(options.sortColumn, NullOrder.NULLS_LAST)
      .build()
    val result = SparkActions
      .get(spark)
      .rewriteDataFiles(table)
      .option(RewriteDataFiles.PARTIAL_PROGRESS_ENABLED, "false")
      .option(RewriteDataFiles.TARGET_FILE_SIZE_BYTES, options.targetFileSizeBytes.toString)
      .option(RewriteDataFiles.MAX_CONCURRENT_FILE_GROUP_REWRITES, "4")
      .option(RewriteDataFiles.REWRITE_JOB_ORDER, RewriteDataFiles.REWRITE_JOB_ORDER_DEFAULT)
      .option(SizeBasedFileRewritePlanner.REWRITE_ALL, "true")
      .option(RewriteDataFiles.USE_STARTING_SEQUENCE_NUMBER, "false")
      .option(RewriteDataFiles.REMOVE_DANGLING_DELETES, "true")
      .sort(order)
      .execute()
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
      val (rewrittenFiles, rewrittenBytes) = runSortRewrite(spark, settings.catalogName, options)
      println(
        s"sorted-layout-prep: ${options.target} sorted by ${options.sortColumn} " +
          s"($rewrittenFiles output files, $rewrittenBytes rewritten bytes)"
      )
    } finally spark.stop()
  }
}
