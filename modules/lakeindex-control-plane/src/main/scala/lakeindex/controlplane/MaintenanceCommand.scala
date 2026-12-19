// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import java.nio.file.{Path, Paths}

import scala.util.control.NonFatal

import lakeindex.advisor.cost.CostModel
import lakeindex.advisor.policy.{OptimizationPolicy, PolicyLoader}
import lakeindex.catalog.{PolarisIcebergCatalogAdapter, TableInfo, TableRef}
import lakeindex.maintenance.{
  MaintenancePlan,
  MaintenanceResult,
  RewriteMode,
  SparkMaintenanceBackend,
  SparkMaintenanceSession,
  SparkMaintenanceSettings
}
import lakeindex.metadata.config.SyncConfig
import lakeindex.model.{FieldId, OptimizationPlanId}

/** Manual, policy-gated maintenance rewrite command (Phase 8 limited rewrite).
  *
  * `maintenance rewrite` is deliberately two-step: without `--confirm` it validates the table,
  * policy budgets and current snapshot and prints a preview; with `--confirm` it runs Iceberg's
  * rewrite action through the Spark maintenance backend. It never changes partition specs or field
  * IDs, never runs concurrently with Trino by design of the local maintenance profile, and never
  * deletes old data files immediately.
  */
object MaintenanceCommand {

  final case class RewriteOptions(
      catalog: String,
      table: TableRef,
      sortColumn: String,
      targetFileSizeBytes: Option[Long],
      policy: Path,
      confirm: Boolean
  )

  def execute(args: List[String], env: String => Option[String]): Int =
    args match {
      case "rewrite" :: rest =>
        parseRewrite(rest) match {
          case Left(message) =>
            Console.err.println(s"maintenance: $message")
            Console.err.println(usage)
            2
          case Right(options) => runRewrite(options, env)
        }
      case Nil        => usageError("maintenance requires a subcommand")
      case other :: _ => usageError(s"unknown maintenance subcommand '$other'")
    }

  private def usageError(message: String): Int = {
    Console.err.println(s"maintenance: $message")
    Console.err.println(usage)
    2
  }

  private[controlplane] def parseRewrite(args: List[String]): Either[String, RewriteOptions] = {
    def loop(
        remaining: List[String],
        catalog: String,
        table: Option[TableRef],
        sortColumn: Option[String],
        targetSize: Option[Long],
        policy: Path,
        confirm: Boolean
    ): Either[String, RewriteOptions] =
      remaining match {
        case Nil =>
          (table, sortColumn) match {
            case (None, _) => Left("maintenance rewrite requires --table <namespace.name>")
            case (_, None) => Left("maintenance rewrite requires --sort-column <column>")
            case (Some(ref), Some(column)) =>
              Right(RewriteOptions(catalog, ref, column, targetSize, policy, confirm))
          }
        case "--catalog" :: value :: tail =>
          loop(tail, value, table, sortColumn, targetSize, policy, confirm)
        case "--table" :: value :: tail =>
          parseTableRef(value) match {
            case Left(error) => Left(error)
            case Right(ref) =>
              loop(tail, catalog, Some(ref), sortColumn, targetSize, policy, confirm)
          }
        case "--sort-column" :: value :: tail =>
          loop(tail, catalog, table, Some(value), targetSize, policy, confirm)
        case "--target-file-size-bytes" :: value :: tail =>
          value.toLongOption.filter(_ > 0L) match {
            case Some(parsed) =>
              loop(tail, catalog, table, sortColumn, Some(parsed), policy, confirm)
            case None => Left("--target-file-size-bytes must be a positive integer")
          }
        case "--policy" :: value :: tail =>
          loop(tail, catalog, table, sortColumn, targetSize, Paths.get(value), confirm)
        case "--confirm" :: tail =>
          loop(tail, catalog, table, sortColumn, targetSize, policy, confirm = true)
        case "--dry-run" :: tail =>
          loop(tail, catalog, table, sortColumn, targetSize, policy, confirm = false)
        case "--catalog" :: Nil     => Left("--catalog needs a value")
        case "--table" :: Nil       => Left("--table needs namespace.name")
        case "--sort-column" :: Nil => Left("--sort-column needs a column name")
        case "--target-file-size-bytes" :: Nil =>
          Left("--target-file-size-bytes needs a positive integer")
        case "--policy" :: Nil => Left("--policy needs a path")
        case option :: _       => Left(s"unexpected argument '$option'")
      }
    loop(args, "polaris", None, None, None, Paths.get("policy.limited.yaml"), confirm = false)
      .flatMap { options =>
        if (options.catalog != "polaris")
          Left(s"unknown catalog profile '${options.catalog}'")
        else Right(options)
      }
  }

  private def parseTableRef(text: String): Either[String, TableRef] = {
    val dot = text.lastIndexOf('.')
    if (dot <= 0 || dot == text.length - 1) Left("--table must be namespace.name")
    else {
      val namespace = text.substring(0, dot).trim
      val name = text.substring(dot + 1).trim
      if (namespace.isEmpty || name.isEmpty) Left("--table must be namespace.name")
      else Right(TableRef(namespace, name))
    }
  }

  private def runRewrite(
      options: RewriteOptions,
      env: String => Option[String]
  ): Int = {
    val policy = PolicyLoader.load(options.policy) match {
      case Left(error) =>
        Console.err.println(s"maintenance rewrite: policy ${options.policy}: $error")
        return 2
      case Right(value) => value
    }
    if (!policy.limitedRewrites && !policy.recommendRewrites) {
      Console.err.println(
        "maintenance rewrite: policy must enable limited_rewrites or recommend_rewrites"
      )
      return 2
    }
    val config = SyncConfig.fromEnv(env, options.catalog) match {
      case Left(error) =>
        Console.err.println(s"maintenance rewrite: configuration error: ${error.render}")
        return 2
      case Right(value) => value
    }
    val adapter = new PolarisIcebergCatalogAdapter(config.polaris)
    try
      preparePlan(options, policy, adapter) match {
        case Left(message) =>
          Console.err.println(s"maintenance rewrite: $message")
          2
        case Right(plan) =>
          if (!options.confirm) {
            println(
              s"maintenance rewrite: dry-run ${plan.tableRef.qualified} sort=${options.sortColumn} " +
                s"snapshot=${plan.sourceSnapshotId.value} files=${plan.selectedDataFiles.size} " +
                s"targetFileSizeBytes=${plan.targetFileSizeBytes} " +
                s"rewriteByteBudget=${policy.rewriteByteBudget}"
            )
            println("maintenance rewrite: no changes made; re-run with --confirm to execute")
            0
          } else runConfirmed(plan, config, adapter, options)
      }
    finally adapter.close()
  }

  private def preparePlan(
      options: RewriteOptions,
      policy: OptimizationPolicy,
      adapter: PolarisIcebergCatalogAdapter
  ): Either[String, MaintenancePlan] =
    for {
      info <- adapter
        .loadTableInfo(options.table)
        .left
        .map(error =>
          s"loadTableInfo ${options.table.qualified}: ${error.operation}: ${error.detail}"
        )
      current <- adapter
        .loadCurrentSnapshot(info)
        .left
        .map(error => s"loadCurrentSnapshot: ${error.operation}: ${error.detail}")
        .flatMap(_.toRight(s"${options.table.qualified} has no current snapshot"))
      fieldId <- resolveSortField(info, options.sortColumn)
      _ <-
        if (current.membership.deleteFiles.nonEmpty)
          Left(
            s"limited rewrite refuses tables with ${current.membership.deleteFiles.size} delete file(s)"
          )
        else Right(())
      tableBytes = current.membership.dataFiles.map(_.sizeBytes).sum
      _ <-
        if (tableBytes <= policy.rewriteByteBudget) Right(())
        else
          Left(
            s"table data (${tableBytes} bytes) exceeds rewrite_byte_budget ${policy.rewriteByteBudget}"
          )
      estimatedSeconds =
        math.ceil(tableBytes.toDouble / CostModel.assumedRewriteBytesPerSecond.toDouble).toLong
      _ <-
        if (estimatedSeconds * 1000L <= policy.rewriteWallClockBudget.toMillis) Right(())
        else
          Left(
            s"estimated rewrite ${estimatedSeconds}s exceeds rewrite_wall_clock_budget " +
              s"${policy.rewriteWallClockBudget.toMillis / 1000}s"
          )
      _ <-
        if (alreadySortedBy(info, fieldId))
          Left(
            s"table's default sort order already starts with field ${fieldId.value}; " +
              "limited rewrite is not needed"
          )
        else Right(())
      planId = OptimizationPlanId(
        s"limited-${info.tableUuid.value}-${current.snapshot.snapshotId.value}-${fieldId.value}"
      )
      targetSize = options.targetFileSizeBytes.getOrElse(policy.targetFileSizeBytes)
      plan = MaintenancePlan.fromSnapshot(
        planId,
        info,
        current,
        fieldId,
        targetSize,
        RewriteMode.Sort
      )
      _ <- plan.validate.left.map(_.detail)
    } yield plan

  private def resolveSortField(info: TableInfo, column: String): Either[String, FieldId] = {
    val currentSchema = info.schemas.find(_.schemaId == info.currentSchemaId)
    val fields = currentSchema.map(_.fields).getOrElse(Vector.empty)
    val byName = fields.filter(_.name == column)
    byName match {
      case Vector(one) => Right(one.fieldId)
      case Vector() =>
        column.toIntOption.filter(_ > 0) match {
          case Some(id) if fields.exists(_.fieldId.value == id) => Right(FieldId(id))
          case _ =>
            Left(s"sort column '$column' is not in the current schema of ${info.ref.qualified}")
        }
      case _ => Left(s"sort column '$column' is ambiguous in ${info.ref.qualified}")
    }
  }

  private def alreadySortedBy(info: TableInfo, fieldId: FieldId): Boolean =
    info.sortOrders
      .find(_.sortOrderId == info.defaultSortOrderId)
      .exists(_.fields.headOption.exists(_.sourceId == fieldId))

  private def runConfirmed(
      plan: MaintenancePlan,
      config: SyncConfig,
      adapter: PolarisIcebergCatalogAdapter,
      options: RewriteOptions
  ): Int = {
    val settings = SparkMaintenanceSettings()
    var spark: org.apache.spark.sql.SparkSession = null
    try {
      spark = SparkMaintenanceSession.create(config.polaris, settings)
      val backend = new SparkMaintenanceBackend(spark, adapter, settings)
      backend.validate(plan).flatMap(validated => backend.rewrite(validated)) match {
        case Left(error) =>
          Console.err.println(s"maintenance rewrite: ${error.detail}")
          1
        case Right(result) =>
          printResult(plan, result, options)
          0
      }
    } catch {
      case NonFatal(error) =>
        Console.err.println(
          s"maintenance rewrite: ${Option(error.getMessage)
              .filter(_.nonEmpty)
              .getOrElse(error.getClass.getSimpleName)}"
        )
        1
    } finally {
      if (spark != null) spark.stop()
    }
  }

  private def printResult(
      plan: MaintenancePlan,
      result: MaintenanceResult,
      options: RewriteOptions
  ): Unit =
    println(
      s"maintenance rewrite: ${plan.tableRef.qualified} sort=${options.sortColumn} " +
        s"snapshot=${result.beforeSnapshotId.value}->${result.afterSnapshotId.value} " +
        s"files=${result.rewrittenFileCount} bytes=${result.rewrittenDataBytes} " +
        s"durationMillis=${result.durationMillis} beforeFiles=${result.beforeDataFileCount} " +
        s"afterFiles=${result.afterDataFileCount} beforeRows=${result.beforeRecordCount} " +
        s"afterRows=${result.afterRecordCount}"
    )

  val usage: String =
    """Usage: lakeindex maintenance rewrite --table <namespace.name> --sort-column <column>
      |                                  [--policy <yaml>] [--target-file-size-bytes N]
      |                                  [--confirm]
      |
      |  rewrite  Preview or execute a policy-bounded sort rewrite of one Iceberg table (manual
      |           confirmation required; never changes partition specs, field IDs or deletes data)
      |""".stripMargin
}
