// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import lakeindex.catalog.{CatalogAdapter, PolarisIcebergCatalogAdapter}
import lakeindex.metadata.config.SyncConfig
import lakeindex.metadata.persistence.{BoundedConnectionPool, InventoryDao, Migrations}
import lakeindex.metadata.scan.{InventoryScanner, ScanReport}

/** `lakeindex sync --catalog <profile> --namespace <name>`.
  *
  * Reads Iceberg metadata through the catalog adapter and persists the inventory. It never mutates
  * a table: no commits, rewrites or deletes. Exit codes: 0 all tables synced, 1 at least one table
  * failed, 2 configuration or argument error.
  */
object SyncCommand {

  private val supportedProfiles = Set("polaris")

  final case class Options(catalog: String, namespace: String)

  def parse(args: List[String]): Either[String, Options] = {
    def loop(
        remaining: List[String],
        catalog: Option[String],
        namespace: Option[String]
    ): Either[String, Options] =
      remaining match {
        case Nil =>
          namespace match {
            case None => Left("sync requires --namespace <name>")
            case Some(name) =>
              catalog match {
                case Some(profile) if supportedProfiles.contains(profile) =>
                  Right(Options(profile, name))
                case Some(profile) =>
                  Left(
                    s"unknown catalog profile '$profile' (supported: ${supportedProfiles.toVector.sorted.mkString(", ")})"
                  )
                case None => Right(Options("polaris", name))
              }
          }
        case "--catalog" :: value :: tail   => loop(tail, Some(value), namespace)
        case "--namespace" :: value :: tail => loop(tail, catalog, Some(value))
        case "--catalog" :: Nil             => Left("--catalog needs a value")
        case "--namespace" :: Nil           => Left("--namespace needs a value")
        case other :: _                     => Left(s"unexpected argument '$other'")
      }

    loop(args, None, None)
  }

  /** Run a sync and return its report, or a message describing a configuration/persistence error.
    */
  def run(options: Options, env: String => Option[String]): Either[String, ScanReport] =
    SyncConfig.fromEnv(env, options.catalog) match {
      case Left(error) => Left(s"configuration error: ${error.render}")
      case Right(config) =>
        val pool = new BoundedConnectionPool(config.postgres)
        try {
          Migrations.apply(pool) match {
            case Left(error) =>
              Left(s"migration failed: ${error.detail}")
            case Right(_) =>
              val adapter: CatalogAdapter = new PolarisIcebergCatalogAdapter(config.polaris)
              try {
                val dao = new InventoryDao(pool)
                val scanner = new InventoryScanner(adapter, dao, config)
                Right(scanner.syncNamespace(options.namespace))
              } finally adapter.close()
          }
        } finally pool.close()
    }

  def execute(args: List[String], env: String => Option[String]): Int =
    parse(args) match {
      case Left(message) =>
        Console.err.println(s"sync: $message")
        Console.err.println(usage)
        2
      case Right(options) =>
        run(options, env) match {
          case Left(message) =>
            Console.err.println(s"sync: $message")
            2
          case Right(report) =>
            println(report.summaryLine)
            println(report.render)
            if (report.failed) {
              Console.err.println(
                s"sync: ${report.failedCount} table(s) failed; other tables were still persisted"
              )
              1
            } else 0
        }
    }

  val usage: String =
    """Usage: lakeindex sync --catalog <profile> --namespace <name>
      |
      |  --catalog    catalog adapter profile (supported: polaris; default polaris)
      |  --namespace  Iceberg namespace to inventory, e.g. bench_base
      |""".stripMargin
}
