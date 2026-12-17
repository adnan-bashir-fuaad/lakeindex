// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.maintenance

import lakeindex.catalog.{PolarisSettings, S3CredentialMode}

/** Spark profile for host-side maintenance on the 24 GiB laptop (ARCHITECTURE §11.1).
  *
  * The heap is a JVM setting. `spark.driver.memory` cannot change the heap of a `local[N]` process
  * that is already running, so the launcher and the forked test JVM pass `-Xmx3g`.
  */
final case class SparkMaintenanceSettings(
    catalogName: String = "lakeindex",
    master: String = "local[4]",
    driverMemory: String = "3g",
    shufflePartitions: Int = 8,
    uiEnabled: Boolean = false,
    localDir: Option[String] = Some("/tmp/lakeindex-spark"),
    maxConcurrentFileGroupRewrites: Int = 4
) {
  require(catalogName.nonEmpty, "Spark catalog name must be non-empty")
  require(master.nonEmpty, "Spark master must be non-empty")
  require(driverMemory.nonEmpty, "Spark driver memory must be non-empty")
  require(shufflePartitions >= 1, "shuffle partitions must be at least 1")
  require(maxConcurrentFileGroupRewrites >= 1, "concurrent file group rewrites must be at least 1")

  /** Catalog and runtime properties. Contains the Polaris credential: never log this map. */
  def sparkConfiguration(polaris: PolarisSettings): Map[String, String] = {
    val catalogPrefix = s"spark.sql.catalog.$catalogName"
    val s3Properties = polaris.s3.credentialMode match {
      case S3CredentialMode.Vended => Map.empty[String, String]
      case S3CredentialMode.Static(accessKeyId, secretAccessKey) =>
        Map(
          s"$catalogPrefix.s3.access-key-id" -> accessKeyId,
          s"$catalogPrefix.s3.secret-access-key" -> secretAccessKey
        )
    }

    val base = Map(
      "spark.master" -> master,
      "spark.app.name" -> "lakeindex-maintenance",
      // Advisory in local mode; the real heap comes from the launching JVM (-Xmx3g).
      "spark.driver.memory" -> driverMemory,
      "spark.ui.enabled" -> uiEnabled.toString,
      "spark.sql.shuffle.partitions" -> shufflePartitions.toString,
      "spark.sql.session.timeZone" -> "UTC",
      "spark.sql.adaptive.enabled" -> "false",
      s"$catalogPrefix" -> "org.apache.iceberg.spark.SparkCatalog",
      s"$catalogPrefix.type" -> "rest",
      s"$catalogPrefix.uri" -> polaris.restUri,
      s"$catalogPrefix.warehouse" -> polaris.warehouse,
      s"$catalogPrefix.credential" ->
        s"${polaris.credentialId}:${polaris.credentialSecret}",
      s"$catalogPrefix.scope" -> polaris.scope,
      s"$catalogPrefix.header.Polaris-Realm" -> polaris.realm,
      s"$catalogPrefix.header.X-Iceberg-Access-Delegation" -> "vended-credentials",
      s"$catalogPrefix.io-impl" -> "org.apache.iceberg.aws.s3.S3FileIO",
      s"$catalogPrefix.s3.path-style-access" -> polaris.s3.pathStyleAccess.toString
    )

    val endpoint = polaris.s3.endpoint.map(value => s"$catalogPrefix.s3.endpoint" -> value)
    val region = polaris.s3.region.map(value => s"$catalogPrefix.client.region" -> value)
    val local = localDir.map(value => "spark.local.dir" -> value)

    base ++ endpoint ++ region ++ local ++ s3Properties
  }

  /** Redacted view. The Spark configuration map holds the catalog credential. */
  override def toString: String =
    s"SparkMaintenanceSettings(catalogName=$catalogName, master=$master, " +
      s"driverMemory=$driverMemory, shufflePartitions=$shufflePartitions, " +
      s"uiEnabled=$uiEnabled, localDir=$localDir, " +
      s"maxConcurrentFileGroupRewrites=$maxConcurrentFileGroupRewrites)"
}
