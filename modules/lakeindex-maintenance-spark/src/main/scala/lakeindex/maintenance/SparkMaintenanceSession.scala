// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.maintenance

import java.nio.file.{Files, Paths}

import org.apache.spark.sql.SparkSession

import lakeindex.catalog.PolarisSettings

/** Builds the host-side Spark session used for Iceberg maintenance.
  *
  * The session is configured for the Polaris REST catalog, `local[4]`, the UI off, a small shuffle
  * partition count and the internal SSD scratch directory. It never starts a cluster and never runs
  * concurrently with the paired Trino query phase (ARCHITECTURE §11.1).
  */
object SparkMaintenanceSession {

  /** Apply the profile to an existing builder, so callers can add test-only settings. */
  def configure(
      builder: SparkSession.Builder,
      polaris: PolarisSettings,
      settings: SparkMaintenanceSettings
  ): SparkSession.Builder = {
    val configured = settings.sparkConfiguration(polaris).toVector.sortBy(_._1).foldLeft(builder) {
      case (current, (key, value)) => current.config(key, value)
    }
    settings.localDir.foreach(path => Files.createDirectories(Paths.get(path)))
    configured
  }

  /** Create or reuse the process-wide session. Call once per maintenance JVM. */
  def create(polaris: PolarisSettings, settings: SparkMaintenanceSettings): SparkSession =
    configure(SparkSession.builder(), polaris, settings).getOrCreate()
}
