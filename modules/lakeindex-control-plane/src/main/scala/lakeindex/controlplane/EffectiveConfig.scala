// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

/** One resolved configuration entry, including where its value came from. */
final case class ConfigEntry(key: String, value: String, source: String)

/** Effective configuration for the Phase 0a launcher.
  *
  * Resolution takes an explicit environment lookup so tests never depend on the process environment
  * and future configuration sources can be composed without changing rendering. Only known,
  * non-secret keys are ever printed.
  */
object EffectiveConfig {

  private final case class Definition(key: String, envVar: String, default: String)

  // Only non-secret keys are ever rendered. Credentials, tokens and passwords are deliberately
  // absent: use `SyncConfig.describe` for the redacted view of everything a sync needs.
  private val definitions = List(
    Definition("catalog", "LAKEINDEX_CATALOG", "unset"),
    Definition("namespace", "LAKEINDEX_NAMESPACE", "unset"),
    Definition("polaris.url", "POLARIS_URL", "http://localhost:8181"),
    Definition("polaris.warehouse", "POLARIS_CATALOG", "unset"),
    Definition("polaris.realm", "POLARIS_REALM", "POLARIS"),
    Definition("s3.endpoint", "S3_HOST_ENDPOINT", "unset"),
    Definition("s3.credential.mode", "LAKEINDEX_S3_CREDENTIALS", "vended"),
    Definition("postgres.host", "POSTGRES_HOST", "localhost"),
    Definition("postgres.port", "POSTGRES_PORT", "5432"),
    Definition("postgres.database", "POSTGRES_DB", "unset"),
    Definition("scan.parallelism", "LAKEINDEX_SCAN_PARALLELISM", "4"),
    Definition("telemetry.host", "LAKEINDEX_TELEMETRY_HOST", "0.0.0.0"),
    Definition("telemetry.port", "LAKEINDEX_TELEMETRY_PORT", "8091"),
    Definition("telemetry.path", "LAKEINDEX_TELEMETRY_PATH", "/api/events"),
    Definition("telemetry.retention.days", "LAKEINDEX_TELEMETRY_RETENTION_DAYS", "30"),
    Definition("telemetry.queue.capacity", "LAKEINDEX_TELEMETRY_QUEUE_CAPACITY", "10000"),
    Definition("log.level", "LAKEINDEX_LOG_LEVEL", "info")
  )

  def resolve(env: String => Option[String]): List[ConfigEntry] =
    definitions.map { definition =>
      env(definition.envVar).filter(_.nonEmpty) match {
        case Some(value) => ConfigEntry(definition.key, value, "env")
        case None        => ConfigEntry(definition.key, definition.default, "default")
      }
    }

  def render(entries: List[ConfigEntry]): String = {
    val width = entries.map(_.key.length).maxOption.getOrElse(0)
    entries
      .map { entry =>
        val padding = " " * (width - entry.key.length)
        s"  ${entry.key}$padding = ${entry.value}  (${entry.source})"
      }
      .mkString("\n")
  }
}
