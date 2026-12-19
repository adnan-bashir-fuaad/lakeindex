// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.config

import scala.concurrent.duration._

import lakeindex.catalog.{
  IndexStorageSettings,
  PolarisSettings,
  RetryPolicy,
  S3CredentialMode,
  S3Settings
}

final case class PostgresSettings(
    host: String,
    port: Int,
    database: String,
    user: String,
    password: String,
    maxConnections: Int,
    connectTimeout: FiniteDuration,
    socketTimeout: FiniteDuration
) {
  def jdbcUrl: String = s"jdbc:postgresql://$host:$port/$database"

  /** Never let a log line or error report reveal the database password. */
  override def toString: String =
    s"PostgresSettings(host=$host, port=$port, database=$database, user=$user, " +
      s"password=***, maxConnections=$maxConnections, connectTimeout=$connectTimeout, " +
      s"socketTimeout=$socketTimeout)"
}

object PostgresSettings {

  /** Resolve only the operational-state database settings.
    *
    * The telemetry receiver needs PostgreSQL and nothing else; it must not require Polaris
    * credentials merely to persist query events.
    */
  def fromEnv(
      env: String => Option[String]
  ): Either[SyncConfig.ConfigurationError, PostgresSettings] = {
    val problems = Vector.newBuilder[String]

    def lookup(key: String): Option[String] =
      try Option(env(key)).flatten.map(_.trim).filter(_.nonEmpty)
      catch { case _: NoSuchElementException => None }

    def required(key: String): String =
      lookup(key).getOrElse {
        problems += s"$key is required"
        ""
      }

    def optional(key: String, default: String): String = lookup(key).getOrElse(default)

    def positiveInt(key: String, default: Int): Int =
      lookup(key) match {
        case None => default
        case Some(value) =>
          value.toIntOption match {
            case Some(parsed) if parsed > 0 => parsed
            case _ =>
              problems += s"$key must be a positive integer (was '$value')"
              default
          }
      }

    val host = optional("POSTGRES_HOST", "localhost")
    val port = positiveInt("POSTGRES_PORT", 5432)
    val database = optional("LAKEINDEX_PG_DATABASE", optional("POSTGRES_DB", "lakeindex"))
    val user = required("POSTGRES_USER")
    val password = required("POSTGRES_PASSWORD")
    val maxConnections = positiveInt("LAKEINDEX_PG_MAX_CONNECTIONS", 4)
    val connectTimeout = positiveInt("LAKEINDEX_PG_CONNECT_TIMEOUT_SECONDS", 5).seconds
    val socketTimeout = positiveInt("LAKEINDEX_PG_SOCKET_TIMEOUT_SECONDS", 60).seconds

    val collected = problems.result()
    if (collected.nonEmpty) Left(SyncConfig.ConfigurationError(collected))
    else
      Right(
        PostgresSettings(
          host = host,
          port = port,
          database = database,
          user = user,
          password = password,
          maxConnections = maxConnections,
          connectTimeout = connectTimeout,
          socketTimeout = socketTimeout
        )
      )
  }
}

final case class ScanSettings(
    parallelism: Int,
    perTableTimeout: FiniteDuration,
    retryPolicy: RetryPolicy
) {
  require(parallelism >= 1, "scan parallelism must be at least 1")
  require(perTableTimeout.toNanos > 0L, "per-table timeout must be positive")
}

final case class SyncConfig(
    catalogName: String,
    polaris: PolarisSettings,
    postgres: PostgresSettings,
    scan: ScanSettings,
    index: IndexStorageSettings = IndexStorageSettings(None, None, None)
) {
  override def toString: String =
    s"SyncConfig(catalogName=$catalogName, polaris=$polaris, postgres=$postgres, scan=$scan, index=$index)"
}

object SyncConfig {

  final case class ConfigurationError(problems: Vector[String]) {
    def render: String = problems.mkString("; ")
  }

  /** Resolve configuration from an explicit environment lookup so tests never touch the process
    * environment. Every problem is collected before returning, so a misconfiguration is fixed once.
    */
  def fromEnv(
      env: String => Option[String],
      catalogName: String
  ): Either[ConfigurationError, SyncConfig] = {
    val problems = Vector.newBuilder[String]

    // A caller may pass a Map directly: it returns null from `get`, but its `apply` throws on a
    // missing key. Both mean "unset" for configuration purposes.
    def lookup(key: String): Option[String] =
      try Option(env(key)).flatten
      catch { case _: NoSuchElementException => None }

    def required(key: String): String =
      lookup(key).map(_.trim).filter(_.nonEmpty).getOrElse {
        problems += s"$key is required"
        ""
      }

    def optional(key: String, default: String): String =
      lookup(key).map(_.trim).filter(_.nonEmpty).getOrElse(default)

    def positiveInt(key: String, default: Int): Int =
      optional(key, default.toString) match {
        case value if value.toIntOption.exists(_ > 0) => value.toInt
        case value =>
          problems += s"$key must be a positive integer (was '$value')"
          default
      }

    def positiveSeconds(key: String, default: Int): FiniteDuration =
      positiveInt(key, default).seconds

    val polarisUrl = optional("POLARIS_URL", "http://localhost:8181").stripSuffix("/")
    val polarisRestUri = lookup("LAKEINDEX_POLARIS_REST_URI")
      .map(_.trim)
      .filter(_.nonEmpty)
      .getOrElse(s"$polarisUrl/api/catalog")

    val credentialId = required("POLARIS_ROOT_CLIENT_ID")
    val credentialSecret = required("POLARIS_ROOT_CLIENT_SECRET")
    val warehouse = required("POLARIS_CATALOG")
    val realm = optional("POLARIS_REALM", "POLARIS")
    val scope = optional("POLARIS_SCOPE", "PRINCIPAL_ROLE:ALL")

    val credentialMode = optional("LAKEINDEX_S3_CREDENTIALS", "vended") match {
      case "vended" => S3CredentialMode.Vended
      case "static" =>
        S3CredentialMode.Static(
          required("RUSTFS_ACCESS_KEY"),
          required("RUSTFS_SECRET_KEY")
        )
      case other =>
        problems +=
          s"LAKEINDEX_S3_CREDENTIALS must be 'vended' or 'static' (was '$other')"
        S3CredentialMode.Vended
    }

    val s3 = S3Settings(
      endpoint = lookup("S3_HOST_ENDPOINT").map(_.trim).filter(_.nonEmpty),
      pathStyleAccess = optional("S3_PATH_STYLE_ACCESS", "true").toBooleanOption.getOrElse {
        problems += "S3_PATH_STYLE_ACCESS must be true or false"
        true
      },
      region = lookup("S3_REGION").map(_.trim).filter(_.nonEmpty),
      credentialMode = credentialMode
    )

    val connectTimeout = positiveSeconds("LAKEINDEX_POLARIS_CONNECT_TIMEOUT_SECONDS", 5)
    val socketTimeout = positiveSeconds("LAKEINDEX_POLARIS_SOCKET_TIMEOUT_SECONDS", 20)
    val callTimeout = positiveSeconds("LAKEINDEX_POLARIS_CALL_TIMEOUT_SECONDS", 60)

    val pgHost = optional("POSTGRES_HOST", "localhost")
    val pgPort = positiveInt("POSTGRES_PORT", 5432)
    val pgDatabase = optional("LAKEINDEX_PG_DATABASE", optional("POSTGRES_DB", "lakeindex"))
    val pgUser = required("POSTGRES_USER")
    val pgPassword = required("POSTGRES_PASSWORD")
    val pgMaxConnections = positiveInt("LAKEINDEX_PG_MAX_CONNECTIONS", 4)
    val pgConnectTimeout = positiveSeconds("LAKEINDEX_PG_CONNECT_TIMEOUT_SECONDS", 5)
    val pgSocketTimeout = positiveSeconds("LAKEINDEX_PG_SOCKET_TIMEOUT_SECONDS", 60)

    val scanParallelism = positiveInt("LAKEINDEX_SCAN_PARALLELISM", 4)
    val scanTimeout = positiveSeconds("LAKEINDEX_SCAN_TIMEOUT_SECONDS", 120)
    val scanAttempts = positiveInt("LAKEINDEX_SCAN_ATTEMPTS", 3)
    val scanBackoff = positiveInt("LAKEINDEX_SCAN_BACKOFF_MS", 200).millis
    val scanBackoffMax = positiveInt("LAKEINDEX_SCAN_BACKOFF_MAX_MS", 2000).millis
    if (scanBackoffMax < scanBackoff)
      problems += "LAKEINDEX_SCAN_BACKOFF_MAX_MS must be at least LAKEINDEX_SCAN_BACKOFF_MS"

    val indexPrefix = lookup("LAKEINDEX_INDEX_PREFIX").map(_.trim).filter(_.nonEmpty)
    val indexAccess = lookup("LAKEINDEX_INDEX_S3_ACCESS_KEY").map(_.trim).filter(_.nonEmpty)
    val indexSecret = lookup("LAKEINDEX_INDEX_S3_SECRET_KEY").map(_.trim).filter(_.nonEmpty)
    val (indexCredentials: Option[(String, String)], localRustFsFallback: Boolean) =
      (indexAccess, indexSecret) match {
        case (Some(access), Some(secret)) => (Some(access -> secret), false)
        case (Some(_), None) | (None, Some(_)) =>
          problems +=
            "LAKEINDEX_INDEX_S3_ACCESS_KEY and LAKEINDEX_INDEX_S3_SECRET_KEY must be set together"
          (None, false)
        case (None, None) =>
          credentialMode match {
            case S3CredentialMode.Static(access, secret) => (Some(access -> secret), false)
            case S3CredentialMode.Vended =>
              val fallback = for {
                access <- lookup("RUSTFS_ACCESS_KEY").map(_.trim).filter(_.nonEmpty)
                secret <- lookup("RUSTFS_SECRET_KEY").map(_.trim).filter(_.nonEmpty)
              } yield (access, secret)
              (fallback, fallback.isDefined)
          }
      }
    val indexEndpoint =
      s3.endpoint.orElse(if (localRustFsFallback) Some("http://localhost:9000") else None)

    val collected = problems.result()
    if (collected.nonEmpty) Left(ConfigurationError(collected))
    else
      Right(
        SyncConfig(
          catalogName = catalogName,
          polaris = PolarisSettings(
            restUri = polarisRestUri,
            warehouse = warehouse,
            credentialId = credentialId,
            credentialSecret = credentialSecret,
            scope = scope,
            realm = realm,
            s3 = s3,
            connectTimeout = connectTimeout,
            socketTimeout = socketTimeout,
            callTimeout = callTimeout
          ),
          postgres = PostgresSettings(
            host = pgHost,
            port = pgPort,
            database = pgDatabase,
            user = pgUser,
            password = pgPassword,
            maxConnections = pgMaxConnections,
            connectTimeout = pgConnectTimeout,
            socketTimeout = pgSocketTimeout
          ),
          scan = ScanSettings(
            parallelism = scanParallelism,
            perTableTimeout = scanTimeout,
            retryPolicy = RetryPolicy(
              maxAttempts = scanAttempts,
              initialBackoff = scanBackoff,
              maxBackoff = scanBackoffMax,
              multiplier = 2.0,
              jitterFraction = 0.2
            )
          ),
          index = IndexStorageSettings(
            prefix = indexPrefix,
            accessKeyId = indexCredentials.map(_._1),
            secretAccessKey = indexCredentials.map(_._2),
            endpoint = indexEndpoint
          )
        )
      )
  }

  /** Redacted view for `--show-config` and reports: secrets are never printed. */
  def describe(config: SyncConfig): Vector[(String, String)] =
    Vector(
      "catalog.name" -> config.catalogName,
      "polaris.rest.uri" -> config.polaris.restUri,
      "polaris.warehouse" -> config.polaris.warehouse,
      "polaris.credential.id" -> config.polaris.credentialId,
      "polaris.credential.secret" -> "***",
      "polaris.realm" -> config.polaris.realm,
      "s3.endpoint" -> config.polaris.s3.endpoint.getOrElse("(default chain)"),
      "s3.region" -> config.polaris.s3.region.getOrElse("(default)"),
      "s3.credential.mode" -> (config.polaris.s3.credentialMode match {
        case S3CredentialMode.Vended    => "vended"
        case _: S3CredentialMode.Static => "static"
      }),
      "postgres.url" -> s"jdbc:postgresql://${config.postgres.host}:${config.postgres.port}/${config.postgres.database}",
      "postgres.user" -> config.postgres.user,
      "postgres.password" -> "***",
      "scan.parallelism" -> config.scan.parallelism.toString,
      "scan.per-table-timeout" -> config.scan.perTableTimeout.toString,
      "index.prefix" -> config.index.prefix.getOrElse("(derived per table)"),
      "index.s3.credentials" -> (if (config.index.credentials.isDefined) "configured"
                                 else "missing")
    )
}
