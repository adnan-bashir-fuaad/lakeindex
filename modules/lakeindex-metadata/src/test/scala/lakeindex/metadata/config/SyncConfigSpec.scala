// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.config

import scala.concurrent.duration._

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.catalog.S3CredentialMode

final class SyncConfigSpec extends AnyFunSuite {

  private val baseEnv: Map[String, String] = Map(
    "POLARIS_ROOT_CLIENT_ID" -> "root",
    "POLARIS_ROOT_CLIENT_SECRET" -> "super-secret",
    "POLARIS_CATALOG" -> "lakeindex",
    "POSTGRES_USER" -> "lakeindex",
    "POSTGRES_PASSWORD" -> "pg-secret",
    "S3_HOST_ENDPOINT" -> "http://localhost:9000",
    "S3_REGION" -> "us-east-1"
  )

  private def env(overrides: Map[String, String] = Map.empty): String => Option[String] =
    (baseEnv ++ overrides).get

  test("a complete environment resolves with documented defaults") {
    val config = SyncConfig.fromEnv(env(), "polaris").toOption.get

    assert(config.catalogName == "polaris")
    assert(config.polaris.restUri == "http://localhost:8181/api/catalog")
    assert(config.polaris.warehouse == "lakeindex")
    assert(config.polaris.s3.credentialMode == S3CredentialMode.Vended)
    assert(config.postgres.database == "lakeindex")
    assert(config.postgres.port == 5432)
    assert(config.scan.parallelism == 4)
    assert(config.scan.perTableTimeout == 120.seconds)
    assert(config.scan.retryPolicy.maxAttempts == 3)
  }

  test("missing required keys are all reported together") {
    val result = SyncConfig.fromEnv(Map.empty, "polaris")

    assert(result.isLeft)
    val problems = result.swap.toOption.get.problems
    assert(problems.exists(_.contains("POLARIS_ROOT_CLIENT_ID")))
    assert(problems.exists(_.contains("POLARIS_ROOT_CLIENT_SECRET")))
    assert(problems.exists(_.contains("POLARIS_CATALOG")))
    assert(problems.exists(_.contains("POSTGRES_USER")))
    assert(problems.exists(_.contains("POSTGRES_PASSWORD")))
  }

  test("static S3 credentials require both keys") {
    val result = SyncConfig.fromEnv(
      env(Map("LAKEINDEX_S3_CREDENTIALS" -> "static")),
      "polaris"
    )

    assert(result.isLeft)
    assert(result.swap.toOption.get.problems.exists(_.contains("RUSTFS_ACCESS_KEY")))
  }

  test("static S3 credentials are accepted when present") {
    val config = SyncConfig
      .fromEnv(
        env(
          Map(
            "LAKEINDEX_S3_CREDENTIALS" -> "static",
            "RUSTFS_ACCESS_KEY" -> "key",
            "RUSTFS_SECRET_KEY" -> "secret"
          )
        ),
        "polaris"
      )
      .toOption
      .get

    assert(config.polaris.s3.credentialMode == S3CredentialMode.Static("key", "secret"))
  }

  test("index credentials resolve separately and are never printed") {
    val explicit = SyncConfig
      .fromEnv(
        env(
          Map(
            "LAKEINDEX_INDEX_S3_ACCESS_KEY" -> "index-access-value",
            "LAKEINDEX_INDEX_S3_SECRET_KEY" -> "index-secret-value",
            "LAKEINDEX_INDEX_PREFIX" -> "s3://lakeindex-indices/_lakeindex"
          )
        ),
        "polaris"
      )
      .toOption
      .get
    assert(explicit.index.credentials.contains(("index-access-value", "index-secret-value")))
    assert(explicit.index.prefix.contains("s3://lakeindex-indices/_lakeindex"))
    assert(!explicit.toString.contains("index-access-value"))
    assert(!explicit.toString.contains("index-secret-value"))

    // Local dev fallback: vended mode has no index keys, so the RustFS keys are used and the
    // local endpoint is filled in only for that fallback path.
    val fallback = SyncConfig
      .fromEnv(
        env(Map("RUSTFS_ACCESS_KEY" -> "rustfs-ak", "RUSTFS_SECRET_KEY" -> "rustfs-sk")),
        "polaris"
      )
      .toOption
      .get
    assert(fallback.index.credentials.contains(("rustfs-ak", "rustfs-sk")))

    val mismatch = SyncConfig.fromEnv(
      env(Map("LAKEINDEX_INDEX_S3_ACCESS_KEY" -> "only-access")),
      "polaris"
    )
    assert(mismatch.isLeft)
    assert(
      mismatch.swap.toOption.get.problems.exists(_.contains("LAKEINDEX_INDEX_S3_SECRET_KEY"))
    )
  }

  test("invalid numbers are reported, not silently replaced") {
    val result = SyncConfig.fromEnv(
      env(Map("POSTGRES_PORT" -> "not-a-port", "LAKEINDEX_SCAN_PARALLELISM" -> "0")),
      "polaris"
    )

    assert(result.isLeft)
    val problems = result.swap.toOption.get.problems
    assert(problems.exists(_.contains("POSTGRES_PORT")))
    assert(problems.exists(_.contains("LAKEINDEX_SCAN_PARALLELISM")))
  }

  test("an explicit REST URI overrides the URL-derived one") {
    val config = SyncConfig
      .fromEnv(
        env(Map("LAKEINDEX_POLARIS_REST_URI" -> "http://polaris:8181/api/catalog")),
        "polaris"
      )
      .toOption
      .get
    assert(config.polaris.restUri == "http://polaris:8181/api/catalog")
  }

  test("the database name can be overridden for tests without touching POSTGRES_DB") {
    val config = SyncConfig
      .fromEnv(env(Map("LAKEINDEX_PG_DATABASE" -> "lakeindex_itest")), "polaris")
      .toOption
      .get
    assert(config.postgres.database == "lakeindex_itest")
  }

  test("describe and toString never reveal secrets") {
    val config = SyncConfig
      .fromEnv(
        env(
          Map(
            "LAKEINDEX_S3_CREDENTIALS" -> "static",
            "RUSTFS_ACCESS_KEY" -> "rustfs-ak-value",
            "RUSTFS_SECRET_KEY" -> "rustfs-sk-value"
          )
        ),
        "polaris"
      )
      .toOption
      .get

    val rendered =
      SyncConfig.describe(config).map { case (key, value) => s"$key=$value" }.mkString(" ")
    val text = s"$config $rendered"

    assert(!text.contains("super-secret"))
    assert(!text.contains("pg-secret"))
    assert(!text.contains("rustfs-ak-value"))
    assert(!text.contains("rustfs-sk-value"))
    assert(rendered.contains("polaris.credential.secret=***"))
    assert(rendered.contains("postgres.password=***"))
  }
}
