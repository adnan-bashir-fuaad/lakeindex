// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.maintenance

import scala.concurrent.duration._

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.catalog.{PolarisSettings, S3CredentialMode, S3Settings}

final class SparkMaintenanceSettingsSpec extends AnyFunSuite {

  private def polaris(mode: S3CredentialMode): PolarisSettings =
    PolarisSettings(
      restUri = "http://localhost:8181/api/catalog",
      warehouse = "lakeindex",
      credentialId = "root",
      credentialSecret = "super-secret",
      scope = "PRINCIPAL_ROLE:ALL",
      realm = "POLARIS",
      s3 = S3Settings(
        endpoint = Some("http://localhost:9000"),
        pathStyleAccess = true,
        region = Some("us-east-1"),
        credentialMode = mode
      ),
      connectTimeout = 5.seconds,
      socketTimeout = 20.seconds,
      callTimeout = 60.seconds
    )

  test("the laptop profile is local[4] with the UI off, 8 shuffle partitions and a scratch dir") {
    val configuration =
      SparkMaintenanceSettings().sparkConfiguration(polaris(S3CredentialMode.Vended))
    assert(configuration("spark.master") == "local[4]")
    assert(configuration("spark.driver.memory") == "3g")
    assert(configuration("spark.ui.enabled") == "false")
    assert(configuration("spark.sql.shuffle.partitions") == "8")
    assert(configuration("spark.local.dir") == "/tmp/lakeindex-spark")
  }

  test("the Polaris REST catalog is configured with vended credentials") {
    val configuration =
      SparkMaintenanceSettings().sparkConfiguration(polaris(S3CredentialMode.Vended))
    assert(
      configuration("spark.sql.catalog.lakeindex") == "org.apache.iceberg.spark.SparkCatalog"
    )
    assert(configuration("spark.sql.catalog.lakeindex.type") == "rest")
    assert(
      configuration("spark.sql.catalog.lakeindex.uri") ==
        "http://localhost:8181/api/catalog"
    )
    assert(configuration("spark.sql.catalog.lakeindex.warehouse") == "lakeindex")
    assert(configuration("spark.sql.catalog.lakeindex.scope") == "PRINCIPAL_ROLE:ALL")
    assert(configuration("spark.sql.catalog.lakeindex.header.Polaris-Realm") == "POLARIS")
    assert(
      configuration("spark.sql.catalog.lakeindex.header.X-Iceberg-Access-Delegation") ==
        "vended-credentials"
    )
    assert(
      configuration("spark.sql.catalog.lakeindex.io-impl") ==
        "org.apache.iceberg.aws.s3.S3FileIO"
    )
    assert(configuration("spark.sql.catalog.lakeindex.s3.path-style-access") == "true")
    assert(!configuration.contains("spark.sql.catalog.lakeindex.s3.access-key-id"))
  }

  test("static credentials are injected only in static mode") {
    val configuration = SparkMaintenanceSettings().sparkConfiguration(
      polaris(S3CredentialMode.Static("access", "secret"))
    )
    assert(configuration("spark.sql.catalog.lakeindex.s3.access-key-id") == "access")
    assert(configuration("spark.sql.catalog.lakeindex.s3.secret-access-key") == "secret")
  }

  test("the settings description never contains the catalog secret") {
    val settings = SparkMaintenanceSettings()
    val rendered = settings.toString + polaris(S3CredentialMode.Vended).toString
    assert(!rendered.contains("super-secret"))
  }

  test("rewrite modes round-trip and reject unknown values") {
    assert(RewriteMode.fromString("sort") == Right(RewriteMode.Sort))
    assert(RewriteMode.fromString("bin-pack") == Right(RewriteMode.BinPack))
    assert(RewriteMode.fromString("binpack") == Right(RewriteMode.BinPack))
    assert(RewriteMode.fromString("z-order").isLeft)
  }
}
