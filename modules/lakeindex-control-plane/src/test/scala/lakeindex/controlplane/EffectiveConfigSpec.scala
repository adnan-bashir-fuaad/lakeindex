// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import org.scalatest.funsuite.AnyFunSuite

final class EffectiveConfigSpec extends AnyFunSuite {

  private val expectedKeys = List(
    "catalog",
    "namespace",
    "polaris.url",
    "polaris.warehouse",
    "polaris.realm",
    "s3.endpoint",
    "s3.credential.mode",
    "postgres.host",
    "postgres.port",
    "postgres.database",
    "scan.parallelism",
    "telemetry.host",
    "telemetry.port",
    "telemetry.path",
    "telemetry.retention.days",
    "telemetry.queue.capacity",
    "log.level"
  )

  test("defaults are reported with source 'default'") {
    val entries = EffectiveConfig.resolve(_ => None)

    assert(entries.map(_.key) == expectedKeys)
    assert(entries.forall(_.source == "default"))
  }

  test("environment values override defaults and are marked as env") {
    val env = Map(
      "LAKEINDEX_CATALOG" -> "polaris",
      "LAKEINDEX_NAMESPACE" -> "bench_base"
    )

    val entries = EffectiveConfig.resolve(env.get)

    assert(entries.find(_.key == "catalog").contains(ConfigEntry("catalog", "polaris", "env")))
    assert(
      entries.find(_.key == "namespace").contains(ConfigEntry("namespace", "bench_base", "env"))
    )
    assert(entries.find(_.key == "log.level").contains(ConfigEntry("log.level", "info", "default")))
  }

  test("empty environment values fall back to defaults") {
    val entries = EffectiveConfig.resolve(Map("LAKEINDEX_CATALOG" -> "").get)

    assert(entries.find(_.key == "catalog").contains(ConfigEntry("catalog", "unset", "default")))
  }

  test("rendering is deterministic and includes the value source") {
    val rendered = EffectiveConfig.render(EffectiveConfig.resolve(_ => None))

    assert(
      rendered ==
        """  catalog                  = unset  (default)
          |  namespace                = unset  (default)
          |  polaris.url              = http://localhost:8181  (default)
          |  polaris.warehouse        = unset  (default)
          |  polaris.realm            = POLARIS  (default)
          |  s3.endpoint              = unset  (default)
          |  s3.credential.mode       = vended  (default)
          |  postgres.host            = localhost  (default)
          |  postgres.port            = 5432  (default)
          |  postgres.database        = unset  (default)
          |  scan.parallelism         = 4  (default)
          |  telemetry.host           = 0.0.0.0  (default)
          |  telemetry.port           = 8091  (default)
          |  telemetry.path           = /api/events  (default)
          |  telemetry.retention.days = 30  (default)
          |  telemetry.queue.capacity = 10000  (default)
          |  log.level                = info  (default)""".stripMargin
    )
  }

  test("credentials are never part of the effective-config view") {
    val entries = EffectiveConfig.resolve(_ => Some("should-not-appear"))
    val rendered = EffectiveConfig.render(entries)

    assert(!rendered.toLowerCase.contains("password"))
    assert(!rendered.toLowerCase.contains("secret"))
    assert(!rendered.toLowerCase.contains("token"))
  }
}
