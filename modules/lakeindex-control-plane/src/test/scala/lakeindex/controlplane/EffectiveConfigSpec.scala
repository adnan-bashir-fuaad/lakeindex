package lakeindex.controlplane

import org.scalatest.funsuite.AnyFunSuite

final class EffectiveConfigSpec extends AnyFunSuite {

  test("defaults are reported with source 'default'") {
    val entries = EffectiveConfig.resolve(_ => None)

    assert(entries.map(_.key) == List("catalog", "namespace", "log.level"))
    assert(entries.forall(_.source == "default"))
    assert(entries.map(_.value) == List("unset", "unset", "info"))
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
        """  catalog   = unset  (default)
          |  namespace = unset  (default)
          |  log.level = info  (default)""".stripMargin
    )
  }
}
