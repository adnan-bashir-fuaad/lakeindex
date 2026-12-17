// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import org.scalatest.Tag
import org.scalatest.funsuite.AnyFunSuite

/** Build-wiring smoke test only. It is tagged Integration so `sbt test` / `sbt ci` must skip it and
  * `sbt itest` must run it.
  */
final class IntegrationTagWiringSpec extends AnyFunSuite {

  test(
    "integration-tagged tests are executable",
    Tag("lakeindex.tags.Integration")
  ) {
    assert(BuildInfo.version.nonEmpty)
  }
}
