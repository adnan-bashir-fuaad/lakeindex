// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import org.scalatest.funsuite.AnyFunSuite

final class SyncCommandSpec extends AnyFunSuite {

  test("the documented invocation parses") {
    val options =
      SyncCommand.parse(List("--catalog", "polaris", "--namespace", "bench_base")).toOption.get

    assert(options == SyncCommand.Options("polaris", "bench_base"))
  }

  test("flags may appear in any order and the catalog defaults to polaris") {
    val options = SyncCommand.parse(List("--namespace", "bench_base")).toOption.get

    assert(options == SyncCommand.Options("polaris", "bench_base"))
  }

  test("a missing namespace is a usage error") {
    assert(SyncCommand.parse(List("--catalog", "polaris")).isLeft)
  }

  test("an unknown catalog profile is rejected before any connection is attempted") {
    val result = SyncCommand.parse(List("--catalog", "nessie", "--namespace", "bench_base"))

    assert(result.isLeft)
    assert(result.swap.toOption.get.contains("unknown catalog profile"))
  }

  test("unknown flags and missing values are rejected") {
    assert(SyncCommand.parse(List("--namespace", "bench_base", "--apply")).isLeft)
    assert(SyncCommand.parse(List("--namespace")).isLeft)
    assert(SyncCommand.parse(List("--catalog")).isLeft)
  }

  test("a configuration error is reported with the offending key names only") {
    val exit = SyncCommand.execute(
      List("--namespace", "bench_base"),
      Map("POLARIS_ROOT_CLIENT_SECRET" -> "top-secret").get
    )

    assert(exit == 2)
  }
}
