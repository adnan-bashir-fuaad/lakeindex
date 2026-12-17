// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import scala.concurrent.duration._

import org.scalatest.funsuite.AnyFunSuite

final class BenchConfigSpec extends AnyFunSuite {

  test("the environment override shrinks the configured deadline") {
    val configured = BenchConfig(deadline = 27.minutes)
    val resolved = BenchConfig.applyEnvironmentOverrides(
      configured,
      Map(BenchConfig.DeadlineEnv -> "30s")
    )

    assert(resolved == Right(configured.copy(deadline = 30.seconds)))
  }

  test("the environment override never extends the configured deadline") {
    val configured = BenchConfig(deadline = 10.seconds)
    val resolved = BenchConfig.applyEnvironmentOverrides(
      configured,
      Map(BenchConfig.DeadlineEnv -> "27m")
    )

    assert(resolved == Right(configured))
  }

  test("a malformed environment deadline fails closed") {
    val resolved = BenchConfig.applyEnvironmentOverrides(
      BenchConfig(),
      Map(BenchConfig.DeadlineEnv -> "soon")
    )

    assert(resolved.left.exists(_.contains(BenchConfig.DeadlineEnv)))
  }

  test("missing, blank or non-positive environment values leave the deadline unchanged") {
    val configured = BenchConfig()
    assert(BenchConfig.applyEnvironmentOverrides(configured, Map.empty) == Right(configured))
    assert(
      BenchConfig.applyEnvironmentOverrides(
        configured,
        Map(BenchConfig.DeadlineEnv -> "   ")
      ) == Right(configured)
    )
    assert(
      BenchConfig
        .applyEnvironmentOverrides(
          configured,
          Map(BenchConfig.DeadlineEnv -> "0s")
        )
        .isLeft
    )
  }
}
