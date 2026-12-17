// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.maintenance

import org.scalatest.funsuite.AnyFunSuite

final class CancellationTokenSpec extends AnyFunSuite {

  test("a fresh token is not cancelled and checkpoints do not throw") {
    val token = CancellationToken()
    assert(!token.isCancelled)
    assert(token.reason.isEmpty)
    token.checkpoint("test")
  }

  test("cancel records the first reason and reports whether it changed state") {
    val token = CancellationToken()
    assert(token.cancel("deadline reached"))
    assert(token.isCancelled)
    assert(token.reason.contains("deadline reached"))
    assert(!token.cancel("second request"))
    assert(token.reason.contains("deadline reached"))
  }

  test("listeners registered before cancellation run exactly once") {
    val token = CancellationToken()
    var calls = 0
    token.onCancel(() => calls += 1)
    assert(calls == 0)
    token.cancel("stop")
    token.cancel("stop again")
    assert(calls == 1)
  }

  test("a listener registered after cancellation runs immediately") {
    val token = CancellationToken()
    token.cancel("stop")
    var calls = 0
    token.onCancel(() => calls += 1)
    assert(calls == 1)
  }

  test("a failing listener does not block the remaining listeners") {
    val token = CancellationToken()
    var ran = false
    token.onCancel(() => throw new IllegalStateException("listener failed"))
    token.onCancel(() => ran = true)
    token.cancel("stop")
    assert(ran)
  }

  test("a checkpoint after cancellation throws RewriteCancelled") {
    val token = CancellationToken()
    token.cancel("deadline reached")
    val error = intercept[RewriteCancelled](token.checkpoint("commit"))
    assert(error.reason == "deadline reached")
  }
}
