// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.jdbc

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.sql.{Connection, SQLException, Statement}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.maintenance.CancellationToken
import lakeindex.model.Clock

final class TrinoJdbcExecutorSpec extends AnyFunSuite {

  private def proxy[T](interface: Class[T])(handler: (Method, Array[AnyRef]) => Any): T = {
    val invocationHandler = new InvocationHandler {
      override def invoke(proxyObject: Any, method: Method, args: Array[AnyRef]): AnyRef =
        handler(method, Option(args).getOrElse(Array.empty)).asInstanceOf[AnyRef]
    }
    Proxy
      .newProxyInstance(interface.getClassLoader, Array(interface), invocationHandler)
      .asInstanceOf[T]
  }

  private def connection(
      createStatement: () => Statement,
      created: AtomicInteger
  ): Connection =
    proxy(classOf[Connection]) { (method, _) =>
      method.getName match {
        case "createStatement" =>
          created.incrementAndGet()
          createStatement()
        case "close"    => null
        case "toString" => "FakeConnection"
        case other      => throw new UnsupportedOperationException(other)
      }
    }

  test("cancelling the token cancels the active statement and stops the query") {
    val started = new CountDownLatch(1)
    val cancelled = new CountDownLatch(1)
    val cancelCalls = new AtomicInteger(0)
    val created = new AtomicInteger(0)
    val statement = proxy(classOf[Statement]) { (method, _) =>
      method.getName match {
        case "setQueryTimeout" => null
        case "executeQuery" =>
          started.countDown()
          if (!cancelled.await(5, TimeUnit.SECONDS))
            throw new SQLException("the statement cancel was not delivered")
          throw new SQLException("query cancelled")
        case "cancel" =>
          cancelCalls.incrementAndGet()
          cancelled.countDown()
          null
        case "close"    => null
        case "toString" => "FakeStatement"
        case other      => throw new UnsupportedOperationException(other)
      }
    }
    val token = CancellationToken()
    val executor = new TrinoJdbcExecutor(
      connection(() => statement, created),
      Clock.system,
      queryTimeoutSeconds = 600,
      cancellation = Some(token)
    )
    val failure = new AtomicReference[Throwable](null)
    val worker = new Thread(
      new Runnable {
        override def run(): Unit =
          try {
            executor.execute("select 1")
            ()
          } catch { case error: Throwable => failure.set(error) }
      },
      "trino-executor-cancel-test"
    )
    worker.start()

    assert(started.await(5, TimeUnit.SECONDS), "executeQuery did not start")
    assert(token.cancel("hard deadline reached"))
    worker.join(5000)

    assert(!worker.isAlive, "the executor did not return after the statement was cancelled")
    assert(cancelCalls.get() == 1, "the active statement was not cancelled exactly once")
    assert(failure.get().isInstanceOf[SQLException])

    val refusal = intercept[QueryCancelled](executor.execute("select 2"))
    assert(refusal.getMessage.contains("hard deadline reached"))
    assert(created.get() == 1, "a new statement was created after cancellation")
  }

  test("a pre-cancelled token refuses a query without creating a statement") {
    val created = new AtomicInteger(0)
    val token = CancellationToken()
    token.cancel("deadline reached")
    val executor = new TrinoJdbcExecutor(
      connection(() => fail("createStatement must not be called"), created),
      Clock.system,
      cancellation = Some(token)
    )

    intercept[QueryCancelled](executor.execute("select 1"))
    assert(created.get() == 0)
  }
}
