// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.maintenance

import scala.collection.mutable.ListBuffer
import scala.util.control.NonFatal

/** Cooperative cancellation signal shared by the deadline runner and the rewrite backend.
  *
  * Cancellation is advisory: the Spark backend reacts by cancelling Spark jobs, never by
  * interrupting a thread. A commit already in flight is allowed to finish because Iceberg commits
  * atomically and leaves the table on either the old or the new complete snapshot.
  */
final class CancellationToken {

  private val lock = new Object
  private var cancelledFlag = false
  private var cancelReason: Option[String] = None
  private val listeners = ListBuffer.empty[() => Unit]

  /** Mark the operation cancelled. Returns false when it was already cancelled. */
  def cancel(reason: String): Boolean = {
    val (changed, pending) = lock.synchronized {
      if (cancelledFlag) (false, List.empty)
      else {
        cancelledFlag = true
        cancelReason = Some(reason)
        val snapshot = listeners.toList
        listeners.clear()
        (true, snapshot)
      }
    }
    pending.foreach(run)
    changed
  }

  /** Register a callback. A callback registered after cancellation runs immediately. */
  def onCancel(listener: () => Unit): Unit = {
    val runNow = lock.synchronized {
      if (cancelledFlag) true
      else {
        listeners += listener
        false
      }
    }
    if (runNow) run(listener)
  }

  def isCancelled: Boolean = lock.synchronized(cancelledFlag)

  def reason: Option[String] = lock.synchronized(cancelReason)

  /** Abort at a safe point. Callers translate [[RewriteCancelled]] into their typed error. */
  def checkpoint(operation: String): Unit =
    if (isCancelled)
      throw new RewriteCancelled(reason.getOrElse(s"cancelled before $operation"))

  private def run(listener: () => Unit): Unit =
    try listener()
    catch { case NonFatal(_) => () }
}

/** Internal control-flow exception. Never escapes [[SparkMaintenanceBackend.rewrite]]. */
final class RewriteCancelled(val reason: String)
    extends RuntimeException(s"rewrite cancelled: $reason")

object CancellationToken {
  def apply(): CancellationToken = new CancellationToken
}
