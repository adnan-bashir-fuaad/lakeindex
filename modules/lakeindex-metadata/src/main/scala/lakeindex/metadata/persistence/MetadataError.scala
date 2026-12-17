// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.persistence

import scala.concurrent.duration.FiniteDuration

/** Expected persistence failures.
  *
  * Writes are never retried: a failed transaction leaves the previous state intact, and the next
  * scan re-reads from the catalog. Infrastructure exceptions outside this ADT still propagate.
  */
sealed trait MetadataError extends Product with Serializable {
  def detail: String
}

object MetadataError {

  /** A SQL migration could not be applied, or a previously applied one changed. */
  final case class MigrationFailed(version: Option[Int], detail: String) extends MetadataError

  /** A statement or transaction failed. */
  final case class PersistenceFailed(operation: String, detail: String) extends MetadataError {
    override def toString: String = s"PersistenceFailed($operation, $detail)"
  }

  /** The connection pool could not lend a connection before the timeout. */
  final case class PoolExhausted(operation: String, timeout: FiniteDuration) extends MetadataError {
    override def detail: String =
      s"no database connection available for $operation within $timeout"
  }
}
