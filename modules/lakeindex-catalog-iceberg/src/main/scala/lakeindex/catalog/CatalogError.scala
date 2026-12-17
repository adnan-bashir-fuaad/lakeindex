// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.catalog

/** Expected catalog failures, typed so callers can decide between retry, replan and abort.
  *
  * Only read paths produce these; a write (commit) failure is never retried here. Unexpected
  * infrastructure exceptions are not modelled and remain exceptions at the IO boundary.
  */
sealed trait CatalogError extends Product with Serializable {

  /** Short operation label, e.g. `loadTable bench_base.lineitem`. Never contains credentials. */
  def operation: String

  /** Human-readable detail. Never contains credentials or query literals. */
  def detail: String

  /** True only for failures that a later read may plausibly succeed at. */
  def isRetryable: Boolean
}

object CatalogError {

  /** The table does not exist in the catalog (or its namespace does not). */
  final case class TableNotFound(operation: String, detail: String) extends CatalogError {
    override def isRetryable: Boolean = false
  }

  final case class NamespaceNotFound(operation: String, detail: String) extends CatalogError {
    override def isRetryable: Boolean = false
  }

  /** The catalog rejected the credentials or the principal lacks the privilege. */
  final case class Forbidden(operation: String, detail: String) extends CatalogError {
    override def isRetryable: Boolean = false
  }

  /** A request the catalog refused as invalid. Retrying cannot help. */
  final case class InvalidRequest(operation: String, detail: String) extends CatalogError {
    override def isRetryable: Boolean = false
  }

  /** Transient service failure (5xx, throttling, overload). Safe to retry because it is a read. */
  final case class TransientFailure(operation: String, detail: String) extends CatalogError {
    override def isRetryable: Boolean = true
  }

  /** Network, timeout or object-store connectivity failure. Reads may be retried. */
  final case class Unreachable(operation: String, detail: String) extends CatalogError {
    override def isRetryable: Boolean = true
  }

  /** The catalog answered, but the payload could not be interpreted safely. */
  final case class MalformedResponse(operation: String, detail: String) extends CatalogError {
    override def isRetryable: Boolean = false
  }

  /** The table changed identity (dropped and recreated) between two reads of one scan.
    *
    * Returning this instead of persisting would attribute files to the wrong table UUID. The next
    * sync starts from fresh metadata and scans the new table.
    */
  final case class StaleMetadata(operation: String, detail: String) extends CatalogError {
    override def isRetryable: Boolean = false
  }

  /** A manifest or metadata row the inventory cannot represent without losing meaning. */
  final case class Unsupported(operation: String, detail: String) extends CatalogError {
    override def isRetryable: Boolean = false
  }
}
