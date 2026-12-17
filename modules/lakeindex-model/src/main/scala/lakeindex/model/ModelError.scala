// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.model

/** Expected, typed model failures.
  *
  * Unexpected infrastructure exceptions are deliberately not modelled here; they remain exceptions
  * at the IO boundary.
  */
sealed trait ModelError extends Product with Serializable

object ModelError {

  /** A string that should parse as an identifier does not. */
  final case class InvalidIdentifier(kind: String, value: String) extends ModelError

  /** A required field is absent or empty. */
  final case class MissingField(field: String) extends ModelError

  /** A field is present but violates a documented constraint. */
  final case class InvalidValue(field: String, reason: String) extends ModelError

  /** Two fields of one record contradict each other. */
  final case class InconsistentRecord(record: String, reason: String) extends ModelError
}
