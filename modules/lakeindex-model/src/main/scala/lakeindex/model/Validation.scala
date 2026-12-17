// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.model

/** Small validation helpers shared by the record types. */
private[model] object Validation {

  def nonEmpty(field: String, value: String): Either[ModelError, Unit] =
    if (value.nonEmpty) Right(()) else Left(ModelError.MissingField(field))

  def nonNegative(field: String, value: Long): Either[ModelError, Unit] =
    if (value >= 0) Right(())
    else Left(ModelError.InvalidValue(field, s"must be >= 0 but was $value"))

  def nonNegativeInt(field: String, value: Int): Either[ModelError, Unit] =
    nonNegative(field, value.toLong)

  def atMost(field: String, value: Long, bound: Long): Either[ModelError, Unit] =
    if (value <= bound) Right(())
    else Left(ModelError.InvalidValue(field, s"must be <= $bound but was $value"))
}
