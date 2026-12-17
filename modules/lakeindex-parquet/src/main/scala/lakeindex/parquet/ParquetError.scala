// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import lakeindex.model.DataFileId

/** Expected failures from physical Parquet inspection.
  *
  * Unexpected infrastructure exceptions are converted at the IO boundary; callers never see an
  * untyped exception for a malformed file. `detail` never contains file contents or credentials.
  */
sealed trait ParquetError extends Product with Serializable {

  def fileId: DataFileId

  /** Short operation label, e.g. `read footer`. */
  def operation: String

  /** Human-readable, non-sensitive detail. */
  def detail: String
}

object ParquetError {

  /** The object is too short or does not carry the Parquet magic bytes. */
  final case class NotParquetFile(fileId: DataFileId, detail: String) extends ParquetError {
    override def operation: String = "open"
  }

  /** Framing, Thrift metadata or schema could not be interpreted without guessing. */
  final case class CorruptFooter(fileId: DataFileId, detail: String) extends ParquetError {
    override def operation: String = "read footer"
  }

  /** The file uses a feature this inspector deliberately does not guess about. */
  final case class Unsupported(fileId: DataFileId, detail: String) extends ParquetError {
    override def operation: String = "read footer"
  }

  /** Reading the object failed below the metadata layer. */
  final case class ReadFailed(fileId: DataFileId, operation: String, detail: String)
      extends ParquetError
}
