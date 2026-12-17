// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.model

/** Iceberg v2 file content. Deletes must stay distinguishable from data files. */
sealed trait FileContent extends Product with Serializable

object FileContent {
  case object Data extends FileContent
  case object PositionDelete extends FileContent
  case object EqualityDelete extends FileContent
}

/** Data-file formats an Iceberg table may contain.
  *
  * The MVP writes and inspects Parquet only. `Orc` and `Avro` exist so an inventory of a table that
  * already contains them stays complete instead of silently omitting files; physical inspection of
  * those formats is unsupported until a later phase.
  */
sealed trait FileFormat extends Product with Serializable

object FileFormat {
  case object Parquet extends FileFormat
  case object Orc extends FileFormat
  case object Avro extends FileFormat
}

/** Per-field physical statistics.
  *
  * `None` means the statistic is unavailable or unsupported. It must never be interpreted as an
  * empty range, zero nulls or proof that a file is irrelevant.
  */
final case class ColumnMetrics(
    valueCount: Option[Long] = None,
    nullCount: Option[Long] = None,
    nanCount: Option[Long] = None,
    lowerBound: Option[String] = None,
    upperBound: Option[String] = None
) {

  def validate: Either[ModelError, Unit] =
    for {
      _ <- valueCount.fold[Either[ModelError, Unit]](Right(()))(value =>
        Validation.nonNegative("value count", value)
      )
      _ <- nullCount.fold[Either[ModelError, Unit]](Right(()))(value =>
        Validation.nonNegative("null count", value)
      )
      _ <- nanCount.fold[Either[ModelError, Unit]](Right(()))(value =>
        Validation.nonNegative("NaN count", value)
      )
      _ <- (valueCount, nullCount) match {
        case (Some(total), Some(nulls)) => Validation.atMost("null count", nulls, total)
        case _                          => Right(())
      }
      _ <- (valueCount, nanCount) match {
        case (Some(total), Some(nans)) => Validation.atMost("NaN count", nans, total)
        case _                         => Right(())
      }
    } yield ()
}

/** Physical data or delete file, keyed by table UUID and file identity.
  *
  * `fileId` is the file path; reusing valid inspection results across snapshots is keyed by this
  * identity plus the inspector version. `partition` and `metrics` are keyed by field ID, never by
  * column name.
  */
final case class DataFileRecord(
    tableUuid: TableUuid,
    fileId: DataFileId,
    content: FileContent,
    format: FileFormat,
    sizeBytes: Long,
    recordCount: Long,
    partitionSpecId: PartitionSpecId,
    partition: Map[FieldId, String],
    sequenceNumber: Option[Long],
    sortOrderId: Option[SortOrderId],
    metrics: Map[FieldId, ColumnMetrics]
) {

  def path: String = fileId.value

  def validate: Either[ModelError, Unit] =
    for {
      _ <- Validation.nonEmpty("data file path", fileId.value)
      _ <- Validation.nonNegative("file size", sizeBytes)
      _ <- Validation.nonNegative("record count", recordCount)
      _ <- Validation.nonNegativeInt("partition-spec ID", partitionSpecId.value)
      _ <- sequenceNumber.fold[Either[ModelError, Unit]](Right(())) { value =>
        Validation.nonNegative("sequence number", value)
      }
      _ <- sortOrderId.fold[Either[ModelError, Unit]](Right(())) { id =>
        Validation.nonNegativeInt("sort-order ID", id.value)
      }
      _ <- partition.keys.foldLeft[Either[ModelError, Unit]](Right(())) { (result, fieldId) =>
        result.flatMap(_ => Validation.nonNegativeInt("partition field ID", fieldId.value))
      }
      _ <- metrics.foldLeft[Either[ModelError, Unit]](Right(())) {
        case (result, (fieldId, columnMetrics)) =>
          result
            .flatMap(_ => Validation.nonNegativeInt("metrics field ID", fieldId.value))
            .flatMap(_ => columnMetrics.validate)
      }
    } yield ()

  def validated: Either[ModelError, DataFileRecord] = validate.map(_ => this)
}
