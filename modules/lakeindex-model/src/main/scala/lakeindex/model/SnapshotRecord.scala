// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.model

/** Logical snapshot metadata, keyed by table UUID.
  *
  * `parentId` and `sequenceNumber` are optional because older or summary-only snapshots may not
  * expose them. Branch and tag are mutually exclusive Iceberg references.
  */
final case class SnapshotRecord(
    tableUuid: TableUuid,
    snapshotId: SnapshotId,
    parentId: Option[SnapshotId],
    sequenceNumber: Option[Long],
    schemaId: SchemaId,
    partitionSpecId: PartitionSpecId,
    sortOrderId: SortOrderId,
    timestampMillis: Long,
    manifestListLocation: String,
    branch: Option[String],
    tag: Option[String]
) {

  def validate: Either[ModelError, Unit] =
    for {
      _ <- Validation.nonEmpty("manifest list location", manifestListLocation)
      _ <- Validation.nonNegativeInt("schema ID", schemaId.value)
      _ <- Validation.nonNegativeInt("partition-spec ID", partitionSpecId.value)
      _ <- Validation.nonNegativeInt("sort-order ID", sortOrderId.value)
      _ <- sequenceNumber.fold[Either[ModelError, Unit]](Right(())) { value =>
        Validation.nonNegative("sequence number", value)
      }
      _ <-
        if (parentId.contains(snapshotId))
          Left(ModelError.InconsistentRecord("snapshot", "a snapshot cannot be its own parent"))
        else Right(())
      _ <-
        if (branch.isDefined && tag.isDefined)
          Left(
            ModelError.InconsistentRecord(
              "snapshot",
              "a reference is either a branch or a tag, not both"
            )
          )
        else Right(())
      _ <- branch.fold[Either[ModelError, Unit]](Right(()))(name =>
        Validation.nonEmpty("branch name", name)
      )
      _ <- tag.fold[Either[ModelError, Unit]](Right(()))(name =>
        Validation.nonEmpty("tag name", name)
      )
    } yield ()

  def validated: Either[ModelError, SnapshotRecord] = validate.map(_ => this)
}

/** Membership is stored separately from the physical file record because one file may belong to
  * many snapshots.
  */
final case class SnapshotFileMembership(
    tableUuid: TableUuid,
    snapshotId: SnapshotId,
    fileId: DataFileId
) {

  def validate: Either[ModelError, Unit] =
    Validation.nonEmpty("data file path", fileId.value)
}
