// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.model

import java.util.UUID

import org.scalatest.funsuite.AnyFunSuite

final class RecordsSpec extends AnyFunSuite {

  private val tableUuid = TableUuid(UUID.randomUUID())

  private def validSnapshot: SnapshotRecord =
    SnapshotRecord(
      tableUuid = tableUuid,
      snapshotId = SnapshotId(10L),
      parentId = Some(SnapshotId(9L)),
      sequenceNumber = Some(3L),
      schemaId = SchemaId(0),
      partitionSpecId = PartitionSpecId(1),
      sortOrderId = SortOrderId(0),
      timestampMillis = 1_700_000_000_000L,
      manifestListLocation = "s3://bucket/table/metadata/snap-10.avro",
      branch = Some("main"),
      tag = None
    )

  private def validFile: DataFileRecord =
    DataFileRecord(
      tableUuid = tableUuid,
      fileId = DataFileId("s3://bucket/table/data/file.parquet"),
      content = FileContent.Data,
      format = FileFormat.Parquet,
      sizeBytes = 1024L,
      recordCount = 100L,
      partitionSpecId = PartitionSpecId(1),
      partition = Map(FieldId(1) -> "2026-01-01"),
      sequenceNumber = Some(3L),
      sortOrderId = Some(SortOrderId(0)),
      metrics = Map(
        FieldId(2) -> ColumnMetrics(
          valueCount = Some(100L),
          nullCount = Some(0L),
          lowerBound = Some("a"),
          upperBound = Some("z")
        )
      )
    )

  test("a valid snapshot validates") {
    assert(validSnapshot.validate == Right(()))
    assert(validSnapshot.validated == Right(validSnapshot))
  }

  test("a snapshot cannot be its own parent") {
    val invalid = validSnapshot.copy(parentId = Some(validSnapshot.snapshotId))

    assert(
      invalid.validate ==
        Left(ModelError.InconsistentRecord("snapshot", "a snapshot cannot be its own parent"))
    )
  }

  test("a snapshot reference is either a branch or a tag") {
    val invalid = validSnapshot.copy(branch = Some("main"), tag = Some("release"))

    assert(
      invalid.validate ==
        Left(
          ModelError.InconsistentRecord(
            "snapshot",
            "a reference is either a branch or a tag, not both"
          )
        )
    )
  }

  test("a snapshot requires a manifest-list location") {
    assert(
      validSnapshot.copy(manifestListLocation = "").validate ==
        Left(ModelError.MissingField("manifest list location"))
    )
  }

  test("a valid data file with no metrics validates") {
    val noMetrics = validFile.copy(metrics = Map.empty)

    assert(noMetrics.validate == Right(()))
    assert(noMetrics.validated == Right(noMetrics))
  }

  test("missing statistics and present-but-empty statistics are distinct") {
    val missing = ColumnMetrics()
    val empty = ColumnMetrics(
      valueCount = Some(0L),
      nullCount = Some(0L),
      nanCount = Some(0L)
    )

    assert(missing.validate == Right(()))
    assert(empty.validate == Right(()))
    assert(missing != empty)
  }

  test("negative sizes and record counts are rejected") {
    assert(
      validFile.copy(sizeBytes = -1L).validate ==
        Left(ModelError.InvalidValue("file size", "must be >= 0 but was -1"))
    )
    assert(
      validFile.copy(recordCount = -5L).validate ==
        Left(ModelError.InvalidValue("record count", "must be >= 0 but was -5"))
    )
  }

  test("null and NaN counts cannot exceed the value count") {
    assert(
      ColumnMetrics(valueCount = Some(10L), nullCount = Some(11L)).validate ==
        Left(ModelError.InvalidValue("null count", "must be <= 10 but was 11"))
    )
    assert(
      ColumnMetrics(valueCount = Some(10L), nanCount = Some(11L)).validate ==
        Left(ModelError.InvalidValue("NaN count", "must be <= 10 but was 11"))
    )
  }

  test("membership links a snapshot to a physical file") {
    val membership =
      SnapshotFileMembership(tableUuid, SnapshotId(10L), validFile.fileId)

    assert(membership.validate == Right(()))
    assert(
      membership.copy(fileId = DataFileId("")).validate ==
        Left(ModelError.MissingField("data file path"))
    )
  }
}
