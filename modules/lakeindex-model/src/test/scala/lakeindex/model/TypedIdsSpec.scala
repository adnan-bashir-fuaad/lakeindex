// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.model

import java.util.UUID

import org.scalatest.funsuite.AnyFunSuite

final class TypedIdsSpec extends AnyFunSuite {

  test("TableUuid parses canonical UUIDs and rejects malformed input") {
    val uuid = UUID.randomUUID()

    assert(TableUuid.parse(uuid.toString) == Right(TableUuid(uuid)))
    assert(
      TableUuid.parse("not-a-uuid") ==
        Left(ModelError.InvalidIdentifier("table UUID", "not-a-uuid"))
    )
  }

  test("TableUuid.random produces distinct identities") {
    assert(Set(TableUuid.random(), TableUuid.random()).size == 2)
  }

  test("SnapshotId parses decimal longs and rejects non-numeric input") {
    assert(SnapshotId.parse("42") == Right(SnapshotId(42L)))
    assert(
      SnapshotId.parse("forty-two") ==
        Left(ModelError.InvalidIdentifier("snapshot ID", "forty-two"))
    )
  }

  test("FieldId requires a positive integer") {
    assert(FieldId.parse("7") == Right(FieldId(7)))
    assert(FieldId.parse("0") == Left(ModelError.InvalidIdentifier("field ID", "0")))
    assert(FieldId.parse("-3") == Left(ModelError.InvalidIdentifier("field ID", "-3")))
    assert(FieldId.parse("x") == Left(ModelError.InvalidIdentifier("field ID", "x")))
  }

  test("DataFileId requires a non-empty path") {
    assert(
      DataFileId.fromPath("s3://bucket/table/data/a.parquet") ==
        Right(DataFileId("s3://bucket/table/data/a.parquet"))
    )
    assert(DataFileId.fromPath("") == Left(ModelError.MissingField("data file path")))
  }

  test("QueryFingerprint and OptimizationPlanId require non-empty values") {
    assert(QueryFingerprint.fromString("sha256:abc") == Right(QueryFingerprint("sha256:abc")))
    assert(QueryFingerprint.fromString("") == Left(ModelError.MissingField("query fingerprint")))

    assert(OptimizationPlanId.fromString("plan-1") == Right(OptimizationPlanId("plan-1")))
    assert(
      OptimizationPlanId.fromString("") == Left(ModelError.MissingField("optimization plan ID"))
    )
  }

  test("OptimizationPlanId.random produces distinct identities") {
    assert(Set(OptimizationPlanId.random(), OptimizationPlanId.random()).size == 2)
  }
}
