// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.model

import java.util.UUID

/** Stable identity for an Iceberg table. Never derived from catalog, namespace or name. */
final case class TableUuid(value: UUID) extends AnyVal

object TableUuid {

  def random(): TableUuid = TableUuid(UUID.randomUUID())

  def parse(value: String): Either[ModelError, TableUuid] =
    try Right(TableUuid(UUID.fromString(value)))
    catch {
      case _: IllegalArgumentException =>
        Left(ModelError.InvalidIdentifier("table UUID", value))
    }
}

/** Iceberg snapshot identifier. */
final case class SnapshotId(value: Long) extends AnyVal

object SnapshotId {

  def parse(value: String): Either[ModelError, SnapshotId] =
    value.toLongOption match {
      case Some(parsed) => Right(SnapshotId(parsed))
      case None         => Left(ModelError.InvalidIdentifier("snapshot ID", value))
    }
}

/** Iceberg field ID. Column identity survives renames, so IDs — never names — are authoritative. */
final case class FieldId(value: Int) extends AnyVal

object FieldId {

  def parse(value: String): Either[ModelError, FieldId] =
    value.toIntOption match {
      case Some(parsed) if parsed > 0 => Right(FieldId(parsed))
      case _                          => Left(ModelError.InvalidIdentifier("field ID", value))
    }
}

/** Identity of a physical data or delete file, normally its full object-store path. */
final case class DataFileId(value: String) extends AnyVal

object DataFileId {

  def fromPath(path: String): Either[ModelError, DataFileId] =
    if (path.nonEmpty) Right(DataFileId(path))
    else Left(ModelError.MissingField("data file path"))
}

/** Normalized query fingerprint, stable across literal values. */
final case class QueryFingerprint(value: String) extends AnyVal

object QueryFingerprint {

  def fromString(value: String): Either[ModelError, QueryFingerprint] =
    if (value.nonEmpty) Right(QueryFingerprint(value))
    else Left(ModelError.MissingField("query fingerprint"))
}

/** Immutable optimization plan identity. */
final case class OptimizationPlanId(value: String) extends AnyVal

object OptimizationPlanId {

  def random(): OptimizationPlanId = OptimizationPlanId(UUID.randomUUID().toString)

  def fromString(value: String): Either[ModelError, OptimizationPlanId] =
    if (value.nonEmpty) Right(OptimizationPlanId(value))
    else Left(ModelError.MissingField("optimization plan ID"))
}

/** Iceberg schema ID. */
final case class SchemaId(value: Int) extends AnyVal

/** Iceberg partition-spec ID. */
final case class PartitionSpecId(value: Int) extends AnyVal

/** Iceberg sort-order ID. Zero means unsorted. */
final case class SortOrderId(value: Int) extends AnyVal

/** Version of a LakeIndex sidecar index artifact format.
  *
  * Sidecars are derived, rebuildable acceleration metadata (never Iceberg state). A reader that
  * does not understand a format version treats the artifact as missing and falls back to a normal
  * scan.
  */
final case class IndexFormatVersion(value: Int) extends AnyVal

object IndexFormatVersion {
  // v2: bloom block bitsets are stored with an explicit raw/deflate encoding marker and lengths.
  val Current: IndexFormatVersion = IndexFormatVersion(2)

  def parse(value: String): Either[ModelError, IndexFormatVersion] =
    value.toIntOption match {
      case Some(parsed) if parsed > 0 => Right(IndexFormatVersion(parsed))
      case _ => Left(ModelError.InvalidIdentifier("index format version", value))
    }
}
