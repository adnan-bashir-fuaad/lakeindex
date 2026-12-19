// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.catalog

import lakeindex.model._

/** Iceberg namespace and table name pair. Catalog identity is the table UUID, never this pair. */
final case class TableRef(namespace: String, name: String) {
  def qualified: String = s"$namespace.$name"
}

/** One field of a schema, keyed by its Iceberg field ID. Names are display data only. */
final case class FieldInfo(
    fieldId: FieldId,
    name: String,
    typeString: String,
    optional: Boolean
)

final case class SchemaInfo(schemaId: SchemaId, fields: Vector[FieldInfo])

/** One partition field. `fieldId` is the partition field ID; `sourceId` is the data field ID. */
final case class PartitionSpecField(
    fieldId: FieldId,
    sourceId: FieldId,
    name: String,
    transform: String
)

final case class PartitionSpecInfo(specId: PartitionSpecId, fields: Vector[PartitionSpecField])

final case class SortFieldInfo(
    sourceId: FieldId,
    transform: String,
    direction: String,
    nullOrder: String
)

final case class SortOrderInfo(sortOrderId: SortOrderId, fields: Vector[SortFieldInfo])

/** Metadata-only view of a table, produced without reading any manifest.
  *
  * `snapshotIds` and `refs` are cheap metadata facts. Fully materialized `SnapshotRecord`s are
  * requested separately so a checkpointed table costs one catalog request and no object reads.
  */
final case class TableInfo(
    tableUuid: TableUuid,
    ref: TableRef,
    formatVersion: Int,
    location: String,
    currentSnapshotId: Option[SnapshotId],
    schemas: Vector[SchemaInfo],
    currentSchemaId: SchemaId,
    partitionSpecs: Vector[PartitionSpecInfo],
    sortOrders: Vector[SortOrderInfo],
    defaultSortOrderId: SortOrderId,
    snapshotIds: Vector[SnapshotId],
    branches: Map[SnapshotId, String],
    tags: Map[SnapshotId, String],
    /** Parent links from table metadata, used to prove a plan's source snapshot is an ancestor of
      * the current snapshot without walking manifests. Cheap metadata only.
      */
    snapshotParents: Map[SnapshotId, Option[SnapshotId]] = Map.empty
)

/** Files that belong to one snapshot, plus the object bytes read to discover them.
  *
  * Data and delete files are kept separately. Members are sorted by path so two independent readers
  * can compare memberships deterministically.
  */
final case class FileMembership(
    dataFiles: Vector[DataFileRecord],
    deleteFiles: Vector[DataFileRecord],
    manifestListBytesRead: Long,
    manifestBytesRead: Long
) {

  def files: Vector[DataFileRecord] = dataFiles ++ deleteFiles

  def totalBytesRead: Long = manifestListBytesRead + manifestBytesRead

  def dataBytes: Long = dataFiles.iterator.map(_.sizeBytes).sum

  def deleteBytes: Long = deleteFiles.iterator.map(_.sizeBytes).sum

  def isEmpty: Boolean = dataFiles.isEmpty && deleteFiles.isEmpty
}

object FileMembership {
  val empty: FileMembership = FileMembership(Vector.empty, Vector.empty, 0L, 0L)
}

/** One snapshot's record together with its exact file membership.
  *
  * `operation` and `summary` come from Iceberg's snapshot metadata. They are used by the
  * maintenance conflict policy (append vs replace vs overwrite) and are never inferred from file
  * membership alone.
  */
final case class CurrentSnapshot(
    snapshot: SnapshotRecord,
    membership: FileMembership,
    operation: Option[String] = None,
    summary: Map[String, String] = Map.empty
)

final case class SnapshotRecordBatch(
    records: Vector[SnapshotRecord],
    manifestListBytesRead: Long
)

/** Read-only catalog access. Implementations must never commit, rewrite or delete.
  *
  * Every method returns typed failures; infrastructure exceptions that are not expected failures
  * may still escape as exceptions. Implementations are responsible for their own timeouts and for
  * bounded retries of reads.
  *
  * Maintenance validation additionally requires `TableInfo.snapshotParents` and
  * `CurrentSnapshot.operation`/`summary`; an implementation that omits them fails closed (unknown
  * history or operation aborts).
  */
trait CatalogAdapter extends AutoCloseable {

  /** Tables in one namespace. Never a recursive or object-store listing. */
  def listTables(namespace: String): Either[CatalogError, Vector[TableRef]]

  /** Table metadata only: schemas, specs, sort orders, snapshot IDs and refs. No object reads. */
  def loadTableInfo(ref: TableRef): Either[CatalogError, TableInfo]

  /** Materialize snapshot records for the requested IDs.
    *
    * Iceberg does not store a partition-spec ID on the snapshot itself, so each record's spec ID is
    * derived from that snapshot's manifest list. IDs that no longer exist are skipped.
    */
  def loadSnapshotRecords(
      info: TableInfo,
      snapshotIds: Set[SnapshotId]
  ): Either[CatalogError, SnapshotRecordBatch]

  /** Walk the current snapshot's manifests. `None` when the table has no snapshot yet. */
  def loadCurrentSnapshot(info: TableInfo): Either[CatalogError, Option[CurrentSnapshot]]

  /** Walk one specific snapshot's manifests (branch, tag or historical snapshot).
    *
    * Used read-only by lookup when an agent asks for a snapshot that inventory sync did not walk.
    * `None` means the snapshot is no longer present in table metadata.
    */
  def loadSnapshotMembership(
      info: TableInfo,
      snapshotId: SnapshotId
  ): Either[CatalogError, Option[FileMembership]]

  /** FileIO configured for the table's data location. Used by the sidecar index ingester to read
    * data files and write LakeIndex-owned sidecar artifacts under a separate prefix. The adapter
    * itself never commits, rewrites or deletes table files.
    */
  def tableIO(info: TableInfo): Either[CatalogError, org.apache.iceberg.io.FileIO]
}
