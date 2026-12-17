// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import lakeindex.model.{DataFileId, TableUuid}

/** Version of the physical inspection semantics.
  *
  * Bump this whenever a change alters the meaning or shape of a cached [[ParquetInspection]]. Cache
  * keys include it, so old entries can never be mistaken for results of a newer inspector.
  */
final case class InspectorVersion(value: String) extends AnyVal

object InspectorVersion {

  /** Current production inspector version. */
  val Current: InspectorVersion = InspectorVersion("parquet-inspector-v1")
}

/** Immutable cache identity: table UUID + file identity + inspector version.
  *
  * The snapshot ID is deliberately absent: one immutable data file may belong to many snapshots and
  * the physical inspection result is independent of snapshot membership. Iceberg data files are
  * immutable, so the path is the file identity.
  */
final case class InspectionKey(
    tableUuid: TableUuid,
    fileId: DataFileId,
    inspectorVersion: InspectorVersion
)
