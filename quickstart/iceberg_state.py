# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Read Iceberg snapshot metadata for the quickstart host tools.

Iceberg is the authority for table identity (UUID), field IDs, the current
snapshot ID and snapshot data-file membership. This module reads those values
through PyIceberg and the Polaris REST catalog; it never mutates the table.
"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config as qsconfig  # noqa: E402

DEFAULT_TABLE_IDENTIFIER = "nyc.taxi"


class IcebergStateError(RuntimeError):
    """Raised when the Iceberg table or its current snapshot cannot be read."""


@dataclass(frozen=True)
class DataFileInfo:
    path: str
    size_bytes: int
    record_count: int


@dataclass(frozen=True)
class SnapshotState:
    """Authoritative Iceberg state for one table snapshot."""

    table_identifier: str
    table_uuid: str
    snapshot_id: int
    schema_field_ids: dict[str, int]
    schema_types: dict[str, str]
    data_files: tuple[DataFileInfo, ...]
    delete_file_count: int
    snapshot_summary: dict[str, str]
    location: str

    @property
    def authoritative_files(self) -> dict[str, int]:
        """Map of every live data-file path in this snapshot to its size in bytes."""
        return {data_file.path: data_file.size_bytes for data_file in self.data_files}

    @property
    def total_files(self) -> int:
        return len(self.data_files)


def _create_catalog(cfg: qsconfig.QuickstartConfig):
    # Imported lazily so pure planning unit tests do not need PyIceberg loaded.
    from pyiceberg.catalog.rest import RestCatalog

    return RestCatalog(cfg.polaris_catalog, **cfg.pyiceberg_properties())


class IcebergTableReader:
    """Reader for the authoritative snapshot state of one Iceberg table."""

    def __init__(
        self,
        cfg: qsconfig.QuickstartConfig,
        table_identifier: str = DEFAULT_TABLE_IDENTIFIER,
    ) -> None:
        self._cfg = cfg
        self._table_identifier = table_identifier
        self._catalog = _create_catalog(cfg)

    @property
    def table_identifier(self) -> str:
        return self._table_identifier

    def _load_table(self):
        try:
            table = self._catalog.load_table(self._table_identifier)
            table.refresh()
        except Exception as exc:  # PyIceberg raises several catalog/IO error types.
            raise IcebergStateError(
                f"failed to load Iceberg table {self._table_identifier}: "
                f"{type(exc).__name__}"
            ) from exc
        return table

    def load_state(self) -> SnapshotState:
        from pyiceberg.manifest import DataFileContent, ManifestContent

        table = self._load_table()
        snapshot = table.current_snapshot()
        if snapshot is None:
            raise IcebergStateError(
                f"Iceberg table {self._table_identifier} has no current snapshot"
            )
        data_files: list[DataFileInfo] = []
        delete_file_count = 0
        for manifest in snapshot.manifests(table.io):
            entries = list(manifest.fetch_manifest_entry(table.io, discard_deleted=True))
            if manifest.content == ManifestContent.DATA:
                for entry in entries:
                    data_file = entry.data_file
                    if data_file.content == DataFileContent.DATA:
                        data_files.append(
                            DataFileInfo(
                                path=str(data_file.file_path),
                                size_bytes=int(data_file.file_size_in_bytes),
                                record_count=int(data_file.record_count),
                            )
                        )
                    else:
                        delete_file_count += 1
            elif manifest.content == ManifestContent.DELETES:
                delete_file_count += len(entries)
        paths = [data_file.path for data_file in data_files]
        if len(paths) != len(set(paths)):
            raise IcebergStateError(
                f"Iceberg snapshot {snapshot.snapshot_id} contains duplicate data-file paths"
            )
        summary = dict(getattr(snapshot.summary, "additional_properties", {}) or {})
        summary_delete_files = summary.get("total-delete-files")
        if summary_delete_files not in (None, "0"):
            try:
                delete_file_count = max(delete_file_count, int(summary_delete_files))
            except ValueError:
                delete_file_count = max(delete_file_count, 1)
        schema = table.schema()
        field_ids = {field.name: int(field.field_id) for field in schema.fields}
        types = {field.name: str(field.field_type) for field in schema.fields}
        return SnapshotState(
            table_identifier=self._table_identifier,
            table_uuid=str(table.metadata.table_uuid),
            snapshot_id=int(snapshot.snapshot_id),
            schema_field_ids=field_ids,
            schema_types=types,
            data_files=tuple(sorted(data_files, key=lambda item: item.path)),
            delete_file_count=delete_file_count,
            snapshot_summary=summary,
            location=str(table.location()),
        )

    def current_snapshot_id(self) -> int:
        """Fresh catalog read of the current snapshot ID (no caching)."""
        table = self._load_table()
        snapshot = table.current_snapshot()
        if snapshot is None:
            raise IcebergStateError(
                f"Iceberg table {self._table_identifier} has no current snapshot"
            )
        return int(snapshot.snapshot_id)


def load_snapshot_state(
    cfg: qsconfig.QuickstartConfig,
    table_identifier: str = DEFAULT_TABLE_IDENTIFIER,
) -> SnapshotState:
    return IcebergTableReader(cfg, table_identifier).load_state()
