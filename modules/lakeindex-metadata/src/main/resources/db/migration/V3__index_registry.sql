-- FloeScan-leaning derived sidecar index registry (Phase 8). Operational state only: Iceberg
-- remains authoritative for table state and sidecars are always rebuildable/optional.
--
-- Artifacts are immutable and keyed by table UUID + data-file identity (path, size) + field ID +
-- index type + format/builder version. No cascade delete from iceberg_tables: dropping an
-- inventory row must not silently delete index history; orphan cleanup is an explicit step.

CREATE TABLE IF NOT EXISTS index_artifacts (
    table_uuid UUID NOT NULL,
    file_path TEXT NOT NULL,
    file_size_bytes BIGINT NOT NULL CHECK (file_size_bytes >= 0),
    field_id INTEGER NOT NULL CHECK (field_id > 0),
    index_type TEXT NOT NULL CHECK (index_type IN ('range-blocks', 'xray', 'bloom-blocks', 'synopsis')),
    format_version INTEGER NOT NULL CHECK (format_version > 0),
    builder_version INTEGER NOT NULL CHECK (builder_version > 0),
    artifact_path TEXT NOT NULL,
    artifact_bytes BIGINT NOT NULL CHECK (artifact_bytes >= 0),
    artifact_crc32c BIGINT NOT NULL,
    row_count BIGINT NOT NULL CHECK (row_count >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (table_uuid, file_path, field_id, index_type, format_version, builder_version)
);

CREATE INDEX IF NOT EXISTS index_artifacts_table_file_idx
    ON index_artifacts (table_uuid, file_path);

CREATE TABLE IF NOT EXISTS index_ingest_state (
    table_uuid UUID PRIMARY KEY,
    last_snapshot_id BIGINT,
    last_ingested_at TIMESTAMPTZ NOT NULL,
    files_considered BIGINT NOT NULL CHECK (files_considered >= 0),
    files_indexed BIGINT NOT NULL CHECK (files_indexed >= 0),
    files_failed BIGINT NOT NULL CHECK (files_failed >= 0),
    artifacts_written BIGINT NOT NULL CHECK (artifacts_written >= 0),
    bytes_read BIGINT NOT NULL CHECK (bytes_read >= 0)
);
