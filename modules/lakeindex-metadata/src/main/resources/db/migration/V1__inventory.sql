-- Phase 2 inventory schema. LakeIndex-owned operational state only; Iceberg stays authoritative.
-- Identity is the table UUID plus Iceberg field IDs. Snapshot membership is stored separately
-- from the physical file record because one file can belong to many snapshots.

CREATE TABLE IF NOT EXISTS iceberg_tables (
    table_uuid UUID PRIMARY KEY,
    catalog_name TEXT NOT NULL,
    namespace TEXT NOT NULL,
    table_name TEXT NOT NULL,
    format_version INTEGER NOT NULL,
    location TEXT NOT NULL,
    current_snapshot_id BIGINT,
    current_schema_id INTEGER NOT NULL,
    default_sort_order_id INTEGER NOT NULL,
    last_synced_at TIMESTAMPTZ NOT NULL
);

-- Display/lookup aid only: identity is the UUID. A dropped-and-recreated table keeps the same
-- name with a new UUID, and both records may coexist.
CREATE INDEX IF NOT EXISTS iceberg_tables_name_idx
    ON iceberg_tables (catalog_name, namespace, table_name);

CREATE TABLE IF NOT EXISTS iceberg_schemas (
    table_uuid UUID NOT NULL REFERENCES iceberg_tables (table_uuid) ON DELETE CASCADE,
    schema_id INTEGER NOT NULL,
    field_id INTEGER NOT NULL,
    field_name TEXT NOT NULL,
    type_string TEXT NOT NULL,
    is_optional BOOLEAN NOT NULL,
    PRIMARY KEY (table_uuid, schema_id, field_id)
);

CREATE TABLE IF NOT EXISTS iceberg_partition_specs (
    table_uuid UUID NOT NULL REFERENCES iceberg_tables (table_uuid) ON DELETE CASCADE,
    spec_id INTEGER NOT NULL,
    PRIMARY KEY (table_uuid, spec_id)
);

CREATE TABLE IF NOT EXISTS iceberg_partition_spec_fields (
    table_uuid UUID NOT NULL,
    spec_id INTEGER NOT NULL,
    field_id INTEGER NOT NULL,
    source_id INTEGER NOT NULL,
    field_name TEXT NOT NULL,
    transform TEXT NOT NULL,
    PRIMARY KEY (table_uuid, spec_id, field_id),
    FOREIGN KEY (table_uuid, spec_id)
        REFERENCES iceberg_partition_specs (table_uuid, spec_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS iceberg_sort_orders (
    table_uuid UUID NOT NULL REFERENCES iceberg_tables (table_uuid) ON DELETE CASCADE,
    sort_order_id INTEGER NOT NULL,
    PRIMARY KEY (table_uuid, sort_order_id)
);

CREATE TABLE IF NOT EXISTS iceberg_sort_order_fields (
    table_uuid UUID NOT NULL,
    sort_order_id INTEGER NOT NULL,
    ordinal INTEGER NOT NULL,
    source_id INTEGER NOT NULL,
    transform TEXT NOT NULL,
    direction TEXT NOT NULL,
    null_order TEXT NOT NULL,
    PRIMARY KEY (table_uuid, sort_order_id, ordinal),
    FOREIGN KEY (table_uuid, sort_order_id)
        REFERENCES iceberg_sort_orders (table_uuid, sort_order_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS iceberg_snapshots (
    table_uuid UUID NOT NULL REFERENCES iceberg_tables (table_uuid) ON DELETE CASCADE,
    snapshot_id BIGINT NOT NULL,
    parent_id BIGINT,
    sequence_number BIGINT,
    schema_id INTEGER NOT NULL,
    partition_spec_id INTEGER NOT NULL,
    sort_order_id INTEGER NOT NULL,
    timestamp_millis BIGINT NOT NULL,
    manifest_list_location TEXT NOT NULL,
    branch_name TEXT,
    tag_name TEXT,
    PRIMARY KEY (table_uuid, snapshot_id),
    CHECK (branch_name IS NULL OR tag_name IS NULL)
);

-- content: 0 = data, 1 = position delete, 2 = equality delete (matches FileContent).
CREATE TABLE IF NOT EXISTS iceberg_files (
    table_uuid UUID NOT NULL REFERENCES iceberg_tables (table_uuid) ON DELETE CASCADE,
    file_path TEXT NOT NULL,
    content SMALLINT NOT NULL CHECK (content IN (0, 1, 2)),
    file_format TEXT NOT NULL,
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    record_count BIGINT NOT NULL CHECK (record_count >= 0),
    partition_spec_id INTEGER NOT NULL,
    data_sequence_number BIGINT,
    sort_order_id INTEGER,
    PRIMARY KEY (table_uuid, file_path)
);

CREATE TABLE IF NOT EXISTS iceberg_file_partition_values (
    table_uuid UUID NOT NULL,
    file_path TEXT NOT NULL,
    field_id INTEGER NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (table_uuid, file_path, field_id),
    FOREIGN KEY (table_uuid, file_path)
        REFERENCES iceberg_files (table_uuid, file_path) ON DELETE CASCADE
);

-- Bounds are raw Iceberg bytes in hex. NULL means "not reported"; it never means empty.
CREATE TABLE IF NOT EXISTS iceberg_file_column_metrics (
    table_uuid UUID NOT NULL,
    file_path TEXT NOT NULL,
    field_id INTEGER NOT NULL,
    value_count BIGINT CHECK (value_count IS NULL OR value_count >= 0),
    null_count BIGINT CHECK (null_count IS NULL OR null_count >= 0),
    nan_count BIGINT CHECK (nan_count IS NULL OR nan_count >= 0),
    lower_bound_hex TEXT,
    upper_bound_hex TEXT,
    PRIMARY KEY (table_uuid, file_path, field_id),
    FOREIGN KEY (table_uuid, file_path)
        REFERENCES iceberg_files (table_uuid, file_path) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS iceberg_snapshot_files (
    table_uuid UUID NOT NULL,
    snapshot_id BIGINT NOT NULL,
    file_path TEXT NOT NULL,
    content SMALLINT NOT NULL CHECK (content IN (0, 1, 2)),
    PRIMARY KEY (table_uuid, snapshot_id, file_path),
    FOREIGN KEY (table_uuid, snapshot_id)
        REFERENCES iceberg_snapshots (table_uuid, snapshot_id) ON DELETE CASCADE,
    FOREIGN KEY (table_uuid, file_path)
        REFERENCES iceberg_files (table_uuid, file_path) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS iceberg_snapshot_files_content_idx
    ON iceberg_snapshot_files (table_uuid, snapshot_id, content);

CREATE TABLE IF NOT EXISTS scan_checkpoints (
    table_uuid UUID PRIMARY KEY REFERENCES iceberg_tables (table_uuid) ON DELETE CASCADE,
    scan_sequence BIGINT NOT NULL,
    last_snapshot_id BIGINT,
    scan_started_at TIMESTAMPTZ NOT NULL,
    scan_finished_at TIMESTAMPTZ NOT NULL,
    duration_millis BIGINT NOT NULL CHECK (duration_millis >= 0),
    metadata_bytes_read BIGINT NOT NULL CHECK (metadata_bytes_read >= 0),
    data_file_count BIGINT NOT NULL CHECK (data_file_count >= 0),
    delete_file_count BIGINT NOT NULL CHECK (delete_file_count >= 0),
    data_bytes BIGINT NOT NULL CHECK (data_bytes >= 0),
    delete_bytes BIGINT NOT NULL CHECK (delete_bytes >= 0),
    files_added BIGINT NOT NULL CHECK (files_added >= 0),
    files_removed BIGINT NOT NULL CHECK (files_removed >= 0)
);
