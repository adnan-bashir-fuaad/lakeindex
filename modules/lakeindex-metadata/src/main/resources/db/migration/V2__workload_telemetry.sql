-- Phase 4 workload telemetry. LakeIndex-owned observations only; Iceberg stays authoritative.
-- The raw query text is never stored: `redacted_sql` has every literal replaced before insertion.
-- Engine metrics are nullable and are never inferred from SQL text.

CREATE TABLE IF NOT EXISTS workload_query_events (
    event_id TEXT PRIMARY KEY,
    engine TEXT NOT NULL,
    engine_version TEXT NOT NULL,
    query_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    redacted_sql TEXT NOT NULL,
    query_state TEXT NOT NULL,
    success BOOLEAN NOT NULL,
    failure_type TEXT,
    classification TEXT NOT NULL CHECK (classification IN ('classified', 'unclassified')),
    unclassified_reason TEXT,
    elapsed_millis BIGINT CHECK (elapsed_millis IS NULL OR elapsed_millis >= 0),
    cpu_millis BIGINT CHECK (cpu_millis IS NULL OR cpu_millis >= 0),
    physical_input_bytes BIGINT CHECK (physical_input_bytes IS NULL OR physical_input_bytes >= 0),
    physical_input_rows BIGINT CHECK (physical_input_rows IS NULL OR physical_input_rows >= 0),
    processed_input_bytes BIGINT CHECK (processed_input_bytes IS NULL OR processed_input_bytes >= 0),
    processed_input_rows BIGINT CHECK (processed_input_rows IS NULL OR processed_input_rows >= 0),
    output_bytes BIGINT CHECK (output_bytes IS NULL OR output_bytes >= 0),
    output_rows BIGINT CHECK (output_rows IS NULL OR output_rows >= 0),
    peak_memory_bytes BIGINT CHECK (peak_memory_bytes IS NULL OR peak_memory_bytes >= 0),
    query_end_time TIMESTAMPTZ NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (
        (classification = 'classified' AND unclassified_reason IS NULL)
        OR (classification = 'unclassified' AND unclassified_reason IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS workload_query_events_fingerprint_idx
    ON workload_query_events (fingerprint);
CREATE INDEX IF NOT EXISTS workload_query_events_observed_idx
    ON workload_query_events (observed_at);
CREATE INDEX IF NOT EXISTS workload_query_events_query_id_idx
    ON workload_query_events (engine, query_id);

CREATE TABLE IF NOT EXISTS workload_event_tables (
    event_id TEXT NOT NULL REFERENCES workload_query_events (event_id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    table_name TEXT NOT NULL,
    PRIMARY KEY (event_id, ordinal)
);

-- role: filter, projection, join, aggregation, group_by. operator/literal_class are present only
-- for filter rows. Values are syntax-derived class names, never literal values.
CREATE TABLE IF NOT EXISTS workload_event_columns (
    event_id TEXT NOT NULL REFERENCES workload_query_events (event_id) ON DELETE CASCADE,
    role TEXT NOT NULL CHECK (role IN ('filter', 'projection', 'join', 'aggregation', 'group_by')),
    ordinal INTEGER NOT NULL,
    column_name TEXT NOT NULL,
    table_name TEXT,
    operator TEXT,
    literal_class TEXT,
    PRIMARY KEY (event_id, role, ordinal)
);

CREATE TABLE IF NOT EXISTS workload_event_join_keys (
    event_id TEXT NOT NULL REFERENCES workload_query_events (event_id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    left_column TEXT NOT NULL,
    left_table TEXT,
    right_column TEXT NOT NULL,
    right_table TEXT,
    PRIMARY KEY (event_id, ordinal)
);
