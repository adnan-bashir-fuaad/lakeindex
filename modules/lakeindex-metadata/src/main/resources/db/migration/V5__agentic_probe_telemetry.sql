-- Agentic workload telemetry (Phase 8 follow-up, arXiv:2509.00997v2).
-- Probe/session identifiers are bounded labels, never query text or literals. Predicate shape is
-- stored separately from a SHA-256 hash so redundant probes can be correlated without
-- persisting literal values. Lookup telemetry records conservative coverage and cache outcomes.

ALTER TABLE workload_query_events
    ADD COLUMN IF NOT EXISTS probe_id TEXT
        CHECK (probe_id IS NULL OR (length(probe_id) <= 128 AND probe_id ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'));

ALTER TABLE workload_query_events
    ADD COLUMN IF NOT EXISTS session_id TEXT
        CHECK (session_id IS NULL OR (length(session_id) <= 128 AND session_id ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'));

CREATE TABLE IF NOT EXISTS lookup_probe_events (
    event_id BIGSERIAL PRIMARY KEY,
    table_uuid UUID,
    table_ref TEXT,
    snapshot_id BIGINT NOT NULL,
    probe_id TEXT CHECK (probe_id IS NULL OR (length(probe_id) <= 128 AND probe_id ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$')),
    session_id TEXT CHECK (session_id IS NULL OR (length(session_id) <= 128 AND session_id ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$')),
    probe_phase TEXT CHECK (probe_phase IS NULL OR probe_phase IN ('metadata_exploration', 'solution_formulation')),
    probe_intent TEXT CHECK (probe_intent IS NULL OR length(probe_intent) <= 64),
    predicate_shape TEXT NOT NULL,
    predicate_hash TEXT NOT NULL,
    requested_fields TEXT NOT NULL,
    outcome TEXT NOT NULL CHECK (outcome IN ('ok', 'error')),
    error_code TEXT,
    total_files INTEGER CHECK (total_files IS NULL OR total_files >= 0),
    indexed_files INTEGER CHECK (indexed_files IS NULL OR indexed_files >= 0),
    fallback_files INTEGER CHECK (fallback_files IS NULL OR fallback_files >= 0),
    pruned_files INTEGER CHECK (pruned_files IS NULL OR pruned_files >= 0),
    truncated BOOLEAN,
    cache_hit BOOLEAN NOT NULL DEFAULT FALSE,
    latency_micros BIGINT NOT NULL CHECK (latency_micros >= 0),
    observed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS lookup_probe_events_table_snapshot_idx
    ON lookup_probe_events (table_uuid, snapshot_id);
CREATE INDEX IF NOT EXISTS lookup_probe_events_probe_idx
    ON lookup_probe_events (probe_id);
CREATE INDEX IF NOT EXISTS lookup_probe_events_observed_idx
    ON lookup_probe_events (observed_at);
