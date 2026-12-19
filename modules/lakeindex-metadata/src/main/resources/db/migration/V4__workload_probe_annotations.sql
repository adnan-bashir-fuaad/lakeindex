-- Agentic probe annotations (Phase 8; arXiv:2509.00997v2). Optional bounded labels supplied by
-- callers that can describe a probe's phase/intent; Trino events leave them NULL. They never
-- contain query literals or raw query text.

ALTER TABLE workload_query_events
    ADD COLUMN IF NOT EXISTS probe_phase TEXT
        CHECK (probe_phase IS NULL OR probe_phase IN ('metadata_exploration', 'solution_formulation'));

ALTER TABLE workload_query_events
    ADD COLUMN IF NOT EXISTS probe_intent TEXT
        CHECK (probe_intent IS NULL OR length(probe_intent) <= 64);
