# LakeIndex Architecture

Status: proposed implementation architecture (v0.4)
Project type: Iceberg-native, workload-aware, index-first data-skipping layer for agentic and analytical workloads
Implementation: Scala 2.13 + JVM · Query engine baseline: stock Trino · Catalog: Apache Polaris · Formats: Iceberg v2 + Parquet
Target machine for the quick evaluation: MacBook Air M5, 24 GB RAM, 1 TB SSD (see §11)

Exact dependency versions live only in `versions.env` and `project/Dependencies.scala`.

## 1. Product definition

LakeIndex is an engine-independent data-skipping and storage-intelligence layer for
customer-owned Apache Iceberg lakehouses. It is **index-first**: derived, immutable sidecar
indexes are built incrementally from new/changed Iceberg data files without rewriting the data,
and a conservative lookup layer tells callers which files/row blocks they may need. Layout
rewrites (sort/bin-pack) remain available as manual maintenance tools but are not the default
advisor recommendation.

It does not attempt to become a SQL database or execution engine, a replacement for Iceberg or
the customer's catalog, a mandatory new data-file format, or a general-purpose ETL platform.

It provides storage-side capabilities that analytical databases normally couple to a proprietary
storage engine: Iceberg snapshot/manifest intelligence, Parquet layout inspection, workload
capture and analysis, workload-aware sidecar index recommendations and builds, an
engine-neutral lookup/synopsis protocol, and manual Iceberg-safe compaction and sorting.

The stock Iceberg/Parquet baseline stays authoritative: stock readers benefit from in-file
Parquet page indexes, bloom filters and layout guidance, and never depend on a custom Trino or
Velox reader. Sidecars are optional acceleration metadata; missing/stale/corrupt artifacts always
fall back to a normal scan. The design adopts FloeScan's publicly described *data-reduction*
architecture (snapshot-polled derived sidecars, row/block-granular index data, xray byte maps,
lookup service with an authority/fallback coverage model) while explicitly not adopting its
engine-coupled low-latency execution (custom engine, NVMe driver, transcoding, sub-10 ms claims).
See §6.7 and the public sources recorded in `paper/related-work-notes.md`.

## 2. Design principle: join four knowledge planes

| Plane | Authority | What LakeIndex learns |
|---|---|---|
| Logical table state | Iceberg + catalog | Snapshots, schema/field IDs, partition specs, manifests, data/delete files, file metrics |
| Physical layout | Parquet files + object store | Row groups, column chunks, encodings, min/max/null stats, page indexes if present, sizes, real sort locality |
| Observed workload | Engine telemetry + SQL (+ optional probe annotations) | Predicate/projection frequency, join keys, bytes read, CPU and elapsed time, probe phase/intent labels |
| Derived index plane | LakeIndex sidecar artifacts + registry (rebuildable) | Per-file, per-field row-block bounds, bloom filters, xray byte spans, synopses and coverage |

The differentiator is the cost-aware relationship between the planes, not any one of them. The
derived index plane is never authoritative table state: it is keyed by Iceberg table UUID + file
identity + field ID and can always be discarded and rebuilt.

## 3. System overview

```
 Host (macOS, arm64, native JDK 21)               Container VM (memory-capped, arm64 images)
┌─────────────────────────────────────┐          ┌────────────────────────────────────────┐
│ LakeIndex control plane             │  REST    │ Apache Polaris (Iceberg REST catalog)  │
│  catalog adapter · inventory        │─────────►│                                        │
│  parquet inspector · workload       │  JDBC    │ Trino (own JDK; stock Iceberg          │
│  advisor · planner · benchmark      │─────────►│  connector; HTTP event listener) ──┐   │
│                                     │◄─────────┼────────────────────────────────────┘   │
│ Spark local-mode maintenance job    │  S3 API  │ RustFS (S3-compatible object store)    │
│  (Iceberg rewrite, JDK 21)          │─────────►│ PostgreSQL (Polaris + LakeIndex DBs)   │
└─────────────────────────────────────┘          └────────────────────────────────────────┘
```

### 3.1 Components

| Component | Responsibility | Implementation |
|---|---|---|
| Control plane | CLI/API, job lifecycle, configuration, deadline enforcement | Scala service |
| Catalog adapter | Load tables and metadata via REST catalog (behind an interface) | Iceberg Java `RESTCatalog` |
| Snapshot scanner | Snapshot, manifest, data-file and delete-file inventory | Scala + Iceberg Java |
| Parquet inspector | Footer, row-group, available page-index inspection | Scala + Parquet JVM APIs |
| Workload collector | Receive Trino query events | Scala HTTP endpoint, bounded queue |
| Workload analyzer | Parse SQL, aggregate predicate/projection/join patterns | Apache Calcite SQL parser (best effort) |
| Metadata model | Join logical, physical and workload planes | Scala domain model + PostgreSQL |
| Layout advisor | Rank candidate sort/compaction actions | Deterministic, policy-driven cost model |
| Optimization planner | Versioned, immutable plan with safety checks (index actions + guidance; rewrites only on policy opt-in) | Scala |
| Index ingester | Incrementally build immutable sidecar artifacts for new/changed data files; read-once, never commits Iceberg | Scala (`lakeindex-index` + `lakeindex-metadata`) |
| Sidecar store | Versioned `.lix` artifacts under the LakeIndex-owned object-store prefix + registry rows | Object store + PostgreSQL `index_artifacts` |
| Lookup/synopsis service | Conservative candidate row blocks/byte spans with explicit coverage/fallback; HTTP protocol v1 | Scala (`lakeindex-control-plane`, JDK `HttpServer`) |
| Reference scan adapter | Consume protocol v1, read candidate files/row ranges, verify full-scan digest | Scala (`lakeindex-adapter`) |
| Maintenance worker | Manual rewrite data files via Iceberg-supported operations | Spark + Iceberg runtime, behind `MaintenanceBackend` |
| Benchmark runner | Paired baseline/optimized evaluation under a hard deadline | Scala + Trino JDBC |
| Reporter | Equivalence checks and JSON/CSV/Markdown report | Scala |

### 3.2 Module dependency direction

```
model
  ↑
catalog-iceberg · parquet · workload
  ↑
index
  ↑
metadata
  ↑
advisor
  ↑
maintenance-spark · control-plane
  ↑
benchmark / CLI / adapter
```

`lakeindex-model` has no dependency on Spark, PostgreSQL or a specific catalog. Shared types
move into the model module rather than creating reverse dependencies. `lakeindex-index` is a
pure library (shared conservative pruning/page-index types, artifact model + codec, builder,
lookup planner/cache); `lakeindex-metadata` depends on it for registry DAO and ingestion;
`lakeindex-adapter` is an optional reference protocol consumer built on metadata/catalog/parquet;
`lakeindex-research` reuses the shared pruning types instead of duplicating them.

## 4. Infrastructure decisions

### 4.1 Catalog: Apache Polaris
- Use Polaris through the Iceberg REST API / Iceberg Java abstractions, never its database internals.
- Do not fork Polaris. Keep the adapter behind an interface so another REST catalog can be added.
- The Polaris quickstart is a development setup, not a production template.
- Polaris's persistence backend and S3 endpoint/credential handling for the local object store are
  Phase 0b decisions (PLAN D10, D12).

### 4.2 Table and data formats
- Iceberg format v2, Parquet data files. No proprietary file format; do not rewrite files merely
  to attach a LakeIndex marker.
- Preserve field IDs, partition-spec IDs, sort-order IDs, delete semantics and snapshot isolation.

### 4.3 Storage
- Development: RustFS (or another S3-compatible store; PLAN D10 is the fallback decision).
- Production: customer-owned S3 / GCS / ADLS.
- LakeIndex stores only its own derived state and index artifacts, under a separate prefix
  outside the table's Iceberg data/metadata namespace so engine orphan-file cleanup cannot
  mistake sidecars for table files. Default prefix:
  `<scheme>://<authority>/_lakeindex/indices` derived from the table location, overridable with
  `--index-prefix` / index config. Sidecar path:
  `<base>/<tableUuid>/<indexType>/v<formatVersion>/<fileHash>-f<fieldId>-b<builderVersion>.lix`.
- Sidecars are derived, rebuildable LakeIndex metadata — never Iceberg table state and not an
  Iceberg/Puffin blob type (Puffin's spec lists fixed blob types only, so no custom type is
  claimed). The documented binary format (`LIXI` magic, format version, identity header, payload,
  trailing CRC32C) is currently format v2: bloom blocks carry an explicit raw/deflate encoding
  marker and lengths (deflate is used only when it is smaller); format-v1 artifacts are rejected
  as unsupported and fall back until re-ingested. Unknown version/corrupt bytes are typed misses
  → fallback. Bloom construction can be limited per field with `--bloom-fields` (ingest config
  `bloomFields`); without a selection the legacy all-indexed-fields behavior is kept.
- Sidecar storage uses a **LakeIndex-owned S3 identity**, not table-vended Polaris credentials:
  vended credentials are scoped to the table location and cannot write the separate sidecar
  prefix (verified by a live 403 when attempted). Configure
  `LAKEINDEX_INDEX_S3_ACCESS_KEY`/`LAKEINDEX_INDEX_S3_SECRET_KEY` (falls back to static-mode
  credentials, or to the local RustFS keys for local dev only); optional
  `LAKEINDEX_INDEX_PREFIX` overrides the derived prefix.
- Never treat object-store listing as the source of table membership.
- Local containers use **named volumes**, not bind mounts into macOS paths (cross-VM file I/O is slow).

### 4.4 Operational state
PostgreSQL stores LakeIndex-owned state only: catalog connection records (secrets outside the
DB), scan checkpoints and job state, normalized query observations, recommendations and
approval state, the index registry (`index_artifacts`, `index_ingest_state`, migration V3) and
benchmark runs. It never acts as an alternative Iceberg catalog; a rebuildable cache of Iceberg
metadata is acceptable. Index artifacts are immutable rows keyed by table UUID + file identity
(path, size) + field ID + index type + format/builder version; no cascade from `iceberg_tables`
silently deletes index history. Locally, one PostgreSQL container may host both the Polaris and
LakeIndex databases to save memory.

### 4.5 Runtime placement
- **Container VM:** Trino, Polaris, RustFS, PostgreSQL. Trino stays containerized because current
  Trino releases require JDK 25 while LakeIndex and Spark stay on JDK 21.
- **Host JVMs:** LakeIndex control plane and the Spark maintenance job run natively (arm64 JDK 21).
  This keeps Spark out of the capped VM memory and avoids nested-VM overhead. (PLAN D1 — validated
  in Phase 0b.)
- Services talk over REST, JDBC/HTTP and the S3 API only.

### 4.6 Benchmark variant creation
- `bench_opt` is a **physical copy** (CTAS through Trino) of the four tables the six queries use:
  `lineitem`, `orders`, `customer`, `part`. No views, so the query SQL is identical in both variants.
- No shallow clone sharing data files with `bench_base`: dropping or purging one variant could
  delete files the other still references. (PLAN D2.)

## 5. Metadata model

### 5.1 Logical identity
Use the Iceberg **table UUID** as table identity, not catalog/namespace/name.

A snapshot record includes: table UUID; snapshot ID and parent; sequence number where available;
schema ID; partition-spec ID; sort-order ID; timestamp; manifest-list reference; branch/tag
reference when available.

A data-file record includes: table UUID; path; content type (data / position-delete /
equality-delete); format; size; record count; spec ID and partition tuple; sequence information;
field-ID-keyed column metrics; sort-order ID where recorded.

A file may belong to many snapshots. Store snapshot-to-file membership separately from the
physical file record, and reuse valid inspection results when file identity is unchanged.

### 5.2 Physical inspection (increasing cost order)
1. Iceberg manifest metrics (already available — avoid opening Parquet files).
2. Parquet footer and row-group metadata.
3. Column-chunk metadata and encodings.
4. Page-index structures only when present and supported.
5. Optional targeted range reads.

Never scan all column values for routine metadata refresh. Key physical metadata by field ID.
Distinguish missing statistics from empty statistics; respect physical/logical types,
signedness, decimal scale, timestamp semantics and null ordering; treat truncated statistics
conservatively. Cache only immutable results, keyed by table UUID + file identity + inspector
version.

Phase 3 implementation: manifest metrics answer file-level pruning but carry no row-group or
column-chunk offsets, encodings or page-index references, so the inspector reads the trailer and
footer only (never data pages). It inventories row groups and column chunks by Parquet `field_id`;
a missing or non-positive field ID is reported as unmapped rather than resolved by name. Sizes,
offsets, codecs, encodings, null/NaN/distinct counts and raw bounds are preserved; missing
statistics, empty statistics and zero nulls remain distinct. Bounds are usable only when
decodable and exact. `BYTE_ARRAY` bounds require the footer's `is_*_value_exact` flag; parquet-mr
1.18.2 leaves it unset, so string bounds are recorded but excluded from locality. Column-index and
offset-index presence is detected per chunk and never assumed; their structures are not parsed in
the MVP. Locality compares row-group intervals only within one value kind and counts unusable
bounds instead of treating them as non-overlapping. Only successful inspections are cached; a
change of inspector version is a cache miss.

### 5.3 Workload observations
Per completed query: engine and version; query ID and normalized fingerprint; query text or
redacted form; referenced tables/columns if parsable; predicate columns/operators/literal
classes; join keys and aggregation columns; elapsed and CPU time; physical/processed input
bytes and rows when the engine supplies them; success/failure; timestamp.

Rules: the receiver acknowledges quickly and persists via a bounded queue; duplicate events are
idempotent; literals are redacted **before** persistence by default; unparsable queries are
recorded as *unclassified* rather than guessed; physical bytes come from engine statistics, never
inferred from query text.

### 5.4 Sidecar index identity, lifecycle and coverage

- Identity of an artifact: **table UUID + data-file identity (path + size) + field ID + index
  type + format version + builder version**. Field IDs, not names, are authoritative across
  schema evolution. Data files are immutable in Iceberg, so one artifact serves every snapshot,
  branch and tag that references the file — branches/time-travel need no index rebuild.
- Ingest is incremental and read-only toward Iceberg: it reads the table's current snapshot
  membership, skips files that already have current-version coverage for the requested fields
  and types, reads each remaining file at most once, writes sidecars under the LakeIndex prefix
  and registers rows transactionally. It never commits, rewrites or deletes data files.
- Two ingest read tiers: the metadata tier (range-blocks, xray, synopsis) reads only the
  Parquet footer and, when present, the page index; the bloom tier reads the indexed column's
  values once (data pages). Per-file failures are isolated and leave that file uncovered.
- Coverage/authority: lookup resolves a snapshot through the inventory
  (`iceberg_snapshot_files`) and the registry. Files with no usable/compatible artifact are
  returned as `fallback` candidates (whole-file fetch); a corrupted, missing, stale-version or
  identity-mismatched artifact behaves exactly like a missing one. The snapshot must exist in
  the LakeIndex inventory (`lakeindex sync`); an unknown snapshot is reported, not treated as
  empty.
- Orphan sidecars are only eligible for cleanup once no live snapshot/branch/tag references
  their data file; sidecars are never authoritative and deleting them is always safe for
  correctness (only performance is lost).
- Freshness and branch visibility: ingestion is triggered by `lakeindex index build`, the
  optional polling `lakeindex index watch` scheduler, or an external scheduler; ingest state
  (`last_snapshot_id`, `last_ingested_at`, counts, bytes read) is exposed through
  `index status` / `GET /v1/status`. Lookup first asks the inventory for snapshot membership;
  when the inventory has no walked membership for a snapshot (branch, tag or historical
  snapshot), it resolves membership read-only through the catalog
  (`CatalogAdapter.loadSnapshotMembership`) and joins the registry by immutable file identity.
  A snapshot that is no longer present in the catalog is reported as unknown; a not-yet-indexed
  file in a resolvable snapshot falls back normally.

Phase 4 implementation: the receiver is a JDK HTTP server that accepts one completed event per
POST. It validates and decodes on the request thread, offers the observation to a bounded queue and
returns 204 before any database write; a full queue returns 429 so the Trino listener retries, and a
malformed body returns 400 without affecting other requests. Idempotency is an `event_id` of
`<engine>:<queryId>:completed` in the database plus a bounded in-memory LRU. Trino's HTTP listener
is mounted by Compose and posts to the host receiver on port 8091 through `host.docker.internal`.
Only completed events are persisted; created events are acknowledged and ignored.

Redaction is a scanner, not a regex over a known query set. It strips comments (they often copy
literals), replaces string, numeric and typed literals with `?`, folds unary signs into their
literal, collapses comma-separated placeholder lists, lowercases unquoted words and canonicalizes
whitespace; quoted identifiers keep their case. The fingerprint is SHA-256 of that canonical
literal-free form, so executions that differ only in constants share one fingerprint. The raw query
is used only in memory for analysis.

Agentic telemetry (Phase 8 extension): optional bounded `probe_id`/`session_id` identifiers join
`probe_phase`/`probe_intent` on `workload_query_events` (V5 migration); malformed labels reject
the event. In addition, the lookup service records one `lookup_probe_events` row per lookup
request with table/snapshot, probe/session/phase/intent, literal-free predicate shape + SHA-256
hash, requested fields, outcome/error code, coverage/fallback/pruned/truncated counts, cache
hit flag and latency; no raw predicate or literal is stored in lookup telemetry.

Calcite supplies tables, predicates with operator and literal class, projection columns, join keys,
aggregation inputs and group-by columns from syntax alone; it has no schema and never guesses
column ownership. A query it cannot parse is *unclassified* with a reason that contains only the
error class and parser position, never the SQL. Aggregation sums elapsed time, CPU time, physical
and processed bytes/rows, output and peak memory exactly as reported, per fingerprint; a missing
metric stays missing. "High-use" is an explicit execution-count threshold, not a hidden rank: the
six-query quick profile uses the default of 1, and larger workloads raise it.

## 6. Layout optimization and advisor

### 6.1 Actions (output stays ordinary Iceberg + Parquet)
The default plan v2 emits **sidecar index actions** (`build-sidecar-index`: index types per
field) plus non-executable **guidance** entries (writer page-index/bloom emission, stock-reader
session settings, optional multi-column z-order/Hilbert layout suggestion). Sidecar builds never
change data files. **Rewrites are off by default**: sort-based rewrite and bin-pack compaction
remain manual maintenance tools (`MaintenanceBackend` / `SparkMaintenanceBackend`,
`SortedLayoutPrep`) and are recommended only when a policy opts in. Two explicit modes exist:
`recommend_rewrites: true` is the legacy benchmark planner (rewrites only; the TPC-H quick
benchmark profile uses it to preserve the Phase 7 contract); `limited_rewrites: true`
(`policy.limited.yaml`) keeps sidecar index recommendations and adds bounded sort-rewrite
recommendations only for tables not already sorted by the candidate field, with positive net
value, under `rewrite_byte_budget`, `rewrite_wall_clock_budget` and `max_tables_per_run`.
Execution of a limited rewrite is the separate manual `lakeindex maintenance rewrite` command
(validates the policy/snapshot/field/budgets and prints a preview; `--confirm` runs the Spark
rewrite through `SparkMaintenanceBackend`). Manifest rewrite and metrics-mode configuration
remain manual/operational concerns; locality analysis uses file-level and row-group min/max
overlap plus Parquet inspection data.

### 6.2 Policy-driven decisions (no benchmark knowledge in the advisor)
The advisor is generic: it contains no table or column names. All thresholds come from a
`policy.yaml`:

- `min_table_bytes` — below this, no action is planned,
- `min_expected_file_prune_fraction` — legacy rewrite gate,
- `target_file_size_bytes`,
- `rewrite_byte_budget` and `rewrite_wall_clock_budget` per run (legacy/manual rewrite path),
- `max_tables_per_run`,
- `benefit_amortization_windows` — how many observed workload windows an action is expected to
  pay back over (a one-time build/rewrite is compared with recurring engine bytes avoided),
- `recommend_rewrites` — **false by default**; true only for the legacy benchmark policy,
- `limited_rewrites` — **false by default**; true enables the bounded index + limited-rewrite
  planner (`policy.limited.yaml`); cannot be combined with `recommend_rewrites`,
- `sidecar_index_enabled` — default true,
- `index_byte_budget` and `index_wall_clock_budget` per run (conservative read-once build bound),
- `min_expected_index_prune_fraction`,
- `max_indexed_fields_per_table`.

Three policies exist:

| Policy | Purpose |
|---|---|
| `policy.default.yaml` | Conservative production-like defaults. On TPC-H SF1 the advisor **may legitimately return "no optimization"** because the tables are small. A test asserts this. |
| `policy.limited.yaml` | Opt-in limited rewrite mode: scaled-down thresholds plus `limited_rewrites: true`; emits index actions and gated sort rewrites for unsorted eligible tables. |
| `bench/tpch-sf1-quick/policy.yaml` | Benchmark profile: scaled-down thresholds so SF1 tables are eligible. A test asserts it selects the expected candidates **from workload and metadata evidence**, not from a hard-coded list. |

This keeps the advisor honest and unit-testable: the benchmark does not bend the product logic;
it supplies a different policy.

### 6.3 Cost model
Deterministic heuristics first; no ML before real observations exist.

```
benefit(a)   = Σ over fingerprints q: frequency(q) × estimated_bytes_avoided(q, a)
net_value(a) = benefit(a) − rewrite_io_cost(a) − maintenance_cost(a)
                          − storage_cost(a) − operational_risk_penalty(a)
```

Do not recommend a sort column merely because it appears in queries; weigh predicate frequency,
selectivity, current locality, table size and rewrite cost. Every recommendation records: input
evidence, chosen action, estimated rewrite bytes, expected benefit, confidence/unknowns and safety
constraints. Plans carry rewrite-byte and wall-clock budgets. Plan and apply are separate; default is dry-run.

Index-first cost model (plan v2, default path): for a candidate (table, field) the expected
index prune fraction is estimated from the same file-level locality arithmetic (block geometry
is read at build time); benefit is `amortization windows × attributed engine bytes × prune
fraction`. Costs are a conservative read-once build bound (`indexBuildBytes = table bytes`;
metadata-tier reads only footers/page indexes and bloom-tier reads one column, so neither
exceeds one full read), sidecar storage (`2 %` of data bytes documented heuristic; measured
page-index overhead was ~0.11 %), and no rewrite amplification/sort-conflict penalty. Every
estimate records unknowns and assumptions; missing bounds or engine bytes make it `low`
confidence and never invent precision. Index type selection is deterministic from predicate
operators: equality/`IN` → range-blocks + bloom-blocks + xray + synopsis; range predicates →
range-blocks + xray + synopsis; other filters → range-blocks + synopsis; probe phase
annotations are carried as evidence. No ML.

Phase 5 implementation: evidence is assembled from current-snapshot inventory plus redacted
telemetry. A workload table name resolves to a UUID only when it matches exactly one inventoried
table; an unqualified column resolves to a field ID only when it is unique across the query's
referenced tables. Missing, ambiguous or type-unsafe evidence is excluded fail-closed and recorded
as an unknown — names are never guessed. Bounds are decoded only for truncation-free sortable types
(date/time/timestamp/integer/floating/boolean/decimal); string, UUID and binary bounds may be
truncated (D13) and never contribute locality. File intervals reuse the Phase 3 locality arithmetic,
and the expected file-prune fraction is `overlapPairRatio × (N−1)/N` over N files with usable
ranges. The cost model uses bytes as its common unit: `benefit = amortization windows × attributed
engine bytes × prune fraction`, with rewrite I/O, maintenance, storage, operational-risk and
sort-conflict penalties subtracted. Plans are deterministic: no wall clock is stored, every
collection is sorted, and the plan ID is SHA-256 of the plan body. Apply is a separate Phase 6 step
and must verify the recorded snapshot and schema first.

### 6.4 Index structures (staged)

| Stage | Structure | Role |
|---|---|---|
| MVP | Iceberg file metrics + Parquet footer stats | File pruning, layout scoring |
| MVP | Row-group min/max and null counts | Locality analysis |
| MVP (Phase 8) | Sidecar `range-blocks` (pages or row groups) | Conservative block min/max pruning |
| MVP (Phase 8) | Sidecar `xray` | Candidate row-block → page byte spans when the OffsetIndex tiles the row group (dictionary page included), else one row-group column-chunk span; builder v2 |
| MVP (Phase 8) | Sidecar `bloom-blocks` | Equality/`IN` block filtering (built by reading column values once) |
| MVP (Phase 8) | Sidecar `synopsis` | File-level column facts for cheap agent exploration |
| Later | Inverted string indexes, DataSketches statistics | Categorical/text and NDV synopses |
| Later | Join synopses, aggregate materializations | Repeated joins/aggregations |

A sidecar helps only when a consumer consults it. The stock Trino baseline is preserved through
in-file page indexes/bloom filters and writer/read-setting guidance; the lookup service and
protocol v1 serve probes and adapters. The first-party reference scan adapter (`lakeindex-adapter`)
is tested end to end over HTTP protocol v1, reads only candidate files/row ranges with parquet-mr
row-range filtered reads, and verifies results against a full scan; a Trino/DuckDB plugin or
Velox native connector is not claimed.

### 6.7 Sidecar index layer (FloeScan-leaning)

- **Row blocks.** A sidecar's blocks are the Parquet pages when the `ColumnIndex`/`OffsetIndex`
  exists and its row ranges tile the row group; otherwise the row group is one block. This lets
  legacy files written without page indexes (e.g. by Trino) gain block-level skipping without a
  rewrite. Blocks must tile `[0, rowCount)` exactly; a partial/overlapping block list is never
  used to prune (it becomes a fallback).
- **Index payloads.** `range-blocks`: per block conservative lower/upper bounds + all-null flag.
  `xray` (builder v2): when a complete page index exists, per page block the page's compressed
  byte span (page offsets/compressed sizes from the Parquet OffsetIndex), plus the dictionary
  page span when the column chunk has one; otherwise one conservative row-group column-chunk
  span. The planner intersects candidate row intervals with xray blocks and deduplicates
  repeated dictionary spans. `bloom-blocks`: deterministic FNV-1a double-hashed bitset per block
  (v1 params 8 bits/element, 5 hashes) over a canonical value encoding; format v2 stores each
  block as raw or deflate-compressed bytes with explicit lengths/encoding marker; bloom fields
  can be selected per table/field during ingest; NaN and cross-kind queries are never pruned by
  a bloom. `synopsis`: row count, row-group count, page-index presence, and per-file
  null/distinct/bounds facts when derivable.
- **Conservative fallback.** Missing, incomplete, corrupt, unsupported-version or
  identity-mismatched artifacts are treated as absent. A file is returned as `fallback` when
  its predicate cannot be evaluated from complete range indexes; an unindexed conjunct in an
  `AND` contributes no constraint while indexed conjuncts may still prune; an unknown term in an
  `OR` forces fallback. `IN` is equality-or; empty expressions are match-all only when the
  record count is known. Delete files still apply at read time; candidates are a row superset.
- **Lookup/synopsis service (protocol v1).** `POST /v1/lookup` accepts `{table, tableUuid?,
  snapshotId, predicate{and|or|comparison|in}, fields?, maxBlocks?, maxBytes?, phase?, intent?}`
  and returns `{protocolVersion, tableUuid, snapshotId, coverage{totalFiles, indexedFiles,
  fallbackFiles, prunedFiles, complete}, candidates[{file, fileSizeBytes, fallback, rowRanges,
  byteRanges, estimatedRows}], truncated}`. `GET /v1/synopsis` returns per-file column
  synopses. `GET /v1/status` returns registry coverage counts. `maxBlocks`/`maxBytes` implement
  satisficing early-stop responses with `truncated: true`; clients must not treat a truncated
  response as absence. Lookup artifact loading is lazy per request: only registry artifacts for
  the expression's and projection's field IDs and the index types actually needed are fetched
  and decoded (range blocks always for predicate fields, bloom blocks only for equality/`IN`,
  xray only when predicate/requested fields are non-empty; synopses are loaded only by the
  synopsis endpoint). The service uses bounded request bodies/threads/timeouts and never logs
  literals.
- **Caching and agentic workload.** Lookup answers are cached in a bounded LRU keyed by table
  UUID + snapshot ID + canonical predicate + fields + limits + artifact signature; redundant
  agent probes with the same shape reuse entries, and a different snapshot can never hit another
  snapshot's answer. Optional probe annotations (`probe_phase`: metadata_exploration /
  solution_formulation; `probe_intent`: bounded label ≤ 64 chars `[A-Za-z0-9_-]`; `probe_id` /
  `session_id`: bounded identifiers ≤ 128 chars) can be supplied in the workload descriptor
  (`probe_phase`, `probe_intent` keys), as optional root-level fields in an event body, or in the
  lookup request JSON; they are validated, stored as nullable columns and never contain query
  literals. Lookup requests persist a `lookup_probe_events` row (predicate shape/hash only).
  The advisor carries probe phases as evidence; no ML. Serving is bounded: optional bearer auth
  (`LAKEINDEX_LOOKUP_TOKEN`, compared in constant time), a fixed request thread pool and
  `--max-concurrent-requests` admission limit (503 when saturated), request body cap and explicit
  request timeouts; the token is never logged. `GET /v1/status` includes registry coverage and
  ingest freshness (last snapshot/time, indexed/failed counts, bytes read).
- **Explicit non-goals of the index layer.** No own SQL engine, NVMe driver, transcoding,
  native runtime, sub-10 ms/QPS claim, or Trino/DuckDB plugin/engine adapter in this release.
  The optional first-party reference scan adapter consumes the HTTP lookup protocol and reads
  candidate Parquet row ranges; it is not a SQL engine. Rewrites are not triggered automatically.

### 6.5 Later candidate: multi-column clustering
Recent Iceberg releases add Hilbert clustering for Spark 4.1 alongside sort and z-order. It is a
possible later candidate for multi-column predicates (e.g. TPC-H Q6), after single-column sort
results are measured. Not part of the MVP.

### 6.6 Firebolt-inspired principles
Adopt principles, not the proprietary format: locality-aware sorting, coarse-to-fine pruning,
sparse range summaries, small metadata close to data, multi-tier caching, workload-aware
maintenance, separation of logical table state from acceleration metadata. Do not claim to
reproduce Firebolt internals.

## 7. Maintenance transaction and safety model

### 7.1 Flow
1. Read and pin the current snapshot.
2. Build an immutable plan: source snapshot ID, selected files/actions, sort order by **field ID**, budgets.
3. Run the rewrite through Iceberg's `RewriteDataFiles` action (sort or bin-pack) to new Parquet
   files. Partial progress is disabled, so the action produces one atomic replacement commit.
4. Commit through Iceberg's optimistic concurrency protocol.
5. On incompatible change, fail or replan — never apply a plan against a different state.
6. Verify the committed snapshot, record counts and file membership; mark unchanged files'
   derived metadata reusable, changed files stale.
7. Never delete old files directly. Old snapshots/files follow normal Iceberg retention and an
   explicit expiration/orphan-cleanup policy.

### 7.2 Field-ID ↔ name resolution at apply time
Plans store field IDs. Spark/Iceberg sort specifications are expressed by column name, so the
backend must (a) check the table UUID and schema ID against the plan, (b) resolve each field ID
to its **current** name, (c) validate a supported primitive type, and (d) fail closed if any ID
no longer exists. A rename test is mandatory.

### 7.3 Conflict policy

| Change since the plan's snapshot | Action |
|---|---|
| None | Proceed |
| Only new data files appended; none selected for rewrite touched | Proceed; new files are simply not rewritten; record it |
| A selected file removed or replaced; new delete files that apply to selected files; overwrite | Abort and replan |
| Schema change touching a selected field ID; sort-order or spec change | Abort |
| Anything unrecognized | Abort |

Iceberg's own commit-time validation is an extra safety net, not a substitute. What the pinned
version validates must be covered by an integration test.

Phase 6 validation implementation: the plan pins table UUID, source snapshot, source schema,
partition-spec ID, default sort-order ID and selected data/delete file paths. Validation reads
`snapshotParents` from table metadata to prove the source is an ancestor of the current snapshot and
reads the current snapshot's operation/summary to distinguish append from replace/overwrite/delete.
The source schema must still be present; the selected field ID must resolve in the **current**
schema with the same type. A rename therefore proceeds using the current name (the mandatory rename
test), while a removed or retyped field fails closed. No change and append-only changes (with every
selected file still live and no new delete files) pass validation; rewrite execution is stricter
(below) and requires the source snapshot to still be current. Delete files, replace/optimize,
overwrite, selected-file loss, spec/sort changes, diverged history and unrecognized operations abort.
Every conflict-policy row is exercised against real Polaris/Iceberg/Trino snapshots; no transaction
is mocked. Rewrite execution is a separate step behind `MaintenanceBackend`.

Rewrite execution (Phase 6): `SparkMaintenanceBackend` wraps the catalog validation. It re-runs
validation immediately before executing and requires the live snapshot and data/delete file sets to
equal the validated plan; otherwise it returns `RewriteScopeChanged`. This guard exists because
Iceberg's rewrite action scans the current snapshot and has no file-path filter, so an append after
validation would widen the rewrite beyond the plan. The action uses
`partial-progress.enabled=false`, `rewrite-all=true`, the plan's target file size,
`use-starting-sequence-number=false` and `remove-dangling-deletes=true`. Sort order is built from the
validated field ID resolved against the Spark table's current schema. The commit carries
`lakeindex.plan-id`; after the action the backend verifies through the catalog adapter that the new
snapshot descends from the source, carries the marker, removed every selected data file, produced no
new delete files, and that the action's rewritten file/byte counts match the plan. Applied position
and equality delete files become dangling at the new sequence number and are removed in the same
action.

### 7.4 Lifecycle after a rewrite
New appends erode locality. LakeIndex recomputes the locality score on new snapshots and flags
*drift* when it exceeds a policy threshold (it never rewrites automatically). Whether to set the
table's write order after a rewrite is an open decision (PLAN D6); the MVP does not change it.

### 7.5 Cooperative cancellation
Cancellation is cooperative. The backend records a unique Spark job group and tag and registers a
listener that cancels active Iceberg `REWRITE-DATA-FILES-*` jobs with `SparkContext.cancelJob`. It
never interrupts a thread, stops the Spark context or kills a commit. Because partial progress is
off, a cancelled or failed rewrite leaves the table on its old complete snapshot. If cancellation
arrives after the commit started, the commit is allowed to finish; the result is verified and records
`cancellationRequested`. The plan's `beforeSnapshotId` is the source snapshot and `afterSnapshotId`
is the committed current snapshot (which may include a follow-up dangling-delete commit).

## 8. Correctness invariants

- LakeIndex must never change query results.
- A stale, missing or invalid index is a cache miss, not a reason to omit data.
- Unknown, null, NaN, truncated or unsupported statistics are never proof of irrelevance.
  Pruning false positives are acceptable; false negatives are correctness bugs.
- Delete files and row-level delete semantics are preserved. Do not claim general Iceberg
  correctness from append-only tests: a delete-file fixture is required (TPC-H has none).
- Columns resolve by field ID across schema evolution.
- No commit is based on an obsolete snapshot. No direct deletion of possibly live files.
- Sidecars are never authoritative table state and never bypass Iceberg authorization.
- Missing, stale, corrupt, incomplete, unsupported-version or identity-mismatched sidecar
  artifacts fall back to normal scan behavior; they never drop files or rows. Sidecar builds
  and reads never commit, rewrite or delete Iceberg data files.
- Lookup candidate sets are conservative supersets of matching rows (false positives allowed,
  false negatives are correctness bugs); Iceberg delete-file semantics are preserved by readers.
- Sidecar registry rows are immutable and never cascade-deleted with inventory rows; sidecars
  referenced by any live snapshot/branch/tag are never deleted.

## 9. Engine integration

- **MVP:** stock Trino Iceberg connector reads both benchmark variants through Polaris.
  LakeIndex changes physical layout only through Iceberg-supported rewrites (now manual/opt-in)
  and otherwise writes derived sidecars outside the table's data namespace. Trino JDBC runs
  benchmark queries; the Trino HTTP event listener supplies telemetry. Stock readers are advised
  (guidance only) to keep `parquet_use_column_index` and `parquet_use_bloom_filter` enabled.
- **Protocol v1 (Phase 8):** the engine-neutral lookup/synopsis protocol is served by
  `lakeindex index serve` over HTTP (`/v1/lookup`, `/v1/synopsis`, `/v1/status`).
- **Reference scan adapter (Phase 9, 2026-12-20):** `modules/lakeindex-adapter`
  (`./lakeindex-adapter query --lookup-url URL --request lookup-request.json`) consumes protocol
  v1 over HTTP, obtains snapshot membership and data-file FileIO from the catalog, reads only
  candidate files and row ranges through parquet-mr's `readFilteredRowGroup(RowRanges)` (page
  filtering when a Parquet page index exists), evaluates the predicate locally, and compares
  row count + SHA-256 digest against a full scan of the same snapshot. It fails closed on
  truncated lookup responses (full-scan fallback), unknown candidate paths and delete files.
  It is a first-party reference adapter, not a Trino plugin or DuckDB extension.
- **Later:** a Trino plugin or DuckDB extension may add in-engine execution after the
  stock-reader gap is measured; a native Velox adapter needs C++ glue and is out of the
  Scala-only MVP. Never claim Trino/DuckDB consumes sidecars without a tested plugin. The
  reference adapter's end-to-end results are recorded in `PLAN.md` Measurements.

## 10. Benchmark architecture

### 10.1 Suite and hypotheses
TPC-H SF1 engineering regression suite: Q1, Q3, Q6, Q12, Q14, Q19. It is **not** an official
TPC-H result.

| Query | Key predicates | Hypothesis for sort(`l_shipdate`) / sort(`o_orderdate`) |
|---|---|---|
| Q1 | `l_shipdate` ≤ cutoff (covers almost all rows) | No gain expected — regression canary |
| Q3 | `o_orderdate` < d, `l_shipdate` > d, join keys | Possible gain on `orders` pruning; partial on `lineitem` |
| Q6 | `l_shipdate` one year, discount, quantity | Strong candidate |
| Q12 | `l_receiptdate` one year, ship mode, date comparisons | `l_receiptdate` follows `l_shipdate` closely, so partial gain *may* appear — measure |
| Q14 | `l_shipdate` one month | Strong candidate |
| Q19 | partkey, quantity, ship mode (no date) | No gain expected — regression canary |

These are hypotheses to confirm or refute, never promises. Q1 and Q19 guard against regressions.

### 10.2 Variants and fairness
- `bench_base`: seeded tables, default (unsorted) layout.
- `bench_opt`: physical copy of the four query tables; the advisor selects the rewrite; Spark applies it.
- Same Trino instance, connector, catalog, object store, resource limits, JDBC session settings and
  **byte-identical SQL text**: queries use unqualified table names and the JDBC URL selects
  catalog/schema.
- **Small-file profile:** SF1 tables are small, so with default file sizes they would be one or
  two files and file-level pruning could not show. Both variants are created with the same small
  target file size (initial value in PLAN D3) through Trino's `target_max_file_size` table property,
  which is stored as Iceberg `write.target-file-size-bytes`; the catalog-level equivalent is
  `iceberg.target-max-file-size`. The target must be small enough that `lineitem` has enough files
  for pruning to be observable. Lowering the size changes the benchmark scale, not the product
  logic; it is documented in every report.
- **Confound:** a rewrite also changes file counts and sizes. An optional control variant
  `bench_ctrl` (bin-pack only, same target size) separates compaction effects from sorting
  effects. It is off by default because of the time budget (PLAN D11).

### 10.3 Dataset rules
- Trino's deterministic `tpch.sf1` connector is the generator; materialize into Iceberg v2/Parquet
  tables through Polaris. Never measure against the on-the-fly connector.
- Set metrics mode so filter columns have usable bounds. Trino 484 does not expose Iceberg's
  `write.metadata.metrics.*` table properties: its `extra_properties` whitelist rejects them, so
  `full` metrics cannot be requested through the pinned connector. The seeded tables keep Trino's
  writer defaults — full min/max for numeric and date columns, string bounds truncated to 16
  characters with upper bounds raised conservatively — and `make bench-seed` verifies that every
  workload filter column has non-null lower and upper bounds, recording the result in the inventory
  (PLAN D13).
- Check the materialized column types (the generator may produce floating-point instead of
  decimal columns); this decides the equivalence rule below.
- Seeding is persistent and outside the evaluation budget; keep seeded volumes and images.

### 10.4 Result equivalence
Equivalence is checked before any performance comparison:

1. Equal row count.
2. Exact equality on all non-floating columns after deterministic row ordering.
3. Floating-point columns compare within a documented relative tolerance (initial 1e-9, recorded in
   the report), because aggregation order differs between layouts and floating sums are not
   order-independent.
4. A canonical digest over rounded values is recorded for convenience; the tolerance check is authoritative.
5. Queries with `LIMIT` must have a total order, or the comparison is invalid and flagged.

### 10.5 Measurement protocol
1. **Profiling pass** on `bench_base`: each query once. Events flow to the collector and become
   the evidence for the advisor; the pass doubles as the baseline warm-up.
2. After the rewrite, one **warm-up pass** on `bench_opt` (discarded).
3. **Measured repetitions** per query/variant (initial 3; PLAN D7), order alternating by repetition
   to reduce order bias. Report every repetition plus median and minimum.
4. Collect from engine statistics when available: elapsed, CPU, physical and processed input
   bytes/rows, planning/queue time. Anything absent is `unavailable` — never invented.
5. Record per table: file count and bytes, size distribution, row-group count, range overlap for
   workload predicate columns, rewrite bytes and time.

Phase 7 implementation: the runner (`lakeindex.benchmark.bench.BenchQuick`, staged as
`./lakeindex-bench` by `sbt benchmark/stage` and launched by `scripts/bench-quick.sh` under
`caffeinate -is`) executes stages 1–7 in one process under a single monotonic 27-minute deadline.
Stage 2's completed events are the only advisor evidence: observations are loaded since the run
started, so stale events with identical fingerprints from earlier runs cannot inflate the estimate,
and the runner waits (bounded, 30 s) for each profiling query's event by Trino query ID. The plan is
written next to the report as `bench-quick-<stamp>.plan.json`; a no-op plan or an action outside the
four copied tables fails the run fast with a written report. Stage 5 resolves each plan action onto
`bench_opt` by the sort field's **name** in the variant's current schema, requiring exactly one
match whose field ID equals the plan's (the copy is `SELECT *` of the same column list; a mismatch
fails closed). Per-execution engine metrics come from the trino-jdbc progress monitor (`QueryStats`:
elapsed, CPU, physical and processed bytes, processed rows, planning+analysis, queue); the driver
does not expose `physicalInputRows`, so that field is joined from the persisted engine event by
query ID and stays `unavailable` when the event is missing. Captured statistics are trusted only
when the query state is `FINISHED`.

### 10.6 Time budget (the 30-minute contract)

Wall clock from `make bench-quick` start to report written must not exceed **30 minutes** on the
§11 profile. The runner enforces a **27-minute hard deadline** on a monotonic clock; the final
3 minutes are margin for cancellation, cleanup and the partial report.

| # | Stage | Budget |
|---|---|---|
| 1 | Preflight (`doctor`, health checks, run init) | 1.5 min |
| 2 | Profiling pass on `bench_base` (6 queries, events ingested) | 1.5 min |
| 3 | Metadata sync + workload analysis + advisor plan | 2.0 min |
| 4 | Reset + physical copy of four tables into `bench_opt` | 3.0 min |
| 5 | Sorted rewrite of selected tables (Spark) | 6.0 min |
| 6 | `bench_opt` warm-up + measured repetitions (initial 3 × 2 variants × 6 queries = 36) | 8.0 min |
| 7 | Equivalence verification + report | 2.0 min |
| | **Planned total** | **24.0 min** |
| | Contingency (stage overruns) | 3.0 min |
| | **Hard deadline** | **27.0 min** |
| | Process margin to the ceiling | 3.0 min |
| | **Ceiling** | **30.0 min** |

These are allocations, not predictions. Replace them with measured p50/p95 values after Phase 1
and Phase 7 (PLAN Measurements log).

### 10.7 Deadline behavior
- Stage overruns consume the contingency. If the remaining time cannot fit stage 6 as configured,
  repetitions may be reduced (minimum 1) and the report flags it; they are never increased, and
  equivalence verification is never skipped.
- At the hard deadline: cancel active Trino statements via JDBC; send Spark a cooperative cancel.
  Do not kill a commit in flight — wait a short grace period, since an Iceberg commit is atomic
  and leaves either the old or the new snapshot. Then write a partial report with completed
  stages, in-flight work and an explicit timeout status.

Phase 7 implementation: a `DeadlineWatcher` daemon fires the shared `CancellationToken` once at
expiry; the token cancels Spark rewrite jobs cooperatively and cancels the active Trino statement
through the JDBC executor. `LAKEINDEX_BENCH_DEADLINE` is a shrink-only environment override that
can lower `--deadline` for a forced-timeout drill (malformed values fail closed) and is recorded
in the report notes. The run then has a 90-second grace to unwind and write its report; if
the grace expires first, the watcher writes the partial report from a synchronized state snapshot
and terminates the process. The per-repetition estimate for the reduced-repetition rule is
measured from the profiling pass (2 × Σ stage-2 elapsed × 1.5 safety factor), and repetitions are
only ever reduced (minimum 1) and flagged. Equivalence is computed from whatever paired
repetitions exist, including in a timed-out run, and is always evaluated before aggregates;
aggregates stay `unavailable` unless the run completed and the results were equivalent. The
report carries a stages section with each stage's planned allocation, elapsed time, overrun and
consumed contingency, and `RunStatus` is `Failed` whenever the equivalence gate fails.

### 10.8 Report contents
Git commit and dependency versions; host (OS, chip, memory), container VM memory, power source and
thermal state at start and end; dataset identity, table UUIDs, baseline/optimized snapshot IDs;
policy used and target file size; per query/variant/repetition metrics; equivalence status and
tolerance; per-table file counts/sizes before and after; rewrite bytes, duration and output file
count; aggregate bytes-read reduction and latency ratios; warnings for unavailable metrics,
reduced repetitions, suspect thermal state or timeout. Formats: JSON, CSV, Markdown.

### 10.9 CI policy
Correctness (result equivalence, snapshot safety, no false negatives) is a hard gate.
Performance is a trend signal with noise tolerance, never a hard CI failure on a fixed
percentage.

### 10.10 Out-of-band sidecar index experiment (Phase 8)
`make index-experiment` runs `IndexExperimentMain` locally (no infrastructure): it builds
metadata-tier and bloom-tier sidecars for a deterministic Parquet fixture and reports build
reads/bytes, sidecar sizes, candidate rows/ranges/bytes, exact row coverage (no-false-negative
gate) and lookup-planning latency. It is **not** part of the 30-minute `make bench-quick`
contract and does not change any budget stage/table. The local filesystem has no object-store
RTT, so object-store latency is reported as `unavailable`; modeled sensitivity assumptions are
never presented as measured network latency. Real SF1/SF10/taxi runs are covered by §10.12 and
recorded in `PLAN.md` Measurements only when run. `make wide-sensitivity` runs
`WideTableSensitivityMain` locally: a first-party wide fixture (sorted key + configurable payload
columns, metadata-tier range/xray/synopsis sidecars) measures narrow, eight-column and
full-projection point candidates plus a wide range candidate, verifies exact-row no-false-negative
coverage, and reports candidate bytes as a fraction of the file; its filesystem has no
object-store RTT. The explicit object-store latency sensitivity model is reported by the
real-dataset profile (§10.12).

### 10.11 Agentic evaluation profile (`make bench-agentic`, Phase 8 extension)
A separate profile from the 30-minute `bench-quick` contract (which stays unchanged). It runs
the deterministic probe trace `bench/agentic/agentic-workload.json` against the real lookup HTTP
service (in-process, ephemeral port) and conservative planner on a local Parquet fixture, with
metadata-exploration synopsis probes, solution-formulation point/equality/range/IN/wide/fallback
probes, redundant probes, satisficing truncation, branch/other-snapshot isolation and a
concurrency burst. Hard gates: optional bearer auth required, all probe requests HTTP 200,
zero lookup false negatives against exact fixture-row evaluation (non-truncated responses),
unindexed-field fallback, expected truncation, snapshot-scoped cache isolation and concurrency
HTTP success. Reported metrics: fixture build reads/bytes/time, sidecar bytes by type,
per-probe cache hits/misses, latency p50/p95/p99, candidate rows/bytes and coverage, and
concurrency QPS. It is explicitly planner/HTTP-level evidence: no Trino/DuckDB engine
integration exists (the separate reference scan adapter is measured in Phase 9), the
fixture filesystem has no object-store RTT, and the run is not part of the 30-minute budget or
by itself a paper-grade performance benchmark.

### 10.12 Real-dataset agentic profile (`make bench-agentic-real`, Phase 8.8)
A separate live-infrastructure profile driven by `bench/agentic/real-datasets.json`
(`RealDatasetAgenticMain` in `lakeindex-benchmark`). Configuration names tables and columns;
the driver resolves authoritative Iceberg field IDs and the current snapshot, builds
metadata-tier and bloom-tier sidecars through the product `IndexIngester` (asserting snapshot
and membership are unchanged), and serves the real `IndexLookupEngine` + `LookupHttpServer`
on an ephemeral port with bearer auth. A deterministic probe trace exercises
metadata-exploration synopses, point/equality/range/conjunction/IN lookup shapes, redundant
probes (cache hits), unindexed-field fallback, satisficing truncation and a bounded concurrency
burst. Every non-truncated, non-fallback probe is checked against exact row-level evaluation
over the real Parquet data (no-false-negative gate); truncation, fallback, auth, HTTP and
concurrency gates are recorded per dataset. Object-store latency is reported as
`unavailable` (local RustFS has no injected RTT) and no Trino/DuckDB engine integration exists
(the separate reference scan adapter measures candidate-range reads in Phase 9), so results are
planner/HTTP-level evidence, not query-time engine measurements or a paper-grade benchmark.
The profile also wraps the sidecar FileIO in an evaluation-only counter and reports an explicit
object-store latency sensitivity model per dataset: measured first-cold-lookup local latency,
sidecar file/length/stream call counts and bytes read, plus modeled latency at assumed 1/5/10/20/50
ms per-call RTT for stream opens only (lower bound on GETs) and stream opens plus length checks
(upper bound). `--injected-rtt-ms N` delays each sidecar FileIO length/stream call by N ms as a
controlled experiment and reports the measured lookup latency alongside the modeled rows; these
are controlled/modeled sensitivity rows, never measured network RTT. The same profile can run a
live wide Iceberg table created from the first-party wide fixture via `SortedLayoutPrep` and
schema-evolved with `RENAME COLUMN` (field IDs remain stable; exact row-level verification covers
the renamed column).
The profile is not part of the 30-minute `bench-quick` contract or budget.

## 11. Local profile: MacBook Air M5, 24 GB

All figures are **initial allocations** to be validated by measurement in Phase 0b and recorded in
the Measurements log. Do not treat them as measured facts.

### 11.1 Memory plan

| Consumer | Where | Initial limit |
|---|---|---|
| macOS + background apps | host | ~5 GiB (not controlled) |
| Container VM total | VM | 12 GiB cap |
| · Trino | container | heap 4 GiB, container limit ~5.5 GiB |
| · Polaris | container | 2 GiB (raised from 1 GiB after a measured OOM at 1 GiB, PLAN D41) |
| · PostgreSQL | container | ~0.5 GiB |
| · RustFS | container | ~0.5 GiB |
| · VM kernel / page-cache slack | VM | remainder (~3.5 GiB) |
| LakeIndex control plane / CLI | host JVM | heap 3 GiB staged launcher (carries Spark module opens for `maintenance rewrite`; Spark backend runs only when that command is used) |
| Spark `local[4]` maintenance | host JVM | heap 3 GiB; runs only in stage 5, when Trino is idle, or in the manual `maintenance rewrite` command |

Heap numbers exclude JVM off-heap overhead (allow roughly 10–25% more). Expected headroom is
only a few GiB, so Spark and the paired query phase never run at the same time, and no other
heavy application should run during a measured evaluation.

`docker info` reports memory visible inside the guest, not the configured allocation. On the
reference machine, Colima with `vz` configured at 12 GiB reports about 11.65 GiB guest-visible;
roughly 354 MiB is reserved by the VM/kernel. `make doctor` checks the configured allocation when
Colima exposes it and otherwise allows a documented 0.5 GiB overhead tolerance. The 12 GiB cap
refers to the configured allocation.

Benchmark run: `make bench-quick` uses one host JVM for the whole evaluation (`./lakeindex-bench`,
heap 3 GiB via `-Xmx3g`, with the JDK module opens Spark 4.1 needs in local mode). That JVM hosts
the control-plane roles (telemetry receiver, JDBC profiling and measurement, report assembly) and
the in-process Spark `local[4]` for stage 5. Spark is stopped at the end of stage 5, before the
paired query phase of stage 6, so Spark maintenance and Trino query phases still never run
concurrently. Peak memory for this profile remains a Phase 0b residual.

### 11.2 Disk and I/O
1 TB is ample for SF1 (the dataset is well under a few GiB). Use named volumes inside the VM for
object-store and PostgreSQL data. Keep Spark's local scratch directory on the internal SSD.

### 11.3 Architecture and runtime
Every image must be arm64-native; amd64 emulation distorts both timing and memory and is
disallowed. The container runtime (Docker Desktop, OrbStack or Colima) is a human decision
recorded in PLAN D8 and must be named in every report.

### 11.4 Power and thermal discipline
MacBook Air-class laptops are passively cooled, so sustained load can throttle and make timings
depend on the machine's thermal state. Therefore: run on AC power; wrap the run in `caffeinate`;
start from a cool machine; record power source and thermal state (e.g. via `pmset`) at start and
end; if a thermal warning or battery power is detected, the report marks timings *suspect*. Runs
are compared only against runs of the same profile.

Iceberg rejects a commit whose update timestamp is more than one minute before the last snapshot-log
timestamp. Host-side Spark commits go through Polaris, so the host and container clocks must agree
inside that tolerance. A lid-closed battery sleep can drift the Colima VM clock by many minutes and
makes every commit fail; run maintenance and benchmark phases on AC power with the lid open.

### 11.5 `make doctor` checks
JDK 21 for host JVMs; native arm64; container runtime reachable and VM memory ≥ the plan; host/Trino
clock skew ≤ 60 s; image tags pinned and arm64; free disk; AC power; no stale benchmark containers;
seeded dataset present.

## 12. Security and tenancy

- Inject credentials via environment/secret manager; never commit them. Benchmark credentials
  are local-only and clearly marked unsafe for production.
- Never log OAuth tokens, S3 credentials or raw sensitive query literals.
- Tenant-scoped catalog and storage credentials are isolated. Sidecar/metadata prefixes are not
  writable by arbitrary query users. The event receiver authenticates callers outside local dev.
- Sidecar storage is a separate LakeIndex-owned identity (`LAKEINDEX_INDEX_S3_*`) from
  table-vended Polaris credentials; the latter are table-scoped and never used for the `_lakeindex`
  prefix. Secrets are never printed (the settings `toString` says only "configured"/"missing").
- Lookup HTTP endpoints accept an optional bearer token (`LAKEINDEX_LOOKUP_TOKEN`) checked
  before request parsing; missing/invalid tokens return 401 without echoing the token. Request
  bodies, concurrency and per-request timeouts are bounded; lookup telemetry stores predicate
  shape/hash only, never literals or raw predicates. The local dev service remains a single
  process without tenant isolation until multi-tenancy is designed; do not expose it untrusted.

## 13. Non-goals for the first release

Proprietary replacement for Parquet or Iceberg (sidecars are derived LakeIndex metadata, never
table state or a new data-file format); custom SQL engine, query scheduler, NVMe/transcode
read path or native runtime; direct Velox native connector or Trino/DuckDB plugin claim in this
release (the optional reference scan adapter is protocol-level, not a SQL engine);
aggregate/index-aware query rewrite; automatic partition evolution or automatic rewrites;
ML-based recommendation; sub-10 ms/QPS claim; production multi-cloud credential broker;
guaranteed sub-30-minute bootstrap on arbitrary hardware.

## 14. Known risks

| ID | Risk | Mitigation |
|---|---|---|
| R1 | RustFS ↔ Polaris ↔ Trino ↔ Spark endpoint/credential interplay | Phase 0b spike; fallback object store (D10) |
| R2 | 24 GB is tight with all services | Memory plan §11.1; measure peak usage; strictly sequential Spark |
| R3 | SF1 too small to show file-level pruning | Small-file profile (D3); verify file counts in Phase 1 |
| R4 | Floating-point aggregation differs by layout | Tolerance rule §10.4 |
| R5 | Thermal throttling distorts timing | §11.4; suspect-flag in report |
| R6 | Calcite may not parse Trino-dialect TPC-H text | Parse spike in Phase 0a; unclassified fallback |
| R7 | Spark-only Iceberg runtime missing classes | Phase 0b runtime check against the pinned release |
| R8 | Advisor selects nothing under bench policy | Tests on both policies; report the no-op honestly |

## 15. References

Apache Iceberg specification and release notes; Apache Iceberg Spark procedures; Apache Polaris
quickstart and Trino guide; Trino Iceberg connector, TPC-H connector and HTTP Event Listener
documentation; Trino release notes (JDK requirement); Apache Spark documentation; Apache Calcite
SQL parser documentation.

FloeScan / Floe public vendor/talk sources are recorded in `paper/related-work-notes.md`
(CMU Database Group Floe event and FloeScan talk pages, the Oct 2026 secondary talk writeup and
the Floe Q2 2026 dev update; vendor/talk material only — no code or specification copied).
Agentic-workload motivation: S. Liu et al., "Supporting Our AI Overlords: Redesigning Data
Systems to be Agent-First", arXiv:2509.00997v2 (https://arxiv.org/html/2509.00997v2).
