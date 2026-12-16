# LakeIndex Architecture

Status: proposed implementation architecture (v0.3)
Project type: Iceberg-native, workload-aware analytical storage optimization layer
Implementation: Scala 2.13 + JVM · Query engine: Trino · Catalog: Apache Polaris · Formats: Iceberg v2 + Parquet
Target machine for the quick evaluation: MacBook Air M5, 24 GB RAM, 1 TB SSD (see §11)

Exact dependency versions live only in `versions.env` and `project/Dependencies.scala`.

## 1. Product definition

LakeIndex is an engine-independent storage-intelligence and physical-layout optimization layer
for customer-owned Apache Iceberg lakehouses.

It does not attempt to become a SQL database or execution engine, a replacement for Iceberg or
the customer's catalog, a mandatory new data-file format, or a general-purpose ETL platform.

It provides storage-side capabilities that analytical databases normally couple to a proprietary
storage engine: Iceberg snapshot/manifest intelligence, Parquet layout inspection, workload
capture and analysis, query-aware layout recommendations, Iceberg-safe compaction and sorting,
and (later) optional external index artifacts.

The first release must prove value through physical data organization that **stock** Iceberg/Parquet
readers already exploit. It must not depend on a custom Trino or Velox reader.

## 2. Design principle: join three knowledge planes

| Plane | Authority | What LakeIndex learns |
|---|---|---|
| Logical table state | Iceberg + catalog | Snapshots, schema/field IDs, partition specs, manifests, data/delete files, file metrics |
| Physical layout | Parquet files + object store | Row groups, column chunks, encodings, min/max/null stats, page indexes if present, sizes, real sort locality |
| Observed workload | Engine telemetry + SQL | Predicate/projection frequency, join keys, bytes read, CPU and elapsed time |

The differentiator is the cost-aware relationship between the three planes, not any one of them.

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
| Optimization planner | Versioned, immutable plan with safety checks | Scala |
| Maintenance worker | Rewrite data files via Iceberg-supported operations | Spark + Iceberg runtime, behind `MaintenanceBackend` |
| Benchmark runner | Paired baseline/optimized evaluation under a hard deadline | Scala + Trino JDBC |
| Reporter | Equivalence checks and JSON/CSV/Markdown report | Scala |

### 3.2 Module dependency direction

```
model
  ↑
catalog-iceberg · parquet · workload
  ↑
metadata
  ↑
advisor
  ↑
maintenance-spark · control-plane
  ↑
benchmark / CLI
```

`lakeindex-model` has no dependency on Spark, Trino, PostgreSQL or a specific catalog. Shared
types move into the model module rather than creating reverse dependencies.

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
- LakeIndex stores only its own derived state and index artifacts, under a separate prefix.
- Never treat object-store listing as the source of table membership.
- Local containers use **named volumes**, not bind mounts into macOS paths (cross-VM file I/O is slow).

### 4.4 Operational state
PostgreSQL stores LakeIndex-owned state only: catalog connection records (secrets outside the
DB), scan checkpoints and job state, normalized query observations, recommendations and
approval state, index registry, benchmark runs. It never acts as an alternative Iceberg catalog;
a rebuildable cache of Iceberg metadata is acceptable. Locally, one PostgreSQL container may host
both the Polaris and LakeIndex databases to save memory.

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

Calcite supplies tables, predicates with operator and literal class, projection columns, join keys,
aggregation inputs and group-by columns from syntax alone; it has no schema and never guesses
column ownership. A query it cannot parse is *unclassified* with a reason that contains only the
error class and parser position, never the SQL. Aggregation sums elapsed time, CPU time, physical
and processed bytes/rows, output and peak memory exactly as reported, per fingerprint; a missing
metric stays missing. "High-use" is an explicit execution-count threshold, not a hidden rank: the
six-query quick profile uses the default of 1, and larger workloads raise it.

## 6. Layout optimization and advisor

### 6.1 MVP actions (output stays ordinary Iceberg + Parquet)
Sort-based rewrite, bin-pack compaction, manifest rewrite only when planning overhead justifies
it, metrics-mode configuration for future files, and locality analysis from file-level and
row-group min/max overlap. Rewrites use Iceberg-supported `RewriteDataFiles` / Spark procedures.

### 6.2 Policy-driven decisions (no benchmark knowledge in the advisor)
The advisor is generic: it contains no table or column names. All thresholds come from a
`policy.yaml`:

- `min_table_bytes` — below this, rewriting is not worth its cost,
- `min_expected_file_prune_fraction`,
- `target_file_size_bytes`,
- `rewrite_byte_budget` and `rewrite_wall_clock_budget` per run,
- `max_tables_per_run`,
- `benefit_amortization_windows` — how many observed workload windows a rewrite is expected to
  pay back over (a one-time rewrite is compared with recurring engine bytes avoided).

Two policies exist:

| Policy | Purpose |
|---|---|
| `policy.default.yaml` | Conservative production-like defaults. On TPC-H SF1 the advisor **may legitimately return "no optimization"** because the tables are small. A test asserts this. |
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
| Later | Bloom-filter inventory/sidecar | Equality pruning where supported |
| Later | Zone-map sidecar | Range synopsis |
| Later | Bitmap / inverted structures | Selective categorical/text workloads |
| Research | Join synopses, aggregate materializations | Repeated joins/aggregations |

A sidecar helps only when an engine adapter consults it. The first end-to-end benefit must come
from standard metadata and layout so stock Trino can measure it.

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

## 9. Engine integration

- **MVP:** stock Trino Iceberg connector reads both variants through Polaris. LakeIndex changes
  only physical layout through Iceberg-supported rewrites. Trino JDBC runs benchmark queries;
  the Trino HTTP event listener supplies telemetry.
- **Later:** a versioned engine-neutral scan/index protocol, then adapters. A Trino plugin comes
  only after the stock-reader benchmark shows a remaining gap. A native Velox adapter needs
  C++ glue and is out of the Scala-only MVP. Never claim an engine will consume sidecars
  without a tested adapter.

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
Correctness (result equivalence, snapshot safety) is a hard gate. Performance is a trend signal
with noise tolerance, never a hard CI failure on a fixed percentage.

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
| LakeIndex control plane | host JVM | heap 1 GiB |
| Spark `local[4]` maintenance | host JVM | heap 3 GiB; runs only in stage 5, when Trino is idle |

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

## 13. Non-goals for the first release

Proprietary replacement for Parquet or Iceberg; custom SQL engine or scheduler; direct Velox
native connector; aggregate/index-aware query rewrite; automatic partition evolution; ML-based
recommendation; production multi-cloud credential broker; guaranteed sub-30-minute bootstrap on
arbitrary hardware.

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
