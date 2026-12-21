# LakeIndex Implementation Plan

Version 0.3 — storage-optimization pipeline + 30-minute quick evaluation on a MacBook Air M5 (24 GB)

Scala 2.13 / JVM only for first-party code · Polaris · Iceberg v2 + Parquet · Trino · TPC-H SF1 quick suite

## How to use this file (for Claude Code)

- Work top to bottom. Phases are ordered **low risk first**; inside each phase, pure/unit-testable work
  comes before anything that needs infrastructure.
- Tick `[x]` only after the item's `Verify:` command (or stated check) has actually passed.
  Use `[!]` with a one-line reason when blocked. Never tick on the basis of reasoning alone.
- Tags: `(agent)` can be completed without Docker or human input · `(human)` needs a human
  decision or hands-on hardware step · `(risk)` known high uncertainty.
- Update **Current focus** whenever you finish an item. Record decisions in the **Decision log** and
  measured numbers in the **Measurements log**. Mark unmeasured values `unavailable`, never guess.
- If this file and `ARCHITECTURE.md` disagree, flag it and fix both in the same change.

## Current focus

- Index-first architecture track (Phase 8, 2026-12-19): **MVP implemented — architecture docs
  + sidecar index layer**. `ARCHITECTURE.md` v0.4 (§1–§2 four planes, §3 components/module
  graph, §4.3–§4.4 sidecar prefix/registry, §5.4 identity/coverage, §6.1–§6.7 plan v2 +
  sidecar layer, §7–§9 invariants/protocol, §10.10 experiment, §13 non-goals, §15 references)
  and README/CLAUDE updated; decisions D51–D57. New pure module `lakeindex-index` (shared
  conservative pruning/page-index types moved from `lakeindex-research`, artifact model,
  `LIXI` codec, bloom, builder, conservative lookup planner + snapshot-scoped LRU cache).
  Registry migrations V3–V5 + `IndexRegistryDao` + incremental `IndexIngester` + CLI
  `index build|watch|status|lookup|serve`; advisor plan v2 emits `build-sidecar-index` actions and
  guidance by default, rewrites off by default (TPC-H bench policy is the sole legacy opt-in);
  optional bounded probe phase/intent annotations; local `make index-experiment` ran (numbers
  in Measurements log). Verified so far: unit suites, targeted metadata index ITs against live
  `lakeindex_itest` PostgreSQL (ingester uses a local file/catalog fixture, not seeded
  Polaris/RustFS), control-plane JSON/HTTP server tests, `sbt ci` (362 unit tests),
  `sbt evicted`, and `make license-check` against a temporary index (OK). Live-stack CLI
  smoke (8.7) verified against seeded `bench_base.lineitem`: build/lookup/status/HTTP
  serve/advisor plan all behaved as designed, snapshot unchanged, rerun idempotent; sidecar
  S3 writes use a LakeIndex-owned identity because table-vended Polaris credentials are
  table-scoped. Open items: Trino plugin / DuckDB extension / Velox native adapter (reference
  scan adapter implemented below); the real-dataset, manual maintenance CLI and
  wide-table/object-store measurements are recorded below. `make bench-quick` and full `sbt itest` were
  not re-run for that MVP change; both passed in the 8.8b follow-up (see `## Phase 8`). **Agentic-workload extension (Phase 8
  extension, items 8.11–8.14; decisions D58–D62):** probe/session identifiers in workload
  telemetry (V5), literal-free `lookup_probe_events`, snapshot/branch catalog-membership
  fallback, ingest freshness status + `index watch`, HTTP bearer auth (`LAKEINDEX_LOOKUP_TOKEN`)
  and bounded concurrency, and the separate `make bench-agentic` first-party fixture trace
  with correctness/fallback/isolation/concurrency gates. Verified: `sbt ci`, metadata
  integration suite (11 tests incl. lookup telemetry and migration checks), and
  `make bench-agentic` (all gates passed; numbers in Measurements log). **Real-dataset agentic
  evidence (8.8, 2026-12-20):** `make bench-agentic-real` ran all six configured datasets
  (SF1/SF10 lineitem unsorted + sorted, NYC TLC Yellow Taxi unsorted + sorted) through the
  product ingester and HTTP lookup service with exact row-level no-false-negative checks on
  real Parquet data; all gates passed (D63; numbers in Measurements log). The ingester now
  overwrites deterministic sidecar locations idempotently when coverage is extended (for
  example adding the bloom tier after metadata), and `LookupHttpServer` applies the
  constructing thread's context classloader to worker threads for embedded runners. **Per-field
  bloom + limited rewrite (2026-12-20; D65/D66):** ingest/CLI gained `--bloom-fields`, sidecar
  format v2 deflate-compresses bloom blocks when smaller, and `policy.limited.yaml` plus
  `lakeindex maintenance rewrite` implement bounded manual sort rewrites; real-dataset runs with
  bloom selection/compression and on limited-rewritten SF1/SF10/Taxi tables all passed gates
  (numbers in Measurements log). **Wide-table + object-store sensitivity (8.8b, 2026-12-20):**
  `make wide-sensitivity` measures a 129-column point-projection fixture with page-level xray
  (wide point candidate bytes 105,256 B = 3.0 % of the 3.55 MB file; zero false negatives), and
  `make bench-agentic-real` now reports measured sidecar FileIO call counts plus explicitly
  modeled per-call RTT sensitivity rows (not measured network RTT), and accepts
  `--injected-rtt-ms N` for a controlled sidecar-read latency experiment; both run against the
  current limited-rewrite tables and all six original datasets with all gates true. A live
  129-column Iceberg table created via `SortedLayoutPrep` and schema-evolved with `RENAME COLUMN`
  also passed the real profile with zero false negatives. Full `sbt itest`, `make bench-quick`,
  and per-module `evicted` checks passed for this change (numbers in Measurements log). Remaining
  open: in-engine Trino/DuckDB plugins and Velox native adapter; real network RTT is still not
  available locally (controlled injection and modeled rows are labeled as such). **Reference
  scan adapter (Phase 9, 2026-12-20):** optional `lakeindex-adapter` module consumes HTTP
  protocol v1, reads only candidate files/row ranges via parquet-mr row-range filtering, and
  verifies full-scan digests; live SF1/SF10/Taxi/wide-evolved queries all matched baseline
  with 0.07 %–11.1 % of full-scan bytes (numbers in Measurements log). **Direct Trino
  comparison (2026-12-20):** on the same 14 `limited_rw.*` queries/projections the adapter
  stayed equivalent with matching Trino result rows on all 14, read 1.1–46.2× fewer data bytes
  and scanned 1.0–47.7× fewer rows, but stock Trino 484 was 3.7–18.6× faster end-to-end
  (adapter 0.47–1.98 s vs Trino 0.026–0.429 s) because the single-JVM reference scanner is
  row-at-a-time and single-threaded (numbers in Measurements log).
- White paper (Phase W, 2026-12-17): **G2 approved — Phase W complete**. Draft built at 8 pages
  (4,148 body words), visually checked; TeX Live build chosen because Tectonic is absent.
  `whitepaper/**` is annotated CC-BY-4.0 in `REUSE.toml`.
- Licensing track (Phase L, 2026-12-17): **Gate L3 passed**. Apache-2.0 for first-party code with
  a mixed-license layout (CC-BY-4.0 docs/slides/whitepaper/data, paper draft note, LicenseRef
  markers for third-party material) and enforcement (`sbt headerCheckAll` in `sbt ci`,
  `make license-check`). Decisions D45–D49. TPC-H query text removed from the tracked tree
  (D48); history scrub is required before public release. See `## Phase L`.
- Phase: **Phase 7 exit gate passed (2026-12-16)** — the full `make bench-quick` completed
  twice on AC power on the target laptop. Root cause of the earlier failure fixed: the Polaris
  image runs its JVM with `-XX:MaxRAMPercentage=80`, so at the 1 GiB container limit heap plus
  non-heap crossed 1 GiB and the kernel OOM-killed it during stage 6; the limit is now 2 GiB
  (D41, ARCHITECTURE §11.1). After the container recreation the catalog was bootstrapped,
  stale LakeIndex inventory rows were truncated (D24), `bench_base` re-seeded, and Trino
  restarted to drop its cached OAuth token (D41 operational note). Run 1
  (`bench-quick-20261216T172329Z`): 63 s wall from make start to exit, completed, 6/6
  equivalent (Q3 LIMIT identical), bytes-read reduction 0.6113, latency ratio 0.9533, AC
  power, no thermal warnings. Run 2 (`bench-quick-20261216T172555Z`, repeatability): 56 s
  wall, completed, equivalent, bytes-read reduction 0.6123, latency ratio 1.0275; Polaris
  815.6 MiB / 2 GiB, `RestartCount=0`, `OOMKilled=false`. Reports under `bench/results/`
  (gitignored); numbers in the Measurements log.
- Remaining product-track items: Phase 0b residuals (peak memory measurement during a full
  run — partly observable via `docker stats`), the optional `bench_ctrl` control variant
  (D11, off by default), the open Phase 8 items below (live-stack/real-dataset verification,
  manual maintenance CLI) and the Phase 9 engine-adapter roadmap (no commitments).
- Research paper track (Phase R, 2026-12-17): **G5 complete; post-G5 writing pass done.**
  `paper/main.pdf` (CIDR 2027 class, 5 pages incl. references, 8 sections, 4 TikZ/pgfplots
  figures from CSV, 149 generated macros, all citations resolved, 0 overfull boxes);
  `presentation/slides.pdf` (17 frames, speaker notes, unchanged); `CLAIMS.md` 39 rows;
  `REPRODUCE.md` artifact package + link placeholder + license TODO. All gates G1–G5 done;
  remaining gaps declared as limitations in the paper (six-query end-to-end, measurement driver latency
  reps, object-store latency model, Hilbert). The post-G5 pass (R6) restructured Results into
  labeled paragraphs, added Table 1 (SF1 sorted, L1 vs L3), macro-ized the remaining measured
  numbers and corrected the Fig. 4 caption.
- Long explanatory talk track (Phase R-slides, 2026-12-17): **S4 complete — all gates S1–S4
  done.** `presentation/slides.pdf` 73 pages (56 main frames + appendix incl. references),
  `slides-short.pdf` 41 pages (27 selected frames via `\ifshort`), `slides-handout.pdf` 134
  pages, `make slides-lint` clean (notes incl. appendix, glossary first-use order incl.
  metadata/z-order, no TODO/placeholder, no Bengali in `.tex`). Results only via `numbers.tex`
  macros (audit clean); `paper/CLAIMS.md` rows P1–P18 + analogy table; `talk-script.md`
  generated from notes (56 slides) and `talk-script.bn.md` (56 slides);
  `presentation/TEACHBACK.md` (13 fixes), `presentation/REVIEW.md` timing + critique; README,
  paper/README, Makefile and CLAUDE.md updated (`make slides-script` added). D42 toolchain:
  TeX Live 2026 (Tectonic absent; D37), Madrid + dolphin theme, shared TikZ styles. Only
  remaining warning is one harmless underfull hbox on the sorting slide; no overfull boxes,
  no undefined citations. Not run: live timed rehearsal, paper experiment re-execution
  (declared in REVIEW.md).
- Diagram fixes track (Phase F, 2026-12-17): **complete — all Phase F boxes ticked.**
  STEP 1 audit reported (`presentation/figures/AUDIT.md`, before renders) then Step 2
  consolidated the style library (`presentation/preamble/tikz-styles.tex`, old
  `figures/tikz-lib.tex` removed; D44), added `make slides-notes` (71 pages) and fixed the
  shared paper figure f3 once (`make paper` still 5 pages, 0 overfull). Step 3 fixed all
  37 findings figures + macros: `make figures-check` exits 0 — 49 figures / 51 pages, 0
  LaTeX log warnings, 0 text-text overlaps, 0 edge findings, 0 source lint; full deck 73
  pages, 0 overlap pairs. `make slides` 73p, `slides-short` 41p, `slides-handout` 134p,
  `slides-notes` 71p, `slides-lint` OK, `make paper` 5p. Before/after/quarter PNGs in
  `presentation/figures/audit/`; rules and commands in `presentation/README.md` +
  CLAUDE.md pointer. Remaining: one pre-existing prose `Underfull \hbox` in a speaker note
  (not a figure), no overfull warnings. Not run: live timed rehearsal, paper experiments.

---

## Evaluation contract (non-negotiable)

- `make bench-quick` finishes — start to report written — in **≤ 30 minutes** on the MacBook Air M5
  profile (ARCHITECTURE §11). The runner enforces a **27-minute hard deadline** and writes a partial
  report on timeout.
- Image pulls, container-runtime setup and SF1 seeding are one-time bootstrap, outside the budget, and
  are timed and documented separately.
- No fixed speedup is promised; the benchmark proves or disproves the hypothesis. Correctness
  (result equivalence) is a hard gate; latency is a trend signal.

| # | Stage | Budget (allocation, not prediction) |
|---|---|---|
| 1 | Preflight (`doctor`, health checks, run init) | 1.5 min |
| 2 | Profiling pass on `bench_base` (6 queries, events ingested) | 1.5 min |
| 3 | Sync + workload analysis + advisor plan | 2.0 min |
| 4 | Reset + physical copy of 4 tables into `bench_opt` | 3.0 min |
| 5 | Sorted rewrite (Spark) | 6.0 min |
| 6 | `bench_opt` warm-up + measured repetitions (initial 3 × 2 × 6 = 36) | 8.0 min |
| 7 | Equivalence verification + report | 2.0 min |
| | Planned total | 24.0 min |
| | Contingency → hard deadline | 27.0 min |
| | Process margin → ceiling | 30.0 min |

The separate `make bench-agentic` evaluation profile (Phase 8 extension) is **not** part of
this 30-minute contract and does not alter these stages or budgets.

---

## Phase 0a — Skeleton and pure foundations `(agent)` — low risk

Goal: a compiling, tested core with no infrastructure needed.

- [x] SBT multi-project build with the nine modules under `modules/`, compiling on JDK 21.
  Verify: `sbt compile`
- [x] `project/Dependencies.scala` and `versions.env` as the only version sources (placeholders now; exact pins in 0b).
  Verify: grep finds no version literals outside these two files and build metadata.
- [x] scalafmt config; compiler warnings enabled; sbt aliases `fmtCheck`, `ci`, `itest`; ScalaTest tag
  `lakeindex.tags.Integration` excluded from `sbt test`.
  Verify: `sbt ci` and `sbt itest` both run (itest may find zero tests)
- [x] `controlPlane/stage` produces a `./lakeindex` launcher that prints version and effective configuration.
  Verify: `./lakeindex --version`
- [x] `lakeindex-model`: typed IDs (`TableUuid`, `SnapshotId`, `FieldId`, `DataFileId`,
  `QueryFingerprint`, `OptimizationPlanId`), snapshot/file records, error ADTs; zero infra dependencies.
  Verify: `sbt model/test`
- [x] Monotonic `Clock`, `Deadline` and `StageBudget` with injectable time: stage overrun consumes
  contingency; hard-deadline status; reduced-repetition rule.
  Verify: `sbt benchmark/testOnly *DeadlineSpec`
- [x] `ResultComparator`: row count; deterministic ordering; exact non-floating match; relative-tolerance
  floating match; invalid-comparison flag for `LIMIT` without total order. Includes a test where two
  summation orders differ in the last bits and still compare equal.
  Verify: `sbt benchmark/testOnly *ResultComparatorSpec`
- [x] Report model and JSON/CSV/Markdown writers with an explicit `unavailable` metric value; golden-file
  tests, including a partial-report case.
  Verify: `sbt benchmark/testOnly *ReportSpec`
- [x] `policy.yaml` schema + loader + validation, with `policy.default.yaml` and
  `bench/tpch-sf1-quick/policy.yaml` (thresholds per ARCHITECTURE §6.2).
  Verify: `sbt advisor/testOnly *PolicySpec`
- [x] Six query files `bench/tpch-sf1-quick/queries/q01 q03 q06 q12 q14 q19 .sql` with fixed validation
  parameters and **unqualified** table names; `workload.yaml`. (The query files were later removed
  from the tracked tree by D48 and are now user-supplied.)
  Verify: files exist; `grep -r "bench_" bench/tpch-sf1-quick/queries` finds nothing
- [x] Calcite parse spike: every query parses into the workload model, or is recorded as
  *unclassified* with a reason (do not invent references).
  Verify: `sbt workload/testOnly *WorkloadQueriesSpec` (renamed from `TpchParseSpec`; D48)
- [x] `Makefile` with all targets from CLAUDE.md (stubs print "not implemented") and a real `make doctor`
  (JDK 21, arch, container runtime, VM memory, power source, free disk).
  Verify: `make doctor` runs and reports each check

Exit gate:
- [x] `sbt ci` green; every ticked item above was verified.

---

## Phase 0b — Compatibility and machine-profile spike `(human)` `(risk)`

Goal: prove the stack runs on this laptop within the memory plan before any real feature depends on it.

- [x] (human) Choose the container runtime (Docker Desktop / OrbStack / Colima) and set the VM memory to
  the §11.1 plan. Record in D8.
- [x] All images are arm64-native — Trino, Polaris, RustFS, PostgreSQL — with no emulation.
  Verify: `docker image inspect` architecture for each
- [x] `docker-compose.yml` with pinned tags, memory limits, named volumes; digests pinned after the first green run.
- [x] Idempotent bootstrap script: Polaris catalog + RustFS bucket. Decide credential-vending / endpoint
  handling for host (Spark, LakeIndex) vs container (Trino) access (D10).
  Verify: script runs twice with the same result
- [x] Trino creates and reads a small Iceberg table through Polaris.
- [x] Spark 4.1 local-mode (host JDK 21) reads and rewrites the same table through Polaris; Trino reads
  the rewrite. Confirm the pinned Spark-only Iceberg runtime loads with no missing-class errors.
  Verify: `sbt maintenanceSpark/itestOnly` — the rewrite suite rewrites Spark-written tables and reads
  them in Trino, and a Trino-written table is read by Spark. The in-process backend uses the
  `iceberg-spark-4.1_2.13` module artifact with explicit Spark dependencies (D30).
- [x] LakeIndex loads the table through the Iceberg Java `RESTCatalog`.
  Verify: `sbt "metadata/itestOnly"` — `PolarisInventoryItSpec` loads all eight `bench_base` tables
  through `RESTCatalog` and reads manifests from RustFS.
- [ ] Measure peak memory per service during a seed-like load (`docker stats`, host RSS). Compare with
  ARCHITECTURE §11.1 and update it if wrong. Log in Measurements.
- [ ] Capture power source and thermal state (`pmset`) from the run script and confirm they land in the report.
- [x] Pin exact versions in `versions.env`; run `sbt evicted`; resolve or justify every eviction.
  Verify: `sbt evicted` output reviewed

Exit gate:
- [ ] A table written by Trino is visible to Spark; a Spark rewrite is visible to Trino; peak memory fits
  the profile with headroom. Both visibility clauses are verified by `sbt maintenanceSpark/itestOnly`;
  peak memory remains unavailable.

---

## Phase 1 — Benchmark bootstrap and calibration

Goal: a deterministic baseline dataset and **measured** timings that replace the budget guesses.

- [x] `make bench-seed`: materialize the eight TPC-H SF1 tables as Iceberg v2/Parquet in `bench_base`
  through Trino CTAS, with the small-file profile (`target_max_file_size` → Iceberg
  `write.target-file-size-bytes`, D3) and verified filter-column bounds (Trino 484 cannot set
  `write.metadata.metrics.*`; D13). Time it and log it separately (outside the budget).
  Verify: `make bench-seed` inventoried eight tables with `settings_ok: true` for each and 0 files
  missing bounds on any filter column (local inventory under `bench/results/`).
- [x] Check materialized column types (floating vs decimal) and settle D5.
  Verify: inventory shows nine `double` columns and no decimal columns; D5 decided.
- [x] Capture inventory per table: table UUID, snapshot ID, file count/sizes, row-group count.
  Confirm `lineitem` has enough files for file-level pruning to be observable (assumption in D3).
  If not, adjust D3 before continuing.
  Verify: `lineitem` 15 files / 151,869,591 B / 15 row groups at 16 MiB; D3 stands.
- [x] Run all six queries on `bench_base` repeatedly: stable row counts and `ResultComparator`
  equivalence across ≥ 3 runs. Confirm Q3's `LIMIT` is deterministic.
  Verify: JDBC runner, 5 measured repetitions per query; every subsequent run was 4/4 equivalent at
  1e-9; Q3's 4 ordered comparisons were identical (`hasLimit=true`, `orderIsTotal=true`).
- [x] Calibrate: record per-query elapsed times; set warm-up/repetition counts (D7) so stage 6 fits its
  8-minute allocation at the measured p95.
  Verify: per-query p95 recorded; D7 stays at 1 warm-up + 3 measured; estimated stage 6 is 9.7 s of
  480 s.
- [x] Fill the Measurements log and update the budget table if reality differs.
  Verify: six per-query rows and the stage-6 estimate are logged; no budget change is warranted.

Exit gate:
- [x] All six queries return stable results on `bench_base`; calibration numbers are recorded.
  Evidence: `bench/results/calibration-20261214T191523Z.md` (local, gitignored); per-query rows in the
  Measurements log.

Calibration runner: `sbt "benchmark/runMain lakeindex.benchmark.jdbc.TrinoJdbcCalibration --repetitions 5 --warmups 1"`
(JDK 21); it writes Markdown + raw CSV to `bench/results/`.

---

## Phase 2 — Iceberg catalog and snapshot inventory

- [x] `CatalogAdapter` interface + `PolarisIcebergCatalogAdapter` (Iceberg Java REST abstractions).
  Verify: `sbt "catalogIceberg/test"` (conversions, retry) + `sbt itest` (`PolarisInventoryItSpec`).
- [x] PostgreSQL migrations and persistence for tables, snapshots, files, memberships, scan checkpoints.
  Verify: `PostgresPersistenceItSpec` (apply/idempotency/checksum drift/concurrency/DAO round-trip).
- [x] Walk current-snapshot manifests; persist table UUID, snapshot/schema/spec/sort-order IDs.
  Verify: `PolarisInventoryItSpec` compares the persisted inventory with the manifest walk.
- [x] Store data and delete files separately; link one physical file to many snapshot memberships.
  Verify: `iceberg_files.content` discriminator + `iceberg_snapshot_files` membership; DAO round-trip test.
- [x] Detect added/removed files between snapshots; incremental scan checkpoint.
  Verify: `IncrementalScanItSpec` (append, copy-on-write delete, re-populate, no-op).
- [x] Bounded concurrency, timeouts, retry/backoff for throttling and transient errors (reads only).
  Verify: `RetryPolicySpec` (retryable vs permanent, backoff cap, deadline, interrupt);
  `BoundedScanRunnerSpec` (order, isolation, timeout cancellation, concurrency ceiling).
- [x] Record scan duration and metadata bytes read.
  Verify: `sbt itest` (inventory suite) — `scan_checkpoints` rows carry `duration_millis` and
  `metadata_bytes_read`; CLI output shows the measured bytes per table (Measurements log).

Exit gate:
- [x] Inventory for a seeded table equals Iceberg's current snapshot membership; no directory listing is used.
  Evidence (2026-12-15): all eight `bench_base` tables — adapter manifest walk == persisted
  membership == Trino `$files` (path, content, size, record count). The scan starts at
  `snapshot.allManifests` and opens only those manifest objects; no prefix listing exists in the code.
  Second sync: 8/8 `Unchanged`, 0 object bytes read.

---

## Phase 3 — Parquet physical inspector

- [x] Decide the independent metadata oracle for tests (D9) — parquet-mr checking itself is circular.
  D9 selects a test-only Scala decoder that frames the footer itself and decodes `FileMetaData` with
  the generated Thrift structs plus a compact protocol, bypassing the production `Util` path.
- [x] Footer reader, only after checking whether manifest metrics already suffice.
  Manifest metrics answer file-level pruning but carry no row-group/column-chunk offsets, encodings
  or page-index references. Production reads the trailer and footer bytes only (never data pages)
  with `parquet-format-structures`; no Hadoop client is needed at runtime.
- [x] Row-group/column-chunk inventory keyed by field ID: sizes, offsets, encodings, min/max/null counts.
  Every fact is keyed by the Parquet `field_id`; a missing or non-positive ID is reported as unmapped
  and never resolved by name. Missing statistics, empty statistics and zero nulls stay distinct.
- [x] Detect column-index/offset-index presence; never assume it.
  Presence is per column chunk and validated against the data region; malformed or partial references
  are reported as issues and are not treated as present.
- [x] Per-file and per-row-group range-overlap and locality metrics; small-file indicators.
  Overlap-pair ratio, peak concurrent overlap, adjacent-disjoint ratio and raw file/row-group size
  indicators; unusable bounds are counted, never silently treated as no overlap.
- [x] Cache keyed by table UUID + file identity + inspector version; invalidate on version change.
  Immutable successful results only; a version change is a cache miss, with an explicit purge API.
- [x] Fixture tests with known statistics, including nulls, truncated stats, missing stats.
  Verify: `sbt parquet/test` — 50 tests, 6 suites, passed 2026-12-15.

Exit gate:
- [x] Output for sampled files matches the oracle; a repeated scan reuses the cache.
  Evidence (2026-12-15): 7 sampled `bench_base` files (lineitem 3, orders 3, customer 1) read
  through `S3FileIO`; inspector facts equal the independent oracle for footer, row groups, column
  chunks, statistics and page-index references; the repeat pass hit the cache 7/7;
  `l_shipdate` and `o_orderdate` have usable row-group bounds on every sampled file;
  `metadata/itestOnly` 8 tests in 3.86–4.49 s; AC power, no thermal warnings.

---

## Phase 4 — Workload telemetry and SQL analysis

- [x] HTTP endpoint for Trino query events: quick ack, bounded queue, idempotent on duplicates,
  malformed events rejected without blocking Trino.
- [x] Redact literals **before** persistence; retention setting.
- [x] Query fingerprinting and normalization.
- [x] Workload model from Calcite parse: tables, predicate/projection/join/aggregate fields; unparsable →
  *unclassified*.
- [x] Aggregate frequency and observed bytes/CPU/elapsed per fingerprint (from engine stats only).
- [x] Configure the Trino HTTP event listener in the compose profile.
  Verify: `sbt itest` (telemetry suite), `sbt workload/test`

Exit gate:
- [x] The workload summary shows `l_shipdate` and `o_orderdate` as high-use filter columns.

---

## Phase 5 — Layout advisor and explainable cost model

- [x] Candidate generation from workload + metadata evidence (no table/column names in advisor code).
- [x] Locality scoring from range overlap; pruning-potential estimate.
- [x] Rewrite-bytes, target-file-count, storage-amplification and maintenance-cost estimates.
- [x] Penalties for sort-order conflicts and large rewrite cost; budgets per run from policy.
- [x] Versioned JSON plan with rationale, evidence, confidence, unknowns, safety constraints.
- [x] No-op path ("no optimization recommended") with explanation.
- [x] Test: `policy.default.yaml` on SF1 evidence returns no-op (tables below `min_table_bytes`).
- [x] Test: benchmark policy selects `lineitem` and `orders` sort candidates from evidence — not hard-coded.
- [x] Deterministic output for fixed workload + metadata snapshot.
  Verify: `sbt advisor/test`; `./lakeindex advisor plan --dry-run` on the seeded dataset

Exit gate:
- [x] An explainable plan for the quick workload, and a justified no-op under the default policy.

---

## Phase 6 — Iceberg maintenance worker (Spark)

- [x] `MaintenanceBackend` interface, catalog-backed validation backend and Spark rewrite backend in
  `lakeindex-maintenance-spark`.
- [x] Plan validation: table UUID, source snapshot ID, schema ID.
- [x] Field ID → current column name resolution; fail closed if missing or unsupported type.
  Verify: rename test passes
- [x] Spark sort rewrite implementation via the Iceberg-supported rewrite action/procedure; target
  file size from policy; bin-pack option; manifest rewrite only when metrics justify it. No separate
  manifest compaction is run; the action writes only the manifests its commit requires.
  Verify: `sbt maintenanceSpark/itestOnly`
- [x] Conflict policy implemented as in ARCHITECTURE §7.3, with an integration test per row.
- [x] Verify new snapshot, record counts, file counts; record before/after snapshot IDs, rewritten
  bytes, duration. A failed rewrite never leaves the table pointing at incomplete output.
- [x] Delete-file fixture: position and equality deletes remain correct after rewrite.
- [x] Spark settings for the laptop: `local[4]`, 3 GiB driver heap, small shuffle partition count, UI off,
  scratch dir on internal SSD.
- [x] Cooperative cancellation; never kill a commit in flight.
  Verify: `sbt itest` (maintenance suite)

Exit gate:
- [x] A sorted rewrite yields a valid new snapshot readable by Spark and Trino with identical results.

---

## Phase 7 — Quick benchmark pipeline and report

- [x] `make bench-quick` implements stages 1–7 of the contract with the shared deadline.
  Evidence (2026-12-16): `lakeindex.benchmark.bench.BenchQuick` + `scripts/bench-quick.sh`;
  `sbt benchmark/test` 87 tests green; 30 s forced-timeout trial ran stages 1–5 live and produced a
  `TimedOut` partial report; 3 s trial through `make bench-quick` exercised doctor → stage →
  caffeinate → report.
- [x] Stage 4: drop/recreate `bench_opt` and copy `lineitem`, `orders`, `customer`, `part` by CTAS with
  the same `target_max_file_size` as the seed (D3); no views; safe on re-run (idempotent).
  Evidence: `StageCopySqlSpec`; trial copied the four tables in 6,005 ms from
  `bench/tpch-sf1-quick/opt-tables.conf`.
- [x] Stage 2: profiling pass whose events feed the advisor and serve as the baseline warm-up.
  Evidence: trial's run-scoped observations produced the Phase 5 plan id `7a2f7835…` with
  2 actions.
- [x] Stage 6: `bench_opt` warm-up, then alternating-order repetitions; every repetition recorded.
  Unit-verified (`AlternationOrderSpec`, `BenchReportAssemblySpec`); the live full pass is part of
  the exit gate and did not run in the permissive trial.
- [x] Equivalence check before any performance comparison; invalid comparisons are flagged, not ignored.
  Evidence: `BenchReportAssemblySpec` (mismatch, invalid LIMIT comparison, aggregate suppression).
- [x] Reduced-repetition rule and deadline cancellation behave as in ARCHITECTURE §10.7.
  Evidence: `DeadlineWatcherSpec`, `BenchReportAssemblySpec`, `TimeoutDrillSpec`,
  `TrinoJdbcExecutorSpec`, `BenchConfigSpec`; `TrinoTimeoutCancellationItSpec` cancelled a live
  Trino statement through a shrink-only 4 s `LAKEINDEX_BENCH_DEADLINE` and observed
  `USER_CANCELED`; `SparkMaintenanceBackendItSpec` verified a rewrite commit completing after
  cancellation stays valid; the live 30 s deadline trial produced the partial report.
- [x] Report includes everything in ARCHITECTURE §10.8, including power source and thermal state, with
  `unavailable` for missing metrics.
  Evidence: updated report goldens (`ReportSpec`), live partial report with power/thermal and
  explicit `unavailable` reasons; stage timings added to the report (`StageReport`).
- [x] `caffeinate` wrapper; AC-power and thermal checks; suspect flag.
  Evidence: `scripts/bench-quick.sh`; trial ran under `caffeinate -is`, doctor warned battery and
  the report carried `suspectThermalState=true`; `PowerThermalSpec`.
- [ ] (optional, off by default) `bench_ctrl` bin-pack-only control variant (D11).
  Verify: `sbt benchmark/test`; `make bench-quick` executed and its report inspected

Exit gate (all must be true, measured on the target laptop):
- [x] Wall clock ≤ 30 minutes from `make bench-quick` start to report written.
  Evidence (2026-12-16): run 1 = 63 s from make start to process exit (report generated
  17:24:17.817Z, plan stamp 17:23:29Z), run 2 = 56 s; stage sums 47.8 s and 40.6 s against the
  27 min hard deadline. Reports `bench/results/bench-quick-20261216T172329Z.md` and
  `bench-quick-20261216T172555Z.md` (gitignored).
- [x] All six queries are equivalent between variants.
  Evidence: both completed runs report equivalence `equivalent` with 3/3 repetition pairs for
  q01, q03, q06, q12, q14, q19 and 3/3 ordered comparisons identical for the Q3 LIMIT, at
  relative tolerance 1e-9 (digest 9657db0913be6e126943f466395390315682f8c3084e5dd8d1e7dd91c827f421).
- [x] Report generation is repeatable; a forced-timeout run produces a valid partial report.
  Evidence: two consecutive full runs on the target laptop both completed with the same
  structure and consistent aggregates (bytes-read reduction 0.6113 vs 0.6123; latency ratio
  0.9533 vs 1.0275); earlier forced-timeout trials produced valid TimedOut partial reports
  (30 s and 3 s drills, `TimeoutDrillSpec`, `TrinoTimeoutCancellationItSpec`).
- [x] Results recorded in the Measurements log (honest numbers, including regressions).
  Evidence: two full-run measurement rows logged 2026-12-16 (D41 fix rows included).

---

## Phase 8 — Index-first sidecar layer and registry (FloeScan-leaning) — MVP 2026-12-19

Contract: ARCHITECTURE §1–§9, §10.10, §13; decisions D51–D57. Rewrites are manual maintenance
tools by default; the 30-minute `make bench-quick` contract and budget (ARCHITECTURE §10.6) are
unchanged and its policy profile explicitly opts into legacy rewrite recommendations (D53).

- [x] 8.1 Architecture/plan docs and decisions. `ARCHITECTURE.md`, `PLAN.md`, `README.md` and
  `CLAUDE.md` updated; decisions D51–D57 recorded; FloeScan/talk sources and arXiv:2509.00997v2
  cited; no third-party code copied. Verify: sections/decisions present in this file and
  `ARCHITECTURE.md`; `grep -n "D51\|D57" PLAN.md`.
- [x] 8.2 Pure index module (`lakeindex-index`): versioned artifact model, `LIXI` binary codec
  with CRC32C, deterministic block bloom filter, metadata-tier + bloom-tier builder, shared
  conservative pruning/page-index types moved from `lakeindex-research`, lookup planner
  (AND/OR/IN, coverage/fallback/truncated, xray spans) and snapshot-scoped LRU cache.
  Verify: `sbt "index/test"` — 21 tests pass (codec round-trip/corruption/unknown version,
  bloom no-false-negatives, builder/schema/missing fields, string bloom with unavailable
  bounds, page/row-group blocks, planner fallback/AND-grid/OR/IN/NaN/all-null/xray/truncation,
  cache eviction).
- [x] 8.3 Registry + incremental ingester: V3 `index_artifacts`/`index_ingest_state` migration,
  `IndexRegistryDao` (immutable idempotent inserts, snapshot coverage via
  `iceberg_snapshot_files`, ingest state/status), `IndexIngester` (metadata tier + optional
  bloom tier, bounded parallelism/timeout, per-file failure isolation, idempotent skip,
  writes only LakeIndex-prefix sidecars; never commits/rewrites/deletes Iceberg data), CLI
  `index build|status`. Verify: `sbt "metadata/testOnly lakeindex.metadata.it.IndexRegistryItSpec
  lakeindex.metadata.it.IndexIngesterItSpec -- -n lakeindex.tags.Integration"` — 2 tests pass
  against live `lakeindex_itest` PostgreSQL (ingester fixture uses a local file/catalog
  adapter; no seeded Polaris/RustFS table yet — see 8.7).
- [x] 8.4 Conservative lookup/synopsis protocol v1 + HTTP service: `POST /v1/lookup`,
  `GET /v1/synopsis`, `GET /v1/status`; bounded request body/threads/timeouts; literal-free
  logs; snapshot-scoped cache; JSON parse/validate/render with typed errors; CLI
  `index lookup|serve`. Verify: `sbt "controlPlane/test"` — `LookupJsonSpec` and
  `LookupHttpServerSpec` pass (valid/invalid requests, OR/IN/absent predicate, rendering,
  HTTP 200/400/404/405 paths, synopsis/status).
- [x] 8.5 Advisor v2 + agentic workload annotations: policy keys (`recommend_rewrites: false`
  default, `sidecar_index_enabled`, index budgets/prune/field cap), plan v2 action ADT
  (`build-sidecar-index`; legacy `sort-rewrite` only on opt-in), guidance entries (writer page
  indexes/bloom, stock-reader settings, multi-column layout), deterministic plan ID,
  conservative read-once index cost model; optional `probe_phase`/`probe_intent` in workload
  descriptor and event root decoded/validated/persisted (V4 nullable columns); benchmark
  policy pins legacy rewrite mode; `RewriteTargets` rejects non-rewrite actions. Verify:
  `sbt "advisor/test" "workload/test" "benchmark/test"` — advisor 49 tests (incl.
  `IndexAdvisorSpec`), workload 34, benchmark 96 pass.
- [x] 8.6 Local measurement experiment (out-of-band; not `bench-quick`). `IndexExperimentMain`
  / `make index-experiment` builds fixture sidecars, reports build reads/bytes/latency,
  candidate rows/ranges/bytes and verifies exact row coverage (no false negatives); measured
  numbers and limitations (local filesystem, in-process planner, fixture page geometry) are
  in the Measurements log. Verify: `make index-experiment` exit 0,
  `summary,all_no_false_negatives,true`.
- [x] 8.7 Live-stack verification against real Polaris/Iceberg/RustFS (2026-12-19): staged
  `./lakeindex`, `sync --catalog polaris --namespace bench_base`; `index build --table
  bench_base.lineitem --fields 11,7 --types range-blocks,xray,synopsis` indexed 15 files into
  90 artifacts (30 range-blocks, 30 xray, 30 synopsis; 30,910 metadata bytes read estimate;
  22,290 sidecar bytes), snapshot `7979119684100524528` stayed Unchanged on a follow-up sync
  and rerun skipped all 15 files (0 artifacts); `index status` returned the 3 types; `index
  lookup` for indexed field 11 reported coverage 15/15 complete with 15 file candidates and an
  unindexed field 5 request reported fallback 15/15 complete=false; `index serve` answered
  HTTP lookup/synopsis/status 200 and unknown snapshot 404; `advisor plan` with default
  policy was a justified no-op while a temporary index-first policy recommended 5
  `build-sidecar-index` actions with all 3 guidance kinds, and the benchmark policy still
  emitted 2 `sort-rewrite` actions. Finding fixed on this path: table-vended Polaris
  credentials cannot write the separate sidecar prefix (S3 403); sidecars now use a
  LakeIndex-owned S3 identity (D52). Verify: `sbt controlPlane/stage` + the listed CLI/HTTP
  calls with `make infra-up`.
- [x] 8.8 Real-dataset agentic evidence: SF1/SF10 lineitem (unsorted and sorted) and NYC TLC
  Yellow Taxi (unsorted and sorted) run through the product ingester and HTTP lookup/synopsis
  service with metadata+bloom sidecars, equality/range/conjunction/unsorted predicates,
  unindexed fallback, truncation, redundancies and a QPS/concurrency burst; every
  non-truncated indexed probe verified against exact row-level evaluation over real Parquet
  data; object-store latency reported `unavailable` (local RustFS, no injected RTT). Verify:
  `make bench-agentic-real` exit 0 with `all_gates_passed=true` and Measurements log rows
  (2026-12-20).
- [x] 8.8b Wide-table point-projection fixture and explicit object-store latency sensitivity
  model. `make wide-sensitivity` (`WideTableSensitivityMain`) builds a 2,048-row × 129-column
  Parquet fixture (sorted key + 128 payload columns, 64-row pages), metadata-tier sidecars, and
  compares narrow/eight-payload/all-field point and all-field range candidates with exact-row
  verification; no false negatives, wide point 105,256 B = 3.0 % of 3,545,188 B. The
  real-dataset profile wraps sidecar FileIO in `CountingFileIO`, reports measured first-cold
  lookup file/length/stream call counts and bytes read, and emits clearly labeled modeled
  per-call RTT sensitivity rows (1/5/10/20/50 ms, stream-only lower bound and length+stream upper
  bound); `--injected-rtt-ms N` performs a controlled delayed-FileIO experiment and reports the
  measured latency alongside the modeled rows; modeled/injected values are never reported as
  measured network RTT. A live 129-column Iceberg table (`limited_rw.wide_fixture`) created from
  the wide fixture via `SortedLayoutPrep --source-parquet` and schema-evolved with
  `ALTER TABLE ... RENAME COLUMN payload_000 TO payload_renamed` passed the real profile with
  zero false negatives. Verify: `research/testOnly *WideTableSensitivitySpec`, `make
  wide-sensitivity` exit 0 and `all_no_false_negatives=true`, `make bench-agentic-real` exit 0
  with `all_gates_passed=true` (normal, limited-rewrite, injected 10 ms, and live wide-evolved
  runs) and Measurements log rows (2026-12-20).
- [x] 8.9 Manual maintenance CLI: implemented `lakeindex maintenance rewrite` (policy-gated
  dry-run preview by default; `--confirm` executes the Spark maintenance backend with snapshot,
  sort-field, delete-file and rewrite-budget/wall-clock validation); docs updated and the
  non-existent `maintenance apply --plan` command remains explicitly unclaimed. Verify:
  `controlPlane/testOnly *MaintenanceCommandSpec`, live dry-run preview and confirmed rewrites
  of copied SF1/SF10/Taxi tables (row counts unchanged; results in Measurements log).
- [x] 8.10 Reference engine-neutral scan adapter (Phase 9, 2026-12-20): new optional
  `lakeindex-adapter` module (`./lakeindex-adapter query --lookup-url URL --request req.json`)
  consumes HTTP protocol v1, obtains snapshot membership/FileIO from the catalog, scans only
  candidate files and row ranges via `ParquetFileReader.readFilteredRowGroup(RowRanges)`,
  evaluates the predicate locally, and verifies row count + SHA-256 digest against a full scan.
  Fails closed on truncated lookup responses (full-scan fallback), unknown candidate paths and
  delete files. It is a first-party reference adapter, not a Trino plugin/DuckDB extension.
  Verify: `adapter/test`, `adapter/stage`, live adapter runs on limited-rewrite SF1/SF10/Taxi
  and `limited_rw.wide_fixture` all `equivalent=true` with Measurements log rows. Trino/DuckDB
  in-engine adapters and Velox remain deferred.
- [x] 8.15 Per-field bloom selection + compression: `IndexIngestConfig.bloomFields` / CLI
  `--bloom-fields` and real-dataset `bloomFields` restrict bloom sidecars to selected fields;
  per-artifact coverage means non-bloom fields skip without bloom; sidecar format v2 stores
  raw-or-deflate bloom blocks. Verify: `index/test`, `metadata/itestOnly`
  (`IndexIngesterItSpec` per-field bloom test), `make bench-agentic-real` v3 gates true and
  Measurements log rows.
- [x] 8.16 Limited rewrite mode: `policy.limited.yaml` (`limited_rewrites: true`) combines
  sidecar index actions with bounded sort-rewrite recommendations only for unsorted,
  positive-net-value tables under policy budgets; `maintenance rewrite` executes manually.
  Verify: `advisor/test`, `controlPlane/testOnly *MaintenanceCommandSpec`, limited-policy
  advisor plan, confirmed rewrites and `make bench-agentic-real` on limited-rewritten copies
  with all gates true (Measurements log).
- [x] 8.11 Agentic probe telemetry: migration V5 adds nullable `probe_id`/`session_id` on
  `workload_query_events` and `lookup_probe_events`; optional root-level event fields and lookup
  request fields (`probeId`, `sessionId`) are validated bounded labels; lookup telemetry stores
  literal-free predicate shape + SHA-256 hash, requested fields, outcome, coverage/fallback/
  pruned/truncated counts, cache hit and latency (never literals); `IndexLookupEngine` records
  through `LookupTelemetryDao`. Verify: `sbt "workload/test"` (probe decoding/invalid labels),
  `sbt "controlPlane/test"` (request parsing/validation), and the live `lakeindex_itest`
  `IndexRegistryItSpec` telemetry test passed 2026-12-19.
- [x] 8.12 Branch/time-travel membership + freshness: `CatalogAdapter.loadSnapshotMembership`
  (Polaris implementation walks a specific snapshot; inventory membership preferred when
  present, otherwise lookup resolves membership read-only from the catalog and joins registry
  artifacts by immutable file identity; snapshots absent from both are unknown); `index status`
  / `GET /v1/status` include ingest state (last snapshot/time/counts/bytes); `index watch`
  polling scheduler added as the freshness trigger (manual `index build`/external scheduler
  remain valid). Verify: metadata index ITs (snapshot-without-membership returns None → catalog
  fallback path), unit tests, and live CLI smoke (see measurements).
- [x] 8.13 Lookup HTTP hardening: optional bearer auth via `LAKEINDEX_LOOKUP_TOKEN` (constant-time
  comparison, 401 before parsing, token never echoed/logged), `--max-concurrent-requests`
  admission limit (503 when saturated), bounded body/threads/timeouts. Verify:
  `sbt "controlPlane/test"` — `LookupHttpServerSpec` auth test (missing/wrong/correct token,
  no token leakage) and existing protocol tests pass.
- [x] 8.14 Separate agentic evaluation profile (`make bench-agentic`):
  `bench/agentic/agentic-workload.json` deterministic trace (metadata-exploration synopsis,
  solution-formulation point/equality/range/IN/wide/fallback/truncation/other-snapshot probes,
  redundant repeats) driven over the real HTTP lookup service + conservative planner on a
  local fixture; gates for auth, HTTP 200, zero lookup false negatives, fallback, truncation,
  snapshot-scoped cache isolation and concurrency; reports build/cache/latency/candidate/
  coverage/concurrency metrics. Verify: `make bench-agentic` exit 0 and
  `summary,all_gates_passed,true`; `AgenticWorkloadSpec` passes; `bench-quick` stages/budget
  untouched.

## Phase 9 — Engine integration roadmap (no commitments)

Protocol v1 and the first-party lookup/synopsis service are implemented in Phase 8. A first-party
reference scan adapter (`lakeindex-adapter`) now consumes the protocol and is tested end to end;
a Trino plugin, DuckDB extension or Velox native connector is not built or claimed.

- [x] Define a language-neutral scan/index lookup protocol. Verify: `LookupJsonSpec` and
  `LookupHttpServerSpec` (`sbt "controlPlane/test"`).
- [x] Keep stock-Trino support as the baseline (bench-quick unchanged; re-run 2026-12-20:
  status Completed, equivalence equivalent, all six queries 3/3; report in Measurements log).
- [x] First-party reference scan adapter (`lakeindex-adapter`): HTTP protocol v1 client,
  catalog membership/FileIO, row-range filtered Parquet read, full-scan digest verification;
  see 8.10 and Measurements log. Verify: `sbt "adapter/test"`, live adapter runs `equivalent=true`.
- [ ] Evaluate a Trino plugin/DuckDB extension in-engine adapter separately after the stock
  reader gap is measured; it must remain outside the LakeIndex JVM and not fork Trino.
- [ ] Velox native adapter stays deferred (needs C++ glue).

---

## Phase P — Packaging (2026-12-20)

- [x] `Dockerfile` + `.dockerignore`: multi-stage JRE 21 image with pinned base images in `versions.env`, non-root user, OCI labels, no credentials/`.env`, entrypoint `lakeindex` with `--help` default; Spark-free `imageStage` task.
- [x] Spark assembly JAR for `lakeindex-maintenance-spark`: sbt-assembly 2.5.0, Spark/Iceberg/Hadoop/Scala/Trino jars excluded, merge strategy reviewed (META-INF/services concatenated; signatures/module-info/manifest discarded; remaining commons-logging/jcl and module-info duplicates resolved by First).
- [x] No-LakeIndex baseline / compatibility docs: `docs/COMPATIBILITY.md` with version table and exact (untested) `spark-submit` invocation.
- [x] README Quickstart + "Tutorial: index and query TPC-H SF1 `lineitem`" + one `lakeindex` compose profile; Makefile `package`/`docker`; one line in CLAUDE.md; version source is git tag `vX.Y.Z` via `LAKEINDEX_VERSION` env override.
- [ ] Release workflow `.github/workflows/release.yml` written (tag-only `sbt ci`, multi-arch image push with SBOM/provenance, assembly JAR + SHA-256 checksums release; PRs run only `sbt ci`); not run — no publishing in this task.
- [x] Local verification (linux/arm64, 2026-12-20): `sbt scalafmtAll scalafmtSbt ci maintenanceSpark/assembly controlPlane/imageStage` passed; image `lakeindex:0.1.0-SNAPSHOT` verified (non-root uid 10001, no Spark/Trino jars, `--version`/`--help`); container `sync` (8 `bench_base` tables unchanged) and dry-run `advisor plan` passed. `make infra-up`/`bootstrap`/`bench-seed` were not re-run (existing stack used); `spark-submit`, linux/amd64 image and the release workflow remain untested.

## Phase R — Research paper (+ talk) `(agent)` — contract: `paper/BRIEF.md`

Goal: a measured research paper (LaTeX + TikZ, TeX Live 2026, BibTeX) answering whether Parquet
page-level indexing (ColumnIndex/OffsetIndex) adds pruning benefit beyond Iceberg file-level +
Parquet row-group pruning, and whether the net benefit is positive after index costs — plus a
Beamer deck. `paper/BRIEF.md` is the full contract (saved verbatim; the TeX Live deviation from
its Tectonic assumption is D37). Gates G1–G5 each end with a STOP and a ≤ 40-line report; tick an
item only after its `Verify:` passes. No fabricated numbers: every number in the paper comes from
`paper/data/` (generated `numbers.tex`) or a verified citation, and `paper/CLAIMS.md` maps each
claim to its source. `paper/VENUE.md` holds the verified venue facts; `paper/TODO.md` the open
items.

- [x] R0.1 `paper/BRIEF.md` saved verbatim. Verify: file content equals the brief text.
- [x] R0.2 `versions.env` pins `TEXLIVE_VERSION`; `paper/README.md` documents the exact
  pdflatex/bibtex commands and the toolchain inventory (D37). Verify: `pdflatex --version` matches
  the pin; README lists the commands.
- [x] R0.3 Make targets `paper`, `slides`, `paper-clean`, `paper-smoke`; CLAUDE.md has the
  "Research paper" pointer. (`paper-experiments` is added at R3.6, only when the measurement driver exists.)
  Verify: targets run.
- [x] R0.4 `paper/` and `presentation/` skeletons; `paper/data/raw/` gitignored; `refs.bib`,
  `CLAIMS.md`, `TODO.md` scaffolds. Verify: `make paper-smoke` exit 0.
- [x] R1.1 Smoke docs (TikZ, pgfplots, BibTeX via natbib, Beamer) compile under TeX Live 2026 with
  the classic pdflatex → bibtex → pdflatex × 2 recipe; no shell-escape; `listings` not `minted`.
  Verify: `make paper-smoke` exit 0.
- [x] R1.2 Official CIDR template (`cidr-2027.cls`, latest published — no CIDR 2028 call as of
  2026-12-16) downloaded verbatim from the official CFP page and compiling as `paper/main.tex`;
  missing class packages installed via `tlmgr` (newtx, inconsolata, acmart). Verify: `make paper`
  produces a PDF.
- [x] R1.3 `paper/VENUE.md`: verified facts each with URL + access date — CIDR 2028 CFP absent
  (404, recorded), latest CIDR 2027 call (deadline 2026-08-04, ≤6 pages incl. references, ACM
  sigconf, single-blind, `cidr-2027.cls`), PVLDB Vol 20 fallback (rolling 1st-of-month, abstract
  25th prior, final 2027-03-01, ≤12 pages excl. refs for Regular/EA&B, single-blind, EA&B initial
  submission links the repro package), backward timeline (CIDR cadence labeled as history),
  author TODO placeholders. Verify: every line carries a URL + date; no fact from memory.
- [x] G1 — STOP: report tool status, template status, verified venue facts, recommendation, open
  questions (author details, deadline).

- [x] R2.1 (G2) `refs.bib` entries all verified (`note = {verified <url> <date>}`); unverifiable
  entries deleted. Verify: every \cite resolves; spot-check pass. Evidence: 23 entries, each
  with a note; clean BibTeX build of a \nocite{*} check document (2026-12-16; only benign
  empty-publisher/address/year warnings for @misc docs entries). First pages of the key PDFs
  read directly (two fetch summaries were wrong and corrected: Moerkotte p476 not p357; Delta
  Lake has 21 authors).
- [x] R2.2 (G2) `paper/related-work-notes.md` (one paragraph per work: what it does / does not do
  for page-level pruning on Iceberg) + one-paragraph gap statement (if the gap is closed, say so).
- [x] R2.3 (G2) engine/writer status-quo table, one verified source per row (Trino
  `parquet.use-column-index` connector scope; Athena column-index announcement; Spark/DuckDB/Iceberg
  reader behavior; writer defaults). Evidence: `paper/related-work-notes.md` table — Trino 484
  Iceberg connector wires `parquet_use_column_index` (source, tag 484); Athena release note
  2025-11-21 + user guide `use_iceberg_parquet_column_index`; DuckDB 2.0 reads and writes the
  page index; Iceberg 1.12.0 reader is row-group-only (metrics/dictionary/bloom, sources jar);
  writer emission pending R3.5.
- [x] G2 — STOP: literature notes, gap statement, status-quo table.

- [x] R3.1 (G3) new sbt module `lakeindex-research` (depends on model, catalog-iceberg, metadata
  for SyncConfig, parquet; nothing depends on it; versions only via Dependencies.scala).
  Verify: `sbt "research/test"` (17 tests in 4 suites, 0.55 s); `sbt -J-Xmx4g evicted` (no new
  eviction of pinned artifacts; parquet-hadoop 1.18.2, hadoop-client-api/runtime 3.3.0,
  jackson-databind 2.22.3). Evidence: `modules/lakeindex-research`.
- [x] R3.2 (G3) ColumnIndex/OffsetIndex parsing on top of the Phase 3 presence detection (D18:
  structures not parsed yet); parquet-mr 1.18.2 APIs verified from source/jar (readColumnIndex /
  readOffsetIndex, ColumnIndexFilter + SynchronizingColumnReader). Verify: fixture tests with
  known page statistics (`PageIndexSpec`: page geometry, bounds values, all-null pages, NaN and
  binary bound rejection).
- [x] R3.3 (G3) I/O-accounting measurement driver L1 (Iceberg Java `TableScan` planning) → L2 (+
  row-group stats) → L3 (+ page-level), instrumented input stream (bytes, read calls), counters
  for files/row groups/pages/rows decoded; correctness gate identical to full scan incl. null,
  NaN, truncated-stats rules (CLAUDE.md §3). Verify: `sbt "research/test"` — `MeasurementDriverSpec`:
  L1/L2/L3 prune files/row groups/pages; two-column conjunction alignment; NaN rows; 25 random
  fixtures/predicates all equal the full scan; accounting equals chunk-size arithmetic.
- [x] R3.4 (G3) SF1 pilot: 3 predicates × L0–L3 × 2 layouts; independent accounting cross-check
  (L1 data bytes vs footer chunk arithmetic, all rows `accounting_ok=true`); per-run metadata
  JSON; raw output under gitignored `paper/data/raw/`. Verify: correctness gate green
  (`make paper-experiments` exit 0); pilot numbers in Measurements log; summary at
  `paper/data/pilot-summary.csv` (24 rows).
- [x] R3.5 (G3) writer study: Trino- and Spark-written files via the Phase 3 inspector —
  page-index presence and index-size ratio. Verify: `paper/data/writer-study.csv` — Trino-written
  files 0/16 chunks with ColumnIndex/OffsetIndex; Spark/Iceberg-written files 16/16, index
  ≈ 0.11 % of data chunk bytes.
- [x] R3.6 (G3) `make paper-experiments` + `REPRODUCE.md`; CLAUDE.md gains the
  `make paper-experiments` line. Verify: `make paper-experiments` exit 0 (2026-12-16);
  REPRODUCE.md documents commands, runtime (~1 min warm), disk (~300 MiB sorted table), gates
  and metric caveats.
- [x] G3 — STOP: raw pilot numbers, accounting check, correctness gate.

- [!] R4.1 (G4) full factor sweep — SF1 measurement driver sweep DONE: 7 layouts (unsorted, sorted,
  sorted_prl5000, sorted_prl2000, sorted_rg4m, sorted_128m, zorder) × 7 predicates (point,
  0.1/1/10/50 % ranges, correlated l_receiptdate, two-column conjunction) × L1–L3 = 147 rows in
  `paper/data/sweep-summary.csv`, gates green; numbers in `paper/results-summary.md` and the
  Measurements log. Stock-Trino end-to-end reference DONE (2026-12-16): 30 rows in
  `paper/data/trino-reference.csv`, all FINISHED and correct; sorted point 53,285 B / 20,000
  processed rows / median 42.3 ms vs unsorted 13,032,995 B / 6,001,215 rows / 67.0 ms. SF10
  metadata-only analysis DONE (2026-12-16, `make paper-sf10`, `paper/data/sf10-metadata-
  potential.csv`): 14 rows; sorted point 1 file / 3 of 27 pages / 60,000 rows, est. bytes
  4,948 → 3,696; unsorted no pruning (90,954,257 B, 59,986,052 rows). Real dataset DONE
  (2026-12-16, D39, `make paper-taxi`, `paper/data/taxi-sweep.csv`, `paper/DATASETS.md`):
  NYC TLC Yellow Taxi 2024-01+02, 5,972,150 rows, 42 rows both gates green; sorted
  pickup-minute 2,673,358 → 827,047 B (55 → 2 pages, 1,090,322 → 40,000 rows); unsorted
  (page indexes present, implicit time order) 11,662,554 → 3,551,490 B. NOT RUN and to be
  declared as limitations unless run before submission: the six-query TPC-H end-to-end
  suite, Hilbert clustering (z-order ran) and the object-store latency/bandwidth model.
- [x] R4.2 (G4) `numbers.tex` generator (Scala tool writing \newcommand macros from `paper/data/`
  CSVs; never hand-typed). Verify: regeneration reproduces; paper compiles using macros.
  Evidence: `lakeindex.research.paper.NumbersGenMain` writes 93 macros to
  `paper/data/numbers.tex` (pilot, sweep, writer study, Trino reference); two runs
  byte-identical (cmp); `make paper` builds with `\input{data/numbers}` and
  `\PilotSortedPointPagesBytes` expands to 5172 in the PDF.
- [x] R4.3 (G4) one-page results summary + proposed thesis (a/b/c); user approval before any paper
  body (D40). Verify: user approval recorded. Evidence: `paper/results-summary.md`; user
  approved thesis (b) conditional gains on 2026-12-16 and chose to run the key gaps first.
- [x] G4 — STOP: results summary, thesis choice. Approved (b) 2026-12-16.

- [x] R5.1 (G5) paper sections per the brief's structure; TikZ F1–F4 from CSV; `paper/CLAIMS.md`
  covers every number; no TODO left in the body; page budget respected.
  Evidence: `paper/main.tex` + 8 `sections/*.tex` + `figures/f1..f4`; 5 pages including
  references (CIDR limit 6); 135 generated macros; `CLAIMS.md` 32 rows; no TODO in body.
- [x] R5.2 (G5) Beamer 16:9 talk (15–18 slides) + 10-minute variant sharing the paper's figures;
  speaker notes; no number absent from the paper. Verify: `make slides` — 17 pages (title + 16
  frames; related-work frame behind `\longtalkfalse` for the 10-minute variant), numbers via
  the same `numbers.tex` macros, speaker notes on every frame.
- [x] R5.3 (G5) reproducibility package (`REPRODUCE.md`, scripts, license, artifact-link
  placeholder). Verify: every listed command runs or is marked unavailable. Evidence:
  `REPRODUCE.md` Artifact package section (artifact-link placeholder; license marked TODO,
  not asserted); all listed commands ran during G3–G4.
- [x] R5.4 (G5) final checks: `make paper` + `make slides` exit 0; every \cite resolves; every bib
  entry verified; mandatory template blocks present; reviewer-style critique of the weakest claims.
  Evidence: `make paper` exit 0 (5 pages, no undefined citations; remaining warnings listed in
  the G5 report); `make slides` exit 0 (17 pages); 23/23 bib entries carry
  `note = {verified ...}`; template blocks present (class copyright, abstract, keywords,
  single-blind author block).
- [x] G5 — STOP: final report.
- [x] R6 (post-G5 writing pass) restructure Results into labeled paragraphs, add Table 1
  (SF1 sorted, L1 vs L3), macro-ize every remaining measured number, correct the Fig. 4 caption.
  Verify: `sbt ci` exit 0 (fmtCheck + all suites); `sbt "research/runMain
  lakeindex.research.paper.NumbersGenMain --data paper/data"` twice byte-identical; 135 → 149
  macros (14 added; existing integer values now rendered with thousands separators); `make
  paper` exit 0, 5 pages (CIDR limit 6), 0 overfull hboxes; `make slides` exit 0 (17 pages,
  sources unchanged); digit audit leaves only configuration/version/design/date values in
  prose; `CLAIMS.md` updated (39 rows). Evidence: `paper/data/numbers.tex` regenerated from
  committed CSVs; `paper/sections/*.tex` restructured; `paper/sections/results.tex` Table 1;
  caption corrected against `fig-sweep-sorted.csv` (L3 41,915 B stays above L1 39,752 B at
  50%); abstract/discussion/conclusion qualify the byte turnaround to SF1 (taxi stays
  byte-positive at 10%/50%, so the unqualified G4 wording was narrowed).

---

## Phase R-slides — Long explanatory talk for software engineers `(agent)` — contract: `presentation/BRIEF.md`

Goal: a long, explanatory Beamer 16:9 talk (~45–55 main slides plus appendix; trimmed ~20-minute
path behind `\ifshort`) that teaches data engineering from scratch to software engineers, using
one running example (`orders`, `order_date`, `amount`) and no unexplained jargon. Every measured
number comes from `paper/data/` via generated `numbers.tex` macros; every technical statement
traces to `paper/CLAIMS.md`, verified refs or official docs; toy teaching examples are labeled
"Toy example — not a measurement"; analogies are marked as analogies with their limits. Speaker
notes on every slide, English and Bengali talk scripts, handout/notes PDF and a lint target.
Gates S1–S4 each end with a STOP and a report; tick an item only after its `Verify:` passes.

Toolchain deviation (D42): the brief assumes Tectonic; Tectonic is not installed and D37 chose
TeX Live 2026. Builds use `scripts/build-tex.sh` (pdflatex → bibtex → pdflatex × 2) as the paper
does. The new long deck replaces the G5 17-slide `presentation/slides.tex`; the G5 deck remains
in git history (`b640e45`). Existing `make slides` keeps its name and now builds the long deck,
with a `\ifshort` trimmed path for conference slots.

- [x] S0.1 Save `presentation/BRIEF.md` verbatim. Verify: content equals the pasted brief.
- [x] S0.2 Record the toolchain/theme/deck-layout decision (D42) and update `CLAUDE.md` with
  `make slides`, `make slides-handout`, `make slides-lint` plus the Phase R-slides pointer.
  Verify: every documented target exists and runs.
- [x] S0.3 Tooling probe: `pdflatex --version` matches `versions.env`; Beamer Madrid theme,
  dolphin color theme, TikZ and pgfplots compile a minimal 16:9 deck with a speaker note;
  `presentation/preamble/theme.tex` holds theme/colors/optional `\logo`; shared TikZ styles live
  in `presentation/figures/tikz-lib.tex`. Verify: `make slides` exits 0 on the skeleton deck.
- [x] S1.1 Slide-by-slide outline in `presentation/OUTLINE.md`: title, one idea, figure planned,
  analogy used and minutes per slide; section timing table; running example and glossary term
  list; checklist mapping sections 1–8 + appendix and the `\ifshort` path. Verify: total is
  45–55 main slides and ~45–50 minutes, every section has opener/recap/check as required, and
  every slide names one idea.
- [x] G S1 — STOP: report tooling check (incl. Tectonic conflict) and outline; wait for approval.
  Evidence: outline approved by user 2026-12-17 ("approve the outline, continue to S2").
- [x] S2.1 Sections 1–2 (problem + data engineering 101) built with real TikZ diagrams and full
  speaker notes (explanation, analogy, likely question, timing); glossary terms defined before
  first use. Verify: `make slides` exit 0; every frame has `\note`; toy examples labeled.
  Evidence: `sections/s1-problem.tex`, `sections/s2-data-eng.tex`; `make slides` 43 frames,
  `make slides-lint` OK (notes on every frame, glossary order clean).
- [x] S2.2 Sections 3–4 (Iceberg and the pruning ladder) with real TikZ diagrams (metadata
  hierarchy, query planning, pruning funnel, sorted vs unsorted ranges) and full speaker notes.
  Verify: `make slides` exit 0; technical statements trace to `CLAIMS.md` or verified refs.
  Evidence: `sections/s3-iceberg.tex`, `sections/s4-pruning.tex`; `paper/CLAIMS.md` rows P1–P13.
- [x] S2.3 Sections 5–6 (our question/approach + LakeIndex in plain words) with a page-index
  diagram verified against the Parquet specification and an architecture diagram; status-quo
  claims trace only to verified sources. Verify: `make slides` exit 0; claims rows added.
  Evidence: `sections/s5-approach.tex`, `sections/s6-lakeindex.tex`; Parquet fields checked
  against Parquet docs and `parquet.thrift` (`parquet-format-thrift` verified 2026-12-17);
  `paper/CLAIMS.md` rows P14–P17 and analogy table.
- [x] S2.4 Teach-back test: as a software engineer with no data-engineering background, read only
  the slide text, list every term/step that is not followable, fix the slides and record the list
  and fixes in `presentation/TEACHBACK.md`. Verify: no unexplained term remains in sections 1–6;
  glossary covers every defined term; report what changed.
  Evidence: `presentation/TEACHBACK.md` (13 fixes); `make slides-lint` OK after fixes.
- [x] G S2 — STOP: report conceptual sections 1–6 and teach-back results. Report delivered
  2026-12-17 (43 frames, 50 PDF pages incl. overlays; handout 88 pages).
- [x] S3.1 Section 7 Results built only from `paper/data/` via `numbers.tex` macros, one RQ per
  slide with pgfplots from CSV, cost side (net benefit), when it helps/does not, and a threats /
  not-tested slide. Verify: `grep` for hardcoded measured digits is clean; paper G4 approved;
  report any slide depending on missing data (currently none). Evidence: `sections/s7-results.tex`
  slides 44–52 all measured digits are macros (config/version/date literals only); G4 approved
  2026-12-16; no slide depends on missing data; `make slides` 0 overfull boxes.
- [x] S3.2 Section 8 Takeaways and appendix (glossary, deep dives, Q&A backup slides with
  data-backed answers, references); thank-you/contact slide without unresolved TODO placeholders
  in the main deck. Verify: `make slides` exit 0; appendix frames compile. Evidence:
  `sections/s8-takeaways.tex`, `appendix/a1-glossary.tex`–`a4-references.tex`; references frame
  uses shared `paper/refs.bib`; lint marker check clean.
- [x] S3.3 `presentation/talk-script.md` generated from speaker notes and
  `presentation/talk-script.bn.md` (Bengali plain Markdown, English technical terms; no Bengali
  in Beamer source). Verify: scripts cover every frame in order; no Bengali bytes in `.tex`.
  Evidence: `scripts/slides-script.sh`; both scripts have 56 slide headings matching deck order;
  lint no-Bengali-in-`.tex` check clean; Bengali script audited for stray non-Bengali scripts.
- [x] G S3 — STOP: report results/takeaways, slides depending on missing data, scripts. Report
  delivered 2026-12-17 (73-page deck incl. appendix/references; 44–52 results, 53–56 takeaways,
  A1–A10 appendix; no missing-data slides; English/Bengali scripts 56 slides each).
- [x] S4.1 `make slides` and `make slides-handout` build cleanly; `make slides-lint`
  (`scripts/slides-lint.sh`) verifies every frame has a note, every glossary term is defined
  before first use, and no `TODO`/placeholder remains in the main deck. Verify: all three
  commands exit 0; lint output clean. Evidence: `make slides` (73 pages), `slides-handout`
  (134 pages), `slides-short` (41 pages), `slides-lint` OK; no overfull boxes; only one harmless
  underfull hbox; no undefined citations.
- [x] S4.2 Rehearsal timing table (minutes per section vs target) and reviewer-style critique
  (three most confusing slides, three hardest audience questions with answers) in
  `presentation/REVIEW.md`; slide claims/analogies ledger updated (`paper/CLAIMS.md`); paper/README
  and README commands updated. Verify: files present; commands match `Makefile`. Evidence:
  `presentation/REVIEW.md`; `paper/CLAIMS.md` P1–P18 + analogy table; README/paper/README/
  CLAUDE.md/Makefile updated incl. `slides-script` target.
- [x] G S4 — STOP: final report delivered 2026-12-17.

---

## Phase F — Diagram fixes `(agent)` — audit + root-cause fixes for the deck's TikZ diagrams

Goal: every TikZ figure in the long deck is laid out structurally from one shared style
library, is legible at 1920x1080 and at quarter scale, and `make figures-check` verifies zero
text-text overlaps, zero LaTeX box/Dimension warnings from figures, zero edge overflows and
zero source-lint findings outside the shared style file. Meaning, claims, numbers and color
semantics do not change. Figures shared with the paper are fixed once at `paper/figures/` and
`make paper` must still build / stay at the same page count (unless an intentional change is
reported).

Toolchain note: the task text says Tectonic only; Tectonic is not installed (D37/D42) so
diagrams are built with TeX Live 2026 via `scripts/build-tex.sh` (pdflatex). The requested
`make slides-notes` target does not exist yet; Phase F adds a notes-only target rather than
substituting a different command (D43). Work order is low risk first: audit script and report
before any diagram edit; shared style library and macros before individual figures; worst
figures first; final checks last.

- [x] F0.1 STEP 1 audit: add `make figures-check` — extract every TikZ figure of the deck
  (including figures pulled in from `paper/figures/` and the TikZ macros `\progress`,
  `\recapbox`), compile each on its own as a 16:9 Beamer frame, render every page/overlay to
  1920x1080 PNG, and run (a) LaTeX log checks for overfull/underfull/Dimension-too-large,
  (b) word-box text-text overlap via `pdftotext -bbox-layout`, (c) source lint (thick/very
  thick/ultra thick/line width outside the shared style file, `\resizebox`/`scale`/
  `transform shape`, absolute node coordinates, nodes without `text width`, duplicate
  paths/nodes across overlays, sub-footnotesize diagram text), and (d) edge check against the
  frame margins. Write `presentation/figures/AUDIT.md` (row per figure/overlay page, defect
  type, likely root cause, PNG path, severity ranking, shared root causes) and keep the
  before-fix renders under `presentation/figures/audit/before/`.
  Verify: `make figures-check` runs end to end and writes the report/renders (non-zero is
  expected while defects exist); `presentation/figures/AUDIT.md` exists and matches it.
  Evidence (2026-12-17): `make figures-check` ran end to end (exit 1 as expected) — 49
  figures / 51 pages / 44 frames; `presentation/figures/audit/figures-check-report.md` +
  51 before PNGs; `presentation/figures/AUDIT.md` written; 0 log warnings, 0 edge findings,
  29 in-figure text-overlap pairs + 6 slide-2 toy-label pairs, lint thick=7 / scale=2 /
  abs=149 / no-text-width=146 / dup-coord=5 / font=73; no diagram edited.
- [x] F0.2 STOP: show `presentation/figures/AUDIT.md`; do not edit any diagram before the audit is reported. Verify: audit report delivered to the user. Evidence: audit report delivered 2026-12-17; user then directed Step 2.
- [x] F1.1 Shared style library `presentation/preamble/tikz-styles.tex` (one source for all
  deck diagrams; `deck.tex` and the figures-check wrapper input it): one arrow line width of
  0.8 pt (explicit `line width=0.8pt`; no keyword `thick`) with fixed absolute tip `Stealth`
  (2.2mm x 1.6mm) and only `strong` / `faint` variants; base node style with `align=center`,
  `text width`, explicit `minimum width`/`minimum height`, `inner sep`, `rounded corners`;
  named styles for the deck vocabulary (file, row group, column chunk, page, skipped, read,
  note, legend); fixed spacing and positioning library usage; nothing below `\footnotesize`
  for diagram text (prefer `\small`); no `\resizebox`/`scale`/`transform shape` on pictures
  with text; overlay rule (all nodes at final position, no path redrawn across steps);
  optional `\ifdebugdiagram` red bounding boxes. Remove global width overrides / per-figure
  style hacks.
  Verify: `make slides` builds; source lint reports no width/scale findings outside the style file.
  Evidence (2026-12-17): `presentation/preamble/tikz-styles.tex` created, old figures/tikz-lib.tex removed, deck.tex + figures-check.pl load it; arrow 0.8pt + fixed 2.2x1.6mm Stealth with liArrow/liArrowStrong/liArrowFaint; liBox + liFile/liRowGroup/liColumnChunk/liPage/liSkipped/liSkippedLabel/liRead/liNote/liLegend/liEdgeLabel + chart styles; liDiagram 5mm (4mm floor); \debugdiagramstrue verified red outlines, default off; `make slides` exit 0; final figures-check lint all zero.
- [x] F1.2 Add `make slides-notes` (notes-only Beamer entry point; `slides-handout` stays the
  handout+notes build) and list it in the Makefile `PHONY` list and docs.
  Verify: `make slides-notes` exits 0 and produces a PDF; `make slides-handout` still exits 0. Evidence: new presentation/slides-notes.tex + Makefile target (PHONY); `make slides-notes` -> 71 pages exit 0; `make slides-handout` -> 134 pages exit 0.
- [x] F1.3 Fix the shared paper figure `paper/figures/f3_funnel.tex` at its source (used on
  slide RQ1a) per the diagram rules; keep it legible in the paper too.
  Verify: `make figures-check` lint/overlap clean for `paper-f3_funnel`; `make paper` exits 0 and its page count is unchanged. Evidence: paper/figures/f3_funnel.tex once -> font=\footnotesize, box text width=7.8cm, explicit text width on 3 nodes; figures-check clean; `make paper` exit 0, still 5 pages, 0 overfull.
- [x] F2.1 Fix severity-1 figures from `AUDIT.md` first (text/box collisions, overlaid
  redraws) by structural layout: positioning library, `matrix of nodes`, `fit`, chains, or
  named grid coordinates; use the shared styles. After each batch rebuild, re-render affected
  PNGs, inspect them, and update `AUDIT.md`; keep before/after PNG pairs under
  `presentation/figures/audit/`.
  Verify: `make figures-check` shows zero findings for the fixed figure ids; PNGs reviewed. Evidence: 8 S1 pages (s2-L43, s2-L157, s3-L135, s3-L168, s4-L10, s4-L46-step2, s4-L86-step2, s4-L125) + s4-L46-step2 fixed by structural layouts; before/after pairs in presentation/figures/audit/ and AUDIT.md Step 3 section; s4-L86 redesigned with \uncover step 2, s4-L125 with named grid + background band, s4-L223 scale removed; PNGs reviewed.
- [x] F2.2 Fix the remaining figures and macros (`\progress`, `\recapbox`, and `\toylabel`
  spacing where its label collides with the diagram/table): remove thick arrows and
  sub-footnotesize text, replace absolute node placement with structural layout, add
  `text width` to every text node, remove scale/transform, fix edge-label placement
  (`auto`/`midway`/`fill=white`) and redundant re-draws; redesign figures that stay crowded
  (split overlays or simplify) without changing meaning, claims, numbers or color semantics.
  Verify: `make figures-check` exits 0 (zero log warnings, zero text overlaps, zero edge findings, zero source-lint findings outside the style file). Evidence: `make figures-check` exit 0 -> 49 figures/51 pages, 0 log warnings, 0 overlaps, 0 edge, 0 lint; deck 73 pages 0 overlaps; macros \progress/\recapbox clean; \toylabel spacing fixed; 37 failed figures + 12 clean all zero findings.
- [x] F3.1 STEP 4 final checks: run `make figures-check`, `make slides`, `make slides-short`,
  `make slides-handout`, `make slides-notes`, `make slides-lint`, `make paper`; record page
  counts (unchanged except intentional splits); visually inspect every figure PNG at
  1920x1080 and at 480x270 (quarter scale); write `presentation/README.md` with the new make
  targets and diagram rules; add a short pointer in `CLAUDE.md`; note generated audit renders
  in `.gitignore` if large.
  Verify: all commands exit 0; page-count table recorded in the final report; no source-lint findings. Evidence: `make figures-check` 0, `make slides` 73p, `slides-short` 41p, `slides-handout` 134p, `slides-notes` 71p, `make slides-lint` OK, `make paper` 5p / 0 overfull; all logs 0 overfull (one pre-existing prose underfull in speaker note); presentation/README.md created with commands + diagram rules; CLAUDE.md updated; .gitignore covers presentation/figures/audit/; all 51 figure renders inspected (1920x1080 set + 480x270 quarter copies) and deck pages reviewed.
- [x] F3.2 STOP: final report — figures fixed by defect type, figures redesigned (what/why),
  anything still imperfect, what the automated checks cannot catch, and commands run vs not
  run. Verify: report delivered.

---

## Phase L — Licensing `(agent)` — contract: LICENSE_PROMPT (2026-12-17); gates L1–L3 STOP

Decisions: D45 holder "Adnan Bashir", year 2026, no third-party rights; D46 repo docs +
`presentation/` + benchmark data → CC-BY-4.0; D47 `paper/` → `LICENSE-NOTE.md` +
`LicenseRef-LakeIndex-Paper-Draft`; D48 TPC-H query text removed from the tracked tree and
user-supplied locally under TPC's terms; D49 sbt-header 5.10.0 (`de.heikoseeberger`; maintained at
`sbt/sbt-header`); license report = first-party sbt task `licenseReport` (sbt-license-report
1.5.0 tried at L1 and rejected — netty `${packaging.type}`); REUSE.toml (spec 3.2) + shell
completeness check (`scripts/license-check.sh`), no `reuse` CLI. Migration SQL (D16 checksums)
and `infra/trino/jvm.config` (Trino's launcher turns each line into a JVM argument) carry
REUSE annotations, never comment headers.

- [x] L0. Phase L added to PLAN.md; CLAUDE.md licensing rules (§2, §5, §9) and commands
      (`sbt headerCreateAll`, `sbt headerCheckAll` in `sbt ci`, `make license-check`) documented.
      Verify: docs-only diff (`git show --stat`: PLAN.md + CLAUDE.md only).
- [x] L1. `LICENSING-AUDIT.md`: pattern→license table, third-party findings (TPC-H,
      `cidr-2027.cls`, shaded bundles, container images), dependency license report screened
      against the deny list; open questions listed. Verify: `sbt licenseReport` runs; no
      unapproved deny-list hit; **user reviewed the audit. STOP (gate L1).**
- [x] L2.1 `LICENSE` (official Apache-2.0 text from apache.org) + `LICENSES/` texts
      (Apache-2.0, CC-BY-4.0, LicenseRef-*). Verify: texts fetched from canonical sources, read
      before commit; `sbt compile` unaffected.
- [x] L2.2 `NOTICE` at the root (name, copyright line, no invented attributions).
      Verify: every statement cross-checked against `LICENSING-AUDIT.md`.
- [x] L2.3 Short SPDX headers in code files: sbt-header + `headerCreateAll` for Scala sources;
      scripted insertion for sh/sbt/conf/properties/yaml/env/Makefile/pl/template (shebang-safe;
      `infra/trino/jvm.config`, migrations, TPC queries, goldens, CSVs excluded).
      Verify: `sbt headerCheckAll`, `sbt fmtCheck`, `bash -n` on all scripts, `make -n`.
- [x] L2.4 Build automation: sbt-header pin in `project/plugins.sbt` (same literal-pin precedent
      as sbt-scalafmt), header settings (`licenses`, `organizationName`, `startYear`, `homepage`),
      `ci` alias → `fmtCheck; headerCheckAll; compile; test`. Verify: `sbt evicted`, `sbt ci`.
- [x] L2.5 `REUSE.toml` covering every file without in-file headers (spec 3.2, last-match-wins).
      Verify: completeness check reports 0 uncovered tracked files.
- [x] L2.6 `paper/LICENSE-NOTE.md` + `presentation/LICENSE` pointer + TPC-H attribution comments.
      Verify: consistent with `paper/VENUE.md` (D38); query text otherwise untouched.
- [x] L2.7 README License section + `REPRODUCE.md` artifact-license TODO resolved.
      Verify: `grep -c 'None chosen yet' README.md` → 0.
- [x] L2.8 `make license-check`: `sbt headerCheckAll` + dependency report vs deny list + REUSE
      completeness (`scripts/license-check.sh`). Verify: green from a clean tree.
- [x] L3. Final verification. Verify: `sbt headerCheckAll`, `sbt ci`, `make license-check` pass
      with output shown; unit-test counts equal the Step 0 baseline; 10-file sample correct.
      **STOP (gate L3).**

---

## Phase W — Practitioner white paper `(agent)` — contract: pasted brief (2026-12-17)

- [x] W1. Outline (G1) approved; scope limited to the six listed outputs.
- [x] W2. Draft `whitepaper/main.tex` (nine sections, 3,500–4,500 body words, measured values
      only via macros). Verify: draft builds.
- [x] W3. `whitepaper/refs.bib` (9 verified entries), `whitepaper/README.md`, `make whitepaper`
      one-line target using TeX Live. Verify: `make whitepaper` passes.
- [x] W4. Final visual check; report page count, word count, TODOs and unverified claims (G2).
      **G2 approved by user (2026-12-17).**

---

## Phase V — Explainer video (Manim) `(agent)` — contract: pasted brief (2026-12-18); gates G1–G3 STOP

- [x] V1. G1 storyboard approved; Python allowed only in `video/` documented in `CLAUDE.md`.
      Verify: `video/storyboard.md` ≤ 40 lines and user approves G1 (2026-12-18).
- [x] V2. Environment in `video/.venv`, system libraries checked against current official docs,
      fonts verified once. Verify: Manim imports and renders text in Avenir Next/Menlo; requirements pinned.
- [x] V3. `style.py` (palette, layout assertions, fixed arrows, narration helpers), scene 1 and its
      narration beats; render scene 1 at `-ql` with audio. Verify: layout check passes, audio stream present, **G2 approved (2026-12-18)**.
- [x] V4. Scenes 2–7 and all narration beats written; every scene renders at `-ql` with layout checks
      passing. Verify: `./video/render.sh ql` completes; total measured audio runtime is 8–10 min (554.9 s).
- [x] V5. `narration.md` has per-scene spoken text, target and measured durations; no measured number
      outside `paper/data/numbers.tex`; scene 6 pending flag works. Verify: review, `ffprobe` durations, pending render passed.
- [x] V6. `render.sh` supports `ql` and final 1080p30 video+audio concatenation; README and pinned
      requirements complete. Verify: `bash -n video/render.sh`; `ql` run passed; final render not run.
- [x] V7. SPDX headers and generated-file ignores complete; no sbt/Python coupling. Verify:
      `make license-check` passes (tracked files) and `git status` has no rendered artifacts.
- [x] V8. Final 1080p30 render and concatenation, only when the user asks. Verify: output video and
      audio stream exist (1920x1080, 30 fps, AAC, 554.8 s), runtime 8–10 min (2026-12-18).

---

## Decision log

| ID | Decision | Status |
|---|---|---|
| D1 | Spark maintenance and LakeIndex run on host JVMs, not in the container VM | proposed — validate in 0b |
| D2 | `bench_opt` = physical CTAS copy of `lineitem`, `orders`, `customer`, `part`; no views, no shallow clone | decided |
| D3 | Small-file profile: 16 MiB (16,777,216 B) for both variants, set per table as Trino `target_max_file_size` (persisted as Iceberg `write.target-file-size-bytes`); catalog-level equivalent is `iceberg.target-max-file-size`. Measured `lineitem` at 16 MiB: 15 files / 151,869,591 B / 15 row groups, so file-level pruning is observable (a one-year predicate sees about 1/7 of files). Applies to the stage-4 `bench_opt` copy; Spark rewrites use the policy's `target_file_size_bytes` | decided 2026-12-15 |
| D4 | Advisor thresholds come from policy files; default policy may return no-op on SF1; benchmark policy selects from evidence | decided |
| D5 | Floating-point columns compare with relative tolerance 1e-9; other columns exact. Trino's `tpch` connector materializes every money/quantity column as `double` (`lineitem` quantity, extendedprice, discount, tax; `orders.totalprice`; `customer`/`supplier` acctbal; `part.retailprice`; `partsupp.supplycost`); no decimal columns | decided 2026-12-15 |
| D6 | Whether to set table write order after a rewrite | open — MVP does not change it |
| D7 | 1 discarded warm-up per variant + 3 measured repetitions; may only be reduced under deadline pressure, flagged. Stage 6 has one `bench_opt` warm-up pass (the base warm-up is the stage-2 profiling pass). Calibration used 5 measured repetitions on base: sum p95 1384.8 ms, so 1 warm-up pass + 3 measured repetitions × 2 variants × 6 queries (42 executions) estimates 9.7 s of the 480 s stage-6 allocation; up to 172 measured repetitions fit at this p95 | decided 2026-12-15 |
| D8 | Container runtime: Colima (macOS Virtualization.framework, `vz`), 4 CPU / 12 GiB / 100 GiB | decided 2026-12-15 |
| D9 | Independent Parquet-metadata oracle: a test-only Scala decoder that reads the footer trailer itself and decodes `FileMetaData` with the generated Thrift structs plus a compact protocol, bypassing the production `Util.readFileMetaData` path. It exposes raw statistics fields, exactness flags and page-index offsets. No Python or native runtime; checked against known fixture values. The production inspector uses the format utility, so the oracle is a genuinely separate decoder | decided 2026-12-15 |
| D10 | Local spike: host uses `localhost` endpoints, containers use service names; root gets a `lakeindex_admin`/`lakeindex_admin_role` `CATALOG_MANAGE_CONTENT` grant (required for write delegation); vended credentials enabled; dedicated principals deferred | decided for local spike 2026-12-15 |
| D11 | `bench_ctrl` (bin-pack-only) control variant: off by default to protect the time budget | proposed |
| D12 | Polaris persistence: in-memory for the local spike; PostgreSQL container provisioned with `lakeindex` and `polaris` databases for a later switch | decided for local spike 2026-12-15 |
| D13 | Trino 484 does not expose Iceberg `write.metadata.metrics.*` (its `extra_properties` whitelist rejects them). Seeding keeps Trino's writer defaults and verifies non-null lower/upper bounds on every workload filter column (0 files missing); no metrics override | decided 2026-12-15 |
| D14 | Polaris access from LakeIndex: Iceberg `RESTCatalog` with OAuth2 `credential`, `header.Polaris-Realm` and `header.X-Iceberg-Access-Delegation: vended-credentials`; `S3FileIO` from `iceberg-aws` plus the shaded AWS SDK in `iceberg-aws-bundle`. **Vended credentials work against RustFS** with no static keys (static mode exists as a fallback). Explicit connect/socket timeouts; `rest.client.max-retries=1` because Iceberg rejects 0; LakeIndex's own `RetryPolicy` owns backoff and applies to reads only. The adapter exposes no commit path | decided 2026-12-15 |
| D15 | Column bounds persist as hex-encoded raw Iceberg bytes (lossless). `NULL` means "not reported" and is never turned into an empty range or zero. Typed decoding needs the persisted schema and belongs to the advisor | decided 2026-12-15 |
| D16 | Migrations use a hand-rolled runner (versioned SQL resources, SHA-256 checksum, `pg_advisory_xact_lock`) instead of Flyway, keeping the dependency surface unchanged | decided 2026-12-15 |
| D17 | "Data and delete files separately" is an `iceberg_files.content` discriminator (0 data / 1 position delete / 2 equality delete) plus a separate `iceberg_snapshot_files` membership table. A snapshot's partition-spec ID is derived from its manifest list (Iceberg stores no per-snapshot spec ID; mixed specs record the highest). Its sort-order ID is the table-level sort order at scan time, because Iceberg records sort order per data file, not per snapshot | decided 2026-12-15 |
| D18 | Phase 3 production inspection reads the last 8 bytes and footer with `parquet-format-structures` (`Util.readFileMetaData`); the Hadoop client is test-only for fixture writing (`parquet-hadoop` + `hadoop-client-api`). Bounds are used only when decodable and exact; `BYTE_ARRAY` bounds require the footer's `is_*_value_exact` flag, which parquet-mr 1.18.2 leaves unset, so string bounds are recorded but excluded from locality. Row-group locality compares intervals only within one value kind; page-index presence is detected but its structures are not parsed | decided 2026-12-15 |
| D19 | Phase 4 receiver: JDK `HttpServer` (no server dependency), one event per POST from Trino 484, decode/validate on the request thread, enqueue to a bounded queue and return 204 before persistence. Full queue returns 429 (Trino retries); malformed body returns 400 and does not affect other requests. Idempotency is `event_id = <engine>:<queryId>:completed` in the database plus a bounded in-memory LRU. Trino's listener mount is `infra/trino/event-listener.properties` and posts to `host.docker.internal:8091`; Compose maps host-gateway for Colima. Only completed events are persisted; created events are acknowledged and ignored. Payload parsing uses pinned `jackson-databind` 2.22.3 via `JsonNode` tree access only; `sbt evicted` selects 2.22.3 over Calcite 2.15.2 and Iceberg 2.22.2 (Jackson 2.x binary compatibility, no databind of application types) | decided 2026-12-15 |
| D20 | Phase 4 redaction and identity: a scanner runs before any query text reaches persistence or a log. It strips comments, replaces string/numeric/typed literals with `?`, folds unary signs into literals, collapses comma-separated placeholder lists, lowercases unquoted words and canonicalizes whitespace; quoted identifiers keep their case. The fingerprint is SHA-256 of that canonical literal-free form. Calcite analysis uses the raw query only in memory; unparsable queries are unclassified with a position-only reason. Failure rows store only a sanitized `failureType`, never the failure message. Retention is 30 days by default (`LAKEINDEX_TELEMETRY_RETENTION_DAYS`), enforced by a periodic sweep and `lakeindex workload purge` | decided 2026-12-15 |
| D21 | "High-use filter column" is an explicit execution-count threshold (`--high-use-min`, default 1), not a hidden rank. The quick profile has six queries, so the default surfaces every observed filter column; larger workloads raise the threshold. Column usage is counted once per execution even when an `OR` branch repeats a predicate | decided 2026-12-15 |
| D22 | Phase 5 adds `benefit_amortization_windows` to the policy (default 50, benchmark 10). It compares the one-time rewrite cost with recurring engine bytes avoided. Without it, one observed execution of Q3 could never justify the `orders` rewrite even though the benchmark repeats the workload. The cost model uses bytes as its common unit: `benefit = windows × attributed physical input bytes × expected file-prune fraction`; it subtracts rewrite I/O (= current data bytes), maintenance (`5% + 4096 B per target file`), storage (0 long-term), an operational-risk penalty (`benefit × rewriteBytes/byteBudget`) and a `50%` sort-conflict penalty when the table is already sorted by another field. The rewrite-throughput estimate (64 MiB/s) only feeds the wall-clock field and is recorded as an assumption; Phase 6 must replace it with a measured value | decided 2026-12-15 |
| D23 | Phase 5 evidence resolution is fail-closed. A table name must match exactly one inventoried UUID (bare or namespace-qualified); an unqualified column must be unique across the query's referenced tables; otherwise the execution is not attributed and the reason is recorded. Bounds are decoded only for truncation-free sortable types; string/UUID/binary bounds are excluded from locality because truncation is undetectable (D13). File intervals reuse `LocalityMetrics`; the expected prune fraction is `overlapPairRatio × (N−1)/N`; no comparable pair means no estimate and no candidate. Plans contain no wall clock, are fully sorted, and use a SHA-256 plan ID over the body | decided 2026-12-15 |
| D24 | Inventory keeps dropped-and-recreated tables as separate UUIDs (D17/V1 comment), so a bare workload table name can match multiple UUIDs. The advisor fails closed on that ambiguity; it does not pick the newest sync. After a local Polaris reseed the benchmark namespace must have stale inventory rows removed (and `sync` re-run) before the live exit gate; this is operational state only, never Iceberg data. Inventory reconciliation for dropped tables remains a follow-up | decided 2026-12-15 |
| D25 | Phase 6 validation treats a rename as identity-preserving: the plan's source schema must still exist, the selected field ID must resolve in the current schema with the **same type**, and the current name is used for the Spark sort specification. Removing the field or changing its type aborts. This reconciles §7.2's mandatory rename test with §7.3's "schema change touching a selected field ID": an unrelated schema addition or a rename proceeds and is recorded; a type change or removal aborts | decided 2026-12-15 |
| D26 | Phase 6 validation reads `snapshotParents` from table metadata to prove ancestry and `CurrentSnapshot.operation`/`summary` to distinguish append from replace/overwrite/delete. Plan validation checks table UUID, source snapshot presence, source schema presence, field-ID/type resolution, current partition spec and default sort order. Conflict results: no change → proceed; append with selected files still live and no new delete files → proceed and record appended files; delete files, replace/optimize, overwrite, selected-file loss, schema field loss, spec/sort change, rollback/diverged history and unknown operations → abort. Selected files are pinned in the plan. Integration tests use real Trino/Iceberg operations; no transaction is mocked | decided 2026-12-15 |
| D27 | Phase 6 rewrite execution uses Iceberg's Spark `RewriteDataFiles` action from the `iceberg-spark-4.1_2.13` module artifact with Spark 4.1.4. The action is configured with `partial-progress.enabled=false`, `rewrite-all=true`, the plan's `targetFileSizeBytes`, `max-concurrent-file-group-rewrites=4`, `use-starting-sequence-number=false` and `remove-dangling-deletes=true`. `sort` builds an Iceberg sort order from the validated field ID's current name (ascending, NULLS LAST); `bin-pack` selects compaction. No manifest or metadata is hand-edited, and no separate manifest rewrite runs. Execution re-runs validation and requires the live snapshot and data/delete file sets to equal the validated plan, because the action scans the current snapshot and has no file-path filter; anything else returns `RewriteScopeChanged` and requires a replan. The commit carries `lakeindex.plan-id`; the backend verifies ancestry, the marker, selected-file removal, no new delete files and the action's rewritten file/byte counts through the catalog adapter | decided 2026-12-15 |
| D28 | Delete handling: the rewrite reads with delete files applied and commits new data files at a new sequence number; applied position and equality deletes become dangling and `remove-dangling-deletes=true` removes them in the same action. The fixture creates one position delete and one equality delete with Iceberg's `PositionDeleteWriter`/`EqualityDeleteWriter` plus `RowDelta`, rewrites, and verifies Spark and Trino return identical results, all applied delete files are gone, and record counts drop by the deleted rows. The `RewriteDataFiles.Result.removedDeleteFilesCount` is not used as the exact count of applied deletes because the rewrite commit can remove some before the follow-up action | decided 2026-12-15 |
| D29 | Cooperative cancellation uses a `CancellationToken` shared with the deadline runner. The Spark backend records a job group and tag and registers a `SparkListener` that cancels active Iceberg `REWRITE-DATA-FILES-*` jobs with `SparkContext.cancelJob`; it never interrupts a thread, stops the context or kills a commit. Partial progress is off, so a cancelled or failed rewrite leaves the old complete snapshot. If cancellation arrives after the commit started, the commit finishes and the verified result records `cancellationRequested`. A pre-cancelled token returns `RewriteCancelled` without touching the table | decided 2026-12-15 |
| D30 | Phase 6 host profile: `local[4]`, 3 GiB driver heap, 8 shuffle partitions, UI off, `/tmp/lakeindex-spark`, 4 concurrent file-group rewrites. `spark.driver.memory` is advisory in local mode, so the launcher and forked test JVM pass `-Xmx3g`; `maintenanceSpark` tests fork with the JDK 21 `--add-opens` set Spark needs. Scala is pinned to 2.13.18 (Spark 4.1.4's scala-library) and `jackson-module-scala` to 2.22.3 to match the databind pin. The in-process backend uses the `iceberg-spark` module artifact; the shaded `iceberg-spark-runtime` bundle remains the spark-submit deployment option | decided 2026-12-15 |
| D31 | Iceberg rejects a commit whose update timestamp is more than one minute before the last snapshot-log timestamp; Polaris enforces this on the REST commit. The Phase 6 run exposed ~18-minute skew after lid-closed battery sleep, which fails every commit even when all client writes are host-side. Maintenance and benchmark phases therefore run on AC power with the lid open; `make doctor` checks host/Trino clock skew, and the Phase 6 fixture writes all snapshots from the host JVM and keeps Trino read-only so the correctness gate has fewer clock boundaries | decided 2026-12-15 |
| D32 | Phase 7 runner layout: one host JVM (`./lakeindex-bench`, staged by `sbt benchmark/stage` with `-Xmx3g` and the Spark module opens) hosts the control-plane roles and the in-process Spark `local[4]` for stage 5; Spark is stopped at the end of stage 5 before the stage-6 query phase, so maintenance and paired queries still never run concurrently (ARCHITECTURE §11.1 updated). `scripts/bench-quick.sh` runs doctor (abort on FAIL, battery only warns), stages via `sbt -batch benchmark/stage` (timed as bootstrap, outside the runner's deadline), and wraps the runner in `caffeinate -is`. The deadline state machine (`DeadlineWatcher`) fires the shared `CancellationToken` at 27 min, gives a 90 s grace, then writes a partial report from the synchronized state snapshot and halts | decided 2026-12-16 |
| D33 | Advisor no-op or an action outside the four copied tables fails `bench-quick` fast: the plan JSON is always written as `bench/results/bench-quick-<stamp>.plan.json`, the partial report carries status `failed` with `noOpReason`/exclusion notes, and the process exits 1 (~3 min into the run instead of wasting the budget on a misleading unsorted comparison) | decided 2026-12-16 |
| D34 | Benchmark evidence and engine metrics: stage 2 loads only observations persisted since the run start (stale identical fingerprints from earlier runs cannot inflate the benefit estimate) and matches each profiling query's event by Trino query ID with a bounded 30 s wait. Per-execution metrics come from the trino-jdbc 484 `QueryStats` progress monitor; `physicalInputRows` is not exposed by the driver and is joined from persisted engine events by query ID (`unavailable` when missing). Statistics are trusted only when the captured state is `FINISHED`; missing fields are `unavailable`, never guessed | decided 2026-12-16 |
| D35 | Plan-to-variant bridging resolves each advisor action's sort field by **name** in the `bench_opt` current schema: exactly one match is required and its field ID must equal the plan's field ID (both tables are `SELECT *` CTAS copies of the same column list); missing, ambiguous or mismatched IDs fail closed. The report model gains a `stages` section (planned/elapsed/overrun/contingency per stage); `RunStatus` is `failed` when the equivalence gate fails, and aggregates stay `unavailable` unless the run completed and results were equivalent | decided 2026-12-16 |
| D36 | Forced-timeout drills use the shrink-only `LAKEINDEX_BENCH_DEADLINE` environment override: it may only lower the parsed `--deadline` (never extend it), malformed values fail closed, and a shrink is recorded in the report notes. Automated regressions verify live Trino statement cancellation (`USER_CANCELED`), cooperative unwinding that lets a completed commit stay valid, and partial-report writing/repeatability. The Phase 7 exit gate stays unticked until a full measured run satisfies all four conditions | decided 2026-12-16 |
| D37 | LaTeX toolchain for the research paper: TeX Live 2026, user install at `~/texlive` (pdfTeX 3.141592653-2.6-1.40.29; pdflatex, bibtex, lualatex present; beamer, tikz/pgf 3.1.12, pgfplots 1.18.2, listings, booktabs, natbib present; no latexmk, no xelatex). The brief assumed Tectonic was installed — it is not (PATH, Homebrew, cargo all empty); the user chose TeX Live instead. Pinned as `TEXLIVE_VERSION` in `versions.env`; builds use the classic pdflatex → bibtex → pdflatex × 2 recipe via `scripts/build-tex.sh`; BibTeX (not biber), no shell-escape, `listings` not `minted`. Installed via tlmgr on 2026-12-16 because the official CIDR class requires them: newtx (`newtxmath.sty`), inconsolata (`zi4.sty`), acmart (`ACM-Reference-Format.bst`) | decided 2026-12-16 |
| D38 | Research-paper venue: **CIDR 2028** (user decision 2026-12-16); PVLDB rolling submission recorded as fallback. As of 2026-12-16 no CIDR 2028 call exists (`cidrdb.org/cidr2028/` 404); the latest official CIDR 2027 call and class (`cidr-2027.cls`, verbatim at `paper/cidr-2027.cls`) are the working template — ≤6 pages including references and appendix, ACM sigconf, single-blind, deadline 2026-08-04 (passed). Verified facts in `paper/VENUE.md`; submission deadline open until the CIDR 2028 call is published | venue decided 2026-12-16; deadline open |
| D39 | Real-world dataset for RQ2: **NYC TLC Yellow Taxi trip records**, months 2024-01 and 2024-02 (5,972,150 rows), official source https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page and Parquet URLs on d37ci6vzurychx.cloudfront.net verified 2026-12-16. License: TLC page states no explicit license (accuracy disclaimer only); NYC Open Data Law says city data is "open by default" (nyc.gov opendata page); the city Terms of Use reserves City IP generally and states no explicit open-data license — recorded honestly in `paper/DATASETS.md`; used for research with attribution | decided 2026-12-16 |
| D40 | Paper thesis a/b/c (material gain / conditional gain / no net gain): decided only after G4 on the measured numbers | decided (b) conditional gains 2026-12-16 (user approval); gaps to run first: SF10 metadata-only, real dataset (D39), Trino reference (done 2026-12-16) |
| D41 | Polaris container memory limit raised 1 GiB → 2 GiB (`docker-compose.yml`; ARCHITECTURE §11.1: Polaris row and slack ~4.5 → ~3.5 GiB). Root cause of the stage-6 OOM: the Polaris image runs its JVM with `-XX:MaxRAMPercentage=80`, so heap (up to 819 MiB at 1 GiB) plus non-heap crossed 1 GiB and the kernel OOM-killed the container (idle RSS measured 417 MiB; after the fix 815.6 MiB at 2 GiB with 0 OOM kills across two full runs). Operational note: after the Polaris container is recreated, restart Trino to drop its cached OAuth token signed by the previous instance (bench-seed otherwise fails with `Unauthorized`); then `make bootstrap`, truncate the stale LakeIndex inventory tables (D24 — operational state only), and re-seed `bench_base` | decided 2026-12-16 |
| D42 | Presentation toolchain and layout (Phase R-slides): Tectonic is not installed (verified on 2026-12-17) and D37 records the user's TeX Live 2026 choice, so the talk builds with `scripts/build-tex.sh` (pdflatex → bibtex → pdflatex × 2), not Tectonic. Look: Beamer Madrid theme + dolphin color theme, 16:9, all theme/colors/optional `\logo` in `presentation/preamble/theme.tex`; shared TikZ styles in `presentation/figures/tikz-lib.tex`. The long explanatory deck replaces the G5 17-slide `presentation/slides.tex` (G5 deck preserved in git history `b640e45`), keeping `make slides` as the entry command and adding a `\ifshort` ~20-minute path. `make slides-handout` builds a handout/notes PDF via `presentation/slides-handout.tex` (Beamer `handout` + `show notes`); `make slides-lint` runs `scripts/slides-lint.sh` (notes on every frame, glossary defined before first use, no TODO/placeholders in the main deck) | decided 2026-12-17 |
| D43 | Slide-diagram checking and layout rules (Phase F): the task text asks for Tectonic only, but Tectonic is not installed (verified 2026-12-17) and D37/D42 bind the repo to TeX Live 2026 via `scripts/build-tex.sh`, so diagram checks use pdflatex, pdftoppm, pdftotext and pdfinfo (all present; no installs). `make figures-check` extracts each TikZ figure (including `paper/figures/f3_funnel` used by the deck and the `\progress`/`\recapbox` macros), builds it as a 16:9 Beamer frame, renders each overlay/page at 1920x1080 plus a 480x270 gray raster for edge checks, and writes `presentation/figures/audit/`. Shared style library path is `presentation/preamble/tikz-styles.tex`. Arrow width: 0.8pt is the numeric requirement; in TikZ `thick` is also 0.8pt but `semithick` is 0.6pt, so the wording "0.8 pt (never above semithick)" conflicts — the library uses explicit `line width=0.8pt` in the one arrow style and no `thick`/`very thick`/`ultra thick`/`line width` outside the style file. `make slides-notes` does not exist in the Phase 0a contract; Phase F adds a notes-only target instead of substituting `slides-handout`. | decided 2026-12-17 |
| D44 | Diagram style consolidation and fix (Phase F, 2026-12-17): one shared TikZ style library at `presentation/preamble/tikz-styles.tex`; `presentation/figures/tikz-lib.tex` removed and `deck.tex` + `scripts/figures-check.pl` load the new file. Arrows: single explicit `line width=0.8pt` + absolute `Stealth[length=2.2mm,width=1.6mm]` tip, only `liArrow`/`liArrowStrong`/`liArrowFaint`. Nodes: `liBox` base (align=center, text width 2.3cm, minimum 2.5cm x 0.65cm, inner sep 2.5pt, rounded corners 2pt, 0.6pt outline, `\small`) + vocabulary/state styles (`liFile`, `liRowGroup`, `liColumnChunk`, `liPage`, `liSkipped`, `liSkippedLabel`, `liRead`, `liNote`, `liLegend`, `liEdgeLabel`) + chart styles (`liChartAxis`, `liPlotL1`, `liPlotL3`); `liDiagram` 5mm node distance (4mm box-gap floor). `\debugdiagramstrue` red bounding-box mode via `liDebug` key + per-style append (off by default). All 49 deck figures/macros (including shared paper `f3_funnel` fixed once at source) pass `make figures-check` with zero log/overlap/edge/lint findings; design changes: s4-L86 overlay step 2 uses `\uncover` chips (no redraw), s4-L125 sorting uses one named grid + background-layer window bands, s4-L223 scale/transform removed, notes placed below lowest box via south-edge midpoints. `make slides-notes` added (71 pages; requested target was absent from Phase 0a contract). | decided 2026-12-17 |
| D45 | Licensing identity (Phase L, user decision 2026-12-17): copyright holder **Adnan Bashir** (personal), start year **2026** (first commit 2026-12-13); the user confirmed no employer, university or funding obligation affects who may license the work. First-party code/build/scripts/configs are Apache-2.0 with the short SPDX header form (`SPDX-FileCopyrightText: 2026 Adnan Bashir` + `SPDX-License-Identifier: Apache-2.0`) | decided 2026-12-17 |
| D46 | Documentation and data licenses (Phase L, user decision 2026-12-17): repository documentation and `presentation/` sources and diagrams → CC-BY-4.0; benchmark result data (`paper/data/` CSVs and benchmark report fixtures) → CC-BY-4.0 (the CC0 alternative was offered and declined). Canonical license texts stored in `LICENSES/` | decided 2026-12-17 |
| D47 | `paper/` licensing (Phase L, user confirmed 2026-12-17): `paper/LICENSE-NOTE.md` instead of a blanket license — the tree is a draft manuscript (© 2026 Adnan Bashir, all rights reserved; `LicenseRef-LakeIndex-Paper-Draft` in `REUSE.toml` + `LICENSES/`); the published version's rights block will be set by the venue (CIDR 2028, D38; call not yet published). `paper/data/` stays CC-BY-4.0 (D46). `paper/cidr-2027.cls` remains third-party verbatim: `LicenseRef-CIDR-2027-CLS` (docstrip of acmart v1.78, LPPL 1.3 per its own notice, CTAN-verified; never hand-edited) | decided 2026-12-17 |
| D48 | TPC-H query text: TPC's public pages state "Copyright © 1988-2026 TPC. All rights reserved" and the Terms of Service grant no license for the query text (checked 2026-12-17). **Resolved by removal:** the six query files are no longer tracked; `bench/tpch-sf1-quick/queries/README.md` tells users to obtain them from TPC under TPC's terms, `make bench-quick` fails early if missing, and tests use first-party SQL fixtures. Git history still contains the old files and must be scrubbed before the repository is made public | resolved 2026-12-17; history scrub pending |

| D49 | Licensing tooling (Phase L, verified on Maven Central/repo1/reuse.software 2026-12-17): sbt-header `de.heikoseeberger:sbt-header:5.10.0` (latest published on Maven Central; maintained at `sbt/sbt-header`, whose README references an unpublished `com.github.sbt` 5.11.0 — re-checked at L1: still 404 on repo1). Dependency license report: `com.github.sbt:sbt-license-report:1.5.0` (maintained sbt-org fork; sbt ≥ 1.10.5) was pinned and tried at L1, but its `updateLicenses` Ivy re-resolution fails on `io.netty:netty-codec-native-quic:4.2.7.Final` (POM `<packaging>${packaging.type}</packaging>` → artifact URL `....${packaging.type}` → URISyntaxException; no exclusion hook before resolve) — plugin removed; replaced by the first-party sbt task `licenseReport` (`project/LicenseReport.scala` + `build.sbt`) reading POM license metadata from sbt's coursier update report (all 10 modules, transitives, evicted filtered; merged CSV `target/license-reports/dependency-licenses.csv`). Plugin pins are literals in `project/plugins.sbt` following the existing sbt-scalafmt precedent; `versions.env` remains the source for stack versions. Completeness via `REUSE.toml` (REUSE spec 3.2, last matching annotation wins) + first-party `scripts/license-check.sh` (the user declined installing the Python `reuse` CLI). Header constraints: `infra/trino/jvm.config` (each line is a JVM argument) and `modules/**/db/migration/*.sql` (D16 SHA-256 checksums of applied migrations) are annotation-only | decided 2026-12-17 |
| D50 | Explainer video (Phase V, user decisions 2026-12-18): Manim Community 0.22.1 in `video/.venv` with Python 3.12, no LaTeX (`Text` only), Avenir Next/Menlo; Python allowed only inside `video/`; built-in macOS `say` Samantha voiceover (rate 140) generated from beat-tagged `narration.md`, with `LAKEINDEX_VOICE`/`LAKEINDEX_VOICE_RATE` overrides; scene 6 measured figures load from `paper/data/numbers.tex` via `load_numbers()`, and `RESULTS_PENDING` (or `LAKEINDEX_RESULTS_PENDING=1`) switches to a pending card and `s6_pending` beat; previews are `-ql`, final is 1920x1080 at 30 fps and is opt-in only | decided 2026-12-18 |
| D51 | FloeScan-leaning, index-first architecture (2026-12-19; user-approved plan). LakeIndex separates data reduction from low-latency execution: it adopts snapshot-derived immutable sidecars, row/block-granular index data, xray byte maps, a lookup/synopsis service with coverage/fallback, and agentic probe annotations (arXiv:2509.00997v2: probes, phases, redundancy, satisficing, reuse, branch/multi-world reuse), and explicitly rejects a custom execution engine, NVMe/transcode path, native runtime, sub-10 ms/QPS claim and automatic rewrites. FloeScan/Floe public vendor/talk sources are in `paper/related-work-notes.md`; no third-party code is copied. `ARCHITECTURE.md` v0.4 records the target design | decided 2026-12-19 |
| D52 | Sidecar artifact identity/lifecycle (Phase 8): identity = table UUID + data-file identity (path + size) + field ID + index type + format version + builder version. Derived artifacts live under the LakeIndex-owned prefix default `<scheme>://<authority>/_lakeindex/indices` (override `--index-prefix`), path `<base>/<tableUuid>/<indexType>/v<format>/<fileHash>-f<fieldId>-b<builder>.lix`, outside the Iceberg data/metadata namespace. Format v1 is a documented binary format (`LIXI` magic, version, identity header, payload, trailing CRC32C); Puffin is not used (fixed blob types only, no custom type claim). Registry rows are immutable, idempotent inserts (`index_artifacts`, no cascade from `iceberg_tables`) plus `index_ingest_state`. Sidecar reads/writes use a LakeIndex-owned S3 identity (`LAKEINDEX_INDEX_S3_ACCESS_KEY`/`SECRET`; static-mode or local RustFS fallback; optional `LAKEINDEX_INDEX_PREFIX`), not table-vended Polaris credentials, which are table-location-scoped and failed with S3 403 on a live smoke. Ingest is read-once incremental, never commits/rewrites/deletes Iceberg data; metadata tier reads footers/page indexes, bloom tier reads one column's values. Missing/stale/corrupt/unsupported-version/incomplete/identity-mismatched artifacts are typed misses → normal-scan fallback; block lists must tile `[0,rowCount)` exactly; row blocks are pages when OffsetIndex/ColumnIndex tiles a row group, else row groups; xray spans are column-chunk granularity in v1 (page-offset refinement later). Sidecars referenced by any live snapshot/branch/tag are never deleted (orphan cleanup open) | decided 2026-12-19 |
| D53 | Rewrites off by default (Phase 8; user choice): `recommend_rewrites: false` in `policy.default.yaml`; the advisor emits `build-sidecar-index` actions plus non-executable guidance (`writer-page-indexes`, `stock-reader-settings`, `multi-column-layout`) and recommends no data rewrites. Rewrites stay available as manual maintenance tools (`MaintenanceBackend`/`SparkMaintenanceBackend`, `SortedLayoutPrep`). `bench/tpch-sf1-quick/policy.yaml` is the sole explicit opt-in (`recommend_rewrites: true`, `sidecar_index_enabled: false`) so the completed Phase 7 30-minute contract and reference measurements remain valid; no bench budget/stage changed. `RewriteTargets` fails closed on any non-rewrite action. The CLAUDE/README `maintenance apply --plan <PLAN_ID> --confirm` line was an unimplemented Phase 0a CLI contract; docs now state the actual manual path and mark a manual CLI as open (no substitute command invented) | decided 2026-12-19 |
| D54 | Lookup/synopsis protocol v1 (Phase 8): engine-neutral HTTP service (`lakeindex index serve`, JDK `HttpServer`, bounded body/threads/timeouts, literal-free logs). `POST /v1/lookup` accepts table + optional tableUuid cross-check + snapshotId + predicate (`and`/`or` comparisons/`in` with typed literals int/long/double/date/timestamp/string) + optional fields/maxBlocks/maxBytes/phase/intent; returns `protocolVersion=1`, tableUuid, snapshotId, `coverage{totalFiles,indexedFiles,fallbackFiles,prunedFiles,complete}`, `candidates[{file,fileSizeBytes,fallback,rowRanges,byteRanges,estimatedRows}]`, `truncated`. `GET /v1/synopsis` returns per-file column synopses; `GET /v1/status` returns registry coverage counts. Unknown snapshot (not in inventory) is a typed 404, not empty; missing/corrupt artifacts are silent fallback. Lookup answers are LRU-cached by table UUID + snapshot ID + canonical predicate + fields + limits + artifact coverage signature (bounded, snapshot-scoped). Satisficing limits set `truncated: true`; clients must not treat truncation/absence as proof. No engine adapter or engine-integration claim; stock Trino stays baseline | decided 2026-12-19 |
| D55 | Agentic workload model (Phase 8; user choice): derive probe signals from existing redacted Trino SQL telemetry (fingerprint execution counts, operator classes, engine bytes) with no ML; accept optional bounded annotations `probe_phase` (`metadata_exploration` \| `solution_formulation`) and `probe_intent` (`[A-Za-z0-9][A-Za-z0-9_-]{0,63}`) in the workload descriptor (`<id>.probe_phase`, `<id>.probe_intent`) and as optional root-level event fields (`probePhase`, `probeIntent`). Invalid labels reject the descriptor/event; annotations are persisted as nullable `probe_phase`/`probe_intent` columns (V4 migration), never contain literals, and flow into advisor evidence. Index-type choice is deterministic from operators (equality/IN → range-blocks + bloom-blocks + xray + synopsis; range → range-blocks + xray + synopsis; other → range-blocks + synopsis). No free-text briefs or probe submission API in this MVP | decided 2026-12-19 |
| D56 | Plan v2 and policy keys (Phase 8): `OptimizationPlan.PlanVersion = 2` with generic `PlanAction` (`build-sidecar-index` / legacy `sort-rewrite`), `PlanGuidance`, deterministic ordering and SHA-256 plan ID over the whole body. `OptimizationPolicy`/strict loader add required keys `recommend_rewrites`, `sidecar_index_enabled`, `index_byte_budget`, `index_wall_clock_budget`, `min_expected_index_prune_fraction`, `max_indexed_fields_per_table`; loader still rejects unknown/missing/duplicate keys. Index cost model: benefit = amortization windows × attributed engine bytes × expected index prune fraction (file-level locality estimate; block geometry read at build time); build cost = conservative read-once `tableBytes`; sidecar storage heuristic 2 % of data bytes (documented; measured page index overhead ~0.11 %); lookup memory not modeled in bytes; unknowns/assumptions recorded, confidence medium only when bounds/bytes complete; no sort-conflict/rewrite-amplification penalty; index budgets gate actions; `max_indexed_fields_per_table` caps fields per table | decided 2026-12-19 |
| D57 | Benchmark separation (Phase 8): the 30-minute `make bench-quick` contract, stages and budget table (ARCHITECTURE §10.6, `PLAN.md` Evaluation contract) are unchanged; its policy keeps legacy rewrites via D53. A new out-of-band `make index-experiment` (`IndexExperimentMain`, no infrastructure, local fixture) measures sidecar build reads/bytes/latency, candidate sets and exact-row no-false-negatives. Measurements log records only executed fixture numbers and marks object-store latency `unavailable` (local filesystem has no RTT); it is not an SF1/SF10/taxi benchmark. Real-dataset, wide-table, equality-heavy, object-store sensitivity and QPS measurements remain open (8.8); no `bench-quick` run was executed for this change | decided 2026-12-19 |
| D58 | Agentic telemetry model (Phase 8 extension, 2026-12-19; arXiv:2509.00997v2): probes are identified by bounded `probe_id`/`session_id` labels plus optional `probe_phase`/`probe_intent`; event root fields and lookup request JSON accept them, validated by `ProbeAnnotation` regex and persisted as nullable columns (V5: `workload_query_events` extensions and new `lookup_probe_events`). Lookup telemetry records predicate shape (field IDs/operators/literal kinds) and its SHA-256 hash, requested fields, outcome/error code, coverage/fallback/pruned/truncated counts, cache hit and latency; it never stores literals, raw predicates or free-text briefs. No probe submission API or semantic cache in this change; Trino events remain the SQL source of truth and lookup telemetry is the service-side trace | decided 2026-12-19 |
| D59 | Snapshot/branch membership and freshness (Phase 8 extension): lookup prefers inventory snapshot membership (`iceberg_snapshot_files`); when inventory has no walked membership for the requested snapshot (branch, tag, historical), it resolves membership read-only through `CatalogAdapter.loadSnapshotMembership` (Polaris walks the specific snapshot's manifests) and joins immutable registry artifacts by file identity. `IndexRegistryDao.coverageForSnapshot` returns None when no membership rows exist so this fallback is reachable; snapshot-scoped cache keys remain unchanged. `index watch` is an optional polling scheduler (default 30 s; interval/iterations bounded) alongside manual `index build`/external triggers; `index status` and `GET /v1/status` expose ingest freshness (`lastSnapshotId`, `lastIngestedAt`, counts, bytes read). Orphan cleanup and cross-branch GC remain open | decided 2026-12-19 |
| D60 | Lookup HTTP hardening (Phase 8 extension): optional bearer auth via `LAKEINDEX_LOOKUP_TOKEN` in `index serve`; missing/invalid token returns 401 before request parsing using constant-time comparison; token is never logged or included in responses/settings `toString`. Admission bounded by `--max-concurrent-requests` (default 8; 503 saturated) on top of fixed threads, request-body cap and request timeouts. Single-process; no per-tenant isolation yet (documented local/dev constraint) | decided 2026-12-19 |
| D61 | Agentic evaluation pipeline separation (Phase 8 extension): `make bench-agentic` runs `AgenticEvaluationMain` in `lakeindex-benchmark`, independent of the 30-minute `bench-quick` contract and budget. Deterministic trace `bench/agentic/agentic-workload.json` (resource/config, not source-embedded predicates) drives the real HTTP lookup/synopsis protocol and `LookupPlanner`/`LookupCache` on a local fixture for metadata-exploration and solution-formulation probes, redundancy, fallback, satisficing truncation, other-snapshot isolation and concurrency. Hard gates: auth required, all HTTP 200, zero false negatives (non-truncated exact-row evaluation), fallback, truncation, snapshot isolation, concurrency. Reports build/cache/latency/candidate/coverage/QPS metrics; local filesystem has no object-store RTT and no engine adapter exists, so this is planner/HTTP-level evidence, not a query-time engine benchmark or paper-grade measurement | decided 2026-12-19 |
| D62 | First-party-only fixture trace (Phase 8 extension): `bench/agentic/*.json` is first-party configuration (no TPC-H query text or third-party data); `REUSE.toml` annotates it Apache-2.0. The trace uses skewed fixture names to exercise block bloom pruning and includes 11 probes; `AgenticWorkloadSpec` validates parsing/malformed rejection and fixture completeness. Real-dataset agentic evidence (SF1/SF10/taxi/wide table, object-store latency sensitivity, QPS under real engine) remains Phase 8.8 open | decided 2026-12-19 |
| D63 | Real-dataset agentic evaluation profile (Phase 8.8, 2026-12-20): `make bench-agentic-real` runs `RealDatasetAgenticMain` against `bench/agentic/real-datasets.json` (column names in config, Iceberg field IDs/snapshot resolved live; metadata+bloom sidecars via product `IndexIngester`; real `IndexLookupEngine` + `LookupHttpServer` on ephemeral port with bearer auth). For each dataset it asserts snapshot/membership unchanged, runs synopsis + lookup probes (redundancy/cache, fallback, truncation), verifies non-truncated indexed probes against exact row-level evaluation over real Parquet data, and runs a bounded concurrency burst; all gates are recorded. Object-store RTT is `unavailable` (local RustFS, no injected latency), no engine adapter exists, and results are planner/HTTP-level evidence outside the `bench-quick` contract. Sidecar writes overwrite deterministic locations idempotently when coverage grows; lookup HTTP workers inherit the constructing thread's context classloader. Ran SF1/SF10/taxi unsorted+sorted all gates true; wide-table fixture, object-store latency sensitivity and engine adapter remain open | decided 2026-12-20 |
| D64 | Page-level xray + lazy artifact loading (Phase 8, 2026-12-20): `IndexBuilderVersion.Current = 2`. When a complete, valid Parquet OffsetIndex tiles a row group, xray blocks follow the same page row grid and store each page's compressed byte span (`OffsetIndex.getOffset`/`getCompressedPageSize`); dictionary-page spans are included for any candidate page in a dictionary-encoded chunk. Chunks without a usable page index keep one conservative row-group column-chunk span. Lookup artifact selection is lazy per request: only registry records for the expression's/projection's field IDs and needed types are loaded (`range-blocks` for predicate fields, `bloom-blocks` only for equality/`IN`, `xray` for predicate+projected fields; `synopsis` only on the synopsis endpoint). Builder v1 sidecars remain readable by the codec but are non-current and fall back until re-ingested (`index build` rebuilds them). Live real-dataset run verified all gates true: sf1-sorted point candidate bytes 2,212,117 → 63,845 B and eq-orderkey 8,678,781 → 507,272 B; sf10-sorted eq-orderkey 79,699,684 → 3,394,849 B; taxi-unsorted pickup-minute 26,743,090 → 7,342,328 B; cold p95 sf10 range 2.33 s → 0.40 s | decided 2026-12-20 |
| D65 | Per-field bloom selection + compression (Phase 8, 2026-12-20): `IndexIngestConfig.bloomFields` (CLI `--bloom-fields`) selects the fields that receive `bloom-blocks`; non-selected fields still get metadata-tier artifacts, coverage is per field/type so re-runs stay idempotent, and unknown bloom field IDs are rejected. Sidecar format version bumped to 2: each bloom block stores an encoding marker (raw=0, deflate=1), raw and stored lengths, and compressed bytes only when deflate is smaller; format-v1 artifacts are unsupported/fallback and re-ingested. Real-dataset workload selects bloom only for equality fields (`l_orderkey` for lineitem, `fare_amount` for taxi). Measured on v3 run: total sidecar bytes SF1-unsorted 18,048,810 → 3,593,867 B, SF10-unsorted 120,187,388 → 36,650,827 B, taxi-unsorted 18,030,021 → 964,331 B, SF10-sorted 120,741,532 → 59,249,660 B; all 54 gates still true, zero false negatives | decided 2026-12-20 |
| D66 | Limited rewrite mode + manual command (Phase 8, 2026-12-20): new required policy key `limited_rewrites` (default false; cannot combine with `recommend_rewrites`); `policy.limited.yaml` enables it with scaled thresholds. `AdvisorEngine.planLimited` emits sidecar index actions plus `RewriteAction`s only for tables not already sorted by the candidate field, with positive net value, non-empty schema/files, no delete files, under `rewrite_byte_budget`, `rewrite_wall_clock_budget`, `max_tables_per_run`; sorted candidates are excluded with gate `already_sorted_by_field` and safety constraints carry `limited rewrite mode`. `lakeindex maintenance rewrite --table --sort-column --policy [--target-file-size-bytes] [--dry-run|--confirm]` validates policy rewrite enablement, budgets, snapshot, sort field, delete files and `alreadySortedBy`, previews by default, and runs `SparkMaintenanceBackend` only with `--confirm` (staged launcher uses Spark JVM options). Live evaluation on copies (`limited_rw.sf1_lineitem`, `sf10_lineitem`, `taxi_yellow`): 18→9 files/160 MB, 118→100 files/1.68 GB, 7→6 files/95 MB rewritten with unchanged rows; all 27 gates true on re-run; stock Trino point/range rows 6.0M/59.99M → 20k/40k (SF1/SF10) and pickup-minute 140k → 20k (Taxi) | decided 2026-12-20 |
| D67 | Wide-table and object-store sensitivity (Phase 8.8b, 2026-12-20): `make wide-sensitivity` runs `WideTableSensitivityMain` (first-party local Parquet fixture; 2,048 rows, sorted INT32 key + 128 payload columns, one row group with 64-row pages; metadata-tier range-blocks/xray/synopsis for all fields). It reports exact-row no-false-negative gates and candidate bytes for narrow (key-only), eight-payload, all-field point, and all-field range probes; page-level xray makes the 129-field point projection cost 105,256 B (3.0 % of the 3.54 MB file). `CountingFileIO` in the real-dataset profile counts sidecar FileIO `newInputFile`, `getLength`, stream-open and bytes-read calls per probe; the report adds an explicit `object_store_sensitivity` section using the first cold lookup's measured local latency plus modeled per-call RTTs (1/5/10/20/50 ms), with stream opens as a lower bound on object-store GETs and stream opens plus length checks as an upper bound. `--injected-rtt-ms N` delays each sidecar FileIO length/stream call by N ms as a controlled experiment and reports measured plus modeled rows; the model is never labeled or reported as measured network RTT; the local RustFS measurement stays `unavailable`. Wide-table re-run and limited-rewrite v2 plus the full six-dataset run all passed their gates (Measurements log) | decided 2026-12-20 |
| D68 | Controlled object-store latency and live wide schema evolution (Phase 8.8b follow-up, 2026-12-20): `RealDatasetAgenticMain --injected-rtt-ms N` injects a fixed sleep into sidecar `CountingFileIO` length/stream calls and reports measured cold lookup latency; at 10 ms the limited-rewrite cold lookups were sf1 2,292 ms (63+63 calls), sf10 17,479 ms (500+500), taxi 1,025 ms (36+36) with cached p50 unchanged (14–18 ms) and all 27 gates true. `WideTableSensitivityMain --fixture-out` persists the Parquet fixture; `SortedLayoutPrep --source-parquet` created live Iceberg `limited_rw.wide_fixture` (1 file, 2,048 rows, 129 columns), `ALTER TABLE ... RENAME COLUMN payload_000 TO payload_renamed` evolved the schema, and `RealDatasetAgenticMain` built 388 artifacts and passed all gates with wide point candidate bytes 31,682 B (2.6 % of 1,200,003 B) and 0 false negatives. These are controlled/synthetic latency and local fixture results, not real object-store RTT or an engine adapter | decided 2026-12-20 |
| D69 | Reference engine-neutral scan adapter (Phase 9, 2026-12-20): new optional module `modules/lakeindex-adapter` (`./lakeindex-adapter query --lookup-url URL --request req.json [--out report.json] [--skip-baseline]`). It parses protocol v1 requests/responses, calls `POST /v1/lookup` over HTTP, resolves snapshot membership and table FileIO through `CatalogAdapter`, scans only candidate files/row ranges with `ParquetFileReader.readFilteredRowGroup(RowRanges.Builder)` (page-level when Parquet page indexes exist), evaluates the predicate and projection locally, and compares row count + SHA-256 digest against a full scan of the same snapshot. It fails closed on truncated lookup responses (full-scan fallback), candidate paths outside snapshot membership, and tables with delete files. It is a first-party reference adapter, not a Trino plugin, DuckDB extension or Velox native connector; no Trino classes are loaded in the LakeIndex JVM. Unit tests `AdapterSpec`; live runs on limited-rewrite SF1/SF10/Taxi and live wide-evolved table all `equivalent=true` (Measurements log) | decided 2026-12-20 |
| D70 | Shared artifact evidence (2026-12-21): `evidence/` is the common source for paper, white paper, slides and video. Vocabulary is fixed in `evidence/README.md` (sidecar, lookup result, reference adapter, rewrite; measured / metadata-estimate / modeled / unavailable). Numeric claims come only from generated `evidence/numbers.tex` and `numbers.json`; system macros come only from `measured` rows in `evidence/measurements.csv`, collected from real reports by `scripts/collect-evidence.sh`. `make artifacts-check` regenerates and checks macros plus stale or unsupported claims. This does not change runtime behaviour | decided 2026-12-21 |
| D71 | Paper scope and thesis (user-approved 2026-12-21): the system paper asks whether conservative derived indexes provide fine-grained skipping without rewriting data or changing engines. Its thesis is that derived, rebuildable sidecars with explicit coverage, fallback and truncation can provide useful skipping and be consumed correctly by a reference adapter, while their benefit remains bounded by layout, build and lookup costs, and the absence of in-engine integration. Keep the page-index/writer study as baseline evidence; add design and system evaluation from adapter/build/agentic reports. Claim no stock-engine integration or speedup, and no measured network RTT | approved 2026-12-21 |

## Measurements log
Only measured values go here. Include date, git commit, container runtime and power/thermal state.
| Metric | Value | Date | Commit |
|---|---|---|---|
| Container VM memory (Colima/vz configured / guest-visible) | 12.00 GiB / 11.65 GiB; ~354 MiB VM overhead | 2026-12-15 | b1200ae (working tree) |
| One-time image pulls + first stack start | >10 min (600 s foreground timeout; exact total not captured; Trino image was the long pole) | 2026-12-15 | b1200ae (working tree) |
| One-time image pulls + runtime setup | unavailable | | |
| One-time SF1 seed duration | 25.905 s wall, no drops (CTAS total 15.125 s; Trino 484, Colima 12 GiB, battery power → suspect) | 2026-12-15 | fabd380 (working tree) |
| `lineitem` file count / total bytes (base) | 15 files / 151,869,591 B (144.8 MiB); 15 row groups; UUID 4094ef1b-aa19-44ce-9948-3a6df71d5242; snapshot 2753728320247444265 | 2026-12-15 | fabd380 (working tree) |
| `bench_base` file counts by table | region 1, nation 1, supplier 1, customer 1, part 1, partsupp 3, orders 3, lineitem 15 | 2026-12-15 | fabd380 (working tree) |
| Materialized column types (D5) | 9 `double` columns, 0 decimal columns | 2026-12-15 | fabd380 (working tree) |
| Filter-column bounds (`bench_base`) | 0 files missing lower or upper bounds across all workload filter columns | 2026-12-15 | fabd380 (working tree) |
| Trino 484 metrics property support | `write.metadata.metrics.*` rejected by `extra_properties`; writer default: numeric/date bounds full, string bounds truncated to 16 chars | 2026-12-15 | fabd380 (working tree) |
| Calibration run context | JDBC runner `TrinoJdbcCalibration`; 1 warm-up + 5 measured reps per query; Trino 484; JDK 21.0.13.1; Colima 12 GiB; battery power, no thermal warnings → timings suspect; report `bench/results/calibration-20261214T191523Z.md` | 2026-12-15 | 80ff057 (working tree) |
| Per-query elapsed on base — Q1 | rows 4; reps 217.9/244.1/204.0/199.5/193.1 ms; median 204.0; p95 244.1; 4/4 equivalent; battery-suspect | 2026-12-15 | 80ff057 (working tree) |
| Per-query elapsed on base — Q3 | rows 10; reps 308.9/347.7/317.9/287.8/335.0 ms; median 317.9; p95 347.7; 4/4 equivalent; battery-suspect | 2026-12-15 | 80ff057 (working tree) |
| Per-query elapsed on base — Q6 | rows 1; reps 75.8/81.2/68.1/85.6/91.2 ms; median 81.2; p95 91.2; 4/4 equivalent; battery-suspect | 2026-12-15 | 80ff057 (working tree) |
| Per-query elapsed on base — Q12 | rows 2; reps 134.8/124.1/135.2/125.2/148.7 ms; median 134.8; p95 148.7; 4/4 equivalent; battery-suspect | 2026-12-15 | 80ff057 (working tree) |
| Per-query elapsed on base — Q14 | rows 1; reps 171.8/186.6/164.0/195.1/160.1 ms; median 171.8; p95 195.1; 4/4 equivalent; battery-suspect | 2026-12-15 | 80ff057 (working tree) |
| Per-query elapsed on base — Q19 | rows 1; reps 348.2/333.8/308.7/358.0/324.1 ms; median 333.8; p95 358.0; 4/4 equivalent; battery-suspect | 2026-12-15 | 80ff057 (working tree) |
| Q3 LIMIT determinism | 5 measured runs; 4/4 ordered comparisons identical; total order `revenue desc, o_orderdate, l_orderkey`; battery-suspect | 2026-12-15 | 80ff057 (working tree) |
| Stage 6 estimate at measured p95 | sum p95 1384.8 ms; 1 `bench_opt` warm-up pass + 3 measured reps × 2 variants × 6 queries = 42 executions ≈ 9.7 s of 480 s; max 172 measured reps fit; D7 unchanged | 2026-12-15 | 80ff057 (working tree) |
| Inventory sync, cold (8 `bench_base` tables) | 435 ms wall; per-table manifest-list+manifest bytes 11,663–15,194 B; `lineitem` 15 files / 151,869,591 B, snapshot 2753728320247444265; AC power, no thermal warnings | 2026-12-15 | working tree |
| Inventory sync, checkpoint no-op (8 tables) | 80 ms wall; 0 object bytes read; 8/8 `Unchanged`; AC power, no thermal warnings | 2026-12-15 | working tree |
| Metadata integration suite (`metadata/itestOnly`) | 7 tests in 3.3 s against Polaris + RustFS + PostgreSQL + Trino, including a four-snapshot incremental scan | 2026-12-15 | working tree |
| Parquet fixture suite (`sbt parquet/test`) | 50 tests in 6 suites, 0.35–0.54 s across runs; oracle comparison, nulls, truncated/missing statistics, exactness rules, page-index presence/absence/corruption, malformed footers, cache semantics | 2026-12-15 | 6ca7133 (working tree) |
| Phase 3 exit gate (`ParquetInspectorItSpec`) | 7 sampled `bench_base` files (lineitem 3 / orders 3 / customer 1); inspector == oracle on footer version/rows/created_by, row groups, chunk sizes/offsets/encodings, raw statistics, page-index offsets; repeat pass 7/7 cache hits; `l_shipdate` and `o_orderdate` usable on every file; 1.384 s; AC power, no thermal warnings | 2026-12-15 | 6ca7133 (working tree) |
| Metadata integration suite after Phase 3 | 8 tests in 3.86–4.49 s across runs (includes the Phase 3 exit gate) | 2026-12-15 | 6ca7133 (working tree) |
| Telemetry unit suite (`sbt workload/test`) | 34 tests in 6 suites, 0 failures; covers redaction, fingerprint stability, Calcite analysis of all six queries, engine-stat aggregation, event decoding, quick ack, duplicates, malformed input and queue backpressure | 2026-12-15 | working tree |
| Telemetry integration suite (`controlPlane/itestOnly`, also inside `sbt itest`) | 3 telemetry tests in 2.40–2.98 s across runs against live PostgreSQL + Trino 484; 11–13 receiver events per run (six benchmark queries plus JDBC setup), 0 dropped; retention deleted 1 of 2; live six-query exit gate passed | 2026-12-15 | working tree |
| Phase 4 live workload summary | Two runs of the six-query workload through the final receiver: 6 executions, 6 fingerprints, all classified; `l_shipdate` 4 executions (`<`, `<=`, `>`, `>=`, date), `o_orderdate` 1 (`<`, date); engine totals elapsed 1,583–3,231 ms, CPU 1,461–3,875 ms, physical input 334,427,478 B (identical both runs); redacted SQL contains no literals. Correctness telemetry only, not a benchmark | 2026-12-15 | working tree |
| `bench_base` re-seed after Polaris recreation | Seed 27.345 s wall, CTAS 16.379 s; `lineitem` 15 files / 144.9 MiB, UUID `cca19daf-4c85-4faf-97af-8ecf808d971e`, snapshot `3389365723446303555`. Polaris is in-memory (D12), so recreating the container loses the catalog; earlier Phase 3 UUIDs refer to the previous seed. Table UUIDs are not stable across a re-seed | 2026-12-15 | working tree |
| Advisor unit suite (`sbt advisor/test`) | 40 tests in 4 suites, 0 failures: policy key, bounds decoding (including NaN), evidence resolution/fail-closed rules, default-policy no-op, benchmark-policy candidate selection, determinism, byte/wall-clock/max-table budgets, sort-conflict penalty, single-file/no-bounds/string exclusions | 2026-12-15 | working tree |
| Advisor integration gate (`AdvisorPlanItSpec`, real PostgreSQL) | 1 test in 0.545 s; inventory read SQL round-trips a 3-file fixture (120,000,000 B) and the advisor recommends its field 1 sort rewrite with `medium` confidence | 2026-12-15 | working tree |
| Phase 5 benchmark plan | `planId 7a2f7835…`, decision `recommend`, 2 actions, `totalRewriteBytes 187,171,486`; `lineitem` field 11 `l_shipdate` net 1,215,341,381, `orders` field 5 `o_orderdate` net 103,378,817; 13 exclusions (3 below min bytes, 5 unsupported types, 3 lower net within table, 1 no prune estimate, 1 no filter usage); repeated runs byte-identical | 2026-12-15 | working tree |
| Phase 5 default-policy no-op | Decision `no-op`; `noOpReason` "all 8 applicable table(s) are below min_table_bytes 10737418240"; 0 actions, 8 exclusions all `table_bytes_below_min_table_bytes` | 2026-12-15 | working tree |
| Maintenance validation unit suite (`sbt maintenanceSpark/test`) | 3 tests in 1 suite, 0 failures: structural plan validation and primitive/complex sort-type support | 2026-12-15 | working tree |
| Maintenance conflict-policy IT (`sbt maintenanceSpark/itestOnly`) | 16 tests in 2 suites, 0 failures against real Polaris/Iceberg/Trino: no change, append-only, delete files, replace/optimize, selected-file loss, field removal, spec change, sort-order change, rollback, table UUID change, expired source snapshot/schema, missing field, rename resolution, nested rejection and string support. 4.25–4.90 s across runs; no Iceberg transaction mocked | 2026-12-15 | working tree |
| Maintenance rewrite unit suite | 15 tests in 4 suites, 0 failures: plan validation, cancellation token semantics, Spark profile/redaction, rewrite-mode parsing. 0.32–0.49 s | 2026-12-15 | working tree |
| Phase 6 rewrite IT (`SparkMaintenanceBackendItSpec`) | 7 tests in 27.9 s against Polaris + RustFS + Trino; Spark 4.1.4 / Iceberg 1.12.0, `local[4]`, 3 GiB forked heap. Sorted rewrite: 8 files / 47,630 B → 9 files in 399 ms. Bin-pack: 8 files / 47,630 B → 8 files in 184 ms. Delete rewrite: 8 data files + 2 delete files (one position, one equality) → all delete files removed, 771 ms. Pre-cancel, mid-flight cancel, scope-change and Trino→Spark visibility tests pass. Battery power, no thermal warnings → timings suspect | 2026-12-15 | working tree |
| Phase 6 exit gate | Sorted rewrite of field `sort_key` at a 32,768 B target committed a new snapshot; Spark and Trino returned identical 16,000-row results before and after; rewritten-file lower/upper bounds are non-overlapping; all 8 selected files were replaced; SparkContext uptime 12.4 s. Battery power → timings suspect | 2026-12-15 | working tree |
| Clock skew after lid-closed battery sleep | ~18 minutes between host and Colima VM/containers; Polaris rejected commits with `Invalid update timestamp … before last snapshot log entry`. Resynchronising the VM clock fixed it; D31 and the `make doctor` clock check were added | 2026-12-15 | working tree |
| `sbt ci` after Phase 6 rewrite | fmtCheck + compile + unit tests across all 9 modules, 0 failures; 4 s warm | 2026-12-15 | working tree |
| Maintenance suite after Phase 6 rewrite (`sbt maintenanceSpark/itestOnly`) | 23 tests in 2 suites, 0 failures in 27.9 s against real Polaris/Iceberg/Trino: the 7 rewrite tests plus the 16 conflict-policy tests | 2026-12-15 | working tree |
| `sbt -J-Xmx4g evicted` | 7 s; selects `jackson-module-scala` 2.22.3, Scala 2.13.18 and Parquet 1.18.2 (`parquet-common`/`format-structures`) over Iceberg/Spark 1.17.1/1.16.0. The rewrite gate exercised the selected set. The default 1 GiB sbt launcher heap OOMs on this graph | 2026-12-15 | working tree |
| Full `sbt itest` after Phase 6 | 36 integration tests in 3 suites, 0 failures: metadata 8, maintenance 23, control-plane 5; the other modules have no integration-tagged tests | 2026-12-15 | working tree |
| Benchmark unit suite (`sbt benchmark/test`) | 87 tests in 12 suites, 0 failures: deadline/stage budgets, alternation order, copy DDL, rewrite-target resolution, power/thermal parsing, report assembly (completed, timed-out, no-op, equivalence failure, unavailable metrics) and updated report goldens | 2026-12-16 | b317713 (working tree) |
| Forced-timeout trial (`./lakeindex-bench --deadline 30s`, live stack) | stages 1–5 completed: preflight 858 ms, profiling 3,360 ms, plan 121 ms (plan id `7a2f7835…`, 2 actions), copy 6,005 ms, rewrite 19,773 ms (`lineitem` 15→9 files, 152,046,944→148,326,120 B, 13,685 ms; `orders` 3→2 files, 35,241,777→36,564,057 B, 3,544 ms); stage 6 cancelled at the 30 s deadline; valid `TimedOut` partial report (JSON/CSV/Markdown), equivalence `notRun`, `suspectThermalState=true` (battery power). Benchmark-only tables; not a full run | 2026-12-16 | b317713 (working tree) |
| `make bench-quick` wrapper trial (`ARGS="--deadline 3s"`) | doctor 6 pass / 1 warning (battery), `sbt benchmark/stage` 4 s bootstrap, runner under `caffeinate -is`, timed out at 3 s with a `TimedOut` partial report, exit 1 | 2026-12-16 | b317713 (working tree) |
| Full `make bench-quick` attempt (AC power; Colima 12 GiB, runtime docker; JDK 21.0.13.1) | `make doctor` 7 passed / 0 warnings / 0 failed; bootstrap `sbt benchmark/stage` 4 s; wall clock 41 s from make start (06:21:15Z) to report written (06:21:56.012546Z), 51 s to process exit (06:22:06Z); status `failed`; equivalence `notRun`; 0 measured query rows; aggregates `unavailable`; AC power at start and end; no thermal warnings (`suspectThermalState=false`, `timeout=false`, `reducedRepetitions=false`); stages 6–7 not completed. Failure: Polaris container OOM-killed mid-stage 6 (Docker `container oom` event 06:21:55.779Z; 1 GiB `mem_limit`), auto-restarted 06:21:56.041Z; in-memory catalog lost (D12); Trino query failed `Failed to load view 'lineitem'`; report `bench/results/bench-quick-20261216T062119Z.md` | 2026-12-16 | 7ee93f9 |
| Stage durations vs budget, failed full attempt (planned / measured) | preflight 90,000 / 916 ms; profiling 90,000 / 3,406 ms; plan 120,000 / 123 ms; copy 180,000 / 6,412 ms; rewrite 360,000 / 20,013 ms (each completed, overrun 0 ms, contingency remaining 180,000 ms); measure 480,000 / unavailable; report 120,000 / unavailable (stages did not complete) | 2026-12-16 | 7ee93f9 |
| Stage 4–5 tables and rewrites, failed full attempt | `bench_opt` before rewrite: customer 1 file / 7,634,974 B; lineitem 15 files / 151,832,843 B; orders 3 files / 35,280,817 B; part 1 file / 4,176,630 B. Rewrites: lineitem 15→9 files (15→9 row groups), 151,832,843→148,300,274 B in 13,951 ms; orders 3→2 files (3→2 row groups), 35,280,817→36,543,788 B in 3,528 ms. Optimized snapshots: lineitem 8819523770694401209, orders 5934884398680529705, customer 2642285758092084108, part 7257522867261199862 | 2026-12-16 | 7ee93f9 |
| Peak memory: Trino / Polaris / PostgreSQL / RustFS | unavailable | | |
| Peak memory: Spark job / LakeIndex JVM | unavailable | | |
| Stage durations 1–7 (full run) | unavailable — full run not completed; failed attempt's stages 1–5 recorded above | 2026-12-16 | 7ee93f9 |
| End-to-end `make bench-quick` wall clock | unavailable — no completed full run; failed attempt wrote its report at 41 s and exited at 51 s | 2026-12-16 | 7ee93f9 |
| Per-query bytes-read and latency ratio, opt vs base | unavailable — stage 6 failed before measured repetitions completed; report has 0 query rows | 2026-12-16 | 7ee93f9 |
| Timeout-drill regression unit suites (`benchmark/test`) | 96 tests in 16 suites, 0 failures (was 87 before P17): shrink-only env override, executor statement-cancel wiring, partial-report files/repeatability, cooperative grace unwinding; AC power, no thermal warnings | 2026-12-16 | working tree |
| Timeout-drill live Trino IT (`benchmark/itestOnly`) | 1 test in 4.7 s; 4 s shrink via `LAKEINDEX_BENCH_DEADLINE`; query cancelled 4,068 ms after watcher start; Trino state `FAILED` with `error_code=USER_CANCELED`; no grace-path halt; AC power, no thermal warnings | 2026-12-16 | working tree |
| Maintenance Spark IT after timeout-drill regression (`SparkMaintenanceBackendItSpec`) | 8 tests in 26.2 s against live Polaris + RustFS + Trino after `make bootstrap` recreated the Polaris catalog; includes cancellation arriving as the rewrite commit completes: committed snapshot valid, old files removed, `cancellationRequested=true`; AC power, no thermal warnings | 2026-12-16 | working tree |
| `sbt ci` after timeout-drill regression | fmtCheck + compile + all unit suites green (`benchmark` 96 tests, `workload` 34 tests, other modules unchanged); 3 s warm | 2026-12-16 | working tree |
| `sbt ci` after Phase R G3 (research module) | fmtCheck + compile + all unit suites green; `research` 17 tests in 4 suites (0.55 s), other modules unchanged | 2026-12-16 | working tree (644a93d + G3 changes) |
| SF1 sorted-layout prep (`SortedLayoutPrep`, Spark 4.1.4 / Iceberg 1.12.0) | CTAS copy of `bench_base.lineitem` + sort rewrite on `l_shipdate` into `paper.lineitem_sorted`: 18 input files rewritten, 160,278,222 rewritten bytes; final table 9 files (pilot L0 files_planned); Spark task 26 s incl. CTAS (AC power, no thermal warnings; not a latency measurement) | 2026-12-16 | working tree |
| SF1 pilot — unsorted Trino-written `lineitem` (15 files / 15 RGs, no page indexes) | L1 = L2 = L3 for all predicates (`shipdate-day` 2,550 matched; `shipdate-month` 75,292; `discount-eq` 546,395; all equal to L0); rows decoded 6,001,215 at every level; data bytes 9,100,915 (`l_shipdate` column, 15 files; total 9,131,734 incl. 30,819 footer) and 2,627,854 (`l_discount`); 0 row groups stats-pruned, 0 pages (no OffsetIndex written); correctness_ok and accounting_ok true on all 12 rows | 2026-12-16 | working tree |
| SF1 pilot — sorted `paper.lineitem_sorted` (9 files × 1 RG × 36 pages for `l_shipdate`) | `shipdate-day`: L0 9 files / 305 pages / 60,556 B; L1 files_planned 1, 701,235 rows decoded, 36 pages, 6,806 B (3,359 data); L2 identical to L1 (single RG per file, 0 RG pruned); L3 1 page, 20,000 rows decoded, 809 data + 916 index + 3,447 footer = 5,172 B; matched 2,550 at every level. `shipdate-month`: L1 6,806 B → L3 5 pages / 100,000 rows / 1,100 data + 916 index (5,463 B total); matched 75,292. `discount-eq` (uncorrelated): L1 = L2 2,676,758 B; L3 2,687,272 B (adds 10,514 index bytes, 0 data saved, 6,376 read calls vs 139); matched 546,395. Page-index net benefit positive for sorted selective `l_shipdate`, negative for uncorrelated `l_discount`. Correctness_ok and accounting_ok true on all 12 rows | 2026-12-16 | working tree |
| SF1 pilot — accounting cross-check and read-call caveat | All 24 pilot rows: `bytes_fetched = footer_bytes + index_bytes + data_bytes`; L1 `data_bytes` exactly equals the footer-declared compressed chunk sizes of the predicate columns (independent uncounted layout pass), e.g. unsorted `l_shipdate` 9,100,915 B. `requests` counts stream read calls, not HTTP requests (S3FileIO buffering; Thrift page-index decoding is byte-wise → L3 sorted day 708 calls for 5,172 B); bytes are deterministic across repeats, read-call counts vary ±3 % | 2026-12-16 | working tree |
| Writer study (Phase 3 inspector, 5 sampled files per table) | Trino 484 writer (`bench_base.lineitem`): 0/16 column chunks with ColumnIndex or OffsetIndex (0 index bytes). Spark/Iceberg 1.12.0 writer (`paper.lineitem_sorted`): 16/16 chunks with both structures; ColumnIndex 9,256–11,273 B and OffsetIndex 6,942–8,534 B per ~15 MiB file; total index ratio 0.1073 %–0.1118 % of data chunk bytes | 2026-12-16 | working tree |
| `sbt -J-Xmx4g evicted` after research module | Only previously selected versions win (jackson 2.22.3, slf4j 2.0.18 over older, guava 33.3.0-jre over 14.0-rc1, etc.); no pinned artifact displaced by parquet-hadoop/hadoop-client 3.3.0 additions | 2026-12-16 | working tree |
| G4 factor sweep (SF1, 7 layouts × 7 predicates × L1–L3, 147 rows, `paper/data/sweep-summary.csv`) | Gates green on all rows (correctness + accounting). sorted point: L1 6,806 → L3 5,172 B (−24.0 %), rows 701,235 → 20,000 (−97.1 %), pages 36 → 1; sorted 1 %: 6,806 → 5,390 B (4 pp, 80,000 rows); sorted 10 %: 6,806 → 7,529 B (negative); sorted 50 %: 39,752 → 41,915 B (negative); correlated receipt-1 %: 555,449 → 108,829 B (8 pp, 160,000 rows); prl5000/prl2000 point L3: 7,290 / 11,039 B (worse than default 5,172, index 3,064 / 6,930 B); rg4m: L1 16,165 → L2 13,432 → L3 13,236 B (point) and 521,856 → 191,203 → 131,741 B (receipt-1 %); 128m: 19,295 → 10,493 B (point, index 4,103 B), 10 % 36,938 → 22,720 B; zorder conj: 22,752 → 13,956 B vs sorted conj 315,971 → 299,678 B; zorder point L1 186,526 → L3 99,071 B; unsorted all levels equal (l_shipdate 9,131,734 B, discount-eq 2,658,673 B) | 2026-12-16 | working tree |
| `numbers.tex` generator (`NumbersGenMain`) | 93 `\newcommand` macros from pilot/sweep/writer/Trino-reference CSVs (was 74 before the Trino section); two runs byte-identical (`cmp`); `make paper` PDF contains the expanded value 5172 for `\PilotSortedPointPagesBytes` | 2026-12-16 | working tree |
| Stock-Trino 484 end-to-end reference (trino-jdbc, 1 warm-up + 5 reps, alternating table order; `paper/data/trino-reference.csv`) | 30 rows all `FINISHED`, counts correct (2,550 / 75,292 / 546,395). Point: unsorted 13,032,995 B / 6,001,215 processed rows / median 67.0 ms (CPU 23–73 ms) → sorted 53,285 B / 20,000 rows / 42.3 ms (CPU 2–3 ms), −99.6 % bytes. Month: 13,032,995 B / 6,001,215 rows / 63.2 ms → 53,431 B / 100,000 rows / 41.6 ms. Discount: 6,653,862 B → 3,099,278 B, median 53.3 → 68.3 ms. Confirms stock Trino 484 page-prunes through the column index on Spark-written files and cannot on Trino-written files. AC power, no thermal warnings; local RustFS; single-run session, not randomized beyond alternating table order | 2026-12-16 | working tree |
| SF10 metadata-only pruning potential (`make paper-sf10`; `paper/data/sf10-metadata-potential.csv`, footers + page indexes only) | TPCH SF10 lineitem 59,986,052 rows; unsorted 107 files (Trino CTAS, no page indexes): no pruning at any level, 90,954,257 B est. Sorted (118 input files / 1,684,577,279 B rewritten, 16 MiB files, 1 RG, 27 pages/file): point 1 file/523,208 rows, 3 of 27 pages, 60,000 rows kept, est. bytes 4,948 → 3,696 (+665 index B); 1 %: 2 files, 59→33 pages, 10,171 → 8,818 B; 10 %: 12 files, 359→323 pages, 61,322 → 59,437 B; 50 %: 53 files, 1,610→1,606 pages, 272,137 → 271,932 B; receipt-1 %: 3 files, 89→69 pages, 1,254,438 → 981,475 B; conj: 718→646 pages, 3,175,211 → 2,860,686 B. Job ≈ 3 min wall (Spark rewrite uptime 86 s; analysis 6 s); page-byte estimate excludes page headers (slight underestimate). AC power, no thermal warnings | 2026-12-16 | working tree |
| NYC TLC Yellow Taxi real-dataset sweep (`make paper-taxi`; `paper/data/taxi-sweep.csv`; 2024-01+02, 5,972,150 rows; 42 rows, both gates green) | Sorted by tpep_pickup_datetime (7 input files / 95,426,416 B rewritten): pickup-minute: L1 2,673,358 B / 1,090,322 rows / 55 pages → L3 827,047 B / 40,000 rows / 2 pages (index 1,883 B); 2h/14h: L1 2,536,530 → 774,762 / 836,756 B (1/3 pages); 6d (≈10 %): → 1,823,776 B (28 pages, 560,000 rows); 30d (≈48 %): 7,721,541 → 7,458,488 B (145/154 pages); dropoff-14h: 3,803,842 → 1,581,755 B (8 pages, 160,000 rows); conj-6d-fare: 3,721,550 → 2,506,847 B (56/100 pages). Unsorted table (Spark-written, page indexes present, implicit source time order): pickup-minute L1 11,662,554 B / 2,984,472 rows → L3 3,551,490 B / 140,000 rows / 7 pages. Run ≈ 4 min incl. download | 2026-12-16 | working tree |
| Polaris memory headroom fix (D41) | Root cause: Polaris image runs the JVM with `-XX:MaxRAMPercentage=80`; at the 1 GiB container limit heap (up to 819 MiB) plus non-heap crossed 1 GiB and the kernel OOM-killed it in stage 6. Idle RSS at 1 GiB limit 417.1 MiB. After raising `mem_limit` to 2 GiB: Polaris RSS 815.6 MiB / 2 GiB after full run 2, `RestartCount=0`, `OOMKilled=false` across both runs; `make doctor` 7 passed / 0 warnings / 0 failed (AC power, 0 s clock skew, 12.0 GiB Colima VM). Trino restarted once after the Polaris recreation to drop its cached OAuth token | 2026-12-16 | b640e45 + working tree |
| Full `make bench-quick` run 1 (AC power; Colima 12 GiB; JDK 21.0.13.1) | exit 0, status `completed`; wall 63 s from make start to process exit (plan stamp 17:23:29Z, report generated 2026-12-16T17:24:17.817559Z); stages: preflight 994 ms, profiling 5,442 ms, plan 720 ms, copy 7,636 ms, rewrite 19,773 ms, measure 13,169 ms, report 22 ms (0 ms overrun each; contingency remaining 180,000 ms); equivalence `equivalent` (q01/q03/q06/q12/q14/q19 3/3 repetition pairs; q03 3/3 ordered comparisons identical; tolerance 1e-9; digest 9657db0913be6e126943f466395390315682f8c3084e5dd8d1e7dd91c827f421); bytes-read reduction 0.6113; latency ratio 0.9533; reducedRepetitions=false; suspectThermalState=false; timeout=false; AC power at start and end; no thermal warnings; advisor plan `0ec53c9f…` (2 actions); report `bench/results/bench-quick-20261216T172329Z.{md,json,csv}` | 2026-12-16 | b640e45 + D41 working tree |
| Full `make bench-quick` run 2 — repeatability (same profile) | exit 0, status `completed`; wall 56 s from make start to process exit; stages: preflight 731 ms, profiling 2,926 ms, plan 105 ms, copy 6,010 ms, rewrite 19,706 ms, measure 11,054 ms, report 20 ms; equivalence `equivalent` (all six 3/3; q03 ordered identical); bytes-read reduction 0.6123; latency ratio 1.0275 (slightly worse than base — recorded honestly); reducedRepetitions=false; suspectThermalState=false; timeout=false; AC power; no thermal warnings; Polaris 815.6 MiB / 2 GiB, `RestartCount=0`, `OOMKilled=false` after the run; report `bench/results/bench-quick-20261216T172555Z.{md,json,csv}` | 2026-12-16 | b640e45 + D41 working tree |
| Phase L licensing verification (`sbt ci`, `make license-check`) | `sbt ci` exit 0: scalafmt, `headerCheckAll`, compile, 10 suites / 324 tests / 0 failed (matches the 2026-12-17 baseline); `make license-check` exit 0: 273 dependency rows, 265 accepted (3 via empty-metadata allowlist, 8 first-party modules skipped), 0 rejected; 305 tracked files at check time: 207 in-file SPDX, 91 via `REUSE.toml`, 7 legal texts; 3 `LicenseRef-*` texts resolved. The four new files are untracked at check time and are covered by in-file headers or `REUSE.toml` once added | 2026-12-17 | working tree |
| Phase V explainer video preview (`./video/render.sh ql`, Manim 0.22.1, 480p15, AAC narration) | 554.9 s total (9:15): scene 1 54.9 s, scene 2 76.9 s, scene 3 76.3 s, scene 4 84.8 s, scene 5 107.7 s, scene 6 113.7 s (measured-results mode), scene 7 40.5 s; all seven scenes passed layout assertions; concatenated `video/out/ql/lakeindex-explainer-ql.mp4` has one h264 video stream and one AAC audio stream; pending-mode scene 6 rendered separately; final 1080p30 not run. This is a documentation preview, not a benchmark; power state not captured | 2026-12-18 | working tree |
| Phase V explainer final render (`./video/render.sh final`, 1920x1080, 30 fps, AAC 48 kHz stereo) | exit 0; `video/out/final/lakeindex-explainer-final.mp4`, 18 MB, duration 554.8 s (9:15); all seven scenes rendered and concatenated; h264 + AAC streams verified with ffprobe; built-in narration, not human-recorded. Documentation artifact, not a benchmark | 2026-12-18 | working tree |
| Phase 8 local sidecar experiment (`make index-experiment`, fixture only, local filesystem; not `bench-quick`) | 10,000 rows / 117,159 B fixture; metadata-tier read estimate 9,083 B; bloom-tier column read 23,174 B; metadata build 78 ms, bloom build 37 ms; sidecar total 26,378 B (range-blocks 2,458; xray 2,136; synopsis 818; bloom-blocks 20,966); exact row evaluation vs lookup candidates: no false negatives on all 6 predicates (eq-point-day 1 matched / 1,000 candidate rows; in-two-days 2 / 400; range-1pct-day 100 / 1,000; eq-uncorrelated-name 20 / 9,400; range-amount 721 / 10,000; or-day-amount 10,000 / 10,000); lookup-plan median 23.8–51.4 µs; object-store RTT unavailable (local filesystem); in-process JVM planner, not the HTTP service; fixture writer emitted pages only for part of the row groups (others fell back to row-group blocks); no `bench-quick` re-run | 2026-12-19 | 2232443 + working tree |
| Phase 8 live-stack CLI smoke (`bench_base.lineitem`, snapshot 7979119684100524528, 15 Trino-written files with no page indexes; local Polaris/RustFS/PostgreSQL, AC power) | `index build --fields 11,7 --types range-blocks,xray,synopsis`: 15 files indexed, 0 failed, 90 artifacts (30 range-blocks 7,620 B; 30 synopsis 7,320 B; 30 xray 7,350 B; total 22,290 B), metadata-tier read estimate 30,910 B, command wall 1.65 s incl. JVM/catalog (not a benchmark); rerun skipped 15 files / 0 artifacts; snapshot 7979119684100524528 unchanged on follow-up `sync`; `index lookup` indexed field 11 eq 1995-06-15: coverage 15/15 complete, 15 file candidates, 0 pruned, no page-index pruning (each file one row group covering the full date range); unindexed field 5: fallback 15/15, complete=false; `index serve` HTTP lookup/synopsis/status 200, unknown snapshot 404; `advisor plan` default no-op (min_table_bytes), temporary index-first policy: 5 build-sidecar-index actions + 3 guidance kinds, benchmark policy: 2 sort-rewrite actions. Sidecar write with table-vended credentials failed S3 403; LakeIndex-owned sidecar credentials fixed it | 2026-12-19 | 2232443 + working tree |
| Phase 8 verification gates (`sbt ci`, `sbt evicted`, `make license-check`) | `sbt ci` exit 0: fmtCheck + headerCheckAll + compile + all unit suites (362 tests across modules: advisor 49, benchmark 96, parquet 50, workload 34, metadata 28, index 21, control-plane 18, research 17, remaining 49); `sbt evicted` exit 0 (existing pins; hadoop-client-api 3.4.2 selected by Spark over the 3.3.0 request of the new index module; no pinned artifact displaced); `make license-check` run against a temporary git index that includes the new files and the three deleted research files: 275 dependency rows, 266 accepted (3 empty-metadata allowlist, 9 first-party modules skipped), 0 rejected; 360 tracked files: 261 in-file SPDX, 93 via `REUSE.toml`, 6 legal texts, 2 `LicenseRef-*` resolved; OK. Against the unstaged working tree the file-coverage step fails only because the three deleted research files remain in git's real index until staged | 2026-12-19 | 2232443 + working tree |
| Phase 8 agentic evaluation profile (`make bench-agentic`, first-party fixture, local filesystem, in-process HTTP lookup service; not `bench-quick`) | 5,000 rows / 51,621 B fixture; 11 artifacts; metadata read estimate 5,157 B + bloom data read 5,081 B; metadata build 69 ms, bloom build 28 ms; sidecar total 14,537 B (bloom 10,814; range 1,488; synopsis 621; xray 1,614). Probes: point-day candidate 500 rows / 4,544 B, no false negatives; redundant-point-day 8 cache hits / 0 misses; equality-name bloom 500 rows / 4,536 B; unindexed field fallback 1 file (5,000 rows); satisficing truncation `truncated=true`, 0 candidate rows; other-snapshot isolation OK; concurrency 100 requests, 0 HTTP failures, 20 ms wall, 4,984.890 req/s, 100 cache hits; all gates passed | 2026-12-19 | 09d4ec6 + working tree |
| Phase 8 agentic extension verification gates (`sbt ci`, `metadata/itestOnly`, `make bench-agentic`, `make license-check`) | `sbt ci` exit 0 (fmtCheck + headerCheckAll + compile + all unit suites; 367 tests); `metadata/itestOnly` 11 tests passed against live Polaris/RustFS/PostgreSQL (incl. `IndexRegistryItSpec` lookup-telemetry test, `IndexIngesterItSpec`, and `PostgresPersistenceItSpec` after deriving expected migration versions from `Migrations.all`); `make bench-agentic` exit 0 with all gates true; `make license-check` via temporary git index: 275 dependency rows, 266 accepted (3 allowlist, 9 first-party skipped), 0 rejected; 368 tracked files: 267 in-file SPDX, 95 via `REUSE.toml`, 6 legal texts, 2 `LicenseRef-*` resolved; OK. `sbt evicted` not run (no dependency changes); `make bench-quick` and full `sbt itest` not run | 2026-12-19 | 09d4ec6 + working tree |
| Phase 8.8 real-dataset agentic profile (`make bench-agentic-real`, 6 registered live Iceberg tables, local Polaris/PostgreSQL/RustFS, JVM sbt run; 54/54 gate rows true; 30 exact-verified probes; total wall 78 s; object-store RTT unavailable; engine adapter none) | sf1-unsorted: 15 files / 6,001,215 rows / 151,870,600 B, build 2,359 ms / 180 artifacts / 19,414,002 B read / 18,048,810 B sidecars; point-shipdate 6,001,215 candidate rows (0/15 pruned), eq-orderkey 631,422 (14/15 pruned), eq-discount 6,001,215 (0/15); exact matches 2,550 / 6 / 546,395, 0 FN. sf1-sorted: 9 files / 6,001,215 / 149,983,227 B, build 1,442 ms / 108 artifacts / 19,334,008 B read / 18,076,824 B sidecars; point 20,000 (8/9), range-1pct 80,000 (8/9), eq-orderkey 160,000 (5/9), eq-discount 6,001,215 (0/9), 0 FN. sf10-unsorted: 107 files / 59,986,052 / 1,594,097,688 B, build 9,167 ms / 856 artifacts / 171,856,143 B read / 120,187,388 B sidecars; point 59,986,052 (0/107), range 59,986,052 (0/107), eq-orderkey 583,311 (106/107 pruned); exact 24,973 / 622,867 / 6, 0 FN. sf10-sorted: 100 files / 59,986,052 / 1,576,101,966 B, build 8,968 ms / 800 artifacts / 170,882,373 B read / 120,480,332 B sidecars; point 60,000 (99/100 pruned), range 643,208 (98/100), eq-orderkey 1,197,782 (53/100); exact 24,973 / 622,867 / 6, 0 FN. taxi-unsorted: 7 files / 5,972,150 / 95,426,416 B, build 1,224 ms / 84 artifacts / 53,918,281 B read / 17,983,853 B sidecars; pickup-minute 140,000 (4/7), pickup-2h 140,000 (3/7), dropoff-14h 260,000 (3/7), eq-fare 1,577,846 (1/7), conj-6d-fare 660,000 (3/7); exact 5,077 / 1,221 / 36,645 / 209 / 288,600, 0 FN. taxi-sorted: 6 files / 5,972,150 / 89,065,998 B, build 1,099 ms / 72 artifacts / 44,704,127 B read / 17,982,117 B sidecars; pickup-minute 40,000 (5/6), pickup-2h 20,000 (5/6), dropoff-14h 160,000 (5/6), eq-fare 2,877,644 (0/6), conj-6d-fare 560,000 (5/6), 0 FN. All unindexed-fallback probes returned fallback for every file; all expected-truncation probes `truncated=true`; all snapshots/memberships unchanged | 2026-12-20 | 8875b3e + working tree |
| Phase 8.8 real-dataset agentic latency/QPS/gates (`make bench-agentic-real`) | Synopsis p50 6,949–17,014 µs; entries 45 / 27 / 214 / 200 / 21 / 18 (sf1-unsorted/sorted, sf10-unsorted/sorted, taxi-unsorted/sorted); cached lookup p50 ≈5.8–20.5 ms, cold-miss p95 ≈0.2–2.33 s (SF10 sidecar loading from local RustFS); redundant probes 8/8 cache hits; concurrency burst 100 requests per dataset, 0 HTTP failures, QPS 559.5 / 274.7 / 216.4 / 233.8 / 380.1 / 341.9 (4 threads × 25 requests, all cache hits after warm); auth 401, HTTP 200, fallback, truncation, snapshot-unchanged, no-false-negative and concurrency gates all true (54/54); object-store RTT `unavailable` (local RustFS, no injected latency); not part of `bench-quick`; `bench-quick` and full `sbt itest` not run | 2026-12-20 | 8875b3e + working tree |
| Phase 8.8 stock-Trino baseline comparison (Trino 484 `count(*)` over the same live tables; `processedRows` / `physicalInputBytes`; LakeIndex values are conservative candidate rows and coarse xray byte spans, not engine-measured) | `l_orderkey=1234567`: sf1-unsorted Trino 5,699,149 rows / 8,070,924 B vs LakeIndex 631,422 / 2,025,647 B (9.0× fewer rows); sf1-sorted 6,001,215 / 17,475,751 B vs 160,000 / 8,678,781 B (37.5×); sf10-unsorted 6,417,483 / 9,208,181 B vs 583,311 / 1,669,047 B (11.0×); sf10-sorted 59,958,835 / 173,676,798 B vs 1,197,782 / 79,699,684 B (50.1×); `fare_amount=12.5`: taxi-unsorted 5,971,998 / 6,874,725 B vs 1,577,846 / 29,860,863 B (3.8× rows), taxi-sorted 5,972,150 / 7,379,612 B vs 2,877,644 / 21,905,415 B (2.1× rows). Exact parity where page indexes already prune: sf1-sorted point/range Trino 20,000 / 80,000 = LakeIndex 20,000 / 80,000; sf10-sorted point/range 60,000 / 643,208 = same; taxi-unsorted pickup-minute / 2h / dropoff-14h / conj-6d-fare 140,000 / 140,000 / 260,000 / 660,000 = same; taxi-sorted pickup-minute 40,000 = same. No reduction: sf1-unsorted and sf10-unsorted point-shipdate (6,001,215 / 59,986,052 = full table), sf1 eq-discount (6,001,215 = full). xray candidate bytes are row-group/chunk-level spans (projection-dependent, coarse) and are not engine-measured; Trino elapsed ~1.1–1.6 s includes fixed statement overhead and is not comparable to lookup latency | 2026-12-20 | 8875b3e + working tree |
| Phase 8.8 re-run after page-level xray + lazy loading (builder v2, `make bench-agentic-real`, same six live tables; 54/54 gate rows true; 30 exact-verified probes; total wall 64 s) | Candidate rows unchanged (0 false negatives); page-level xray candidate bytes: sf1-sorted point 63,845 B (was 2,212,117), range 252,744 (was 2,212,117), eq-orderkey 507,272 (was 8,678,781); sf10-sorted point 168,284 (was 1,466,614), range 1,802,918 (was 3,214,535), eq-orderkey 3,394,849 (was 79,699,684); taxi-unsorted pickup-minute 7,342,328 (was 26,743,090), pickup-2h 4,839,618 (was 20,043,099), dropoff-14h 5,503,829 (was 20,358,780), conj-6d-fare 6,552,097 (was 20,043,099); taxi-sorted pickup-minute 2,013,587 (was 8,041,895), dropoff-14h 1,787,744 (was 4,984,496); no-page-index row-group fallback unchanged (sf1-unsorted/sf10-unsorted points/ranges). Cold-miss p95 improved: sf1-sorted point 291,749 µs (was 266,298; noise), sf10-sorted range 385,527 µs (was 1,974,249), sf10-unsorted range 402,835 µs (was 2,330,747), sf10-sorted eq-orderkey 1,447,062 µs (was 1,826,760), taxi-unsorted pickup-minute 45,872 µs (was 207,447); cached p50 remains ~5–20 ms; object-store RTT unavailable; engine adapter none | 2026-12-20 | 8875b3e + working tree |
| Phase 8.15 per-field bloom selection + compression (`make bench-agentic-real` v3, same six live tables; 54/54 gate rows true; 30 exact-verified probes; 0 FN; total wall 76 s) | Real-dataset config sets `bloomFields` per dataset (l_orderkey for lineitem, fare_amount for taxi; other fields metadata-tier only). Sidecar bytes before → after: sf1-unsorted 18,048,810 → 3,593,867 B (bloom 18,015,375 → 3,560,432), sf1-sorted 18,119,064 → 5,840,212 (bloom 18,027,309 → 5,748,457), sf10-unsorted 120,187,388 → 36,650,827 (bloom 120,028,386 → 36,491,825), sf10-sorted 120,741,532 → 59,249,660 (bloom 120,135,386 → 58,643,514), taxi-unsorted 18,030,021 → 964,331 (bloom 17,938,577 → 872,887), taxi-sorted 18,028,425 → 1,605,116 (bloom 17,938,131 → 1,514,822); build time 2,637/815/14,067/6,110/1,720/2,663 ms; candidate rows unchanged (no false negatives); object-store RTT unavailable; engine adapter none | 2026-12-20 | 2552926 + working tree |
| Phase 8.16 limited rewrite advisor + manual execution (`policy.limited.yaml`, `lakeindex maintenance rewrite`, local Polaris/RustFS/Spark, copies `limited_rw.*`) | Advisor plan on `bench_base` with limited policy: decision recommend, 5 build-sidecar-index actions + 2 sort-rewrite actions (lineitem l_shipdate net 21,327,621,322; orders o_orderdate net 2,142,951,705); direct `rewrite` on already-sorted field excluded with `already_sorted_by_field`; dry-run preview printed before writes. Confirmed updates: copied SF1 lineitem 18 files / 160,165,501 B → 9 files, 6,001,215 rows unchanged, 10,075 ms; copied SF10 118 files / 1,684,577,279 B → 100 files, 59,986,052 rows unchanged, 57,302 ms; copied Taxi 7 files / 95,426,416 B → 6 files, 5,972,150 rows unchanged, 8,687 ms; snapshots advanced and old files retained (no immediate cleanup) | 2026-12-20 | 2552926 + working tree |
| Phase 8.16 evaluation with limited rewriting on (`make bench-agentic-real` over `limited_rw.sf1_lineitem`, `sf10_lineitem`, `taxi_yellow`; 27/27 gate rows true; 15 exact-verified probes; 0 FN; total wall 37 s) | Candidate rows/bytes (rewritten) vs unsorted v3: sf1 point-shipdate 20,000 / 63,855 B vs 6,001,215 / 19,383,092; sf1 range-1pct 80,000 / 253,002 vs 6,001,215 / 19,383,092; sf1 eq-orderkey 230,975 / 733,123 vs 631,422 / 2,025,647; sf10 point-shipdate 40,000 / 112,315 vs 59,986,052 / 171,635,580; sf10 range-1pct 628,518 / 1,762,324 vs 59,986,052 / 171,635,580; sf10 eq-orderkey 1,257,410 / 3,566,139 vs 583,311 / 1,669,047; taxi pickup-minute 20,000 / 1,896,473 vs 140,000 / 7,342,328; pickup-2h 20,000 / 815,336 vs 140,000 / 4,839,618; dropoff-14h 160,000 / 1,787,873 vs 260,000 / 5,503,829; eq-fare 2,733,013 / 12,734,363 vs 1,577,846 / 13,076,259. Stock Trino 484 on rewritten tables: sf1 point/range/eq-orderkey/eq-discount 20,000 / 80,000 / 6,001,215 / 6,001,215 rows (52,740 / 52,813 / 17,548,890 / 3,099,304 B) vs unsorted 6,001,215 rows; sf10 point/range/eq-orderkey 40,000 / 628,518 / 59,971,368 rows (50,225 / 102,333 / 173,713,104 B) vs unsorted 59,986,052 rows; taxi pickup-minute / pickup-2h / eq-fare 20,000 / 20,000 / 5,972,150 rows (1,394,659 / 819,581 / 7,351,969 B) vs unsorted 140,000 / 140,000 / 5,971,998 rows. Rewritten sidecar sizes: sf1 5,839,960 B, sf10 59,246,484 B, taxi 1,604,703 B. Object-store RTT unavailable; engine adapter none | 2026-12-20 | 2552926 + working tree |
| Phase 8.8b wide-table point-projection fixture (`make wide-sensitivity`; local filesystem; in-process planner; not `bench-quick`) | 2,048 rows × 129 columns (sorted INT32 key + 128 payload columns), one row group / 64-row pages, file 3,545,188 B; 387 metadata artifacts, 300,519 B sidecars (range-blocks 103,260; xray 171,828; synopsis 25,431), metadata read estimate 211,474 B, build 169 ms; exact-row matches 1 / 1 / 1 / 102 for point-narrow-key, point-eight-payloads, point-wide-all, range-wide-all; candidate rows 64 / 64 / 64 / 128; xray spans 1 / 9 / 129 / 258; candidate bytes 44 / 6,035 / 105,256 / 210,372 (fraction 0.000 / 0.002 / 0.030 / 0.059 of file); lookup median 56.8 / 81.1 / 195.1 / 201.4 µs; all no false negatives; object-store RTT unavailable (local filesystem) | 2026-12-20 | 2552926 + working tree |
| Phase 8.8b limited rewrite v2 + object-store sensitivity (`make bench-agentic-real` over `limited_rw.*`; 27/27 gate rows true; 15 exact-verified probes; 0 FN; sbt wall 28 s) | Candidate rows/bytes unchanged vs prior limited run: sf1 point 20,000 / 63,855 B, range 80,000 / 253,002 B, eq-orderkey 230,975 / 733,123 B; sf10 point 40,000 / 112,315 B, range 628,518 / 1,762,324 B, eq-orderkey 1,257,410 / 3,566,139 B; taxi pickup-minute 20,000 / 1,896,473 B, pickup-2h 20,000 / 815,336 B, dropoff-14h 160,000 / 1,787,873 B, eq-fare 2,733,013 / 12,734,363 B. First cold lookup sidecar FileIO counts (stream opens = length checks = file calls): sf1 63 / 5,834,470 B / local 447.0 ms; sf10 500 / 59,205,428 B / 1506.2 ms; taxi 36 / 86,790 B / 49.1 ms. Modeled 10 ms RTT: sf1 1,077 / 1,707 ms (streams-only / with length checks), sf10 6,506 / 11,506 ms, taxi 409 / 769 ms; modeled sensitivity, not measured network RTT | 2026-12-20 | 2552926 + working tree |
| Phase 8.8b full six-dataset re-run with object-store counters (`make bench-agentic-real`, existing current sidecars; 54/54 gate rows true; 30 exact-verified probes; 0 FN; sbt wall 47 s) | Candidate rows/bytes unchanged from v3; first cold lookup sidecar counts: sf1-unsorted 105 streams / 3,582,887 B / local 605.9 ms; sf1-sorted 63 / 5,834,758 / 221.0 ms; sf10-unsorted 535 / 36,598,611 / 1,463.6 ms; sf10-sorted 500 / 59,208,178 / 1,681.4 ms; taxi-unsorted 42 / 87,307 / 49.7 ms; taxi-sorted 36 / 86,613 / 45.1 ms; modeled 10 ms RTT streams-only / with length checks: 1,656 / 2,706; 851 / 1,481; 6,814 / 12,164; 6,681 / 11,681; 470 / 890; 405 / 765 ms; local RustFS RTT unavailable; modeled sensitivity not measured network RTT | 2026-12-20 | 2552926 + working tree |
| Phase 8.8b controlled object-store latency (`make bench-agentic-real --injected-rtt-ms 10` over `limited_rw.*`; 27/27 gate rows true; 15 exact-verified probes; 0 FN; sbt wall 106 s incl. injected sleeps) | Measured cold first lookup with 10 ms injected per sidecar FileIO length/stream call: sf1 2,291.676 ms (63 length + 63 stream calls), sf10 17,479.306 ms (500+500), taxi 1,025.249 ms (36+36); no-injection v2 cold 447.0 / 1,506.2 / 49.1 ms; cached lookup p50 17.8 / 18.8 / 14.5 ms (unaffected); inferred base local 1,031.7 / 7,479.3 / 305.2 ms; controlled injected delay, not measured network RTT | 2026-12-20 | 2552926 + working tree |
| Phase 8.8b live wide schema-evolution run (`limited_rw.wide_fixture`; 1 file / 2,048 rows / 1,200,003 B, 129 columns after `RENAME COLUMN payload_000 TO payload_renamed`; `make bench-agentic-real`; 9/9 gate rows true; 4 exact-verified probes; 0 FN) | 388 artifacts, metadata read estimate 223,380 B, build 2,813 ms, sidecar total 298,925 B (range 101,712; xray 170,280); point-narrow 64 rows / 196 B (exact 1); point-wide-all 64 rows / 31,682 B = 0.026 of file (exact 1); range-wide-all 192 rows / 92,498 B (exact 102); redundant-wide-point 6 cache hits / 0 misses; snapshot unchanged | 2026-12-20 | 2552926 + working tree |
| Verification for Phase 8.8b follow-up (`sbt ci`, full `sbt itest`, `make bench-quick`, per-module `evicted`) | `sbt ci` fixed-point run passes fmt/header/compile/unit suites; full `sbt itest` passes all integration-tagged suites (incl. maintenanceSpark 24, controlPlane 5, benchmark 1; metadata/other suites passed); `make bench-quick` status Completed, equivalence equivalent (all 6 queries 3/3), bytes-read reduction 0.6069076400438869, latency ratio 0.9830315292357652, stages preflight 831 / profiling 4,121 / plan 116 / copy 7,490 / rewrite 19,871 / measure 13,689 / report 22 ms, AC power, no thermal warnings, report `bench/results/bench-quick-20261219T202721Z.*`; per-module `evicted` passed with existing expected version-conflict warnings; no dependency changes | 2026-12-20 | 2552926 + working tree |
| Phase 9 reference scan adapter unit/stage verification (`sbt "adapter/test" "adapter/stage"`, `sbt ci`) | `AdapterSpec` 2 tests passed (protocol request/response parsing; row-range filtered scan reads only candidate pages and matches full-scan digest); `lakeindex-adapter` launcher staged; module added to root aggregate/licenseReport/itest; `sbt ci` passed fmtCheck/headerCheckAll/compile/unit suites across all modules | 2026-12-20 | 1ccb42a + working tree |
| Phase 9 reference scan adapter live SF1 limited point (`limited_rw.sf1_lineitem`, snapshot 1776292148947352508, `l_shipdate = 1995-06-15`, projection fields 1/11/7) | lookup 47 ms (warm); accelerated: 1 file, 20,000 rows decoded, 2,550 matched, 68,638 B fetched, 1,349 stream read calls, 494 ms scan; baseline: 9 files, 6,001,215 rows decoded, 2,550 matched, 19,199,526 B, 525 calls, 1,212 ms; `equivalent=true`, same SHA-256 digest; bytes ratio 0.003575 (0.36 %); no delete files | 2026-12-20 | 1ccb42a + working tree |
| Phase 9 reference scan adapter live SF10 limited point (`limited_rw.sf10_lineitem`, snapshot 7186103893445751119, `l_shipdate = 1995-06-15`, fields 1/11) | lookup 60 ms (warm; 2,710 ms cold earlier in same session); accelerated: 1 file, 40,000 rows decoded, 24,973 matched, 116,514 B fetched, 467 ms scan; baseline: 100 files, 59,986,052 rows decoded, 24,973 matched, 169,249,606 B, 6,947 ms; `equivalent=true`, same digest; bytes ratio 0.000688 (0.069 %) | 2026-12-20 | 1ccb42a + working tree |
| Phase 9 reference scan adapter live Taxi limited pickup-hour range (`limited_rw.taxi_yellow`, snapshot 8599533589244840140, 2024-01-15T12:00Z–13:00Z, fields 2/3/11) | lookup 47 ms (warm); accelerated: 1 file, 20,000 rows decoded, 5,077 matched, 1,903,087 B fetched, 524 ms scan; baseline: 6 files, 5,972,150 rows decoded, 5,077 matched, 44,569,781 B, 1,463 ms; `equivalent=true`, same digest; bytes ratio 0.042699 (4.27 %) | 2026-12-20 | 1ccb42a + working tree |
| Phase 9 reference scan adapter live wide schema-evolved point (`limited_rw.wide_fixture`, snapshot 3854060319432290567, key=1024, all 129 fields) | lookup 52 ms (warm; 1,618 ms cold earlier); accelerated: 1 file, 64 rows decoded, 1 matched, 111,825 B fetched, 486 ms scan; baseline: 1 file, 2,048 rows decoded, 1 matched, 1,008,364 B, 111 ms; `equivalent=true`, same digest; bytes ratio 0.110897 (11.1 %); reference adapter local scan overhead visible for tiny wide fixture, no Trino/DuckDB plugin claimed | 2026-12-20 | 1ccb42a + working tree |
| Phase 9 reference scan adapter direct comparison vs stock Trino 484 (14 queries on `limited_rw.*`, same predicates/projections, snapshots unchanged, local Polaris/RustFS/Trino, AC power; Trino REST default session settings incl. `iceberg.parquet_use_column_index=true`; 1 warm-up + 3 reps, medians; adapter query path = warm lookup + accelerated scan vs Trino full result fetch) | All 14 adapter full-scan digest checks `equivalent=true` and Trino result row counts equal adapter matched rows. Adapter query path 469–1,980 ms (warm lookup 34–64 ms; scan 427–1,930 ms; first lookup per new query key 50–2,179 ms cold) vs Trino client elapsed 25.9–428.6 ms (engine elapsed 21–423 ms): Trino 3.7–18.6× faster end-to-end despite the adapter reading 1.1–46.2× fewer data bytes and scanning 1.0–47.7× fewer rows. Primary four (adapter ms / bytes / rows decoded / matched vs Trino ms / bytes / processed rows / result rows): sf1 point 526 / 68,638 / 20,000 / 2,550 vs 39.5 / 719,706 / 20,000 / 2,550; sf10 point 512 / 116,514 / 40,000 / 24,973 vs 48.1 / 166,551 / 40,000 / 24,973; taxi pickup-minute 548 / 1,903,087 / 20,000 / 5,077 vs 57.3 / 3,442,496 / 20,000 / 5,077; wide point all (129 fields) 532 / 111,825 / 64 / 1 vs 35.6 / 1,200,003 / 64 / 1. Uncorrelated equality: sf10 l_orderkey=1234567 1,980 / 3,773,166 / 1,257,410 / 6 vs 428.6 / 174,142,180 / 59,971,368 / 6 (46.2× bytes, 47.7× rows); sf1 l_orderkey=1234567 768 / 767,002 / 230,975 / 6 vs 76.5 / 18,256,103 / 6,001,215 / 6; taxi fare_amount=12.5 1,079 / 12,769,039 / 2,733,013 / 209 vs 64.8 / 22,431,908 / 5,972,150 / 209. Page-index parity: sf10 range-1% 694 / 1,770,672 / 628,518 / 622,867 vs 186.5 / 1,870,964 / 628,518 / 622,867; sf1 range-1% 556 / 257,785 / 80,000 / 62,722 vs 82.7 / 882,272 / 80,000 / 62,722; taxi pickup-2h 539 / 821,126 / 20,000 / 1,221 vs 40.0 / 1,790,136 / 20,000 / 1,221; taxi dropoff-14h 586 / 1,793,669 / 160,000 / 36,645 vs 62.1 / 2,642,933 / 160,000 / 36,645; wide point-narrow 469 / 26,333 / 64 / 1 vs 25.9 / 1,200,003 / 64 / 1; wide range-all 570 / 172,641 / 192 / 102 vs 30.7 / 1,200,003 / 192 / 102. No-prune sf1 l_discount=0.05 1,678 / 19,199,526 / 6,001,215 / 546,395 vs 287.5 / 22,526,757 / 6,001,215 / 546,395. Standalone adapter process wall 1.7–3.3 s typical (occasional ~12 s catalog/membership stalls), excluded from the query path; prior stock-Trino SF1 point 52,740 B was predicate-only `count(*)` — same-projection Trino reads 719,706 B. No Trino plugin/DuckDB extension claimed | 2026-12-20 | 31f7471 + working tree |
| Phase 9 no-LakeIndex baseline three-way comparison (11 same-projection queries over SF1/SF10/Taxi; stock Trino 484 on original unsorted seeded tables `bench_base.lineitem` snapshot 7979119684100524528, `paper_sf10.lineitem` 7477894609297097523, `paper_taxi.yellow` 6964496348982690474 vs stock Trino on `limited_rw.*` rewritten tables vs reference adapter on `limited_rw.*`; local RustFS, AC power, warm page cache, 1 warm-up + 3 reps, medians) | All 11 equivalent (adapter full-scan digest and matching Trino result rows). Sums of per-query medians: no-LakeIndex Trino 1,451 ms / 527.3 MB / 156,604,379 rows; rewritten-table Trino 1,374 ms / 248.9 MB / 78,914,466 rows (rewrite effect: bytes −52.8 %, rows −49.6 %, latency 0.95×); adapter on rewritten tables 9,466 ms / 43.2 MB / 11,191,131 rows (vs no-LakeIndex: bytes −91.8 %, rows −92.9 %, latency 6.53× slower; vs rewritten Trino: bytes −82.6 %, rows −85.8 %, latency 6.89× slower). Per query adapter vs no-LakeIndex bytes/rows (latency ms baseline→adapter): sf1_point 398×/300× (68.7→526); sf10_point 1,552×/1,500× (355.3→512); taxi_pickup_minute 7.7×/7.0× (48.2→548); sf1_range1pct 106×/75× (84.5→556); sf1_eq_orderkey 12.7×/24.7× (32.4→768); sf1_eq_discount 1.4×/1.0× (237.8→1,678); sf10_range1pct 102×/95× (433.7→694); sf10_eq_orderkey 2.7×/5.1× (40.7→1,980; sort rewrite loses unsorted orderkey file locality for stock Trino: 10.1 MB/6.4M rows → 174.1 MB/60.0M rows); taxi_pickup_2h 11.1×/7.0× (36.0→539); taxi_dropoff_14h 5.4×/1.6× (52.9→586); taxi_eq_fare 2.4×/2.2× (60.3→1,079). Adapter slower than no-LakeIndex on every query (1.44–48.65×); wide fixture excluded (no unsorted counterpart). Official `make bench-quick` layout-only baseline/opt (6 TPC-H queries): bytes-read reduction fraction 0.6069 (60.7 % fewer physical bytes; 334.3 → 131.4 MB summed medians), physical rows 39.56M → 20.01M (−49.4 %), CPU sum 1,253 → 1,086 ms, latency ratio 0.983; per-query latency 0.71–1.18×, all equivalent. Sidecar storage/build cost excluded from runtime comparison; local RustFS no object-store RTT | 2026-12-20 | 9b72631 + working tree |
