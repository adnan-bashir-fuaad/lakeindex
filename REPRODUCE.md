# REPRODUCE.md — reproducing the LakeIndex paper experiments

This file documents the exact commands, runtime and disk use for the paper experiments
(`paper/BRIEF.md` §4.4; `PLAN.md` Phase R). The artifact/reproducibility package statement is
finalized at Gate G5.

## Scope (Gates G3–G4)

- **Pilot scans** on TPC-H SF1 (`bench_base.lineitem`, 15 files / 15 row groups, Trino-written)
  and one Spark-sorted copy for three predicates (`l_shipdate = 1995-06-15`,
  `l_shipdate ∈ [1995-06-01, 1995-07-01)`, `l_discount = 0.05`), levels L0-full, L1-files,
  L2-rowgroups, L3-pages (2 layouts × 3 predicates × 4 levels = 24 rows).
- **G4 factor sweep**: 7 layouts × 7 predicates × L1–L3 = 147 rows.
  - Layouts: `unsorted` (`bench_base.lineitem`, Trino writer, no page indexes); `sorted`
    (Spark/Iceberg rewrite sorted by `l_shipdate`, 16 MiB files, default page/row-group
    settings); `sorted_prl5000`, `sorted_prl2000` (page-row limit 5,000 / 2,000 via
    `write.parquet.page-row-limit`); `sorted_rg4m` (`write.parquet.row-group-size-bytes` =
    4 MiB); `sorted_128m` (target file size 128 MiB); `zorder` (z-order on
    `l_shipdate, l_discount`).
  - Predicates: `shipdate-point`, `shipdate-0.1pct` (3 days), `shipdate-1pct` (25 days),
    `shipdate-10pct` (254 days), `shipdate-50pct` (1,268 days), `receipt-1pct` (correlated
    `l_receiptdate`), `conj-10pct-discount` (`l_shipdate` 10 % AND `l_discount = 0.05`).
  - Baselines are computed once per predicate (full scan of the first layout; all layouts hold
    the same rows).
- **Writer study**: 5 deterministically sampled files per table through the Phase 3 Parquet
  inspector (presence and size of ColumnIndex/OffsetIndex).
- **Numbers generator**: `lakeindex.research.paper.NumbersGenMain` writes
  `paper/data/numbers.tex` (134 `\newcommand` macros) from the committed CSVs (pilot, sweep,
  writer study, Trino reference, SF10 metadata potential, taxi sweep).
- **Stock-Trino reference**: 1 warm-up + 5 measured reps per (table, predicate) with the table
  order alternated, recording wall time and trino-jdbc `physicalInputBytes` / processed rows.

## Prerequisites (one-time, outside the experiment runtime)

```bash
make doctor            # JDK 21, arch, Colima VM memory, AC power (warn only)
make infra-up          # Trino, Polaris, PostgreSQL, RustFS (arm64, memory-capped)
make bootstrap         # Polaris catalog + RustFS bucket (idempotent)
make bench-seed        # TPC-H SF1 -> Iceberg v2/Parquet in bench_base (idempotent, ~30-45 s)
```

`make bench-quick` additionally needs the six TPC-H query files. They are not distributed here;
obtain them from TPC under TPC's terms and place them as described in
`bench/tpch-sf1-quick/queries/README.md`.

Environment: `.env` (copied from `.env.example`) supplies the local Polaris/Postgres/RustFS
settings; `versions.env` supplies version pins. `scripts/paper-experiments.sh` resolves `sbt`
(PATH or the Coursier bin directory) and a Homebrew JDK 21 when `JAVA_HOME` is unset.

## Run

```bash
make paper-experiments
```

Steps (sequential; Spark prep and the measurement driver never run concurrently with Trino queries):

1. `research/runMain lakeindex.research.pilot.EnsureNamespaceMain paper` — create the `paper`
   namespace idempotently.
2. Six `maintenanceSpark/runMain lakeindex.maintenance.SortedLayoutPrep ...` calls — each does
   `DROP TABLE IF EXISTS` + `CREATE TABLE ... USING iceberg TBLPROPERTIES(...) AS SELECT * FROM
   bench_base.lineitem` + Iceberg `RewriteDataFiles` (sort or z-order; partial progress off,
   rewrite-all, 4 concurrent groups, target file size). Destroys and recreates the `paper.*`
   layout tables on every run.
3. `research/runMain lakeindex.research.pilot.PilotMain ...` — 24 pilot scans with correctness
   and accounting gates.
4. `research/runMain lakeindex.research.pilot.SweepMain --layouts ...` — 147 sweep scans with
   the same gates.
5. `research/runMain lakeindex.research.pilot.WriterStudyMain ...` — writer study.
6. `research/runMain lakeindex.research.pilot.TrinoReferenceMain --tables
   unsorted=iceberg.bench_base.lineitem,sorted=iceberg.paper.lineitem_sorted --reps 5 ...` —
   stock-Trino 484 end-to-end reference (1 warm-up + 5 measured reps per table/query, table
   order alternated; elapsed and `physicalInputBytes` from the trino-jdbc progress monitor).
7. `research/runMain lakeindex.research.paper.NumbersGenMain --data paper/data` — regenerate
   `numbers.tex` (deterministic: re-running reproduces the file byte-for-byte).

Overrides (environment): `UNSORTED_TABLE`, `SORTED_NAMESPACE`, `SORT_COLUMN`, `SAMPLE_FILES`,
`TARGET_FILE_SIZE`, `BIG_FILE_SIZE`.

## SF10 metadata-only gap run (separate, long job)

```bash
make paper-sf10
```

Steps (script `scripts/paper-sf10.sh`): (1) create namespace `paper_sf10` and materialize
TPC-H SF10 `lineitem` (59,986,052 rows) via Trino CTAS from `tpch.sf10.lineitem` with the same
column aliases as `bench/tpch-sf1-quick/seed-tables.conf` and the 16 MiB target; (2) create
namespace `paper_sf10_sorted`; (3) build the sorted copy `paper_sf10_sorted.lineitem` with
`SortedLayoutPrep --sort-column l_shipdate`; (4) run `MetadataPotentialMain`, which reads only
footers and page indexes (never data pages) and writes `paper/data/sf10-metadata-potential.csv`
(2 layouts × 7 predicates; estimated L1/L2/L3 bytes, kept rows/row groups/pages, index bytes).
Re-running drops and recreates the SF10 tables.

Measured 2026-12-16: **~3 minutes** wall (CTAS seconds; Spark sort rewrite of 118 input files /
1.68 GB ≈ 86 s of Spark uptime plus sbt startup; metadata analysis 6 s). Disk: ≈ 3.3 GiB extra
in the warehouse volume (unsorted SF10 ≈ 1.6 GiB plus sorted copy and retained CTAS snapshot).
Caveat: the page-level byte estimate excludes page headers (slight underestimate); the
measured SF1 sweep is the authoritative accounting.

## NYC TLC Yellow Taxi gap run (separate; downloads the two monthly files)

```bash
make paper-taxi
```

Steps (`scripts/paper-taxi.sh`): (1) download `yellow_tripdata_2024-01.parquet` and
`yellow_tripdata_2024-02.parquet` from
`https://d37ci6vzurychx.cloudfront.net/trip-data/` into gitignored
`paper/data/raw/taxi-download/` (≈ 50 MB each; source/terms in `paper/DATASETS.md`);
(2) materialize `paper_taxi.yellow` via Spark CTAS from the Parquet directory;
(3) build `paper_taxi_sorted.yellow` sorted by `tpep_pickup_datetime` (Iceberg Spark rewrite;
7 input files / 95,426,416 B rewritten); (4) run `TaxiSweepMain` (2 layouts × 7 predicates ×
L1–L3 = 42 rows, correctness and accounting gates) and copy the summary to
`paper/data/taxi-sweep.csv`. Re-running drops and recreates the taxi tables.

Measured 2026-12-16: download + two Spark runs + sweep ≈ 4 minutes wall; ≈ 100 MB downloaded;
≈ 400 MiB extra in the warehouse volume. Note the unsorted table is Spark-written and
therefore also carries page indexes; its source files preserve the TLC files' implicit time
order (recorded in the results summary).

## Outputs

| Path | Committed | Content |
|---|---|---|
| `paper/data/pilot-summary.csv` | yes | 24 rows: layout, predicate, level, counters, accounting, gates |
| `paper/data/sweep-summary.csv` | yes | 147 rows: 7 layouts × 7 predicates × L1–L3 |
| `paper/data/writer-study.csv` | yes | 10 rows: 5 sampled files per writer |
| `paper/data/trino-reference.csv` | yes | 30 rows: 2 layouts × 3 predicates × 5 reps (Trino 484) |
| `paper/data/sf10-metadata-potential.csv` | yes | 14 rows: 2 layouts × 7 predicates (metadata-only estimates) |
| `paper/data/taxi-sweep.csv` | yes | 42 rows: NYC TLC Yellow Taxi 2024-01+02, 2 layouts × 7 predicates × L1–L3 |
| `paper/data/numbers.tex` | yes | generated LaTeX macros (never hand-typed) |
| `paper/DATASETS.md` | yes | verified sources and license findings (D39) |
| `paper/results-summary.md` | yes | Gate G4 one-page results summary + proposed thesis |
| `paper/data/raw/paper-experiments-<stamp>/` | no | `scans.csv`, `sweep.csv`, `trino/`, metadata JSONs |

## Expected runtime and disk use (MacBook Air M5, AC power, measured 2026-12-16)

- `make paper-experiments` on a warm build: **~4–6 minutes** wall — six Spark layout preps
  (~26 s each incl. sbt startup) dominate; pilot scans ~10 s of sbt task time; sweep ~1 min;
  writer study and numbers generator are seconds.
- The first build of the research/maintenanceSpark modules adds one-time compile time.
- Disk: each `paper.*` sorted layout table adds ≈ 300 MiB in the warehouse volume (CTAS copy +
  rewritten files; Iceberg keeps old snapshots until expired) — six layouts ≈ 1.8 GiB on top of
  `bench_base` (~150 MiB) and the SF1 `lineitem` footprint. Raw experiment output is < 60 KiB
  per run.

## Gates enforced by the run

- **Correctness**: every pruning level must return the same row count as the full-scan baseline
  for the same predicate (`correctness_ok`), else the runner exits 1. The measurement driver evaluates the
  predicate itself on decoded values (IEEE NaN semantics; NULL never matches a comparison).
- **Accounting cross-check**: `bytes_fetched = footer_bytes + index_bytes + data_bytes` on every
  row, and at L1 `data_bytes` equals the footer-declared compressed chunk sizes of the predicate
  columns summed over an independent uncounted layout pass (`accounting_ok`); mismatch exits 1.
- Unit tests additionally check exact chunk arithmetic and page geometry on fixture files.

## Metric caveats

- `requests` counts read calls on the instrumented stream, not HTTP requests: S3FileIO serves
  many small read calls from one buffered range GET (and Thrift page-index decoding is
  byte-wise), so it is a proxy, not an object-store request count.
- `pages_total` / `pages_read` are derived from OffsetIndex page locations; files written
  without an OffsetIndex (Trino 484) yield `pages_total = 0` and cannot be page-pruned.
- Iceberg planning I/O (manifest list + manifests) is not part of the file I/O accounting; the
  planned file set is shared by L1–L3.
- Local RustFS has no object-store network latency; the reported counters are
  hardware-independent. Latency is a secondary metric for later work (not run yet).
- Baselines in the sweep are computed once per predicate on the first (unsorted) layout; all
  layouts contain identical rows (CTAS copy of `bench_base.lineitem`).

## Artifact package (G5)

- Commands: `make paper-experiments` (SF1 pilot + factor sweep + writer study + Trino
  reference + numbers.tex), `make paper-sf10`, `make paper-taxi`, `make paper`, `make slides`.
- Outputs: the committed CSV summaries and generated `numbers.tex` listed above; raw outputs
  stay under gitignored `paper/data/raw/`.
- Artifact-link placeholder (to be replaced with the archival repository URL at submission;
  PVLDB v20 requires the link at initial submission, CIDR 2028 call pending):
  `https://TODO-artifact-link.invalid/lakeindex-artifact`.
- Artifact license: Apache-2.0 for first-party code, build files, scripts and configuration;
  see `README.md` "License" for the full map (CC-BY-4.0 documentation/data and the `paper/`
  draft note). The machine-readable map is `REUSE.toml`.

## Cleanup

`make bench-clean CONFIRM=yes` removes benchmark tables/volumes (it does not currently remove
the `paper` namespace). Drop the `paper` namespace tables through the catalog when cleaning
manually. Never point this pipeline at customer data.
