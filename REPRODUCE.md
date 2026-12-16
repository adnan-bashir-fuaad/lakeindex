# REPRODUCE.md — reproducing the LakeIndex paper experiments

This file documents the exact commands, runtime and disk use for the paper experiments
(`paper/BRIEF.md` §4.4; `PLAN.md` Phase R). It is extended as later gates add runs. The paper
artifact/reproducibility package statement is finalized at Gate G5.

## Scope of the current experiment set (Gate G3: pilot + writer study)

- **Pilot scans** on TPC-H SF1 (`bench_base.lineitem`, 15 files / 15 row groups, Trino-written)
  and a Spark-sorted copy (`paper.lineitem_sorted`, sorted by `l_shipdate`) for three predicates:
  `l_shipdate = 1995-06-15` (`shipdate-day`), `l_shipdate ∈ [1995-06-01, 1995-07-01)`
  (`shipdate-month`), `l_discount = 0.05` (`discount-eq`).
- **Pruning levels**: `L0-full` (no pruning baseline), `L1-files` (Iceberg file planning only),
  `L2-rowgroups` (+ conservative Parquet row-group statistics), `L3-pages` (+ page pruning via
  parquet-mr `ColumnIndexFilter` over ColumnIndex/OffsetIndex).
- **Writer study**: 5 deterministically sampled files per table through the Phase 3 Parquet
  inspector: column/index presence and index-size ratio.

## Prerequisites (one-time, outside the experiment runtime)

```bash
make doctor            # JDK 21, arch, Colima VM memory, AC power (warn only)
make infra-up          # Trino, Polaris, PostgreSQL, RustFS (arm64, memory-capped)
make bootstrap         # Polaris catalog + RustFS bucket (idempotent)
make bench-seed        # TPC-H SF1 -> Iceberg v2/Parquet in bench_base (idempotent, ~30-45 s)
```

Environment: `.env` (copied from `.env.example`) supplies the local Polaris/Postgres/RustFS
settings; `versions.env` supplies version pins. `scripts/paper-experiments.sh` resolves `sbt`
(PATH or the Coursier bin directory) and a Homebrew JDK 21 when `JAVA_HOME` is unset.

## Run

```bash
make paper-experiments
```

The script runs four steps sequentially; Spark (layout prep) and the scan harness never run
concurrently with Trino queries:

1. `research/runMain lakeindex.research.pilot.EnsureNamespaceMain paper` — create the `paper`
   namespace idempotently.
2. `maintenanceSpark/runMain lakeindex.maintenance.SortedLayoutPrep --source bench_base.lineitem
   --target paper.lineitem_sorted --sort-column l_shipdate --target-file-size-bytes 16777216` —
   Iceberg Spark `RewriteDataFiles` sort action (same configuration as the maintenance backend:
   partial progress off, rewrite-all, 4 concurrent groups). Drops and recreates the target.
3. `research/runMain lakeindex.research.pilot.PilotMain --unsorted bench_base.lineitem --sorted
   paper.lineitem_sorted --out paper/data/raw/paper-experiments-<stamp> --tag ...` — 24 pilot
   scans (2 layouts × 3 predicates × 4 levels) with the correctness and accounting gates.
4. `research/runMain lakeindex.research.pilot.WriterStudyMain --tables
   trino:bench_base.lineitem,spark:paper.lineitem_sorted --sample 5 ...`.

Overrides (environment): `UNSORTED_TABLE`, `SORTED_NAMESPACE`, `SORTED_TABLE`, `SORT_COLUMN`,
`SAMPLE_FILES`, `TARGET_FILE_SIZE`.

## Outputs

| Path | Committed | Content |
|---|---|---|
| `paper/data/pilot-summary.csv` | yes | 24 rows: layout, predicate, level, pruning counters, rows, accounting, gates |
| `paper/data/writer-study.csv` | yes | 10 rows: 5 sampled files per writer, index presence and bytes |
| `paper/data/raw/paper-experiments-<stamp>/metadata.json` | no | git commit, versions.env copy, JDK/OS/CPU, container runtime, power/thermal |
| `paper/data/raw/paper-experiments-<stamp>/scans.csv` | no | raw copy of the pilot summary |
| `paper/data/raw/paper-experiments-<stamp>/writer-study-metadata.json` | no | run metadata for the writer study |

## Expected runtime and disk use (MacBook Air M5, AC power, measured 2026-12-16)

- `make paper-experiments` on a warm build: **~1 minute wall** (sbt task times 3 s + 26 s + 10 s +
  2 s; the rest is sbt startup). The Spark step (CTAS copy 18 files + sort rewrite into 9 files)
  is the long pole.
- The first build of the `lakeindex-research` and `lakeindex-maintenance-spark` modules adds
  one-time sbt compile time.
- `make bench-seed` when the tables are absent: ~30–45 s (Phase 1/7 measurements: 27–30 s).
- Disk: `bench_base.lineitem` ≈ 145 MiB (existing); the sorted table adds ≈ 300 MiB in the
  warehouse volume (CTAS copy plus rewritten files; old snapshots are kept by Iceberg retention
  until expired). Raw experiment output is < 10 KiB per run.

## Gates enforced by the run

- **Correctness**: every pruning level must return the same row count as the `L0-full` baseline
  for the same predicate; `rows_matched == rows_matched_full` on all rows or the pilot exits 1.
  The harness evaluates the predicate itself on decoded values (IEEE NaN semantics: NaN matches
  no comparison; NULL never matches a comparison).
- **Accounting cross-check**: (a) the identity `bytes_fetched = footer_bytes + index_bytes +
  data_bytes` holds for every row; (b) at L1 every row group of every planned file is read, so
  `data_bytes` must equal the footer-declared compressed chunk sizes of the predicate columns
  summed over an independent uncounted layout pass (`accounting_ok` column; mismatch exits 1).
  Unit tests additionally check exact chunk arithmetic and request counts on fixture files.

## Metric caveats

- `requests` counts read calls on the instrumented stream, not HTTP requests: S3FileIO serves
  many small read calls from one buffered range GET (and Thrift page-index decoding issues
  byte-wise calls), so the count is a proxy, not an object-store request count.
- `pages_total` / `pages_read` are derived from OffsetIndex page locations; a writer that emits
  no OffsetIndex yields `pages_total = 0` (this is why the Trino-written unsorted files show 0 —
  and why L3 cannot prune them).
- Manifest-list/manifest reads of Iceberg planning are not part of the file I/O accounting; the
  planner's file set is the same for L1–L3.
- Local RustFS has no object-store network latency; the pilot reports hardware-independent
  counters only (bytes, pages, row groups, rows, read calls). Latency is a secondary metric for
  later gates.

## Cleanup

`make bench-clean CONFIRM=yes` removes benchmark tables/volumes (it does not currently remove the
`paper` namespace; drop `paper.lineitem_sorted` / the `paper` namespace through the catalog when
cleaning manually). Never point this pipeline at customer data.
