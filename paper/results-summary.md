# Results summary — Gate G4 (2026-12-16)

> Scope update (2026-12-21): these page-index results are retained as baseline evidence in the
> expanded system paper. The system design and evaluation are in `paper/sections/design.tex`,
> `system-evaluation.tex` and `evidence/CLAIMS.md`.

**Data**: TPC-H SF1 `lineitem` (6,001,215 rows, ~145 MiB). Unsorted layout: `bench_base.lineitem`
(15 files, Trino-written). Sorted/clustered layouts: Spark/Iceberg 1.12.0 rewrites in the `paper`
namespace (9 files unless noted). Machine: MacBook Air M5, AC power, no thermal warnings; local
RustFS (no object-store network latency). Every number below is a value in
`paper/data/{pilot-summary,sweep-summary,writer-study}.csv`; `evidence/numbers.tex` (74
generated macros) carries them into LaTeX. Gates: `correctness_ok` and `accounting_ok` are true
on all 24 pilot rows and all 147 sweep rows.

## RQ4 — status quo (writer study, 5 sampled files per writer)

- **Trino 484 writer**: 0/80 column chunks have ColumnIndex or OffsetIndex.
- **Spark/Iceberg 1.12.0 (parquet-mr 1.18.2)**: 80/80 chunks have both; ColumnIndex
  9,256–11,273 B and OffsetIndex 6,942–8,534 B per ~15 MiB file; **0.107–0.112 %** of data-chunk
  bytes.
- (G2) Trino 484's Iceberg connector wires `parquet_use_column_index` into its reader; Athena
  supports column indexing on Iceberg (2025-11-21); DuckDB 2.0 reads and writes the page index;
  Iceberg 1.12.0's own reader is row-group-only.

## RQ1 — benefit beyond Iceberg file-level + Parquet row-group pruning

- **Unsorted (Trino-written, no page indexes)**: no pruning at any level — L1 = L2 = L3
  (`l_shipdate` point: 9,131,734 B fetched, 6,001,215 rows decoded; `l_discount = 0.05`:
  2,658,673 B).
- **Sorted by `l_shipdate`** (9 files, 1 RG each, 36 pages per file for `l_shipdate`; default
  writer settings, 20,000 rows/page):
  - point (`l_shipdate = 1995-06-15`, 2,550 rows): L1 6,806 B / 701,235 rows / 36 pages →
    **L3 5,172 B** (809 data + 916 index + 3,447 footer) / **20,000 rows / 1 page** —
    **−24.0 % bytes, −97.1 % rows decoded**, +916 index bytes.
  - 1 % range: L1 6,806 → L3 5,390 B (4 pages, 80,000 rows).
  - 10 % range: L1 6,806 → **L3 7,529 B** (33 pages) — index cost exceeds byte savings.
  - 50 % range: L1 39,752 → **L3 41,915 B** — negative.
  - correlated column `l_receiptdate` (1 %, table sorted on `l_shipdate`): L1 555,449 →
    **L3 108,829 B** (8 pages, 160,000 rows) — large gain from correlation.
  - two-column conjunction (`l_shipdate` 10 % AND `l_discount = 0.05`): sorted L1 315,971 →
    L3 299,678 B; **z-order(`l_shipdate`,`l_discount`)** L1 22,752 → L3 13,956 B (file-level
    pruning of z-order bands dominates).
- Bytes saved are modest because the compressed sorted date column is tiny (~3.3 KB for 701k
  rows in one file); the dominant effect is on **rows decoded / pages touched** (decode and read
  amplification), not bytes.

## RQ2 — dependence on layout and physical tuning

- **Page-row limit** (default 20,000 → 5,000 → 2,000): page pruning gets finer (point:
  36 pages → 2 → 2; rows decoded 20,000 → 10,000 → 4,000) but index bytes grow faster
  (916 → 3,064 → 6,930 B) and L1 bytes grow (6,806 → 10,842 → 18,208 B); total L3 bytes are
  **worse** (5,172 → 7,290 → 11,039 B). No byte win at SF1.
- **Row-group size 4 MiB** (6 RGs/file): L2 now prunes row groups — point L1 16,165 → L2 13,432
  → L3 13,236 B; correlated 1 % L1 521,856 → L2 191,203 → L3 131,741 B. Row-group pruning
  captures much of the gain; page pruning adds a smaller increment.
- **File size 128 MiB** (2 files, 1 RG, 159 pages): file pruning selects half the table
  (3.17M rows, L1 19,295 B) → L3 10,493 B (index 4,103 B). Larger files mean larger index cost
  per selected file; page pruning recovers much of the weaker file pruning.
- **Layout**: sorted makes single-column page pruning effective; z-order makes conjunctive
  predicates effective at file level; layouts whose files carry no page indexes (unsorted
  Trino-written) get nothing.

## RQ3 — cost and net benefit

- Index cost is small per file (16–20 KB; 0.11 % of data bytes) but is paid wherever a file is
  opened. Net positive for point / 1 % sorted queries and the correlated 1 % predicate; net
  negative at ≥ 10 % selectivity on this data and for uncorrelated predicates (`l_discount = 0.05`
  on sorted: +10,514 index bytes, 0 data saved).
- Caveats: `requests` counts stream read calls (not HTTP requests; Thrift index parsing is
  byte-wise); local RustFS has no latency, so the object-store cost model and latency metrics are
  not measured yet.

## Stock-Trino end-to-end reference (Trino 484, trino-jdbc stats, 5 reps, alternating order)

`paper/data/trino-reference.csv` (30 rows, all `FINISHED`, counts correct):

- point: unsorted 13,032,995 B / 6,001,215 rows processed / median 67.0 ms → sorted
  **53,285 B / 20,000 rows / 42.3 ms** (−99.6 % bytes; CPU 35–73 ms → 2–3 ms).
- month: unsorted 13,032,995 B / 6,001,215 rows / 63.2 ms → sorted **53,431 B / 100,000 rows /
  41.6 ms**.
- discount: unsorted 6,653,862 B → sorted 3,099,278 B (no page pruning; fewer files), median
  53.3 → 68.3 ms (sorted slightly slower).
- Confirms stock Trino 484's Iceberg connector uses the Parquet column index on Spark-written
  files (matching measurement driver L3 behaviour) and cannot on Trino-written files (no page index).

## SF10 metadata-only pruning potential (`paper/data/sf10-metadata-potential.csv`)

TPC-H SF10 `lineitem` (59,986,052 rows) materialized via Trino CTAS (107 files) and rewritten
sorted by `l_shipdate` (118 input files / 1.68 GB rewritten). Estimates from footers and page
indexes only — never data pages; page bytes exclude page headers (slight underestimate); the
measured SF1 sweep remains the authoritative accounting.

- Unsorted (Trino writer, no page indexes): no pruning at any level — 107/107 files,
  107/107 row groups, 59,986,052 rows, 90,954,257 B (`l_shipdate` chunk bytes + footers).
- Sorted (16 MiB files, 1 RG each, 27 pages per file for `l_shipdate`):
  - point: file pruning keeps 1 file (523,208 rows); L3 keeps 3 of 27 pages, 60,000 rows;
    bytes 4,948 → **3,696** (+665 index bytes).
  - 1 %: 2 files, 59 → 33 pages, 643,208 rows kept; 10,171 → 8,818 B.
  - 10 %: 12 files, 359 → 323 pages, 6,353,833 rows kept; 61,322 → 59,437 B.
  - 50 %: 53 files, 1,610 → 1,606 pages; 272,137 → 271,932 B (file pruning already did the
    work at high selectivity).
  - correlated `l_receiptdate` 1 %: 3 files, 89 → 69 pages, 1,361,078 rows; 1,254,438 →
    981,475 B.
  - conjunction: 12 files, 718 → 646 pages; 3,175,211 → 2,860,686 B.
- Same qualitative pattern as the measured SF1 sweep at 10× row count: page pruning pays for
  selective and correlated predicates on sorted files; its marginal byte value shrinks as
  selectivity rises because file-level pruning already removes most data.

## Real dataset — NYC TLC Yellow Taxi (`paper/data/taxi-sweep.csv`, `paper/DATASETS.md`)

Yellow Taxi 2024-01 + 2024-02 (5,972,150 rows; source and license findings in
`paper/DATASETS.md`). Both layouts are Spark-written so both carry page indexes: the
"unsorted" table preserves the source files' implicit time order — real ingestion is often
roughly time-ordered — and the sorted copy is ordered by `tpep_pickup_datetime`. 42 rows
(2 layouts × 7 predicates × L1–L3), both gates green.

- Sorted pickup-minute (5,077 matches): L1 2,673,358 B / 1,090,322 rows / 55 pages → **L3
  827,047 B / 40,000 rows / 2 pages** (−69 % bytes, −96 % rows; index 1,883 B).
- pickup-2h / 14h: L1 2,536,530 B → L3 774,762 / 836,756 B (1 / 3 pages).
- pickup-6d (≈10 %): 2,536,530 → 1,823,776 B (28 pages, 560,000 rows).
- pickup-30d (≈48 %): 7,721,541 → 7,458,488 B (145 of 154 pages; file pruning did most).
- correlated `tpep_dropoff_datetime` 14h: 3,803,842 → **1,581,755 B** (8 pages, 160,000 rows).
- conjunction (6d + fare ∈ [10, 30)): 3,721,550 → 2,506,847 B (56 of 100 pages).
- Unsorted (page indexes present, implicit time order): pickup-minute L1 11,662,554 B /
  2,984,472 rows → **L3 3,551,490 B / 140,000 rows / 7 pages** — page pruning pays even
  without an explicit sort when the source data is time-ordered; sorted file pruning then
  cuts the L1 baseline further (2.67 MB).

## Not run / gaps (before submission or declared as limitations)

Six-query TPC-H end-to-end suite; object-store latency/bandwidth model with sensitivity
ranges; latency/CPU repetitions of the measurement driver; Hilbert clustering (z-order ran).
(The stock-Trino end-to-end reference, the SF10 metadata-only analysis and the NYC TLC taxi
real-dataset sweep have been measured — see above.)

## Proposed thesis (D40) — choice (b): conditional gains

**"When do page indexes help Iceberg?"** Page-level pruning through Parquet's
ColumnIndex/OffsetIndex gives material reductions in rows decoded and pages touched for selective
predicates on sorted (or z-order-clustered) Iceberg tables whose files carry page indexes — with
modest-to-material byte savings (24 % at a point lookup, 80 % for a correlated 1 % predicate) —
but the byte-level net benefit is conditional: it turns negative at higher selectivity (≥ 10 % on
SF1), for uncorrelated predicates, and whenever writers omit page indexes (Trino 484 does); and
smaller row groups already capture part of the gain through row-group pruning.

This is an Experiment/Analysis/Benchmark-style paper, not a "material net gains everywhere"
regular paper: the honest core is the measured boundary between where page indexes pay and where
they cost.

The expanded system-paper thesis (D71) is proposed and awaiting user approval; this page-index
summary remains the baseline-evidence half of that paper.
