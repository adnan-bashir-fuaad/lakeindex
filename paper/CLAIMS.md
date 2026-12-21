# CLAIMS.md — claims ledger

Every factual or numeric claim in the paper maps to its source: a row of a committed CSV in
`paper/data/` (injected via `evidence/numbers.tex` macros) or a verified citation in `refs.bib`
(`note = {verified <url> <date>}`). Row identifiers below name the CSV columns used to select
the row.

| # | Claim (paper location) | Value / statement | Source |
|---|---|---|---|
| 1 | Intro/Abstract: Trino 484 emits no page indexes | 0/80 sampled chunks | `writer-study.csv` rows label=trino |
| 2 | Intro/Abstract: Spark/Iceberg emits both on every chunk | 80/80 | `writer-study.csv` rows label=spark |
| 3 | Intro/RQ3: index is ≈0.11 % of data bytes | 0.107–0.112 % | `writer-study.csv` index_ratio (label=spark) → `WriterIndexRatioMinPct/MaxPct` |
| 4 | Intro/Abstract: Trino 484 Iceberg connector wires column index | source verified | `trino484src` (tag 484 IcebergPageSourceProvider / IcebergSessionProperties) |
| 5 | Related: Iceberg own Parquet reader row-group-only | source verified | `iceberg-parquet-1120-src` |
| 6 | Related: DuckDB 2.0 reads/writes page index | docs verified | `duckdb-parquet-overview` |
| 7 | Related: Athena column indexing on Iceberg (Nov 2025; best for sorted selective) | docs verified | `athena-docs-colindex`, `athena-release-notes-2025` |
| 8 | Background: Iceberg scan planning file granularity; no page index in spec | spec quote | `iceberg-spec` |
| 9 | Background: Puffin has two documented blob types, no custom-type rule | spec quote | `iceberg-puffin` |
| 10 | Background: ColumnIndex/OffsetIndex definition | spec quote | `parquet-pageindex` |
| 11 | Methodology: SF1 lineitem rows 6,001,215 | table_rows | `sweep-summary.csv` table_rows col (`SweepTableRows`) |
| 12 | Methodology: SF10 rows 59,986,052 | rows_total | `sf10-metadata-potential.csv` unsorted rows (`SfTenUnsortedPointRows`) |
| 13 | Methodology: taxi rows 5,972,150 | table_rows | `taxi-sweep.csv` table_rows (`TaxiRows`) |
| 14 | RQ1: unsorted SF1 no pruning at any level; point bytes / rows decoded | 9,131,734 B; 6,001,215 rows | `pilot-summary.csv` layout=unsorted,predicate=shipdate-day,L1-files (`PilotUnsortedPointBytes`) |
| 15 | RQ1: sorted point L1 → L3 pages/rows | 36→1 pages; 701,235→20,000 rows | `pilot-summary.csv` layout=sorted,shipdate-day (`PilotSortedPointFilesPages`, `PilotSortedPointPagesPages`, `PilotSortedPointFilesRows`, `PilotSortedPointPagesRows`) |
| 16 | RQ1: sorted point bytes, index share | 6,806 → 5,172 B (−24.0 %), index 916 B | `pilot-summary.csv` (`PilotSortedPointFilesBytes`, `PilotSortedPointPagesBytes`, `PilotSortedPointPagesIndexBytes`, `SweepSortedPointSavedPct`) |
| 17 | RQ1: rows decoded reduction | −97.1 % | `sweep-summary.csv` (`SweepSortedPointRowsReducedPct`) |
| 18 | RQ1: 1 % bytes; 10 %; 50 % | 6,806→5,390; 6,806→7,529; 39,752→41,915 | `sweep-summary.csv` layout=sorted rows shipdate-1pct/10pct/50pct L1-files & L3-pages |
| 19 | RQ1: correlated receipt 1 % | 555,449 → 108,829 B; 8 pages; 160,000 rows | `sweep-summary.csv` layout=sorted,receipt-1pct |
| 20 | RQ1: conjunction sorted vs z-order | 315,971→299,678 vs 22,752→13,956 B | `sweep-summary.csv` layout=sorted/zorder conj-10pct-discount L1/L3 |
| 21 | RQ1: SF10 sorted point potential | 3/27 pages; 60,000/523,208 rows; 4,948→3,696 est. B | `sf10-metadata-potential.csv` layout=sorted,shipdate-point |
| 22 | RQ1: SF10 unsorted no pruning | 90,954,257 B est. | `sf10-metadata-potential.csv` layout=unsorted,shipdate-point |
| 23 | RQ1: taxi sorted minute & unsorted | 2,673,358→827,047 B (1,090,322→40,000 rows); unsorted 11,662,554→3,551,490 B | `taxi-sweep.csv` (`TaxiSortedMinute*`, `TaxiUnsortedMinute*`) |
| 24 | RQ2: page-row limits 5,000 / 2,000 vs default | 7,290 / 11,039 vs 5,172 B | `sweep-summary.csv` layout=sorted_prl5000 / sorted_prl2000 shipdate-point L3-pages |
| 25 | RQ2: 4 MiB row groups | point 16,165→13,432 (L2)→13,236 (L3); receipt 191,203→131,741 | `sweep-summary.csv` layout=sorted_rg4m |
| 26 | RQ2: 128 MiB files | 19,295→10,493 B; index 4,103 B | `sweep-summary.csv` layout=sorted_128m shipdate-point |
| 27 | RQ3: uncorrelated discount index cost | +10,514 index B, no data saved | `pilot-summary.csv` layout=sorted,discount-eq L3-pages |
| 28 | RQ4: Trino end-to-end point/month/discount | 13,032,995→53,285 B (67.0→42.3 ms); 53,431 B; 3,099,278 B | `trino-reference.csv` (`Trino*` macros) |
| 29 | Methodology threats: local RustFS; requests = read calls; planning I/O excluded | design facts | `REPRODUCE.md` Metric caveats; source `Accounting.scala`/`InputFiles.scala` |
| 30 | Discussion: Firebolt vendor material | vendor blog claims | `firebolt-blog-pruning`, `firebolt-blog-late-materialization` |
| 31 | Reproducibility: generated macros | 149 macros, deterministic | `evidence/numbers.tex`, `NumbersGenMain` (two runs byte-identical) |
| 32 | SF1/SF10/taxi datasets, sources, terms | 2026-12-16 | `paper/DATASETS.md` |
| 33 | Table 1: SF1 sorted L1/L3 bytes per predicate | point 6,806→5,172; 1% 6,806→5,390; 10% 6,806→7,529; 50% 39,752→41,915; correlated 555,449→108,829; conjunction 315,971→299,678 | `sweep-summary.csv` layout=sorted rows shipdate-point/1pct/10pct/50pct, receipt-1pct, conj-10pct-discount (same rows as claims 18–20) |
| 34 | Table 1: L3 pages read and rows decoded per predicate | point 1 / 20,000; 1% 4 / 80,000; 10% 33 / 660,000; 50% 162 / 3,179,335; correlated 8 / 160,000; conjunction 66 / 660,000 | `sweep-summary.csv` same rows, L3-pages `pages_read`, `rows_decoded` (`SweepSortedPointPagesPages/Rows`, `SweepSortedTenPctPagesPages/Rows`, `SweepSortedFiftyPctPagesPages/Rows`, `SweepSortedConjPagesPages/Rows`) |
| 35 | Abstract/Conclusion: bytes fall 24.0–80.4% | range endpoints | `SweepSortedPointSavedPct` (claim 16) and `SweepReceiptSavedPct` = 100·(555,449−108,829)/555,449 from `sweep-summary.csv` sorted/receipt-1pct |
| 36 | RQ1: unsorted SF1 point decodes 6,001,215 rows | 6,001,215 | `pilot-summary.csv` layout=unsorted, shipdate-day, L1-files `rows_decoded` (`PilotUnsortedPointRows`) |
| 37 | RQ1: SF10 unsorted plans 107 files | 107 | `sf10-metadata-potential.csv` unsorted/shipdate-point `files_planned` (`SfTenUnsortedPointFiles`) |
| 38 | RQ3: rows decoded still fall at 10%/50% | 10%: 701,235→660,000; 50%: 3,990,636→3,179,335 | `sweep-summary.csv` sorted/shipdate-10pct and shipdate-50pct, L1-files vs L3-pages `rows_decoded` (`SweepSortedTenPctFilesRows`, `SweepSortedTenPctPagesRows`, `SweepSortedFiftyPctFilesRows`, `SweepSortedFiftyPctPagesRows`) |
| 39 | Fig. 3 caption: file plan selects 1 file; 1 of 36 pages kept | 1; 1/36 | `pilot-summary.csv` sorted/shipdate-day L1-files `files_planned`, `pages_read`; L3-pages `pages_read` (`PilotSortedPointFilesPlanned`, `PilotSortedPointFilesPages`, `PilotSortedPointPagesPages`) |

Every measured number in the paper is a macro in `evidence/numbers.tex` produced by
`lakeindex.research.paper.NumbersGenMain` from the CSVs above. Literal digits that remain in
the prose are configuration parameters (target file sizes, page-row limits, selectivity design
points), dataset names (SF1/SF10), software versions, dates, and section/figure references.
Unverified leads (Sun et al. SIGMOD 2014, a Firebolt spec, "Trino reader overview") are not
cited. FloeScan/FloeDB is documented from public vendor/talk material (added 2026-12-19) in
`paper/related-work-notes.md` and `refs.bib`; it is not cited in the paper body.

## Presentation slides — Phase R-slides (S2 sections 1–6)

The long explanatory talk (`presentation/OUTLINE.md`, `presentation/sections/`) teaches
background with toy examples (labeled "Toy example — not a measurement") and one running
example. It introduces no measured number that is not a `evidence/numbers.tex` macro. These rows map
the slide statements and analogies to the paper ledger, verified references or project docs.

| # | Claim (slide) | Statement | Source |
|---|---|---|---|
| P1 | 2, 6, 10–13, 32–33: Parquet layers and page index | Parquet files have row groups, column chunks, pages and a footer; ColumnIndex stores per-page null flags, min/max bounds and optional null counts; OffsetIndex stores page offsets, compressed sizes and first-row indexes; ColumnIndex requires OffsetIndex (OffsetIndex may exist alone); rows skipped in one column are skipped in the other columns by row range | `parquet-pageindex`, `parquet-format-thrift`, existing claims #8, #10; measurement driver `PageIndex.scala` |
| P2 | 4: object storage model | Object storage stores immutable objects (files) addressed by key in buckets; reads can fetch byte ranges; bytes and requests are billed; listing is not a directory walk | Official docs `aws-s3-user-guide` (verified 2026-12-17); Architecture §2 (RustFS/S3 API is the local object store) |
| P3 | 5, 16: files vs a table | Raw files lack atomic transactional switch, schema enforcement/evolution and shared planner statistics; these are what a table format adds | `iceberg-spec`, `armbrust2021lakehouse`; paper Background §2 |
| P4 | 8–9, 12: workloads, columnar storage, encoding/compression | Transactional vs analytical workload shapes; columnar storage keeps a column's values together so queries read few columns; encoding maps values to compact codes and compression squeezes bytes | `zeng2023columnar`, `parquet-format-thrift` (encodings); teaching simplification (no measured claim) |
| P5 | 10–11: Parquet layout | File → row groups → column chunks → pages, with a footer at the end recording locations and summary values | `parquet-pageindex`, `parquet-format-thrift`; paper Background §2; toy diagram |
| P6 | 13, 29: min/max bounds and conservative pruning | Min/max statistics can prove a chunk disjoint from a predicate window; missing, truncated, NULL or NaN statistics never prove a chunk irrelevant; false positives cost work, false negatives are correctness bugs | `parquet-pageindex`; paper Approach ("conservative evaluator") and CLAUDE.md §3; existing claims #15–#17 |
| P7 | 17: Iceberg metadata hierarchy and snapshots | Table metadata points to an immutable snapshot → manifest list → manifests → data files; the current snapshot pointer swaps atomically; snapshots share whole files | `iceberg-spec`; paper Background §2; existing claim #8 |
| P8 | 18–19: manifests, catalog, engines | Manifests list data files with per-column bounds and counts; the catalog holds the current table pointer and serializes commits (compare-and-swap); query engines plan and read files (Polaris is our catalog; Trino and Spark are engines) | `iceberg-spec`; existing claims #1–#7; Architecture §1–2; CLAUDE.md §2 |
| P9 | 20: scan planning | Planning walks metadata: ask catalog for the snapshot, read manifest list/manifests, compare bounds, open surviving files | `iceberg-spec`; paper Background/Approach; toy steps |
| P10 | 21: delete files | Iceberg delete files mark rows in data files as deleted and are applied on read; scans must preserve delete semantics; physical removal happens only on rewrite/compaction | `iceberg-spec`; paper Methodology threats/CLAUDE.md §3 (preserve delete semantics) |
| P11 | 24–27: pruning ladder and sorting | L1 files (Iceberg manifests) → L2 row groups (footer stats) → L3 pages (page index) → rows; sorted page bounds are narrow so most pages can be skipped; sorting must be maintained by rewrites | Paper Approach/Results; existing claims #15–#17; toy diagrams |
| P12 | 28: small files, compaction, maintenance | Many tiny files add per-file footer/open overhead and weaken pruning; compaction/rewrite packs them into larger files as an explicit maintenance job | Architecture/CLAUDE.md maintenance design; no measured number on slide |
| P13 | 32–34: page-index structures, row-range cross-column skipping, net benefit | ColumnIndex/OffsetIndex fields and cross-column skip rule as in P1; net benefit = data bytes saved minus index/extra-read bytes, reported as net | `parquet-pageindex`, `parquet-format-thrift`; paper Approach "Costs"; existing claims #16, #27 |
| P14 | 35: writer/reader status quo | Trino 484 writer emits no page index (0/80 sampled chunks); Spark/Iceberg 1.12.0 emits both on 80/80 chunks at 0.107–0.112 % of data-chunk bytes; Trino 484 Iceberg connector wires column index; Iceberg 1.12.0 reader is row-group-only; DuckDB 2.0 reads/writes; Athena supports column indexing on Iceberg tables | Existing claims #1–#7; `writer-study.csv` macros; refs `trino484src`, `iceberg-parquet-1120-src`, `duckdb-parquet-overview`, `athena-docs-colindex`, `athena-release-notes-2025` |
| P15 | 36: RQ5 design note | Puffin spec documents two blob types and no custom-type rule; RQ5 is design discussion only, not an engine-consumed claim | `iceberg-puffin`; paper Background/Discussion; existing claim #9 |
| P16 | 37: measurement driver and gates | Measurement driver toggles L1/L2/L3 (Iceberg Java TableScan planning + parquet-mr reader with ColumnIndexFilter); counting stream records bytes/read calls/pages/rows; correctness gate (same row count as full scan) and accounting gate (bytes = footer + index + data; L1 data bytes = footer-declared chunk sizes); read calls ≠ HTTP requests; local RustFS has no object-store latency | Paper Approach "Accounting"; REPRODUCE.md metric caveats; existing claim #29 |
| P17 | 39–42: LakeIndex in plain words | LakeIndex is a storage optimization layer, not a database/SQL engine/catalog/file format; advisor uses explainable cost model + policy thresholds, no ML; safe rewrite invariants (plan then apply, verify source snapshot, never change results or delete live files, preserve partition/schema/sort-order/delete semantics, no blind retry); staged benchmark pipeline with equivalence gate; PostgreSQL holds operational state only | ARCHITECTURE.md; CLAUDE.md §2–3; PLAN.md Phase 5–7; no measured number on slides |

### Analogies used in the talk (marked as analogies on the slide, with limits)

| Slide | Analogy | Where it breaks (stated on slide) | Technical check |
|---|---|---|---|
| 3 | Remote API billed per MB | Engines also spend CPU decoding; correctness/freshness matter | Illustrative; no measured claim |
| 4 | Giant immutable key-value store | Object stores offer metadata APIs/consistency, but listing is not a free directory walk and objects are not edited in place | Consistent with AWS S3 user guide; limit explicit |
| 5 | Source files with no build system or version control | Data files are not code; engines still need file format and table semantics | Consistent with `iceberg-spec`/lakehouse |
| 9 | Complete forms vs grouped folders | Updates/single-row fetch harder | Standard columnar trade-off (`zeng2023columnar`) |
| 10 | Chapter / chapter section | Row groups are a writer-chosen storage unit, not semantic chapters | Parquet spec |
| 11 | Table of contents + back-of-book index | Reader seeks footer first and pays for that read | Parquet footer/layout docs |
| 12 | Zipping a log; interning strings | Decompression costs CPU; compressed pages opaque | Standard encoding/compression |
| 13 | Back-of-book index; bounding box | Missing/truncated/NULL/NaN stats never prune | Paper conservative rule |
| 17 | Snapshot ≈ git commit | No line-by-line diff; snapshots share whole files; a catalog performs pointer swap | Iceberg spec; limit explicit |
| 18 | Parcel manifest with box labels | Stats are per file/chunk/page, not per row | Iceberg spec |
| 19 | Database of pointers with CAS | Engines can also write/maintain tables; metadata may live in catalog or object store | Iceberg spec/Architecture |
| 20 | Build system deciding input files | Planning also uses grouping/sort metadata not shown in toy | Iceberg spec |
| 21 | Tombstone/delete log applied on read | Rows not physically removed; equality deletes are value-based | Iceberg spec |
| 24–26 | Book index → TOC → page headings; shelf/box labels; first/last entry per page | Every level must be conservative; pages align by row ranges; page index optional | Paper Approach; Parquet docs |
| 27 | Unsorted vs sorted shelf | Sorting must be created/maintained by rewrites; geometry only | Paper layout factor |
| 28 | LSM-tree compaction | Table compaction is an explicit maintenance job with its own snapshot/commit | Project maintenance design |
| 29 | Bloom filter / cache invalidation | No false negative tolerated; uncertain metadata keeps the chunk | Paper conservative rule |
| 34 | Paying a lookup fee to skip boxes | Fee paid whenever file opened even if nothing pruned | Paper Approach "Costs" |
| 37 | Profiler counting allocations vs stopwatch | Read calls are not HTTP requests; local store has no network latency | Paper Methodology threats |
| 39 | Linter/optimizer for table layout | Does not execute queries, replace catalog, or change data model | Architecture/CLAUDE.md |
| 41 | Immutable snapshots + CAS + idempotence + referential integrity | Enforced by code/tests, not automatic database properties | CLAUDE.md §3 invariants |
| 42 | Staging pipeline with a regression test | Maintenance-job benchmark, not a full database benchmark | PLAN Phase 7 design |
| P18 | 44–56: Results, takeaways, thank-you, appendix | Every measured number on slides 44–50 and in recap boxes is a generated macro from the committed CSVs; no new measured claim is introduced beyond existing objects #1–#39. Slide 35/50 writer/reader status and Trino reference are existing claims #1–#7, #28. Appendix glossary defines terms already mapped in P1–P17; Q&A rows quote the same macros (`\SweepRows`, `\SweepPrl*`, `\SweepRg*`, `\SweepBigFile*`, `\SweepZorder*`) | `evidence/numbers.tex`; existing claims #1–#39; `paper/CLAIMS.md` P1–P17 |
| S1 | System evaluation: adapter SF1 point bytes/rows/time | 68,638 vs 19,199,526 B; 20,000 vs 6,001,215 rows; 494 vs 1,212 ms | `evidence/measurements.csv` ids `adapter.sf1-unsorted.*` (from `bench/results/adapter-sf1-point.json`) |
| S2 | System evaluation: adapter SF10 point | 116,514 vs 169,249,606 B; 40,000 vs 59,986,052 rows | `evidence/measurements.csv` ids `adapter.sf10-unsorted.*` |
| S3 | System evaluation: adapter taxi pickup | 1,903,087 vs 44,569,781 B; 20,000 vs 5,972,150 rows | `evidence/measurements.csv` ids `adapter.taxi-sorted.*` |
| S4 | System evaluation: wide fixture negative timing | 111,825 vs 1,008,364 B; 486 vs 111 ms | `evidence/measurements.csv` ids `adapter.wide-fixture.*` |
| S5 | System evaluation: wide build cost | 387 artifacts; 300,519 B sidecars vs 3,545,188 B data; 155 ms | `evidence/measurements.csv` ids `build.wide.*` (from `wide-table-sensitivity.csv`) |
| S6 | System evaluation: SF1 build/incremental | 90 artifacts; 5,840,212 B sidecars; 0 files on unchanged rerun | `evidence/measurements.csv` ids `build.sf1_sorted.*` |
| S7 | System evaluation: agentic real datasets | six layouts; all gates true | `evidence/measurements.csv` ids `gates.agentic_real.*` |
| S8 | System design/limitations: no engine adapter; network RTT unavailable; sensitivity modeled/injected | architecture §13 and profile labels | `ARCHITECTURE.md`, `Benchmark` report headers; no stock-engine claim |
