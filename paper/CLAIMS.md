# CLAIMS.md — claims ledger

Every factual or numeric claim in the paper maps to its source: a row of a committed CSV in
`paper/data/` (injected via `numbers.tex` macros) or a verified citation in `refs.bib`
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
| 31 | Reproducibility: generated macros | 135 macros, deterministic | `numbers.tex`, `NumbersGenMain` (two runs byte-identical) |
| 32 | SF1/SF10/taxi datasets, sources, terms | verified 2026-12-16 | `paper/DATASETS.md` |

No number in the paper body is typed by hand; every measured number is a macro in
`paper/data/numbers.tex` produced by `lakeindex.research.paper.NumbersGenMain` from the CSVs
above. Unverified leads (Sun et al. SIGMOD 2014, FloeScan/FloeDB, a Firebolt spec,
"Trino reader overview") are not cited.
