# Talk outline — Gate S1 (Phase R-slides)

Contract: `presentation/BRIEF.md`. Audience: software engineers who know programming, APIs,
databases-as-a-user and git, but not data engineering (no Parquet, Iceberg, columnar storage
or data lakes). Format: Beamer 16:9, ~45–50 minutes, 55 main content slides plus appendix.
Running example throughout: a small `orders` table with columns `order_id`, `order_date`,
`amount`, and the query `WHERE order_date BETWEEN '2026-01-04' AND '2026-01-06'`. All toy
examples are labeled **"Toy example — not a measurement"**; every measured number comes from
`paper/data/numbers.tex` macros generated from `paper/data/*.csv`.

## Tooling check (S1)

- `tectonic` is **not installed** on this machine (`command not found`). PLAN D37 records the
  user's choice of TeX Live 2026 instead; the deck follows D42: `scripts/build-tex.sh`
  (pdflatex → bibtex → pdflatex × 2), no shell-escape, BibTeX not biber.
- `pdflatex --version` = pdfTeX 3.141592653-2.6-1.40.29 (TeX Live 2026).
- Beamer `Madrid` theme, `dolphin` color theme, TikZ, pgfplots compile a 16:9 deck with a
  speaker note; `make slides`, `make slides-short`, `make slides-handout`, `make slides-lint`
  all exit 0 on the skeleton.
- Theme/colors in `presentation/preamble/theme.tex`; shared TikZ styles in
  `presentation/preamble/tikz-styles.tex`; paper figures reused where appropriate.

## Timing summary

| Part | Slides | Target (min) |
|---|---|---|
| Title (front matter) | 1 | 0.5 |
| Section 1 — The problem | 2–7 (6) | 4.75 |
| Section 2 — Data engineering 101 | 8–15 (8) | 8.25 |
| Section 3 — Files vs Iceberg | 16–23 (8) | 7.25 |
| Section 4 — The pruning ladder | 24–31 (8) | 7.75 |
| Section 5 — Question and approach | 32–38 (7) | 6.75 |
| Section 6 — LakeIndex in plain words | 39–43 (5) | 4.0 |
| Section 7 — Results | 44–52 (9) | 7.75 |
| Section 8 — Takeaways | 53–56 (4) | 2.5 |
| **Total main deck** | **56 frames (55 content + title)** | **49.5 min** |

Target window is 45–50 min; the per-slide minutes below sum to 49.5. The `\ifshort` path
(see below) targets ~20 minutes.

## Main deck (slide by slide)

Legend for the "Figure" column: "Toy" = TikZ teaching diagram with made-up values, always
labeled *Toy example — not a measurement*; "Paper" = figure from `paper/figures/`; "CSV" =
pgfplots reading a committed `paper/data/*.csv`.

| # | Section | Slide title | One idea | Figure planned | Analogy used (and limit) | Min | Short |
|---|---|---|---|---|---|---|---|
| 1 | Front | When Do Page Indexes Help Apache Iceberg? | Title, author, venue/date; scope of talk | none | none | 0.5 | yes |
| 2 | 1 | The question, in one sentence | We ask when a fine-grained page index actually pays on a data lake | Toy `orders` table (12 rows) + query; opener progress bar | none | 1.0 | yes |
| 3 | 1 | Why "read less data" is the whole game | Analytical query time and cost scale with bytes read, not lines of code | Toy scan-cost diagram: bytes scanned vs bytes needed | Analogy: a remote API billed per MB; limit: engines also spend CPU on decode, not only I/O | 1.0 | no |
| 4 | 1 | Object storage in two minutes | Object storage is a huge key-value store of immutable files; you pay for bytes and requests; no cheap directory walk | Toy bucket with immutable objects + ranged-read arrows | Analogy: giant immutable key-value store; limit: S3-style stores have rich metadata APIs and strong consistency, but listing is not free and objects are not edited in place | 0.75 | no |
| 5 | 1 | Database vs data lake: what is missing when data is just files | Raw files lose schema enforcement, atomic transactions and query planning | Two-column comparison table (database vs files in a bucket) | Analogy: source files without a build system/version control; limit: files are not source code — they are data and are read by engines | 0.75 | no |
| 6 | 1 | Legend: how to read the diagrams | One color/shape code for Iceberg, Parquet, pruned and cost elements | Legend panel using `tikz-styles.tex` styles | none | 0.75 | no |
| 7 | 1 | Recap: Section 1 | Analytics is I/O-bound; a data lake is files in object storage; metadata is how we avoid reading files | Mini roadmap progress bar | none | 0.5 | no |
| 8 | 2 | Where we are: Data engineering 101 | Transactional workloads touch few rows; analytical workloads scan many rows and few columns | Two-panel workload diagram (API call vs report scan) | Analogy: REST request for one user vs nightly report over a log; limit: analytics can also be streaming or point lookups | 1.0 | no |
| 9 | 2 | Row storage vs column storage | Analytics reads few columns of many rows, so columnar layout reads less | Toy 12-row `orders` table drawn row-wise and column-wise | Analogy: row store = complete forms; column store = all dates together, all amounts together; limit: updates and single-row lookups become harder | 1.25 | yes |
| 10 | 2 | Parquet from scratch, part 1: file → row groups → column chunks | A Parquet file is a stack of layers, built up one layer at a time | Toy layered stack with overlays (file → row group → column chunks) | Analogy: row group = chapter; column chunk = that chapter's section for one column; limit: row groups are not semantic chapters | 1.25 | no |
| 11 | 2 | Parquet from scratch, part 2: pages and the footer | Column chunks are split into pages; a footer at the end points to metadata and statistics | Toy stack with pages and footer map/zoom | Analogy: footer = table of contents + index at the back of the file; limit: readers seek to the end of the file first | 1.25 | yes |
| 12 | 2 | Compression and encoding in one slide | Columnar data compresses well because neighboring values look alike | Toy column values → dictionary/RLE encoded bytes | Analogy: zipping a log; dictionary encoding = interning repeated strings; limit: compression trades CPU for bytes | 1.0 | no |
| 13 | 2 | Min/max statistics: the index at the back of the book | Per-chunk min/max bounds let a reader skip chunks that cannot match a predicate | Toy per-page min/max ranges + predicate window on `orders` | Analogy: bounding box checked before opening the box / index at the back of a book; limit: missing or truncated stats can never prove irrelevance | 1.25 | yes |
| 14 | 2 | Recap: Section 2 | Parquet stores a table as column chunks split into pages, with footer statistics that describe ranges | Mini layer stack | none | 0.5 | no |
| 15 | 2 | Check your understanding (Section 2) | Three quick checks on rows/columns, pages and min/max | Question cards with overlay answers | none | 0.75 | no |
| 16 | 3 | Where we are: why files are not tables | Raw files give you no atomicity, no schema evolution and slow listing | Three-problem panel | Analogy: files in a folder with no git; limit: object stores do have versioning features, just not table semantics | 0.75 | no |
| 17 | 3 | Iceberg adds a metadata layer (and snapshots ≈ git commits) | Iceberg puts a commit-like metadata tree over data files, atomically swapping a snapshot pointer | Iceberg hierarchy diagram: table metadata → snapshots → manifest list → manifests → data files | Analogy: snapshot ≈ git commit (immutable tree + parent); limit: no text diff, files are shared/added, and the catalog does the pointer swap | 1.25 | yes |
| 18 | 3 | Manifests: where the min/max statistics live | Manifests list data files with per-column bounds and counts; manifest lists list manifests | Manifest rows with file paths, bounds and counts | Analogy: parcel manifest/inventory list with box labels; limit: stats are per file, not per row | 1.0 | no |
| 19 | 3 | Catalog vs query engine: who does what | The catalog (Polaris) stores table pointers and serializes commits; engines (Trino, Spark) plan and read files | Actor diagram: catalog, engine, object store | Analogy: catalog = database of table pointers with compare-and-swap; engine = client compiler + runtime; limit: engines can also write and maintain tables | 1.0 | no |
| 20 | 3 | How a query is planned against Iceberg | Planning walks metadata down to files: ask the catalog, read the snapshot, read manifests, prune files, open files | Step sequence diagram for the `orders` query | Analogy: build system deciding which input files to open; limit: the planner can also use partitions, sort orders and delete files | 1.25 | yes |
| 21 | 3 | Delete files in one slide | Iceberg supports row-level deletes through position/equality delete files applied on read; semantics must be preserved | Data file + delete file merge diagram | Analogy: tombstone/delete log applied on read; limit: rows are not physically removed until rewrite/compaction | 0.75 | no |
| 22 | 3 | Recap: Section 3 | Iceberg turns files into a table with atomic snapshots, manifests, statistics and delete semantics | Mini metadata tree | none | 0.5 | no |
| 23 | 3 | Check your understanding (Section 3) | Three checks on snapshots, manifests and catalog commits | Question cards with overlay answers | none | 0.75 | no |
| 24 | 4 | Where we are: the pruning ladder | A query narrows table → files → row groups → pages → rows, each step by a different metadata level | Ladder diagram with who + metadata labels | Analogy: book index → chapter contents → page headers; limit: unlike a book index, every step must be conservative | 1.0 | yes |
| 25 | 4 | Pruning step by step: files, then row groups | L1 (Iceberg manifests) filters files; L2 (Parquet footer stats) filters row groups | Animated funnel on toy `orders` with overlays; toy label | Analogy: checking the shelf label, then the box label; limit: file stats can be stale or truncated | 1.25 | yes |
| 26 | 4 | Pruning step by step: pages | L3 (page index) filters pages inside surviving row groups; it is optional metadata | Animated funnel overlay showing pages kept/skipped | Analogy: checking the first/last entries on each page before reading it; limit: pages are aligned by row ranges, not by value order | 1.25 | yes |
| 27 | 4 | Why sorting changes everything | Unsorted page ranges overlap the predicate window; sorted ranges are monotone so most pages are skipped | Two-panel min/max range diagram (toy `orders`, unsorted vs sorted) | Analogy: unsorted shelf needs a full pass; sorted shelf allows binary search; limit: sorting must be maintained by rewrites | 1.25 | yes |
| 28 | 4 | The small-files problem and file size | Many tiny files add per-file overhead and weaken useful pruning; rewrites pack files into larger ones | Many tiny files → fewer larger files with row groups/pages | Analogy: LSM-tree compaction; limit: table rewrite is a maintenance job, not an automatic background merge | 0.75 | no |
| 29 | 4 | False positives are fine; false negatives are bugs | Pruning may keep a chunk that has no matches, but must never skip one that has matches; missing/truncated/null/NaN stats never prune | Decision table/flow for conservative pruning | Analogy: cache invalidation or Bloom filter — a false hit costs work, a false miss returns wrong answers; limit: here wrong answers are unacceptable, so all uncertainty keeps the chunk | 1.0 | yes |
| 30 | 4 | Recap: Section 4 | Pruning is a ladder of metadata checks; sorting tightens page bounds and conservative rules keep it correct | Mini ladder diagram | none | 0.5 | no |
| 31 | 4 | Check your understanding (Section 4) | Three checks on L1/L2/L3, sorting and false positives/negatives | Question cards with overlay answers | none | 0.75 | no |
| 32 | 5 | Where we are: the page-level index | ColumnIndex holds per-page min/max/null counts; OffsetIndex holds page byte offsets and first-row indexes | Row group with pages + index arrays diagram | Analogy: per-page index cards at the back of a book plus a map of where each page starts; limit: the index is optional and separate from the footer | 1.25 | yes |
| 33 | 5 | How page skipping works across columns | Surviving pages in the predicate column become row ranges; only overlapping pages of other columns are read | Three-column page-range alignment diagram on toy `orders` | Analogy: find candidate rows via one column's index, then seek only needed pages of other columns; limit: alignment uses row ranges, not values | 1.25 | yes |
| 34 | 5 | What page pruning saves and what it costs | Page pruning saves data-page bytes and decoded rows; it costs index bytes and extra reads; report net benefit | Balance-scale / net-bytes diagram (saved vs paid) | Analogy: paying a small lookup fee to skip large boxes; limit: fee is paid on every opened file even if nothing is pruned | 1.0 | yes |
| 35 | 5 | The verified status quo: writers and readers | Writers disagree: Trino 484 emits no page index, Spark/Iceberg emits both on every sampled chunk; readers also differ | Status-quo table with citations; measured macros for writer study | none | 1.0 | yes |
| 36 | 5 | Research questions in plain words | RQ1 benefit, RQ2 dependence, RQ3 cost/net, RQ4 status quo; RQ5 (Iceberg-side summaries) is discussed, not claimed | Four question cards + RQ5 note | none | 0.75 | no |
| 37 | 5 | How we measured: a profiler for I/O | The measurement driver toggles L1/L2/L3 and counts bytes, read calls, pages and rows; two gates enforce correctness and accounting | Measurement driver pipeline + gate flow diagram | Analogy: an allocation profiler instead of a stopwatch — deterministic counts; limit: not a model of real object-store latency | 1.0 | yes |
| 38 | 5 | Recap: Section 5 | Page indexes can skip pages, but cost index bytes and need correctness/accounting gates to trust the numbers | Mini page-index diagram | none | 0.5 | no |
| 39 | 6 | Where we are: what LakeIndex is | LakeIndex is a storage optimization layer: join metadata, layout and workload, recommend changes, apply safely; not a database, SQL engine, catalog or file format | Architecture diagram (sync, workload, advisor, maintenance, benchmark) | Analogy: a linter/optimizer for table layout; limit: it does not execute queries and does not replace engines | 1.0 | no |
| 40 | 6 | The advisor: which sort order is worth it? | The advisor combines Iceberg metadata, Parquet layout and workload evidence in an explainable cost model with policy thresholds; no ML | Inputs → advisor → plan diagram | none | 0.75 | no |
| 41 | 6 | Safe rewrite: invariants software engineers recognize | Never change query results; never delete live files; plan then apply; record and verify the source snapshot; preserve deletes, partitions, schema and sort order | Plan/apply state machine with CAS commit | Analogy: immutable snapshots + compare-and-swap + idempotence + referential integrity; limit: these are guarantees the code enforces with tests, not automatic database properties | 1.0 | no |
| 42 | 6 | Benchmark pipeline: proving it end to end | A staged evaluation measures before/after with paired queries and a result-equivalence gate within a bounded deadline | Staged pipeline timeline | none | 0.75 | no |
| 43 | 6 | Recap: Section 6 | LakeIndex turns analysis into a reviewed plan and applies it safely, guarded by engineering invariants | Mini architecture diagram | none | 0.5 | no |
| 44 | 7 | Where we are: what we measured | TPC-H SF1 lineitem (\SweepTableRows{} rows), SF10 metadata-only, and NYC TLC taxi (\TaxiRows{} rows), across layouts and predicates | Dataset/method overview table | none | 0.75 | no |
| 45 | 7 | RQ1a: a point lookup on sorted SF1 | Page pruning drops pages 36→1, rows decoded 701,235→20,000 and bytes 6,806→5,172 (−24.0%); index bytes 916 | Paper F3 funnel (`paper/figures/f3_funnel.tex`) | none | 1.0 | yes |
| 46 | 7 | RQ1b: selectivity decides the sign of the bytes | At 1% bytes fall (6,806→5,390); at 10% L3 costs more (6,806→7,529); at 50% more still (39,752→41,915); rows still fall | CSV chart from `paper/data/fig-sweep-sorted.csv` (F4 style) | none | 1.0 | yes |
| 47 | 7 | RQ1c: correlated, multi-column, real data, scale | Correlated receipt 555,449→108,829 B; z-order conjunction 22,752→13,956 B; taxi sorted minute 2,673,358→827,047 B (rows 1,090,322→40,000); unsorted taxi 11,662,554→3,551,490 B; SF10 3/27 pages 4,948→3,696 B | Small-multiples table of macros | none | 1.0 | yes |
| 48 | 7 | RQ2: dependence on physical tuning | Smaller page limits cost bytes (7,290 / 11,039 vs 5,172); 4 MiB row groups let L2 prune (16,165→13,432→13,236); 128 MiB files shift work to L3 (19,295→10,493, index 4,103); z-order helps conjunctions | Bar/table of macro numbers | none | 1.0 | no |
| 49 | 7 | RQ3: cost and net benefit | Index is 0.107–0.112% of data-chunk bytes, paid on every opened file; net positive for selective/correlated, negative at 10%+ and uncorrelated (discount adds 10,514 index bytes, no data saved) | Net-cost diagram + macro table | none | 0.75 | yes |
| 50 | 7 | RQ4: status quo and stock-Trino check | Trino 484 writer 0/80 chunks vs Spark/Iceberg 80/80; stock Trino page-prunes Spark-written files (point 13,032,995→53,285 B, rows 6,001,215→20,000, median 67.0→42.3 ms) but not its own | Status-quo table + Trino reference macros | none | 1.0 | yes |
| 51 | 7 | Threats to validity and what we did not test | Single laptop, local RustFS (no object-store latency), read calls ≠ HTTP requests, SF10 metadata-only, taxi license; six-query TPC-H, measurement driver latency reps, Hilbert not run | Two-column tested / not-tested table | none | 0.75 | yes |
| 52 | 7 | Recap: Section 7 — the honest answer | Page indexes are a conditional optimization: large decode savings, conditional byte savings, negative at high selectivity/uncorrelated/missing index | One-line verdict box | none | 0.5 | yes |
| 53 | 8 | Where we are: rules of thumb for engineers | Emit page indexes by default, sort frequently filtered columns, keep default page geometry; do not expect byte wins at high selectivity, uncorrelated columns or missing indexes | Do / don't cards | none | 1.0 | yes |
| 54 | 8 | What is still open, and what we would do next | Writer and reader support, Iceberg-side page summaries (Puffin has no custom-type rule), more workloads, six-query TPC-H end-to-end, Hilbert, object-store latency model | Open-items map | none | 0.5 | no |
| 55 | 8 | Recap: Section 8 | Page indexes pay under stated conditions; supporting them is mostly a writer/reader engineering problem | One-sentence takeaway box | none | 0.5 | yes |
| 56 | 8 | Thank you, contact, reproducibility | Contact and pointers to paper, slides and `REPRODUCE.md`; artifact link note without unresolved TODO markers | Links panel | none | 0.5 | yes |

## `\ifshort` ~20-minute path

Marked with `\ifshort` in the Beamer source. Selected frames (in the same order):
1, 2, 9, 11, 13, 17, 20, 24, 25, 26, 27, 29, 32, 33, 34, 35, 37, 45, 46, 47, 49, 50, 51,
52, 53, 55, 56 (27 frames = title + 26 content; target ~20 minutes at ~45 s/frame). The short
path keeps the running example, the two metadata layers, the pruning ladder, the page-index
idea, the measurement driver gates, the headline results and the takeaways; it drops object storage,
compression, catalog details, delete files, small files, LakeIndex internals and detailed RQ2
tuning. Timing is checked at Gate S4.

## Glossary terms (defined once before first use; listed in appendix glossary)

Object storage · data lake · lakehouse · transactional workload · analytical workload ·
columnar storage · Parquet · row group · column chunk · page · footer · encoding/compression ·
min/max statistics · predicate · selectivity · pruning · Iceberg · snapshot · manifest list ·
manifest · catalog · query engine · scan planning · delete file · partition · compaction ·
small-files problem · false positive / false negative · ColumnIndex · OffsetIndex · page index ·
net benefit · sort order · z-order · rewrite / maintenance · LakeIndex · advisor ·
maintenance apply · benchmark · correctness gate · accounting gate · policy · toy example.

## Appendix (not timed in the main deck)

| # | Slide | Content |
|---|---|---|
| A1 | Glossary A–I | Plain-word definitions and section references |
| A2 | Glossary J–R | Plain-word definitions and section references |
| A3 | Glossary S–Z | Plain-word definitions and section references |
| A4 | Deep dive: Parquet layers and statistics | Row groups, column chunks, pages, footer, exact/truncated stats |
| A5 | Deep dive: Iceberg metadata and scan planning | Snapshots, manifests, file metrics, Puffin blob types |
| A6 | Deep dive: ColumnIndex/OffsetIndex and row-range alignment | Structures and page-skipping algorithm verified against the Parquet specification |
| A7 | Deep dive: LakeIndex architecture and invariants | Advisor, maintenance, benchmark, safety rules |
| A8 | Backup Q&A 1: performance and layout | Macro-backed answers on sorting, page size, row groups, file size |
| A9 | Backup Q&A 2: method and correctness | Gates, accounting identity, why counts not wall-clock, local RustFS |
| A10 | References | Verified entries from `paper/refs.bib` (BibTeX) |

Every appendix frame also carries a `\note`. The appendix has no gate check requirement beyond
compiling and linking correctly; its glossary is excluded from first-use lint checks.

## Source and verification notes

- Measured numbers are macros only: `paper/data/numbers.tex` (regenerated from committed CSV
  summaries). No hand-typed measured digits on slides or in notes.
- Technical statements about Parquet/Iceberg/Trino/Spark/Polaris trace to `paper/CLAIMS.md`
  rows, `paper/refs.bib` verified entries or official docs; slide-specific claims and analogies
  will be added to `paper/CLAIMS.md` (or a dedicated `presentation/CLAIMS.md` if the paper
  ledger should stay paper-only — decision recorded in S4).
- Analogies are labeled as analogies and include a "where it breaks" limit; the final list is
  recorded in the claims ledger.
