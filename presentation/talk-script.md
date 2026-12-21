# Talk script (English)

Generated from the Beamer speaker notes in `presentation/sections/` by
`scripts/slides-script.sh` (main deck, slides 1-56). Slides marked *(short path)*
form the ~20-minute `\ifshort` variant. Every measured number quoted in the talk
comes from the generated macros in `evidence/numbers.tex`; the appendix notes live
in `presentation/appendix/`.

## Slide 1 - When Do Page Indexes Help Apache Iceberg?

Welcome. The paper asks a narrow question about an Apache Iceberg table: when does the optional Parquet page index actually help? The paper version is five dense pages; this talk rebuilds the background from scratch for software engineers with no data-engineering background, then walks through the experiment and the honest answer. Everything measured on a slide comes from generated macros over the paper's CSVs; toy teaching examples are labeled as toy examples. Timing: 0.5 min.

## Slide 2 - The question, in one sentence *(short path)*

This is the whole talk in one slide. The question is narrow: on an Apache Iceberg table, when does an optional Parquet page index actually help? We will use one running example all the way through: a 12-row `orders` table and a date-range query. The table is toy data, not a measurement; every measured number later comes from the paper's generated macros. Define the four nouns now: data lake, page, page index, and the names Iceberg and Parquet. Likely question: "Why not just index like a database?" Short answer: a data lake is files in bulk storage, not rows in a B-tree; we will see what metadata sits on top. Timing: 1.0 min. Analogy to keep ready: a page index is like marking the first and last entry on each page of a notebook.

## Slide 3 - Why "read less data" is the whole game

Frame the economic and latency reason. In analytics, a query may touch millions of rows to return a small aggregate; the dominant cost is scanning bytes and decoding them. The diagram is a toy 12-row example, not a measurement. Analogy: per-MB API billing; where it breaks: decode CPU and correctness matter too. Likely question: "Why doesn't the storage system just find the matching rows?" Because object storage stores opaque files; finding rows needs metadata inside or around the file. Timing: 1.0 min.

## Slide 4 - Object storage in two minutes

Two minutes on object storage, because every later optimization is about avoiding byte ranges. An object is immutable; you read ranges or whole objects; you pay for bytes and requests; listing is not a cheap directory scan. The diagram shows a bucket with opaque files and one ranged GET. This is a toy diagram. Analogy: huge immutable key-value store; limit: object stores do offer metadata and consistency features, but not table semantics. Likely question: "Can't I just use a database?" We answer on the next slide. Timing: 0.75 min.

## Slide 5 - Database vs data lake: what is missing when data is just files

Name the three gaps that table formats like Iceberg fill: atomicity, schema evolution and statistics/planning. The point is not that databases are bad; it is that a data lake puts cheap, shared, open files first and then layers table behavior on top. The table is a plain comparison, not a measurement. Likely question: "Doesn't my cloud warehouse already do this?" Yes, a warehouse is a database; a lakehouse tries to add these guarantees over open files. Timing: 0.75 min.

## Slide 6 - Legend: how to read the diagrams

Give the audience a chance to anchor the visual language before the real diagrams. Blue always means Iceberg-level metadata; orange always means Parquet-level structures; green means kept or saved by pruning; red/vermillion means a cost; grey is neutral; hatching means skipped. Colour is paired with labels and patterns. Define pruning here: deciding from metadata that data cannot match, so it can be skipped. Likely question: "Why not just use red/green?" Because colourblind viewers must still read it, so labels and hatching carry the same information. Timing: 0.75 min.

## Slide 7 - Recap: Section 1

Close the first section with one sentence and point forward. We have not explained any file internals yet; the next section starts from a 12-row table and adds one layer at a time. Likely none at this pace; check faces. Timing: 0.5 min.

## Slide 8 - Where we are: Data engineering 101

Data engineering 101 starts with the workload shape. Most application engineers know the transactional side: a REST call or SQL update touches a few rows by key. Analytics asks the opposite question: scan many rows but usually only a few columns. The diagram is a toy comparison. Likely question: "Is analytics always big?" No; shape matters more than size. This is why the next slide is about how files are laid out. Timing: 1.0 min.

## Slide 9 - Row storage vs column storage *(short path)*

Show the same four toy rows in two physical layouts. On the left each row sits together; on the right all `order_id` values, all `order_date` values and all `amount` values sit in separate groups. Our report query needs `order_date` and `amount`, so column storage lets the reader touch those groups and ignore the rest. Analogy: complete forms vs grouped folders; limit: point updates and single-row fetches become harder. Likely question: "Why not use a column store for everything?" Answer: transactional updates suffer. Timing: 1.25 min.

## Slide 10 - Parquet from scratch, part 1: file -> row groups -> column chunks

Build the file from the top down. A file is not a flat pile of rows; it is split into row groups, and each row group splits each column into its own column chunk. For our toy `orders` table, row group 1 has three chunks: order_id, order_date, amount. That is the key to reading only some columns. The diagram uses toy block sizes. Likely question: "Who chooses row group size?" The writer does; we see later why it matters. Timing: 1.25 min.

## Slide 11 - Parquet from scratch, part 2: pages and the footer *(short path)*

Add the next layer. Column chunks are themselves split into pages: the small blocks of encoded values. At the end of the file sits the footer, which is the map: it says where each row group and column chunk is and carries summary information. The key sentence for the whole talk: a reader can look at the map before reading the data pages. Analogy: table of contents and back-of-book index; limit: reading the map costs a seek and bytes. Likely question: "Why the end of the file?" That is where the Parquet format stores the footer; a reader opens the end first. Timing: 1.25 min.

## Slide 12 - Compression and encoding in one slide

Keep this conceptual; no codec details needed. Encoding is value-level: dictionary encoding replaces repeated values with small ids; run-length encoding stores repeated runs. Compression is byte-level: zlib/zstd/snappy squeeze the encoded stream. The toy example shows four values becoming three dictionary references and then smaller bytes. This matters because pruning works on metadata, not by looking inside compressed data pages. Likely question: "If it is compressed, how can min/max values work?" The footer stores statistics separately from compressed data pages. Timing: 1.0 min.

## Slide 13 - Min/max statistics: the index at the back of the book *(short path)*

This is the payoff of the last three slides. Each chunk (row group or page) has a range: its smallest and largest value. A predicate is the query filter, here a date window. If the range and the window do not overlap, no row in that chunk can match, so the reader skips it. The toy pages show page 1 outside the window and pages 2 and 3 overlapping. Define selectivity as the fraction of rows a predicate keeps; the next slide shows 2 of 3 toy pages kept. Analogy: back-of-book index and bounding box; limit: missing/truncated/NULL/NaN stats never prune. Likely question: "What if the stats lie?" The format and our measurement driver treat exactness conservatively; more on that in Section 4. Timing: 1.25 min.

## Slide 14 - Recap: Section 2

One sentence recap: Parquet has layers, and the footer carries range metadata over those layers. Check understanding of the order: file → row groups → column chunks → pages, with the footer at the end. We have not talked about Iceberg yet; next section explains why plain files are not a table and how Iceberg adds the table layer. Timing: 0.5 min.

## Slide 15 - Check your understanding (Section 2)

Ask the room; reveal answers with the second overlay. Q1: two columns means two column chunks, not the other ten. Q2: the footer is the map plus statistics; read it before data pages. Q3: skip the page when exact bounds prove no overlap; if bounds are absent or uncertain, keep it. Likely confusion: "statistics" vs "metadata"; statistics are just the min/max values we use. Timing: 0.75 min.

## Slide 16 - Where we are: why files are not tables

Why not just have files? Because a table needs a consistent view, schema evolution and an authoritative list of live files. If you list a prefix to find files, you can catch a writer mid-commit, or see files from a failed write. The diagram lists three problems; these are explanatory, not measurements. Likely question: "Can't object-store versioning solve atomicity?" It versions one object, not a set of files or a schema. Timing: 0.75 min.

## Slide 17 - Iceberg adds a metadata layer (and snapshots ~ git commits) *(short path)*

Walk the tree from the top: table metadata points at the current snapshot; the snapshot points to a manifest list; the manifest list names manifests; manifests name the data files and carry their statistics. The snapshot is immutable, so readers can keep reading an old snapshot while a writer prepares a new one. The analogy to a git commit is useful: commit points to a tree, immutable, has a parent. Where it breaks: a data snapshot does not contain diffs; files are shared or added, not patched. Likely question: "How is the switch atomic?" The catalog swaps the current snapshot pointer in one compare-and-swap operation; next slides. Timing: 1.25 min.

## Slide 18 - Manifests: where the min/max statistics live

The manifest is the Iceberg-side list of data files, with per-column bounds and counts. For our toy orders table, file f1 has dates 01-01 to 01-02 and f2 has 01-03 to 01-06. The planner can compare the predicate to those bounds before opening the Parquet file. The diagram is a toy manifest. Manifest lists also summarize manifests, used for pruning whole manifests. Analogy: parcel manifest with range labels on boxes; limit: file bounds are coarse; a file can have a wide range even if only a few rows match. That motivates finer levels later. Likely question: "Where do counts matter?" Row counts and null counts help; the bound is the main filter. Timing: 1.0 min.

## Slide 19 - Catalog vs query engine: who does what

Separate the roles. The catalog is not where the data lives; it is the authority for "what is the current snapshot of table X?" and it serializes concurrent commits. The query engine asks the catalog for metadata, plans, reads files from object storage, and on write proposes a new snapshot; the catalog does compare-and-swap. In our stack the catalog is Polaris and the engines are Trino and Spark. The diagram is schematic, not measured. Likely question: "What if two writers commit at once?" One CAS succeeds; the other retries or fails safely. Timing: 1.0 min.

## Slide 20 - How a query is planned against Iceberg *(short path)*

Walk the five steps on the orders example. SQL is parsed; engine asks the catalog for the table's current snapshot; it reads the manifest list and manifests; it compares the predicate with each file's bounds; only survivors are opened. For our toy data, f1 with dates 01-01..01-02 is skipped, f2 is opened. This is the first rung of the pruning ladder we build in Section 4. Analogy: build system index; limit: real planning also uses partitions, sort orders and delete files. Likely question: "Does the catalog do the pruning?" No, the engine does; the catalog supplies metadata. Timing: 1.25 min.

## Slide 21 - Delete files in one slide

Why mention deletes in a talk about pruning? Because correctness of pruning depends on never dropping a data file whose rows might still be needed or still have deletes applied. Iceberg supports position deletes (row X in file Y) and equality deletes (rows matching a value). Scans apply them on read. The toy diagram shows one data file plus a delete marker producing rows 1,2,4. Analogy: tombstone log; limit: not physical removal, and equality deletes are value-based. Likely question: "Does page pruning have to consider deletes?" Yes: pruning must never skip rows that deletes don't remove, or data that deletes remove incorrectly; the measurement driver preserves Iceberg semantics. Timing: 0.75 min.

## Slide 22 - Recap: Section 3

Recap the tree and roles: snapshots are immutable, manifests carry per-file stats, the catalog serializes commits, engines plan and read. Next section makes the pruning ladder explicit and shows why sorting changes page ranges. Timing: 0.5 min.

## Slide 23 - Check your understanding (Section 3)

Check the three big ideas of section 3. Q1 snapshot vs manifest: snapshot = immutable state pointer, manifest = list of files with bounds. Q2 catalog CAS: serializes commits. Q3 deletes are applied on read, so they are part of correctness. Likely confusion: calling the catalog the "database" — it stores pointers, not the data itself. Timing: 0.75 min.

## Slide 24 - Where we are: the pruning ladder *(short path)*

This is the central teaching idea of the talk. A query starts with the whole table and narrows: files are filtered by Iceberg manifests (L1), row groups by Parquet footer statistics (L2), pages by the page index (L3), and finally rows are decoded by the reader. Each level has a different owner and a different metadata source; slide annotations show them. The schematic is structure only, not a measurement. Likely question: "Why not go straight to rows?" Metadata only exists at these granularities, and finer metadata costs bytes to store and read. Timing: 1.0 min.

## Slide 25 - Pruning step by step: files, then row groups *(short path)*

Animate in two steps. Step 1: the manifest bounds skip file f1 because its dates are 01-01..01-02, outside the window; f2 survives. Step 2: inside f2, footer statistics describe row group A (01-03 only) and B (01-04..01-06); A is skipped, B survives. This is the L1/L2 part of the funnel and both use min/max stats we already know. The toy values are invented to show the mechanism. Likely question: "Why didn't f1 have a row group skip?" L1 already proved it irrelevant, so there is no reason to open it. Timing: 1.25 min.

## Slide 26 - Pruning step by step: pages *(short path)*

Step 3: the page index knows page 1 has 01-04 only, page 2 has 01-05 only, page 3 has 01-06 only, so pages 1 and 2 intersect the window and page 3 can be skipped. The reader implementing L3 in our measurement driver is parquet-mr's ColumnIndexFilter; the paper's L3 uses the real library implementation. Note the cost side already visible: reading the page index itself costs bytes, and files without it cannot prune pages. Toy data. Likely question: "What if a page has mixed dates?" Then its range spans the mixed values and it may be kept; sorting is what makes ranges narrow. Timing: 1.25 min.

## Slide 27 - Why sorting changes everything *(short path)*

Left panel: all four pages have wide overlapping ranges, so no page can be skipped for the window. Right panel: after sorting by order_date, ranges are narrow and monotone; only pages 3 and 4 intersect the window (00-04..00-05) while pages 1 and 2 can be skipped (the drawing shows conceptual ranges). This is why sorting is the dominant layout factor in the results. Analogy: sorted shelf; limit: sorting is not free and has to be maintained. Likely question: "Does sorting help every query?" It helps predicates on the sort column or correlated columns; an unrelated column may still be wide. Timing: 1.25 min.

## Slide 28 - The small-files problem and file size

Tie layout to operations. Object storage charges per request and each Parquet file needs a footer read; thousands of tiny files mean thousands of extra opens and fewer useful ranges. Compaction/rewrite reads old files and writes new larger ones; it is maintenance. Our benchmark's rewrite changes file layout and sort order. Analogy: LSM-tree compaction; limit: this is an explicit table job. Likely question: "How big should files be?" Trade-off: bigger files improve file-level pruning but make page-level work more important; the paper tests several sizes. Timing: 0.75 min.

## Slide 29 - False positives are fine; false negatives are bugs *(short path)*

Make correctness feel like an engineering invariant. False positives waste work; false negatives lose rows. The flow: only exact, present statistics that prove disjointness can skip; missing/truncated/null/NaN cases keep. NULL and NaN never satisfy a comparison. This mirrors cache invalidation/Bloom filters where false positives cost work; the limit is that no false negatives are tolerated at all. Likely question: "What does truncated mean?" Parquet writers may store a shortened string bound; if the bound is not an exact upper/lower bound, our evaluator refuses to prune. Timing: 1.0 min.

## Slide 30 - Recap: Section 4

Recap the ladder and the two key ideas: each level uses metadata to skip; sorting is what makes page ranges narrow enough to matter. Next section explains the page index itself and our measurement approach. Timing: 0.5 min.

## Slide 31 - Check your understanding (Section 4)

Quiz answers. Q1 map levels to metadata. Q2 sorting narrows ranges. Q3 false negative = wrong result. Ask the room before revealing; likely someone asks how the measurement driver enforces this, which is exactly the gate we show next. Timing: 0.75 min.

## Slide 32 - Where we are: the page-level index *(short path)*

Explain the two structures in plain words. ColumnIndex is the per-page bounds: for each page, minimum and maximum values, plus null-page flags and optional null counts. OffsetIndex is the map to the page bytes: offset, compressed page size, first row index. The toy diagram shows three pages with ranges, a ColumnIndex row and an OffsetIndex description. Note the format rule: ColumnIndex requires OffsetIndex; OffsetIndex may exist alone. Likely question: "Where are they stored?" Near the footer, separate from the row group; location/length are recorded in the ColumnChunk metadata. Timing: 1.25 min.

## Slide 33 - How page skipping works across columns *(short path)*

The subtle point of page skipping: pruning happens in the predicate column, but a row is spread across columns. A matching page in order_date gives a row range (for toy rows 3-4). The OffsetIndex of the other columns maps those row numbers to pages; only pages whose first-row range overlaps are read. The Parquet docs explicitly say rows skipped in one column must be skipped in the others, and OffsetIndexes for a row group are stored together. The diagram is toy data, shaped to show alignment. Likely question: "What if a page in another column spans rows 2-5?" Then it overlaps rows 3-4 and is read; alignment is by row range, not by value. Timing: 1.25 min.

## Slide 34 - What page pruning saves and what it costs *(short path)*

This slide sets up RQ3. Page pruning is not free: reading the ColumnIndex and OffsetIndex costs bytes, Thrift decoding costs CPU, reads can become smaller and more numerous, and the index is fetched for every opened file whether or not it prunes. So the right metric is net bytes (L3 total vs L1 total) and rows decoded. The toy scale tells the audience to expect a trade-off, not a free win. Likely question: "How big is the index really?" We measure it next on the status-quo slide and in results. Timing: 1.0 min.

## Slide 35 - The verified status quo: writers and readers *(short path)*

This is the verified status quo; every cell traces to a source in the paper's claims ledger. Measured on our stack: Trino 484 wrote no ColumnIndex/OffsetIndex on any of 80 sampled chunks; Spark/Iceberg 1.12.0 wrote both on all 80 sampled chunks, costing 0.107-0.112% of data-chunk bytes. For readers: Trino 484's Iceberg connector wires the column index in; Iceberg's own reader (used by Spark/Iceberg) only filters row groups; DuckDB 2.0 reads and writes it; Athena supports column indexing on Iceberg tables. Likely question: "Is Trino's connector option documented?" The paper verified it from pinned Trino 484 source; the connector docs page does not mention the option. Timing: 1.0 min.

## Slide 36 - Research questions in plain words

State the research questions in the audience's terms. RQ1: beyond the typical Iceberg baseline of file plus row-group pruning, what does L3 add? RQ2: dependence on layouts, physical tuning and selectivity. RQ3: cost side and net benefit. RQ4: what stock engines and writers actually do. RQ5 is a design discussion, not a claim: Puffin has two documented blob types and no custom-type rule, so we do not claim an engine consumes a sidecar. Likely question: "Why not just tune page size?" That is RQ2; results later show smaller page limits cost more index bytes than they save on SF1. Timing: 0.75 min.

## Slide 37 - How we measured: a profiler for I/O *(short path)*

The measurement driver is a profiler for I/O. It uses the real Iceberg Java TableScan to plan files at L1, then a parquet-mr reader with options toggled for L2 and L3; L3 delegates to parquet-mr's own ColumnIndexFilter. An instrumented stream counts bytes fetched and read calls; counters record pages and rows decoded. Two gates on every run: correctness (every level equals the full-scan row count) and accounting (bytes partition into footer + index + data, and L1 data bytes equal footer-declared chunk sizes from an independent uncounted pass). Why counts, not wall clock: a fanless laptop has thermal noise and local object storage has no latency; hardware-independent counters are the primary evidence. Likely question: "Can the measurement driver cheat on correctness?" It evaluates predicates itself and runs the full scan as L0 baseline, plus cross-checks Trino counts. Timing: 1.0 min.

## Slide 38 - Recap: Section 5

Recap: ColumnIndex and OffsetIndex; cross-column row ranges; net benefit; the verified status quo; the measurement driver and gates. Next section briefly explains what LakeIndex is as an engineering system, then we show the measured results. Timing: 0.5 min.

## Slide 39 - Where we are: what LakeIndex is

Section 6 describes the current system. It is index-first: Iceberg metadata, Parquet layout, workload and a derived sidecar plane. Sidecars are immutable and rebuildable, keyed by table UUID, file identity, field ID, index type and builder version. They are never table state. The default path is a lookup. A layout rewrite is a separate manual tool under policy opt-in. Likely question: "Did the paper's page-index study change?" No; that study motivates why an in-file index is conditional and why a derived layer is useful. Timing: 1.0 min.

## Slide 40 - The advisor: recommend an index before a rewrite

The advisor is deterministic and explainable; it reads Iceberg state, Parquet layout and observed workload. Policy supplies thresholds and budgets. By default it recommends sidecar indexes and writer/reader guidance, and can legitimately say no action. Layout rewrites require policy opt-in and manual execution. Toy diagram. Likely question: "Why no ML?" The domain is constrained and a plan should be reviewable. Timing: 0.75 min.

## Slide 41 - A lookup is a candidate set, not an answer

Walk the contract: a lookup is a conservative superset with coverage, fallback and truncation. A missing, stale or incompatible artifact is not proof that data cannot match. An unindexed field marks the answer incomplete. A truncated result is a prefix and the consumer must fall back. Unknown snapshots are not empty. Branch and tag membership can be resolved read-only from the catalog. Delete semantics remain the reader's job. Likely question: "What if the sidecar is wrong?" It cannot be more authoritative than its coverage; outside coverage we scan normally. Timing: 1.0 min.

## Slide 42 - The reference adapter closes the loop

The adapter is a first-party reference consumer. It gets snapshot membership and file IO from the catalog, scans candidate files and row ranges, evaluates the predicate, and checks row count and SHA-256 digest against a full scan. It fails closed on truncation, unknown paths and delete files. It is a protocol test and a way to measure the mechanism, not an engine integration. No stock Trino or Spark speedup is claimed. Likely question: "Can Trino use this today?" Not without an adapter. The stock-engine evidence in this talk is the page-index study. Timing: 1.0 min.

## Slide 43 - Rewrites remain, but behind a policy gate

This frame keeps the engineering invariants but changes the default. A rewrite is no longer the product's output; it is a manual maintenance action, recommended only when a policy sets recommend_rewrites or limited_rewrites. The plan is still snapshot-bound, verified before commit, and never removes files that live references need. Compare to compare-and-swap and referential integrity. Likely question: "Why keep rewrites at all?" Layout still matters for stock readers; if the measurement shows sorting helps and the policy allows it, a manual rewrite is an available tool. Timing: 0.75 min.

## Slide 44 - Recap: Section 6

One-sentence recap: derived indexes, conservative lookup, normal-scan fallback, optional policy-gated rewrite. The next section gives the measured page-index results and then the system checks. Timing: 0.25 min.

## Slide 45 - Where we are: what we measured *(short path)*

Set the stage for the results. SF1 is the synthetic TPC-H lineitem table written by Trino with no page indexes; SF10 is ten times larger and analyzed at metadata granularity only; NYC TLC Yellow Taxi is real, skewed data with roughly ordered ingestion. Layouts include unsorted, sorted by the predicate column, smaller page limits, larger row groups, larger target files and z-order; predicates cover point, range selectivities, a correlated column and a two-column conjunction. Every number we show comes from generated macros over the committed CSV summaries; the two gates (correctness and accounting) are green on every sweep row. Likely question: "Why these datasets?" They cover synthetic at two scales and one real workload; threats slide lists what is missing. Timing: 0.75 min.

## Slide 46 - RQ1a: a point lookup on sorted SF1 *(short path)*

The cleanest example: a point lookup on a sorted SF1 table. L1 file planning selects one file; L2 keeps its row group; the page index keeps one of the pages. That cuts rows decoded by most of the work and bytes by about a quarter, while paying a small number of index bytes shown on the slide. The funnel is the paper's measured figure, not a toy. Likely question: "Why only the byte saving shown when rows fall by far more?" Because the sorted date column is tiny and highly compressed; the dominant win is decoded rows/pages, not bytes. Timing: 1.0 min.

## Slide 47 - RQ1b: selectivity decides the sign of the bytes *(short path)*

The chart plots bytes fetched at L1 and L3 against selectivity on a log-log scale. At selective ranges the dashed L3 line sits below L1; the lines cross around low single-digit percent, and at ten and fifty percent L3 is above L1, meaning the index costs more bytes than it saves. Yet rows decoded still fall at those selectivities, which matters for CPU-bound scans. This is the cost side we warned about on slide 34: report net, not gross. Likely question: "Is the crossing universal?" Only measured here on SF1 sorted; taxi stays byte-positive at higher selectivities because its data and distributions differ. Timing: 1.0 min.

## Slide 48 - RQ1c: correlated, multi-column, real data, scale

Correlated columns behave almost like the sort key: a receipt-date window on a table sorted by ship date saves a large fraction of bytes because receipt dates track ship dates. For a two-column conjunction, sorting on ship date alone leaves the discount column wide, so z-order clustering pays off; notice it is z-order that makes the conjunction small. On real NYC taxi data, sorting by pickup minute cuts bytes and rows sharply; even the unsorted taxi table (Spark-written, so page indexes present) prunes because ingestion is roughly time-ordered. SF10 at ten times the rows shows the same metadata-only shape. Toy? No, these are measured macros. Likely question: "Can I rely on implicit time order?" It helps, but explicit sorting gives a much lower L1 baseline. Timing: 1.0 min.

## Slide 49 - RQ2: dependence on physical tuning *(short path)*

RQ2 asks how physical tuning changes the picture. Shrinking page-row limits makes pages finer but the index bytes grow faster than the data bytes saved on SF1-sized files, so total L3 bytes get worse. Larger row groups let L2 row-group pruning capture much of the gain before the page index is consulted. Larger target files weaken file-level pruning and shift work to L3, which recovers much of it. Sorting is the dominant layout factor, as the previous slide showed. The parameters 5,000/2,000 page-row limits and 4/128 MiB sizes are experimental configuration values, not measured outputs; all numbers in the table are macros. Likely question: "Should I shrink pages to fit my workload?" Not on this evidence at SF1 scale; keep default page geometry unless your data justifies measuring otherwise. Timing: 1.0 min.

## Slide 50 - RQ3: cost and net benefit *(short path)*

RQ3 is the cost side. Measured index footprint is small per file but it is paid on every opened file whether or not pruning happens, so the right metric is net bytes L3 minus L1. It is positive for selective or correlated predicates and negative at ten percent or higher selectivity on SF1 and for uncorrelated columns; for l_discount the index adds bytes with zero data saved. But rows decoded still fall at high selectivity, so CPU-bound scans may still benefit even when bytes do not. Likely question: "How did you know index size?" Writer study: we sampled files written by Trino and Spark/Iceberg and parsed ColumnIndex/OffsetIndex bytes. Timing: 0.75 min.

## Slide 51 - RQ4: status quo and stock-Trino check *(short path)*

The status quo has two halves. Writers: Trino 484 emitted no page index on any sampled chunk; Spark/Iceberg 1.12.0 emitted both structures on every sampled chunk, at a small fraction of data bytes. Readers: Trino 484's Iceberg connector wires the column index; Iceberg's own reader (used by Spark/Iceberg) only filters row groups; DuckDB and Athena also support page/column indexing. End to end on stock Trino, the sorted Spark-written table serves the point query from far fewer bytes and rows and at a lower median latency than the unsorted Trino-written table; the explanation is the writer gap. Timing is one laptop, warm-up plus five alternating repetitions; see threats. Likely question: "Is sorting or the page index doing the work in Trino?" On Trino-written files there is no page index, so sorting changes file pruning; on Spark files Trino also page-prunes. Timing: 1.0 min.

## Slide 52 - Beyond the file: the reference adapter *(short path)*

These are product outcomes, separate from the page-index study. The reference adapter consumes the lookup protocol and scans only candidate ranges. Compare it with its own full scan, not with Trino. Bytes and decoded rows fall on all four tables; the wide fixture is slower despite fewer bytes, because fixed lookup work dominates. This is why bytes are not a latency claim and why no stock-engine speedup is asserted. Timing: 1.0 min.

## Slide 53 - Build cost, fallbacks and the limits of the evidence *(short path)*

Present the costs and the correctness boundary, not just reductions. Builds consume space and time; unchanged reruns skip files. Every tested real-dataset layout passed its gates, but the contract is what matters: a missing sidecar or truncated result falls back. Network RTT is not measured; be explicit about modeled versus measured. No Trino, DuckDB or Velox adapter exists. Timing: 0.75 min.

## Slide 54 - Threats to validity and what we did not test

Read the limitations plainly; they are in the paper too. Local object storage has no network latency, so bytes and rows are the primary evidence; latency was measured only as a secondary signal with stock Trino. Read calls are stream calls, not HTTP requests; Thrift parsing cost is not modelled. SF1/SF10 are synthetic; taxi is real but its license wording is not explicit. We did not run the six-query TPC-H end-to-end suite, measurement driver latency repetitions, Hilbert clustering, or an object-store latency model. Full SQL joins and aggregations are out of scope; the measurement driver evaluates single-table predicates. Likely question: "Will these numbers hold on S3?" Byte and row ratios depend on file layout and stats we control; latency will add network costs we did not measure; we say so. Timing: 0.75 min.

## Slide 55 - Recap: Section 7 — the honest answer *(short path)*

Give the honest one-sentence answer and the boundary. The strongest and most reliable effect is fewer rows decoded and pages touched; byte savings are real but conditional; and the first practical obstacle is writer support, because a page index that was never written cannot be used. Likely question: "So should I use page indexes?" Yes, emit and use them, but expect the byte bill to go negative on high-selectivity or uncorrelated filters. Timing: 0.5 min.

## Slide 56 - Where we are: rules of thumb for engineers *(short path)*

Turn the results into Monday actions. On the writer side, emit ColumnIndex/OffsetIndex by default and sort columns that are filtered often; keep default page geometry unless you have evidence to shrink pages. On the reader side, use the page index when the format provides it, and remember that the client or engine must actually wire it in. Do not expect byte wins at high selectivity, on uncorrelated columns, or when the file carries no page index; the index itself costs bytes on every opened file. But rows decoded collapse even when bytes do not, which matters for CPU-bound scans. Likely question: "What is the single highest leverage change?" Writer support: Trino currently writes no page index, so its own files cannot benefit. Timing: 1.0 min.

## Slide 57 - What is still open, and what we would do next

Be explicit about what remains. The derived layer exists and a reference adapter consumes it, but no stock engine does. Object-store network latency is not measured, and production-scale evidence is missing. Writer and reader support still decides the in-file page-index baseline. The next experiments follow those gaps. Likely question: "Can Trino use the sidecars?" Not yet: that needs an in-engine adapter, which is deliberately not claimed. Timing: 0.5 min.

## Slide 58 - Recap: Section 8

Close the loop: the technical result is conditional; the engineering punchline is concrete and actionable. If the audience remembers one thing, it should be the boundary: selective/correlated/sorted/present versus high-selectivity/uncorrelated/absent. Timing: 0.5 min.

## Slide 59 - Thank you, contact, reproducibility

Thank the audience and give the honest pointers. Everything in the talk comes from the paper, the generated numbers and the reproduction package. The artifact URL is not live at draft time, so the current pointers are the repository, paper/REPRODUCE.md and the make targets. Contact is the author email. Likely question: "Can I reproduce this on my laptop?" The reproduction package lists commands, runtimes and disk use; some experiments need the local infrastructure up and seeded. Timing: 0.5 min.

