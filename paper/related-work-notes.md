# Related work notes, status quo, and gap statement (Gate G2, 2026-12-16)

Everything below was verified on 2026-12-16, except the Floe / FloeScan entry added
2026-12-19 from Floe blog posts, CMU Database Group event pages and a secondary writeup of the
FloeScan talk. Citations refer to `paper/refs.bib`; every entry carries
`note = {verified <url> <date>}`. Search engines were unreliable in the 2026-12-16 session
(echoed results or bot challenges), so verification used publisher PDFs (first pages read
directly), official documentation pages, the arXiv API, Maven Central jars, and GitHub raw
sources at the pinned release tags. Fetch summaries were not trusted when they conflicted with
a primary document; two contradictions were caught and resolved by reading the PDF directly
(see "Unverified / dropped leads").

## Related work (one paragraph per work)

**Lakehouse architecture — Armbrust et al., CIDR 2021 [armbrust2021lakehouse].** Argues for a
single open storage layer over object storage with ACID transactions and open columnar formats
(Parquet/ORC), so that BI, streaming and ML share one copy of data. It names auxiliary structures
(zone maps/file skipping, indexes, materialized views) among the mechanisms that let open formats
reach warehouse-grade performance. It does not measure or design page-level pruning on Iceberg
tables; the paper is architecture and vision, with a TPC-DS comparison, not a page-index study.

**Delta Lake — Armbrust et al., PVLDB 13(12), 2020 [armbrust2020delta].** Transaction log
(JSON + Parquet checkpoints) over cloud object stores giving serializable ACID, time travel and
schema enforcement; data skipping uses per-file column min/max statistics in the log, and
Z-ordering colocates related values in files to strengthen skipping. It prunes at file
granularity (transaction-log statistics), not at the Parquet page level, and is not about
Iceberg.

**Small Materialized Aggregates — Moerkotte, VLDB 1998 [moerkotte1998sma].** Proposes storing
small aggregate values for medium-sized buckets of tuples on the side, as a lightweight index
structure for data warehousing (TMA/zone-map-style coarse summaries). It is the intellectual
ancestor of range-summary pruning, but predates columnar file formats, Parquet page indexes and
Iceberg; it says nothing about page-level skipping within a Parquet file.

**Empirical evaluation of columnar storage formats — Zeng et al., PVLDB 17(2), 2023
[zeng2023columnar].** Deep dive and benchmark of Parquet and ORC internals (encodings, block
compression, metadata granularity, indexing/filtering) across workloads. It notes ORC's finer
metadata granularity as an advantage in selection pruning and discusses auxiliary data
structures, but evaluates format internals generally — not page-level ColumnIndex/OffsetIndex
pruning on Iceberg tables or its net cost.

**Extensible Data Skipping — Ta-Shma et al., 2020 [tashma2020extensible].** A framework for
user-defined skipping metadata and custom indexes (e.g. geospatial) integrated with Apache Spark;
reports 3.6x over queries rewritten to use Parquet min/max statistics. It is about custom
sidecar-style skipping metadata at file granularity, not the standard Parquet page index on
Iceberg tables.

**MLSkip — Stoian et al., AIDB 2026 workshop [stoian2026mlskip].** Uses existing Parquet
row-group min/max metadata (plus an optional bounded 2D convex-hull per row-group) to prune row
groups for expensive ML filter predicates. Row-group granularity, no page-level index, no
Iceberg.

**Spatial Parquet — Saeedan & Eldawy, 2022 [saeedan2022spatialparquet].** Extends the Parquet
format for geospatial data with a spatial type, an encoding and a compact index to skip
irrelevant file sections (shorter version at SIGSPATIAL '22). A format extension for geospatial
workloads; not a study of the standard ColumnIndex/OffsetIndex on Iceberg tables.

**Filtered vector search in a disaggregated lakehouse — Jain et al., 2026
[jain2026filteredvector].** Embeds a per-file IVF index in Parquet footers and composes it with
Iceberg partition pruning, zone-map and bitmap filtering for ANN search; requires file-level
locality on the filter column. Auxiliary per-file index for vector search, not column page-level
pruning with the standard Parquet page index.

**Floe / FloeScan — Floe (vendor talks and blog updates, 2026)
[floe-sql-db-cmu-event, floescan-cmu-talk, floescan-talk-notes, floe-dev-update-q2-2026].**
Floe is a commercial SQL query service for lakehouses with three named components: FloeSQL
(compute engine), Floecat (open-source catalog-of-catalogs over Iceberg and Delta Lake) and
Floescan, described in Floe's April 2026 CMU Database Group event abstract as "an indexing
service that enables fine-grained data skipping within Parquet files." The October 2026 CMU
talk by Thomas Kejser and its secondary writeup describe FloeScan as leaving Iceberg data
untouched and writing derived sidecar files to S3; an ingester polls Iceberg snapshots and
parses new Parquet files, and three sidecar kinds are described: index data mapping predicates
to row sets — "never pages" — via min/max trees for sorted columns, hash-bloom trees for
equality and inverted string indexes; "X-rays" mapping column and row ranges to byte offsets;
and statistics sidecars holding mergeable Apache DataSketches. Pages are grouped into roughly
256 KB chunks labelled with row ranges so predicates can be intersected at row level while
keeping object-store-sized reads. The writeup says index trees live in a lookup service's
memory, X-rays and transcoded data live on client NVMe, and lookups target sub-10 ms, with a
5-second eventual commit visibility target via FloeCat, immutable double-buffered trees and an
authority bitmap that makes not-yet-indexed files fall back to fetch-all-and-filter. Floe's Q2
2026 blog says FloeScan was running for point ("needle-in-haystack") queries and that a
DuckDB/DataFusion plugin will probably be open-sourced; the writeup reports a `LOAD floescan`
DuckDB extension, an experimental Trino connector and a planned open-source client API. For
this paper, FloeScan is vendor/talk material: no peer-reviewed paper, public specification or
source release was found on 2026-12-19, and details beyond the talk abstract come from a
secondary writeup rather than a primary document. It does not study or use the standard Parquet
page index, leaves data layout unchanged instead of rewriting, and its row-granular sidecar
indexes plus lookup service are engine-coupled; it neither measures net page-level pruning on
Iceberg nor gives evidence about stock readers. It therefore motivates the sidecar/index-registry
design discussion (RQ5) but does not answer the paper's question.

**Format specifications and clustering procedures.** The Iceberg table spec [iceberg-spec]
defines scan planning: manifests are pruned by partition summaries and column stats, and data
files by evaluating scan predicates against "the column bounds and counts of each tracked
file" — file granularity; the spec contains no page index or column index. The Puffin spec
[iceberg-puffin] documents two blob types (`apache-datasketches-theta-v1` for NDV sketches,
`deletion-vector-v1`) and states "The blobs can be of a type listed below"; it has no explicit
rule permitting arbitrary custom blob types and no requirement that readers ignore unknown
types (relevant to the RQ5 design note). The Parquet page index documentation
[parquet-pageindex] specifies ColumnIndex (per-page min/max with possible truncation) and
OffsetIndex, stored near the footer with location/length in ColumnChunk, read via binary search
for ordered columns and sequentially for unordered ones; "Readers that support ColumnIndex should
not also use page statistics". Iceberg's Spark `rewrite_data_files` supports `sort`, `zorder(...)`
and `hilbert(...)` sort orders [iceberg-spark-procedures].

## Status quo: engines, writers and indexing services (verified 2026-12-16; FloeScan row 2026-12-19)

| Component | What is verified | Source |
|---|---|---|
| Trino 484, shared Parquet properties | `parquet.use-column-index` (default `true`): "Skip reading Parquet pages by using Parquet column indices." Session property `parquet_use_column_index`; `parquet.use-bloom-filter` (default `true`); `parquet.ignore-statistics` (default `false`). Table is shared ("supported object storage connectors"); no per-connector column. | [trino-docs-parquet-484] |
| Trino 484, Iceberg connector, reads | The connector **wires the column index into its Parquet reader**: `IcebergPageSourceProvider` builds `ParquetReaderOptions` with `.withUseColumnIndex(isParquetUseColumnIndex(session))`, `.withBloomFilter(useParquetBloomFilter(session))`, `.withIgnoreStatistics(isParquetIgnoreStatistics(session))`. `parquet_use_column_index` is a visible session property in `IcebergSessionProperties`, default `parquetReaderConfig.isUseColumnIndex()` (server-default `true` per the shared property). The Iceberg connector docs page does **not** mention any column-index option. | [trino484src], [trino-docs-iceberg-484] |
| Amazon Athena, Iceberg, reads | Release note 2025-11-21: "Iceberg Parquet column indexing -- Athena now supports Parquet column indexing on Iceberg tables for precise data pruning during query execution. It leverages page-level min/max statistics to reduce the amount of data scanned ... particularly for queries with selective filter predicates on sorted columns." User guide: skips pages within row groups; default on for S3 Tables when column indexes are present; for other Iceberg tables controlled by table property `use_iceberg_parquet_column_index`. | [athena-release-notes-2025], [athena-docs-colindex] |
| DuckDB 2.0, Parquet, reads and writes | "DuckDB reads and writes the Parquet page index (ColumnIndex and OffsetIndex per column chunk)"; matching filters skip data pages; DuckDB "emits the page index so other engines can prune pages the same way". Also row-group zonemap pruning and the `file_row_group_number` virtual column. | [duckdb-parquet-overview] |
| Apache Iceberg Java 1.12.0, parquet reader (used by Spark/Iceberg) | No `ColumnIndex`/`OffsetIndex`/`PageIndex` references in the `iceberg-parquet` 1.12.0 jar or sources jar (local Maven Central artifact). Row-group filters only: `ParquetMetricsRowGroupFilter`, `ParquetDictionaryRowGroupFilter`, `ParquetBloomRowGroupFilter` constructed in `ReadConf.java`. | [iceberg-parquet-1120-src] |
| Delta Lake | Data skipping stats (per-column min/max) collected automatically on write and used at query time; `delta.dataSkippingNumIndexedCols`; Z-ordering colocates values to improve skipping. No page-level index documented. | [delta-docs-optimizations], [armbrust2020delta] |
| Apache Hudi | Metadata table column-stats index stores min/max, total values, null counts and size per tracked column across data files; partition stats; data skipping enabled by `hoodie.enable.data.skipping`; metadata table + column stats index required. File-level. | [hudi-docs-metadata] |
| FloeScan (Floe, vendor 2026) | Floe event abstract: Floescan is "an indexing service that enables fine-grained data skipping within Parquet files"; the FloeScan talk abstracts describe indexing cloud storage for Iceberg/Delta lakehouses (no page-index or Puffin/sidecar-format claim in the abstracts). Secondary writeup of the Oct 2026 talk: S3 sidecar index files at row (never page) granularity — min/max trees, hash-bloom trees, inverted string indexes, X-rays, DataSketches statistics — polled from new Iceberg snapshots, with lookup-service memory and client NVMe caches. No public spec, source, or peer-reviewed measurement found; vendor/talk claims only. | [floe-sql-db-cmu-event], [floescan-cmu-talk], [floescan-talk-notes], [floe-dev-update-q2-2026] |
| Writers (Trino 484 Parquet writer; Spark/Iceberg 1.12.0 on parquet-mr 1.18.2) | Emission of ColumnIndex/OffsetIndex is not documented by either project. parquet-mr 1.18.2 contains column-index builder (parquet-column: `ColumnIndexBuilder` etc.) and filter/validator classes (parquet-hadoop: `ColumnIndexFilterUtils`, `ColumnIndexValidator`); `ParquetProperties` exposes `DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH`. Whether real files produced by our stack carry page indexes is **pending the R3.5 writer study**. | local jar inspection 2026-12-16; R3.5 pending |

## Gap statement (one paragraph)

Parquet defines an optional page index (ColumnIndex/OffsetIndex near the footer)
[parquet-pageindex], and the Iceberg table format prunes at file granularity from manifest
column metrics [iceberg-spec]; the skipping literature studies metadata at or above file
granularity or custom sidecar indexes [moerkotte1998sma, armbrust2020delta, tashma2020extensible,
stoian2026mlskip, saeedan2022spatialparquet, jain2026filteredvector], and the columnar-format
evaluation studies format internals rather than Iceberg page pruning [zeng2023columnar].
Vendor/talk material on FloeScan (Floe, 2026) describes row-granular sidecar indexes consulted
by its own lookup service and clients, not the standard Parquet page index or a stock engine
[floescan-cmu-talk, floescan-talk-notes].
Page-level pruning itself is no longer absent from engines: DuckDB 2.0 reads and writes the
page index [duckdb-parquet-overview], Amazon Athena supports Parquet column indexing on Iceberg
tables since November 2025 [athena-docs-colindex, athena-release-notes-2025], and pinned Trino
484 wires the column index into its Iceberg connector reader [trino484src] — while Iceberg's own
Parquet reader (the one Spark/Iceberg uses) filters only at row-group level
[iceberg-parquet-1120-src]. What is **not** available is a verified, reproducible measurement
of how much additional data page-level pruning skips beyond Iceberg file-level plus Parquet
row-group pruning on Iceberg tables — as a function of physical layout (sorted/unsorted,
clustering), page/row-group/file sizing and predicate selectivity — together with its net cost
after the extra index bytes and requests, and of whether the writers in this stack emit page
indexes at all. The gap is therefore not "can engines use page indexes" but "when do page
indexes pay off on Iceberg, and what is the net benefit and the writer-side status quo".

## Discrepancies against the brief's assumptions (reported per working agreement)

1. **Trino Iceberg connector DOES use the column index (code level).** The brief assumed "stock
   Trino's Iceberg connector may not use page indexes (verify)". In pinned Trino 484 the Iceberg
   connector passes `withUseColumnIndex(isParquetUseColumnIndex(session))` into the Parquet
   reader; the session property is visible and defaults from `parquet.use-column-index`
   (documented default `true`). The connector docs page does not mention it (a documentation
   gap, not a missing feature). Whether files on our stack actually contain page indexes
   (writer emission) remains to be measured (R3.5) — that is now the sharper status-quo question.
2. **The "only supported by Delta Lake and Hive connectors" lead was NOT found in Trino 484
   docs.** The property is documented on the shared object-storage file-formats page without a
   per-connector column; the Iceberg, Delta Lake and Hive connector pages (HTML and raw
   `hive.md` at tag 484) do not mention `parquet.use-column-index`. Treat the lead as unverified
   or outdated; do not repeat it in the paper.
3. **The "Trino reader overview describing row-group pruning, data-page filtering and bloom
   filters" could not be located** among the 484 docs pages checked; the verified analogous
   statements are the property descriptions themselves (`parquet.use-column-index`,
   `parquet.use-bloom-filter`, `parquet.ignore-statistics`).
4. **DuckDB is ahead of the brief's expectation**: DuckDB 2.0 docs state it reads AND writes the
   Parquet page index [duckdb-parquet-overview].
5. **Athena announcement confirmed**: release-notes entry 2025-11-21 plus the user-guide section
   "Use Parquet column indexing" with the `use_iceberg_parquet_column_index` table property.

## Unverified / dropped leads (not cited)

- Sun et al., "Fine-grained partitioning for aggressive data skipping" (SIGMOD 2014): DBLP
  blocked and the Semantic Scholar API rate-limited in this session — not cited.
- The "Trino reader overview" page described in the brief: not located.
- FloeScan / FloeDB: no public source was found on 2026-12-16; public vendor blog, CMU talk
  and secondary-writeup material found 2026-12-19 is now recorded under Related work. No
  peer-reviewed paper, public specification or source code was found, and details beyond the
  talk abstract remain vendor/talk claims from a secondary writeup.
- Firebolt proprietary file format: no public specification found; only vendor blog posts
  [firebolt-blog-pruning, firebolt-blog-late-materialization].
- An earlier fetch summary claimed Moerkotte's paper at p357.pdf and Delta Lake with 7 authors;
  both were wrong and were corrected by reading the PDFs directly (p476.pdf, 21 authors).

## User-provided motivation note (2026-12-16)

The user stated the project began to understand "FloeScan" (a component of "FloeDB") and
FireboltDB's proprietary file format, and that their sources for both are Firebolt's YouTube
discussions and their blog posts (user notes, 2026-12-16). This is recorded as context only.
Publicly verifiable material: Firebolt blog posts describe tablet-level lower/upper-bound
sketches, clustering indexes and late materialization [firebolt-blog-pruning,
firebolt-blog-late-materialization] (no author/date shown on the pages; vendor claims, not
peer-reviewed). Related Work may cite these as vendor material without claiming to reproduce
Firebolt internals (ARCHITECTURE §6.6). FloeScan/FloeDB has since been documented from public
Floe vendor and CMU Database Group talk material (added 2026-12-19; see Related work) — Floe's
team is ex-Yellowbrick, not Firebolt. The Firebolt file format itself remains uncited until
verified.
