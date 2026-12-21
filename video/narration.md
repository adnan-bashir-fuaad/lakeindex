<!-- SPDX-FileCopyrightText: 2026 Adnan Bashir -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# LakeIndex explainer — narration

Spoken text is generated into audio with macOS `say` (Samantha, rate 140) by
`video/style.py`. Each `beat` marker is a separate audio clip whose measured duration sets the
scene timing. Target durations are updated with measured render durations after a build.
The `s6_pending` beat is used only when the single `RESULTS_PENDING` flag is true.

## Scene 1 — Hook (target 60 s)

Measured: 54.9 s video (52.75 s speech plus four beat tails; 480p15 preview).

<!-- beat:s1_shipments -->
Suppose we have a table of shipments, and we ask one narrow question. Which shipments left on June fifteenth, and what did they cost? It sounds like a small job, and engines answer questions like this all day.

<!-- beat:s1_matches -->
Only two rows match that date. In a perfect world, those two rows would be all the query needs to touch. Everything else is noise.

<!-- beat:s1_scan -->
But with no useful metadata, the engine has to read every row in the columns the query uses. Here, that means ship date and amount. All six rows are read, and only two are useful. That extra work grows with the size of the table, not with the size of the answer.

<!-- beat:s1_question -->
So the real question is: how much data does a query actually need to read? Can we use metadata to prove, before reading, that some data cannot matter? That is the idea behind LakeIndex, and it is the idea we will build in this video.

## Scene 2 — Parquet anatomy (target 90 s)

Measured: 76.9 s video (480p15 preview).

<!-- beat:s2_file -->
A Parquet file is not one flat block of rows. The writer cuts the table into row groups, and each row group holds one column chunk for every column. Within a column chunk, values are stored in smaller pieces called pages. That layout is what lets a reader avoid work.

<!-- beat:s2_pages -->
Now zoom into one row group. Here are its column chunks. The ship date chunk is divided into four pages. Each page has its own minimum and maximum value, and those two numbers describe every date stored in that page. No row needs to be read to learn them.

<!-- beat:s2_index -->
Parquet can record those bounds in a page index stored in the file footer. Our query asks for June fifteenth. The bounds prove that page three may contain a match, while the other pages cover different dates. Those pages cannot contain the answer, so they do not need to be read. This is how the page level prunes.

<!-- beat:s2_rule -->
The rule is conservative. A disjoint range is proof, so the reader may skip it. But a missing, null, or truncated bound is not proof, so that page must stay. False positives cost work; a false negative loses rows. The page index is useful, but it only works inside one file. Next, who chooses which files to open?

## Scene 3 — Iceberg metadata (target 90 s)

Measured: 76.3 s video (480p15 preview).

<!-- beat:s3_chain -->
Iceberg keeps a table's state as a chain of metadata. Table metadata points to a snapshot, an immutable record of the table at one moment. The snapshot points to a manifest list. The manifest list names the manifests, and each manifest records its data files, including per-column bounds and counts.

<!-- beat:s3_plan -->
Our query asks for one ship date. A query plan starts from the current snapshot and reads these metadata files. It compares the query with the bounds recorded for each file. If a file's range cannot contain the requested date, that file is skipped before it is ever opened.

<!-- beat:s3_files -->
Here, file B's range contains June fifteenth, so it may hold answers. File A ends before that date, and file C starts after it. Those two files cannot contribute, so the plan drops them. Only the surviving files need to be opened and read.

<!-- beat:s3_coarse -->
This is file-level pruning. It is cheap because planning reads small metadata rather than data. But a file is still a coarse unit, and the surviving file can contain many rows that do not match. To skip work inside a file, the plan needs the smaller levels we just saw: row groups and pages. How far can those levels take us?

## Scene 4 — The pruning funnel (target 90 s)

Measured: 84.8 s video (480p15 preview).

<!-- beat:s4_levels -->
A query plan does not jump straight to rows. It narrows the candidates level by level: first files, then row groups inside the surviving files, then pages inside the surviving row groups. Each level uses a different piece of metadata, and each level should reduce the amount of data that must be read.

<!-- beat:s4_toy -->
At the file level, Iceberg's manifest bounds eliminate whole files. Inside a file, Parquet's row-group statistics eliminate row groups. And at the finest level, the page index eliminates pages. Each step is conservative: if the bounds cannot rule a piece out, it stays. We only skip when the metadata proves the data cannot match.

<!-- beat:s4_sort -->
Sorting is what makes the last level effective. When rows are sorted by ship date, each page covers a narrow, separate range of dates. A query for June fifteenth touches one page, and the others can be skipped. When the data is unsorted, page ranges overlap: every page may contain June fifteenth, so no page can be ruled out.

<!-- beat:s4_cost -->
But the page index is not free. Its bytes live in the file footer and are read whenever the file is opened, even if nothing is skipped. When ranges overlap, the index adds cost without removing data. Sorting changes the geometry: narrow, disjoint ranges let the same index pay for itself by skipping most pages.

## Scene 5 — LakeIndex is index-first (target 125 s)

Measured: 102.6 s video (480p15 preview).

<!-- beat:s5_evidence -->
LakeIndex sits beside the table and gathers four kinds of evidence. Table state comes from Iceberg: the schema, the snapshot, and the live files. Physical layout comes from Parquet: row groups, pages, and their bounds. Observed workload comes from real queries: which columns they filter. And a fourth plane holds sidecar indexes: derived metadata that is not part of the table.

<!-- beat:s5_advisor -->
An advisor combines that evidence using an explainable cost model and policy thresholds. It contains no machine learning. Its default plan recommends sidecar indexes and writer or reader guidance. A layout rewrite is one possible action, and only when a policy explicitly enables it.

<!-- beat:s5_rewrite -->
The default path is not a rewrite. The plan is built against one snapshot, then an ingester reads new or changed files and writes immutable sidecars. Sidecars are keyed by table identity, file identity, field identity, and index version. They never become Iceberg table files.

<!-- beat:s5_verify -->
A lookup returns candidate files and row ranges, not rows. It also says how much coverage it has and whether anything fell back to a normal scan. A missing sidecar, an unknown snapshot, or a truncated answer is not proof that data cannot match. The safe response is to scan normally.

<!-- beat:s5_cli -->
The command line follows the same order. Index build creates sidecars for new files and skips unchanged ones on a rerun. Index lookup asks the planner for candidates. Index serve exposes the lookup over HTTP. A rewrite remains a separate manual command behind a policy gate.

## Scene 6 — A lookup is a hint (target 80 s)

Measured: 67.1 s video (480p15 preview).

<!-- beat:s6_lookup_request -->
A lookup request names a table, a snapshot, and a predicate. The planner consults the sidecar registry and returns candidate files and row ranges. That is advice about where to read, not an answer to the query.

<!-- beat:s6_lookup_contract -->
The response carries three safety fields. Coverage says which requested fields have usable indexes. Fallback says that the normal scan must cover the rest. Truncated says the candidate list hit a bound, so it is only a prefix and cannot be treated as complete.

<!-- beat:s6_lookup_adapter -->
A reference adapter consumes the protocol. It reads snapshot membership from the catalog, scans only candidate ranges, and compares the row count and a hash with a full scan. It falls back to a full scan on a truncated result, an unknown path, or a delete file. It verifies the protocol; it is not a Trino plugin or DuckDB extension.

<!-- beat:s6_lookup_limit -->
This is the boundary of the claim. There is no stock-engine integration yet. A byte reduction in the adapter is not a query-latency promise. The page-index measurements remain the engine-level evidence.

## Scene 7 — Evaluation (target 100 s)

Measured: 86.7 s video (480p15 preview).

<!-- beat:s6_gate -->
How do we know whether page-level pruning helps? First, we count what the engine actually reads: bytes, pages, and read calls, as the plan moves from files, to row groups, to pages. Second, we do not treat a laptop stopwatch as the main evidence. The object store is local and has no network latency, and read calls are not HTTP requests. Third, correctness comes first: every query result must match a full scan before we compare performance.

<!-- beat:s6_result -->
Now the measured example on screen. On one sorted sample table, a point query reads fewer bytes and one page instead of many at page-level planning. Rows decoded fall sharply, and the result is equal to the full scan.

<!-- beat:s6_cost -->
The page index is not free. It is a small fraction of data bytes, but those bytes are read whenever the file is opened. For the wider query on screen, bytes go up with page-level planning, because the index cost outweighs what it skips.

<!-- beat:s6_limits -->
And if the data is unsorted, the page ranges overlap, so the page index may save nothing. These are results from a local, controlled benchmark, not a promise for every table. The pattern is conditional: sorting creates the separate page ranges that let the index pay off. The right question is not whether page indexes are good in general, but when their cost is smaller than the data they skip.

<!-- beat:s6_pending -->
Results are pending. No measured figures are shown until the data is final. What stays fixed is the method: count bytes, pages, and read calls, and require every result to match a full scan.

## Scene 8 — Takeaways (target 45 s)

Measured: 44.6 s video (480p15 preview).

<!-- beat:s7_points -->
Three ideas to keep. First, prune only where metadata can prove that data cannot match; uncertain bounds must keep the data. Second, sorting makes page ranges narrow and separate, so page pruning can pay off, but the index has a real cost. Third, derived sidecars can add a finer index without rewriting the table, but only with explicit coverage, a normal-scan fallback, and a consumer that actually uses them.

<!-- beat:s7_next -->
LakeIndex is a small layer built around those ideas, not a new database or file format. To go deeper, read the architecture document and the shared claims ledger in the repository. The ledger connects every measured number to the data that produced it.
