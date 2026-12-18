<!-- SPDX-FileCopyrightText: 2026 Adnan Bashir -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# LakeIndex explainer — narration

Spoken text is generated into audio with macOS `say` (Samantha, rate 140) by
`video/style.py`. Each `beat` marker is a separate audio clip whose measured duration sets the
scene timing. Target and measured durations are recorded per scene as scenes are built.
The `s6_pending` beat is used only when the single `RESULTS_PENDING` flag is true.
Measured total in measured-results mode: 554.9 s (9:15) across seven scenes.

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

## Scene 5 — LakeIndex architecture and workflow (target 120 s)

Measured: 107.7 s video (480p15 preview).

<!-- beat:s5_evidence -->
LakeIndex is a storage optimization layer. It sits beside the table and gathers three kinds of evidence. Table state comes from Iceberg: the schema, the current snapshot, and the live files. Physical layout comes from Parquet: row groups, pages, and their bounds. Observed workload comes from real queries: which columns and values they filter on.

<!-- beat:s5_advisor -->
An advisor combines that evidence using an explainable cost model and thresholds from a policy file. It contains no machine learning, and it has no hard-coded table names. The output is a plan, and every plan records the exact source snapshot it was based on. That snapshot is the contract for everything that follows.

<!-- beat:s5_rewrite -->
Nothing changes yet. Once a plan is approved, the rewrite runs as a normal Spark job. It reads the table at the planned state and writes new data files in the ordinary Iceberg and Parquet format. LakeIndex does not invent a file format, and it does not replace the catalog or the query engine.

<!-- beat:s5_verify -->
Before the change is accepted, LakeIndex verifies it. The table must still match the plan's snapshot, and the rewritten results must match the original query results. Files that any live snapshot may still reference are never removed. Partition rules and delete semantics are preserved, and cleanup is a separate decision.

<!-- beat:s5_cli -->
The command line follows the same flow. Sync reads the table state. Workload ingest records observed queries. Advisor plan produces a dry-run plan by default. Maintenance apply takes a named plan and an explicit confirmation. That separation is the point: measurement, advice, and change remain distinct steps, each one inspectable.

## Scene 6 — Evaluation (target 100 s)

Measured: 113.7 s video in measured-results mode (480p15 preview).

<!-- beat:s6_gate -->
How do we know whether page-level pruning helps? First, we count what the engine actually reads: bytes, pages, and read calls, as the plan moves from files, to row groups, to pages. Second, we do not treat a laptop stopwatch as the main evidence. The object store is local and has no network latency, and read calls are not HTTP requests. Third, correctness comes first: every query result must match a full scan before we compare performance.

<!-- beat:s6_result -->
Now the measured example. On one sorted sample table, a point query reads 6,806 bytes and 36 pages with file-level planning. With page-level planning, it reads 5,172 bytes and one page. That is 24.0 percent fewer bytes. Rows decoded fall from 701,235 to 20,000, and the result is equal to the full scan.

<!-- beat:s6_cost -->
The page index is not free. Across the writer study it is 0.107 to 0.112 percent of data bytes, roughly one tenth of one percent. But those bytes are read whenever the file is opened. A wider query over ten percent of dates reads 6,806 bytes with the file alone, and 7,529 bytes with page-level planning. Bytes go up, because the index cost outweighs what it skips.

<!-- beat:s6_limits -->
And if the data is unsorted, the page ranges overlap, so the page index may save nothing. These are results from a local, controlled benchmark, not a promise for every table. The pattern is conditional: sorting creates the separate page ranges that let the index pay off. The right question is not whether page indexes are good in general, but when their cost is smaller than the data they skip.

<!-- beat:s6_pending -->
Results are pending. No measured figures are shown until the data is final. What stays fixed is the method: count bytes, pages, and read calls, and require every result to match a full scan.

## Scene 7 — Takeaways (target 40 s)

Measured: 40.5 s video (480p15 preview).

<!-- beat:s7_points -->
Three ideas to keep. First, prune only where metadata can prove that data cannot match; uncertain bounds must keep the data. Second, sorting makes page ranges narrow and separate, so page pruning can pay off, but the index has a real cost. Third, change tables safely: plan against one snapshot, apply the rewrite, and verify the results.

<!-- beat:s7_next -->
LakeIndex is a small layer built around those ideas, not a new database or file format. To go deeper, read the architecture document and the claims ledger in the repository. The claims ledger connects every measured number to the data that produced it.
