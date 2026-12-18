<!-- SPDX-FileCopyrightText: 2026 Adnan Bashir -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# LakeIndex explainer — storyboard

Audience: software engineers new to data engineering. Format: 16:9, 30 fps, dark background,
seven scenes, English narration embedded in the video and written in `narration.md`. Target total:
590 s (9:50). Narration is generated with built-in macOS voiceover; animation holds follow measured
audio durations. Every measured number appears only in scene 6 and is loaded from
`paper/data/numbers.tex`.

Running example: a toy shipments table filtered to one ship date. Structural sizes in scenes 1–4
are illustrative, marked "Toy example", and carry no measured numbers.

| # | Target | One-line message | What appears | Support |
|---|---|---|---|---|
| 1 | 60 s | A query for a few rows can make the engine read far more bytes than it needs. | A table grid, one date predicate, matching cells in "needed" colour, then the whole scanned region in "read" colour; the running example is introduced. | P11, P16; measured examples in #14–#17 |
| 2 | 90 s | Parquet is nested storage whose metadata bounds ever smaller pieces, down to pages. | One file opens into row groups, a column chunk into pages; min/max labels and the footer/page index are added; one page matches the predicate, the rest are skipped. | P1, P5, P6, P10 |
| 3 | 90 s | Iceberg metadata chains table to snapshot to files, letting planning skip files before opening them. | Table metadata, current snapshot, manifest list, manifests and data files with file-level bounds; a predicate excludes files until one survives. | P7, P8, P9; #8 |
| 4 | 90 s | Pruning works level by level; sorting makes page bounds disjoint, and the page index itself costs bytes. | Files → row groups → pages funnel; sorted and unsorted page-range bars against a query window; read/skip colours; index bytes added to the opened-file cost. | P6, P11, P13; #27 |
| 5 | 120 s | LakeIndex combines table state, physical layout and observed workload into an explainable plan, applies it pinned to a snapshot, then verifies it. | Three evidence panels → advisor (cost model + policy, no ML) → snapshot-pinned plan → rewrite → verify; a ribbon shows sync → workload ingest → plan --dry-run → apply --plan --confirm. | P17, P16, P8; ARCHITECTURE §3, §6 |
| 6 | 100 s | Counting bytes, pages and requests with a correctness gate shows real savings from sorting and page pruning, plus real costs and limits. | Baselines L1 files / L2 row groups / L3 pages; why-not-a-stopwatch and result-equivalence cards; three measured panels from `numbers.tex`: index ≈ 0.11 % of data bytes; sorted point query 36 → 1 pages, 6,806 → 5,172 B, rows 701,235 → 20,000; 10 % query rises 6,806 → 7,529 B; honest limits. `RESULTS_PENDING` swaps panels for a pending card. | P16; #3, #15–#17, #18, #29, #35 |
| 7 | 40 s | Prune at the narrowest correct level; sorting makes page bounds pay off, index bytes are real; safe optimization is planned, snapshot-pinned and verified. | Three takeaway cards and two "read next" pointers (`ARCHITECTURE.md`, `paper/CLAIMS.md`). | P11, P13, P17 |

Ledger IDs (`#`, `P`) refer to `paper/CLAIMS.md`. Scene 6 defaults to measured results because the
result macros are committed; setting the single `RESULTS_PENDING` flag shows the pending card and
no numbers.
