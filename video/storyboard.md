<!-- SPDX-FileCopyrightText: 2026 Adnan Bashir -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# LakeIndex explainer — storyboard

Audience: software engineers new to data engineering. Format: 16:9, 30 fps, dark background,
eight scenes, English narration embedded in the video and written in `narration.md`. Target total:
680 s (11:20); measured preview 594.1 s (9:54). Narration is generated with built-in macOS voiceover; animation holds follow
measured audio durations. Measured numbers appear from the generated files, never by hand:
page-index results in scene 7 come from `evidence/numbers.json`; the system scene describes the
contract and the reference adapter without claiming a stock-engine speedup.

Running example: a toy shipments table filtered to one ship date. Structural sizes in scenes 1–4
are illustrative, marked "Toy example", and carry no measured numbers.

| # | Target | One-line message | What appears | Support |
|---|---|---|---|---|
| 1 | 60 s | A query for a few rows can make the engine read far more bytes than it needs. | A table grid, one date predicate, matching cells in "needed" colour, then the whole scanned region in "read" colour; the running example is introduced. | P11, P16 |
| 2 | 90 s | Parquet is nested storage whose metadata bounds ever smaller pieces, down to pages. | One file opens into row groups, a column chunk into pages; min/max labels and the footer/page index are added; one page matches the predicate, the rest are skipped. | P1, P5, P6, P10 |
| 3 | 90 s | Iceberg metadata chains table to snapshot to files, letting planning skip files before opening them. | Table metadata, current snapshot, manifest list, manifests and data files with file-level bounds; a predicate excludes files until one survives. | P7, P8, P9 |
| 4 | 90 s | Pruning works level by level; sorting makes page bounds disjoint, and the page index itself costs bytes. | Files → row groups → pages funnel; sorted and unsorted page-range bars against a query window; read/skip colours; index bytes added to the opened-file cost. | P6, P11, P13 |
| 5 | 125 s | LakeIndex is index-first: four inputs feed an advisor, a plan builds derived sidecars, and a lookup returns candidates with a normal-scan fallback. | Four evidence cards (table state, layout, workload, sidecars) → advisor → plan → build sidecars → lookup → fallback; CLI ribbon `index build`, `index lookup`, `index serve`; a rewrite is only a policy-gated separate action. | `evidence/CLAIMS.md`, ARCHITECTURE §1–§4 |
| 6 | 80 s | A lookup is a hint with explicit coverage; a reference adapter verifies its result and fails closed. | Request → lookup → candidates → adapter → digest check; coverage/fallback/truncated cards; the fail-closed card; "not a Trino plugin" note. | `evidence/CLAIMS.md`, ARCHITECTURE §8–§9 |
| 7 | 100 s | Counting bytes, pages and requests with a correctness gate shows conditional page-index gains, real costs and limits. | Baselines L1 files / L2 row groups / L3 pages; why-not-a-stopwatch and result-equivalence cards; measured panels from generated JSON; honest limits. `RESULTS_PENDING` swaps panels for a pending card. | P16; paper results |
| 8 | 45 s | Prune only when metadata proves no match; layout and derived indexes have costs; use a conservative fallback and a real consumer. | Three takeaway cards and two "read next" pointers (`ARCHITECTURE.md`, `evidence/CLAIMS.md`). | P11, P13, system contract |

The shared claim matrix is `evidence/CLAIMS.md`; paper-specific ledger IDs refer to
`paper/CLAIMS.md`. Scene 7 defaults to measured results because the generated data is committed;
setting the single `RESULTS_PENDING` flag shows the pending card and no numbers.
