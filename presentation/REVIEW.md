# Review and timing record — Gate S4 (Phase R-slides)

Contract: `presentation/BRIEF.md`. Deck: 56 main frames (title + Sections 1–8) + appendix
frames (3 glossary, 4 deep dives, 2 backup Q&A, references with `allowframebreaks`).

## Build and lint status (2026-12-17)

| Command | Result |
|---|---|
| `make slides` | exit 0; `presentation/slides.pdf`, 73 PDF pages (overlays) |
| `make slides-handout` | exit 0; `presentation/slides-handout.pdf`, 134 PDF pages |
| `make slides-short` | exit 0; `presentation/slides-short.pdf`, 41 PDF pages, 27 selected frames |
| `make slides-lint` | exit 0 (frame notes incl. appendix, glossary order, TODO/placeholder, Bengali-in-source checks) |
| `make slides-script` | exit 0; regenerates `presentation/talk-script.md` |

No overfull boxes and no undefined references/citations. One harmless underfull hbox remains
in the sorting slide diagram; PDF bookmark warnings from Beamer's `\translate` were silenced in
`deck.tex`. Figures shared with the paper are included from `paper/figures/`; the bibliography
is shared from `paper/refs.bib`.

## Rehearsal timing table

No live spoken rehearsal was run (timing below is derived from the per-slide speaker-note
budgets in `presentation/OUTLINE.md`, not a stopwatched rehearsal).

| Part | Frames | Target (min) | Notes-derived (min) |
|---|---|---|---|
| Title | 1 | 0.5 | 0.5 |
| Section 1 — The problem | 6 | 4.75 | 4.75 |
| Section 2 — Data engineering 101 | 8 | 8.25 | 8.25 |
| Section 3 — Files vs Iceberg | 8 | 7.25 | 7.25 |
| Section 4 — The pruning ladder | 8 | 7.75 | 7.75 |
| Section 5 — Question and approach | 7 | 6.75 | 6.75 |
| Section 6 — LakeIndex in plain words | 5 | 4.0 | 4.0 |
| Section 7 — Results | 9 | 7.75 | 7.75 |
| Section 8 — Takeaways | 4 | 2.5 | 2.5 |
| **Main deck total** | **56** | **49.5** (within 45–50 target) | **49.5** |

Short path: 27 selected frames (title + 26 content). The same per-slide notes sum to 27.0
minutes if delivered at the full-talk pace; for the ~20-minute slot the speaker should deliver
at about 0.74× that pace (~45 s/frame), which is feasible for a conference slot because the
short path drops the longer analogies and audience checks. This is a plan, not a timed
rehearsal.

## Reviewer-style critique: three slides most likely to confuse the audience

1. **Slide 33 — How page skipping works across columns.** The subtle point is that pruning
   happens in the predicate column's pages but other columns are skipped by *row range*, not by
   value. Mitigation already on the slide: the 3×3 page grid shows the live rows 3–4 and only
   page 2 read in the other columns; the speaker note gives the 2–5 counterexample. If the room
   looks lost, say: "find matching pages in one column, convert to row numbers, read only pages
   covering those rows in other columns."
2. **Slide 47 — RQ1c: correlated, multi-column, real data, scale.** Five dense rows covering
   correlated predicates, z-order, taxi sorted/unsorted and SF10 metadata-only; risk of losing
   the "same shape" takeaway. Mitigation: state the takeaway first ("same shape at scale, on
   real data, and for correlations"), then point only at the highlighted numbers; details are
   in the paper/claims ledger. Slow down on z-order: it clusters on several columns at once.
3. **Slide 19 — Catalog vs query engine, plus slide 28's compaction/rewrite/maintenance
   vocabulary.** Engineers may conflate catalog, engine and maintenance jobs. Mitigation:
   slide 19 splits roles explicitly (catalog = pointer + CAS; engine = plan + read) and slide 28
   defines compaction as an explicit maintenance rewrite job. If asked, compare to git: the
   catalog owns the ref swap, the engine reads files, and a rewrite is a job that creates a new
   snapshot.

## Three hardest audience questions (with answers)

1. **"Rows decoded fell 97.1% but bytes only 24% — which one matters?"**
   Both. Bytes drive network/storage bills and scan I/O; decoded rows drive CPU. On a
   CPU-bound scan the decode win is real even when net bytes are negative (for example at 10%
   and 50% selectivity). The paper's primary metrics are net bytes (L3 minus L1) and rows
   decoded, reported side by side; no single blended score is claimed.
2. **"Why does stock Trino page-prune on Spark-written files but not on its own files?"**
   Because the writer decides whether the page index exists. Trino 484's writer emitted no
   ColumnIndex/OffsetIndex on 0/80 sampled chunks, while Spark/Iceberg 1.12.0 emitted both on
   80/80 (0.107–0.112% of data-chunk bytes). Trino 484's Iceberg connector wires the column
   index into its Parquet reader, so it can prune files that contain the index; on Trino's own
   files there is no index to use, so sorting only changes file-level pruning.
3. **"Can I trust byte counts from a laptop measurement driver, and does this hold on S3?"**
   Trust comes from two gates on every scan: correctness (every level returns the full-scan row
   count) and accounting (bytes = footer + index + data, with L1 data bytes equal to
   footer-declared chunk sizes from an independent pass). Counters are deterministic and
   hardware-independent. What does not transfer directly is latency: local RustFS has no
   object-store latency, read calls are not HTTP requests, and the object-store latency model
   was not run (declared threat). Stock-Trino latency numbers are a secondary single-laptop
   signal.

## What was run / not run

- Run for the talk: `make slides`, `make slides-handout`, `make slides-short`,
  `make slides-lint`, `make slides-script`; paper experiments were not rerun (all slide numbers
  come from committed `paper/data/*.csv` via `sections` macros / `numbers.tex`; G4 is approved).
- Not run: live timed rehearsal; paper experiment re-execution; six-query TPC-H end-to-end,
  measurement driver latency repetitions, Hilbert clustering and object-store latency model (these remain
  declared limitations in the paper and threats slide 51).
- Slides depending on missing data: **none** (G4 approved 2026-12-16; all results exist).

## Claims and analogies

Every slide claim and analogy is mapped in `paper/CLAIMS.md` under "Presentation slides —
Phase R-slides": P1–P17 for sections 1–6, P18 for results/takeaways (existing paper claims
#1–#39 via macros), plus the analogy table with "where it breaks" limits. References are in
`paper/refs.bib` (all entries verified with URLs/dates).
