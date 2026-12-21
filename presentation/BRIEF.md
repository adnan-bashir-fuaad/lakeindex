# PRESENTATION_PROMPT.md — long, explanatory talk for software engineers (no data-engineering background)

How to use: start Claude Code in the LakeIndex repo root (CLAUDE.md, ARCHITECTURE.md, PLAN.md, `paper/` present), use plan
mode, and paste everything below the line. The prompt saves itself as `presentation/BRIEF.md`; to resume later say:
"Read presentation/BRIEF.md and PLAN.md Phase R-slides, then continue from the first unchecked item."

---

# TASK: build a long, explanatory presentation for software engineers

Build the talk for my LakeIndex research work in `presentation/` (Beamer, built with Tectonic). The audience is
**software engineers who know programming, APIs, databases-as-a-user and git, but know almost nothing about data engineering**:
no Parquet, no Iceberg, no columnar storage, no data lakes. The paper in `paper/` is short and dense; the **slides must be long
and explanatory** — they teach the background from scratch, then explain the idea, then the results. Today is mid-December 2026.
My machine is a MacBook Air M5 (24 GB).

First actions:
1. Save this brief verbatim to `presentation/BRIEF.md`.
2. Read CLAUDE.md, PLAN.md, `paper/BRIEF.md`, and whatever exists in `paper/` (sections, `data/`, `CLAIMS.md`, `refs.bib`).
3. Add **Phase R-slides** to PLAN.md (checkboxes, low-risk work first, `Verify:` lines, gates S1–S4 below) and add
   `make slides`, `make slides-handout`, `make slides-lint` to CLAUDE.md. Do this in plan mode and show me the plan first.

## 0. Rules

- **No fabrication.** Every measured number on a slide comes from `paper/data/` (use `evidence/numbers.tex` macros).
  If results do not exist yet, the slide is a clearly marked placeholder ("RESULTS — to be filled after paper gate G4").
  Toy examples used for teaching (a 12-row table, made-up page ranges) are allowed but must be labeled **"Toy example — not a measurement"**.
- **Facts are verified.** Technical statements about Iceberg, Parquet, Trino, Spark and cloud storage must trace to the paper's
  verified references or to official docs; add them to the claims ledger (`paper/CLAIMS.md`, or `presentation/CLAIMS.md` if the paper's
  ledger is not present). Mark every analogy as an analogy and say where it breaks down, and verify
  each analogy is technically accurate before using it (for example: Iceberg snapshot ≈ git commit; catalog commit ≈ compare-and-swap on a
  pointer; compaction ≈ LSM-tree compaction; min/max statistics ≈ the table of contents that tells you which chapters to skip).
- **No unexplained jargon.** Each term is defined once, in plain words, before its first use, with a software-engineering
  analogy where one exists, and listed in a glossary slide.
- **Honest results.** If the paper's outcome is modest or negative, the talk says so plainly. Do not oversell.
- Do not add numbers, claims or contributions that are not in the paper. Follow CLAUDE.md (no Python in the repo; figures are TikZ/pgfplots).

## 1. Audience and format

- Default: ~45–50 minute talk, **about 45–55 main slides plus an appendix**, 16:9. (If I state a different duration, scale by ~1 slide/minute
  and keep the section order.) A trimmed ~20-minute path is marked with a `\ifshort` flag so I can reuse the deck for a conference slot.
- **One idea per slide**, large readable type for a projector (no slide below a comfortable size; avoid dense paragraphs; prefer
  a short sentence + a diagram). Explanation can be longer than usual, but build it up with overlays (`\only`, `\onslide`, `\pause`-style
  reveals) so the audience follows step by step.
- **Speaker notes on every slide** (`\note`): the full explanation I would say aloud, any analogy, the likely audience question, and timing.
  `make slides-handout` builds a notes PDF and a handout version.
- Also produce `presentation/talk-script.md` (English, generated from the notes) and `presentation/talk-script.bn.md` (the same script in
  Bengali as plain Markdown, technical terms kept in English). Do **not** use Bengali inside the Beamer source (font risk under Tectonic).
- Accessibility: colorblind-safe palette, high contrast, consistent color coding (Iceberg-level things one color, Parquet-level things
  another, "pruned/skipped" a third) with a legend slide, no information carried by color alone.

## 2. Tooling (verify first)

Tectonic is installed; re-verify: `tectonic --version`, compile a minimal Beamer + TikZ + pgfplots document. Use BibTeX, no
shell-escape packages. `make slides` must build from a clean checkout. Share TikZ code with the paper through `paper/figures/`
or a common `presentation/figures/tikz-lib.tex` (colors, box styles, arrows) so diagrams look the same everywhere.
If the paper's figures are not ready yet, build the teaching diagrams here first and let the paper reuse them.
Default look: Beamer `Madrid` theme with the `dolphin` color theme, 16:9; keep theme, colors and an optional commented `\logo` line in one
file (`presentation/preamble/theme.tex`) so the look can be changed in one place.

## 3. Narrative — teach from the ground up

Use **one running example** throughout: a small `orders` table with a date column and an amount column, and a query
`WHERE order_date BETWEEN ... ` — introduced in Section 1 and re-used in every diagram so the audience always knows where they are.

**Section 1 — The problem, in plain words (~6 slides).** Why "read less data" is the whole game in analytics: cost and time. Object
storage in two minutes (a huge key-value store of immutable files; you pay for bytes and requests; no cheap random access). Database vs
data lake: what is missing when your data is just files. The question we ask, stated simply, as a teaser.

**Section 2 — Data engineering 101 (~9 slides).** Transactional vs analytical workloads. Row storage vs column storage (a table drawn
both ways; why analytics reads few columns of many rows). Parquet from scratch, built up one layer at a time: file → row groups → column
chunks → pages → footer. Compression/encoding in one slide. **Min/max statistics** as "the index at the back of a book" / "a bounding box
you check before opening the box". Recap slide + 3-question check-your-understanding slide.

**Section 3 — Why files are not tables, and what Iceberg adds (~9 slides).** The problems of raw files (no atomicity, no schema
evolution, listing is slow). Iceberg as a metadata layer: table metadata → snapshots (analogy: git commits, with the analogy's limits) →
manifest lists → manifests → data files; where min/max statistics live in manifests. What a *catalog* is (Polaris) and what a query engine is
(Trino, Spark) — who does what. How a query is planned against Iceberg, step by step, on the running example. Delete files in one slide.
Recap + check.

**Section 4 — The pruning ladder (~9 slides).** The central teaching idea: a query narrows down **table → files → row groups → pages → rows**;
show it as an animated funnel on the running example, marking *who* does each step and *with which metadata*. Why sorting changes
everything: draw min/max ranges for unsorted vs sorted data and show why ranges overlap in one case and not in the other. The small-files
problem and file size. "False positives are fine, false negatives are bugs" explained as cache-invalidation-style safety. Recap + check.

**Section 5 — Our question and approach (~7 slides).** Page-level index (ColumnIndex/OffsetIndex) explained simply: min/max per
page instead of per row group (ColumnIndex holds per-page min/max/null counts; OffsetIndex holds page byte offsets and first-row indexes);
why skipping pages in one column requires turning the surviving pages into row ranges and reading only the overlapping pages of the other columns
(check this carefully against the Parquet specification before presenting it); what it could save and what it costs to read. The verified status quo: which engines/writers use or emit
page indexes on Iceberg tables (only claims that trace to the paper's verified sources). Our hypotheses and research questions in plain words.
How we measured: the measurement driver as "a profiler for I/O" — bytes, requests, pages, rows — and why we count these instead of
only wall-clock time on a laptop.

**Section 6 — What we built: LakeIndex in plain words (~5 slides).** Advisor ("which sort order is worth it?"), safe rewrite
(never change query results, never delete live files, plan then apply), benchmark pipeline. One architecture diagram; no code walls.
Name the safety rules as engineering invariants software engineers will recognize.

**Section 7 — Results (~6–8 slides, filled only from paper data).** One RQ per slide with the cleanest chart (pgfplots from CSV), the
takeaway in one sentence, the cost side (net benefit, not gross), when it helps, when it does not, and an explicit "threats to validity /
what we did not test" slide (single laptop, local object store, scale).

**Section 8 — Takeaways (~4 slides).** Rules of thumb for engineers ("what to do on Monday"), what is still open, what we would do next,
thank-you + contact + repository/artifact link placeholder. Then **Appendix**: glossary, extra deep-dive slides, anticipated-questions
backup slides with data-backed answers, references.

Every section ends with a recap slide ("In one sentence…") and opens with a one-line "where we are" progress bar.

## 4. Gates (STOP and report at each)

- **S1 — Outline.** Tooling check and a slide-by-slide outline: title, the one idea, figure planned, analogy used, minutes. Show
  total timing. Wait for my approval.
- **S2 — Conceptual sections (1–6).** Built with real TikZ diagrams and full speaker notes. Run the **teach-back test**: act as a software
  engineer with no data-engineering background, read only the slide text (not the notes), and list every term or step you cannot follow;
  fix them, then report what you changed.
- **S3 — Results (7) and takeaways (8).** Only after the paper's decision gate G4 is approved. Every number via `evidence/numbers.tex`; any missing
  result stays a placeholder. Report which slides still depend on missing data.
- **S4 — Final.** `make slides` and `make slides-handout` build cleanly; `make slides-lint` (a small shell check) verifies that every
  frame has a note, every glossary term is defined before first use, and no `TODO`/placeholder remains in the main deck. Rehearsal
  timing table (minutes per section vs the target). Reviewer-style critique: the three slides most likely to confuse the audience and
  the three hardest audience questions, with answers.

## 5. Working agreement

Plan mode first; small commits; tick PLAN.md checkboxes only after their `Verify:` ran. If the paper changes (new numbers, new
framing), update the affected slides and say which. If something in this brief conflicts with the paper, report it instead of choosing silently.
