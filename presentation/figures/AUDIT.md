# TikZ diagram audit — presentation/ (Phase F, STEP 1)

No diagram was edited for this audit. Every number below comes from the current sources
rendered by `make figures-check` on 2026-12-17; the full machine report is
[`audit/figures-check-report.md`](audit/figures-check-report.md) and before-fix renders are in
[`audit/before/`](audit/before/).

## How the audit was produced

- `make figures-check` (`scripts/figures-check.pl`, added in this step) extracts every
  `tikzpicture` from `presentation/sections/*.tex`, the shared paper figure pulled in with
  `\input` (`paper/figures/f3_funnel.tex`), and the two TikZ macros in
  `presentation/preamble/macros.tex` (`\progress`, `\recapbox`). That is **49 figures / 51
  rendered pages** (two figures have two overlay steps). It compiles each figure alone in a
  plain 16:9 Beamer frame (column context reproduced with a minipage), renders every page to a
  1920x1080 PNG and a 480x270 gray raster, and runs:
  - **(a) LaTeX log**: overfull/underfull boxes and `Dimension too large` — **0 findings**
    (each figure clean; the full deck log still has the pre-existing prose `Underfull \hbox`
    at `presentation/sections/s7-results.tex:155`, not from a figure);
  - **(b) text-text overlap**: `pdftotext -bbox-layout` word boxes — **29 overlapping pairs
    in 6 figures** (pages named below) plus **6 pairs on slide 2** from the non-TikZ
    `\toylabel` macro (`\toylabel` overlaps the table on slide 2: `12/Toy`,
    `2026-01-06/—`, `/not`, `/a`, `/measurement`, `160/measurement`); the full deck check
    reports **35 pairs** total;
  - **(c) source lint**: **7 literal `thick`** (`s2-L195` 1, `s4-L125` 4, `s7-L68` 2),
    **0 `line width`**, **2 scale findings** (`scale=0.92`, `transform shape` on `s4-L223`),
    **149 absolute node placements** (`\node ... at (...)`), **146 nodes without `text
    width`**, **5 duplicated node coordinates** (`s4-L86` 3, `s4-L184` 1, `macro-progress` 1),
    **0 exact duplicate draw paths**, **73 font-size findings below `\footnotesize`**
    (`\scriptsize` frame defaults and `\tiny` labels);
  - **(d) edge check** against the frame margins (text boxes and raster pixels): **0
    findings**.
- Toolchain note (D37/D42/D43): the task text says Tectonic only; Tectonic is not installed
  on this machine, so the checks use the established TeX Live 2026 recipe
  (`pdflatex`, `pdftoppm`, `pdftotext`, `pdfinfo`). No installs were needed or made.
- The requested `make slides-notes` target does not exist yet; `make slides-handout` is the
  handout+notes build. Phase F plans a notes-only target instead of silently substituting.
- Box-box overlap, text drawn over a shape border/fill/arrow shaft, and arrowheads crossing
  labels are **not** detectable from word boxes; those rows come from visual inspection of
  the PNGs (every frame was also inspected in the full 73-page deck render).

## Root causes that affect many figures

1. **Shared arrow style is too heavy for short connectors.** `liArrow` and `liTinyArrow` in
   `presentation/figures/tikz-lib.tex` are used by almost every figure and combine `thick`
   (0.8 pt) with a 2.2 mm / 1.6 mm `Stealth` tip. In 2–4 mm gaps the tip fills/crosses the
   gap, and on short arrows the whole arrow reads as a blob. Literal `thick` also appears
   inside three figures (`s2-L195`, `s4-L125`, `s7-L68`). Root-cause fix: one 0.8 pt arrow
   style with fixed absolute tips and strong/faint variants in the shared style library.
2. **No base node style with `text width`.** 146 node statements have no `text width`;
   `minimum width` is only a minimum, so long text makes a node grow around its anchor.
   Nodes placed `below=of`/`right=of` then grow sideways into neighbours (legend row 2,
   manifest bounds, compression values, row/date storage cells, pruning boxes, pipeline
   boxes). Root-cause fix: shared node styles with `text width`, explicit minimum sizes,
   `align=center`, inner sep and rounded corners.
3. **Scattered absolute coordinates with undersized pitch.** 149 `\node ... at (x,y)` and raw
   `\draw`/`\fill` coordinates hard-code spacings smaller than node width + inner sep or row
   height. Adjacent boxes overlap or share borders, and arrows have no gap (pruning ladder,
   query-planning steps, benchmark pipeline, catalog, row/column storage). Root-cause fix:
   positioning/chains/matrices/named grid coordinates and a minimum 4 mm gap.
4. **Sub-footnotesize diagram text.** 73 occurrences: nearly every figure starts at
   `font=\scriptsize` and many labels/arrow labels are `\tiny`. At quarter scale (back of a
   room) these disappear. Root-cause fix: `\footnotesize` floor, `\small` preferred; split
   overlays/slides rather than shrink.
5. **Arrow labels and notes placed on or beside paths without background.** Labels use
   `above`/`right` without `auto`/`midway`/`fill=white`, or `liNote` is positioned directly
   below a node on the arrow path. Examples: `s2-L83` (`split by column`), `s2-L118`
   (`pointers`), `s3-L53` (`which files + bounds`), `s3-L135` (two labels on the same
   arrow), `s4-L184` (`compaction / rewrite` under the file box), `s4-L223`
   (`missing/truncated/null/NaN` crossed by the arrow).
6. **Overlay redraw and duplicate nodes at identical coordinates.** `s4-L86` step 2 redraws
   pages 1–2 at the same coordinates on top of step 1 (orange borders show around green
   boxes; page 3 text is drawn over the old label) and its note is covered by the
   “Who skips pages?” box. `s4-L184` draws a text node at the same coordinate as its box;
   `s3-L135` draws the same engine→catalog arrow twice with two different labels. Rule:
   place every node once at its final position and reveal with `visible on`/`uncover`.
7. **Scaling hack.** `s4-L223` uses `[scale=0.92, transform shape]`, shrinking text and line
   widths; the only allowed cure is redesign at the real frame size.
8. **Shared macros outside the figures.** `\progress` uses `\tiny` and absolute coordinates
   (and a static if/else node at the same coordinate). `\toylabel` uses `\vspace{-1mm}`,
   which overlaps the table on slide 2 and leaves almost no gap to diagram borders on other
   slides. `\recapbox` is clean.

## Severity 1 — collisions that hide or corrupt content

| # | Figure / step | Source | Frame | Defect type(s) | Likely root cause | Before PNG |
|---|---|---|---|---|---|---|
| 1 | `s4-L86-step2` | `s4-pruning.tex:86` | Pruning step by step: pages (overlay 2) | text overlap (20 word pairs), box overlap | Step 2 draws replacement page nodes over step-1 nodes at the same coordinates; page 3 label sits on the old label; note is covered by the “Who skips pages?” box placed at an overlapping coordinate | [audit/before/s4-L86-step2.png](audit/before/s4-L86-step2.png) |
| 2 | `s3-L135` | `s3-iceberg.tex:135` | Catalog vs query engine: who does what | text overlap (4 word pairs), duplicate arrow, thick arrow | Two labels “ask for metadata” and “write new snapshot” are placed above two copies of the same `eng -- cat` arrow, so they print on top of each other; long box text wraps at `\scriptsize` with fixed widths | [audit/before/s3-L135.png](audit/before/s3-L135.png) |
| 3 | `s3-L168` | `s3-iceberg.tex:168` | How a query is planned against Iceberg | box overlap, thick arrow, overflow | Five fixed `text width=2.45cm` boxes at absolute x positions 2.7 cm apart (less than width + inner sep) overlap; arrows have no room and their large tips are squeezed between borders | [audit/before/s3-L168.png](audit/before/s3-L168.png) |
| 4 | `s2-L43` | `s2-data-eng.tex:43` | Row storage vs column storage | text overlap (2 word pairs), box overlap, overflow, thick arrow | Absolute y pitch 0.42 cm is below box height; `minimum width` cells grow to fit text, so the date column covers the amount column and the “read these two” arrow/label lies across the date cells | [audit/before/s2-L43.png](audit/before/s2-L43.png) |
| 5 | `s2-L157` | `s2-data-eng.tex:157` | Compression and encoding in one slide | box overlap, text overlap (1 pair), thick arrow | `values` boxes at 1.0 cm pitch with no `text width` overlap each other; the dictionary box at a fixed x overlaps the fourth value box (`dictionary:` over `45`); a tiny stub arrow is drawn inside the dictionary text | [audit/before/s2-L157.png](audit/before/s2-L157.png) |
| 6 | `s4-L125` | `s4-pruning.tex:125` | Why sorting changes everything | text overlap (1 pair), box overlap (window over boxes), thick arrow | The predicate-window bands are drawn **after** the page nodes (border lines cross page text on the left; fill/borders cover boxes on the right); the `window` label collides with the `sorted by order_date` heading; 4 literal `thick` lines | [audit/before/s4-L125.png](audit/before/s4-L125.png) |
| 7 | `s4-L10` | `s4-pruning.tex:10` | Where we are: the pruning ladder | box overlap, thick arrow | Five 1.75 cm text-width boxes at absolute x positions 1.7–1.9 cm apart overlap; the overlap makes TikZ draw arrows reversed/clipped and hides the arrow shafts | [audit/before/s4-L10.png](audit/before/s4-L10.png) |
| 8 | `s4-L46-step2` | `s4-pruning.tex:46` | Pruning step by step: files, then row groups (overlay 2) | text overlap (1 pair), box overlap | `row group A (01-03): skip` has no `text width` and is wider than its 2.9 cm minimum box, so its text spills into the neighbouring `row group B` box; both boxes sit at fixed coordinates | [audit/before/s4-L46-step2.png](audit/before/s4-L46-step2.png) |

## Severity 2 — legibility and layout defects

Rows are ordered from visible collisions/tight geometry to shared style issues (thick arrows,
sub-footnotesize text, latent absolute/text-width lint). Overlay step 1 of the two animated
figures is listed here; their step 2 rows are in Severity 1.

| # | Figure / step | Source | Frame | Defect type(s) | Likely root cause | Before PNG |
|---|---|---|---|---|---|---|
| 9 | `s1-L105` | `s1-problem.tex:105` | Object storage in two minutes | box overlap, other (label over border), thick arrow | The range-read node and “read bytes [a,b)” label are placed at absolute coordinates crossing the bucket container border; all nodes lack `text width`; `\tiny` label | [audit/before/s1-L105.png](audit/before/s1-L105.png) |
| 10 | `s1-L180` | `s1-problem.tex:180` | Legend: how to read the diagrams | box overlap | Row-2 nodes are `below=of` row-1 nodes with no `text width`; long text widens them and their borders overlap the neighbouring boxes | [audit/before/s1-L180.png](audit/before/s1-L180.png) |
| 11 | `s2-L83` | `s2-data-eng.tex:83` | Parquet from scratch, part 1: file → row groups → column chunks | other (label over arrow), thick arrow | “split by column” is a plain `node[above,font=\tiny]` on a diagonal arrow with no white background and overlaps the shaft; all boxes at fixed coordinates without `text width` | [audit/before/s2-L83.png](audit/before/s2-L83.png) |
| 12 | `s2-L118` | `s2-data-eng.tex:118` | Parquet from scratch, part 2: pages and the footer | other (label over box/arrow), thick arrow | “pointers” is placed midway over the page-3 box border/arrow; footer arrow is a short heavy `liArrow`; `\tiny` labels | [audit/before/s2-L118.png](audit/before/s2-L118.png) |
| 13 | `s3-L53` | `s3-iceberg.tex:53` | Iceberg adds a metadata layer (and snapshots ≈ git commits) | other (label over arrow/box), thick arrow | The `liNote` “which files + bounds” is directly below `manifests` on the down-arrow path and its text box meets the `data files` box; the arrow is drawn through the label | [audit/before/s3-L53.png](audit/before/s3-L53.png) |
| 14 | `s3-L92` | `s3-iceberg.tex:92` | Manifests: where the min/max statistics live | box overlap, thick arrow | Absolute y positions 0.75 cm apart for two-line bounds boxes (~0.89 cm tall) make their borders overlap; fixed x coordinates for the right note; thick arrow | [audit/before/s3-L92.png](audit/before/s3-L92.png) |
| 15 | `s4-L184` | `s4-pruning.tex:184` | The small-files problem and file size | overflow (label clipped), box overlap, thick arrow | “compaction / rewrite” label is longer than its arrow and runs under the large file box; tiny file boxes at 0.5 cm pitch with 0.75 cm minimum width are crowded; text node is a separate node at the same coordinate as the box | [audit/before/s4-L184.png](audit/before/s4-L184.png) |
| 16 | `s4-L223` | `s4-pruning.tex:223` | False positives are fine; false negatives are bugs | other (scale shrink, label over arrow), thick arrow | `[scale=0.92, transform shape]` shrinks the whole diagram including fonts; the long “missing/truncated/null/NaN” arrow label is crossed by the arrow; `\tiny` labels | [audit/before/s4-L223.png](audit/before/s4-L223.png) |
| 17 | `s5-L212` | `s5-approach.tex:212` | How we measured: a profiler for I/O | thick arrow, box overlap (tips) | Top-row nodes are 2.3 cm apart with 1.9 cm text width + inner sep, leaving ~1.9 mm gaps that the 2.2 mm arrow tips cross; `\scriptsize` | [audit/before/s5-L212.png](audit/before/s5-L212.png) |
| 18 | `s6-L134` | `s6-lakeindex.tex:134` | Benchmark pipeline: proving it end to end | thick arrow, box overlap (tight gap) | Six text-width 1.45 cm boxes at 1.7 cm pitch leave ~0.4 mm gaps; arrows exist only as squeezed tips; `\scriptsize` | [audit/before/s6-L134.png](audit/before/s6-L134.png) |
| 19 | `s1-L72` | `s1-problem.tex:72` | Why “read less data” is the whole game | thick arrow, other (tiny label) | `liArrow` heavy style on a short arrow; `\tiny` label; absolute node coordinates | [audit/before/s1-L72.png](audit/before/s1-L72.png) |
| 20 | `s2-L14` | `s2-data-eng.tex:14` | Where we are: Data engineering 101 | thick arrow, other (tiny labels) | `liArrow` style; two long arrows with `\tiny` below-labels and no connection to the right box; absolute coordinates; boxes without `text width` | [audit/before/s2-L14.png](audit/before/s2-L14.png) |
| 21 | `s2-L195` | `s2-data-eng.tex:195` | Min/max statistics: the index at the back of the book | thick arrow, other (sub-footnotesize) | `liArrow` arrows and a literal `thick` predicate-window border; `\tiny` arrow labels; absolute coordinates; no `text width` on several nodes | [audit/before/s2-L195.png](audit/before/s2-L195.png) |
| 22 | `s2-L238` | `s2-data-eng.tex:238` | Recap: Section 2 | thick arrow, other (sub-footnotesize) | `liArrow` arrows on small node-distance boxes; auto-width nodes without `text width`; `\scriptsize` | [audit/before/s2-L238.png](audit/before/s2-L238.png) |
| 23 | `s3-L206` | `s3-iceberg.tex:206` | Delete files in one slide | thick arrow, other (sub-footnotesize) | `liArrow` arrows with `\scriptsize` nodes at absolute coordinates; nodes lack `text width` | [audit/before/s3-L206.png](audit/before/s3-L206.png) |
| 24 | `s3-L242` | `s3-iceberg.tex:242` | Recap: Section 3 | thick arrow, other (sub-footnotesize) | `liArrow` arrows on small boxes; nodes placed `right=of` without `text width`; `\scriptsize` | [audit/before/s3-L242.png](audit/before/s3-L242.png) |
| 25 | `s4-L46-step1` | `s4-pruning.tex:46` | Pruning step by step: files, then row groups (overlay 1) | other (tight padding, sub-footnotesize) | Labels fill their dashed/keep boxes almost to the border; absolute coordinates, no `text width`, `\scriptsize` | [audit/before/s4-L46-step1.png](audit/before/s4-L46-step1.png) |
| 26 | `s4-L86-step1` | `s4-pruning.tex:86` | Pruning step by step: pages (overlay 1) | other (sub-footnotesize), latent layout lint | Absolute coordinates, no `text width`, `\scriptsize`/`\tiny`; no collision in step 1 itself, but the layout is the base of the broken step 2 | [audit/before/s4-L86-step1.png](audit/before/s4-L86-step1.png) |
| 27 | `s4-L259` | `s4-pruning.tex:259` | Recap: Section 4 | thick arrow, other (sub-footnotesize) | `liArrow` arrows on small boxes; `right=of` nodes without `text width`; `\scriptsize` | [audit/before/s4-L259.png](audit/before/s4-L259.png) |
| 28 | `s5-L11` | `s5-approach.tex:11` | Where we are: the page-level index | other (sub-footnotesize), latent layout lint | Absolute coordinates for every box/label; several nodes lack `text width`; `\scriptsize` | [audit/before/s5-L11.png](audit/before/s5-L11.png) |
| 29 | `s5-L47` | `s5-approach.tex:47` | How page skipping works across columns | other (sub-footnotesize), latent layout lint | Absolute grid coordinates; header/cell nodes lack `text width`; `\scriptsize` | [audit/before/s5-L47.png](audit/before/s5-L47.png) |
| 30 | `s5-L93` | `s5-approach.tex:93` | What page pruning saves and what it costs | thick arrow, other (sub-footnotesize) | `liArrow` arrows; absolute coordinates; `\scriptsize` | [audit/before/s5-L93.png](audit/before/s5-L93.png) |
| 31 | `s5-L252` | `s5-approach.tex:252` | Recap: Section 5 | thick arrow, other (sub-footnotesize) | `liArrow` arrows; `right=of` nodes without `text width`; `\scriptsize` | [audit/before/s5-L252.png](audit/before/s5-L252.png) |
| 32 | `s6-L15` | `s6-lakeindex.tex:15` | Where we are: what LakeIndex is | thick arrow, other (sub-footnotesize) | `liArrow` arrows in tight gaps; absolute coordinates; `\scriptsize` | [audit/before/s6-L15.png](audit/before/s6-L15.png) |
| 33 | `s6-L56` | `s6-lakeindex.tex:56` | The advisor: which sort order is worth it? | thick arrow, other (sub-footnotesize) | `liArrow` arrows into/near boxes at absolute coordinates; `\scriptsize` | [audit/before/s6-L56.png](audit/before/s6-L56.png) |
| 34 | `s6-L101` | `s6-lakeindex.tex:101` | Safe rewrite: invariants software engineers recognize | thick arrow, other (tiny label) | `liArrow` arrows; `\tiny` “changed” label; `\scriptsize` | [audit/before/s6-L101.png](audit/before/s6-L101.png) |
| 35 | `s6-L175` | `s6-lakeindex.tex:175` | Recap: Section 6 | thick arrow, other (sub-footnotesize) | `liArrow` arrows; nodes without `text width`; `\scriptsize` | [audit/before/s6-L175.png](audit/before/s6-L175.png) |
| 36 | `s7-L68` | `s7-results.tex:68` | RQ1b: selectivity decides the sign of the bytes | other (sub-footnotesize, literal `thick`) | Plot line keys use literal `thick`; legend/tick labels are `\tiny` (`\scriptsize` labels); chart otherwise legible and no overlap | [audit/before/s7-L68.png](audit/before/s7-L68.png) |
| 37 | `s7-L325` | `s7-results.tex:325` | Recap: Section 7 — the honest answer | other (sub-footnotesize) | Two boxes use `\scriptsize` and auto-width text; no collision | [audit/before/s7-L325.png](audit/before/s7-L325.png) |
| 38 | `paper-f3_funnel` | `paper/figures/f3_funnel.tex:2` | RQ1a: a point lookup on sorted SF1 (included at `s7-results.tex:45`) | other (sub-footnotesize, nodes without text width; shared paper figure) | Uses a local style block and `\scriptsize`; three nodes lack `text width`; must be fixed once at its paper source | [audit/before/paper-f3_funnel.png](audit/before/paper-f3_funnel.png) |
| 39 | `macro-progress` | `preamble/macros.tex:24` | 8 section-opener/recap frames (listed below) | other (`\tiny`, absolute coords, no `text width`) | Macro uses `font=\tiny`, absolute node coordinates and an if/else that declares the same coordinate in both branches; text below the font floor | [audit/before/macro-progress.png](audit/before/macro-progress.png) |

## Clean figures (no findings)

| Figure | Source | Frame | Before PNG |
|---|---|---|---|
| `s1-L41` | `s1-problem.tex:41` | The question, in one sentence | [audit/before/s1-L41.png](audit/before/s1-L41.png) |
| `s3-L11` | `s3-iceberg.tex:11` | Where we are: why files are not tables | [audit/before/s3-L11.png](audit/before/s3-L11.png) |
| `s3-L18` | `s3-iceberg.tex:18` | Where we are: why files are not tables | [audit/before/s3-L18.png](audit/before/s3-L18.png) |
| `s3-L25` | `s3-iceberg.tex:25` | Where we are: why files are not tables | [audit/before/s3-L25.png](audit/before/s3-L25.png) |
| `s5-L162` | `s5-approach.tex:162` | Research questions in plain words | [audit/before/s5-L162.png](audit/before/s5-L162.png) |
| `s5-L168` | `s5-approach.tex:168` | Research questions in plain words | [audit/before/s5-L168.png](audit/before/s5-L168.png) |
| `s5-L175` | `s5-approach.tex:175` | Research questions in plain words | [audit/before/s5-L175.png](audit/before/s5-L175.png) |
| `s5-L181` | `s5-approach.tex:181` | Research questions in plain words | [audit/before/s5-L181.png](audit/before/s5-L181.png) |
| `s8-L8` | `s8-takeaways.tex:8` | Where we are: rules of thumb for engineers | [audit/before/s8-L8.png](audit/before/s8-L8.png) |
| `s8-L18` | `s8-takeaways.tex:18` | Where we are: rules of thumb for engineers | [audit/before/s8-L18.png](audit/before/s8-L18.png) |
| `s8-L95` | `s8-takeaways.tex:95` | Thank you, contact, reproducibility | [audit/before/s8-L95.png](audit/before/s8-L95.png) |
| `macro-recapbox` | `preamble/macros.tex:42` | 8 recap frames (listed below) | [audit/before/macro-recapbox.png](audit/before/macro-recapbox.png) |

## Macro-generated figures: every frame that contains one

`macro-progress` (rendered above) is used in these 8 frames:

- `Recap: Section 1` — `s1-problem.tex:204`
- `Where we are: Data engineering 101` — `s2-data-eng.tex:4`
- `Where we are: why files are not tables` — `s3-iceberg.tex:4`
- `Where we are: the pruning ladder` — `s4-pruning.tex:3`
- `Where we are: the page-level index` — `s5-approach.tex:3`
- `Where we are: what LakeIndex is` — `s6-lakeindex.tex:4`
- `Where we are: what we measured` — `s7-results.tex:4`
- `Where we are: rules of thumb for engineers` — `s8-takeaways.tex:3`

`macro-recapbox` (clean) is used in these 8 frames:

- `Recap: Section 1` — `s1-problem.tex:204`
- `Recap: Section 2` — `s2-data-eng.tex:232`
- `Recap: Section 3` — `s3-iceberg.tex:237`
- `Recap: Section 4` — `s4-pruning.tex:254`
- `Recap: Section 5` — `s5-approach.tex:247`
- `Recap: Section 6` — `s6-lakeindex.tex:170`
- `Recap: Section 7 — the honest answer` — `s7-results.tex:317`
- `Recap: Section 8` — `s8-takeaways.tex:81`

`\toylabel` is not a TikZ figure (no box geometry of its own), so it is outside the 49; its
negative `\vspace{-1mm}` is the root cause of the slide-2 table collision (6 word pairs) and
its placement is included in the shared-macro fix.

## Counts at a glance

| Item | Count |
|---|---|
| Figures extracted (incl. shared paper figure and 2 macros) | 49 |
| Rendered pages / overlay steps | 51 |
| Frames containing a TikZ figure or macro | 44 |
| Clean figures | 12 |
| Severity 1 pages | 8 |
| Severity 2 pages | 31 |
| LaTeX box / `Dimension too large` warnings from figures | 0 |
| Text-text overlap pairs inside figures | 29 (6 figures) |
| Text-text overlap pairs on the full 73-page deck | 35 (29 in figures + 6 from `\toylabel` on slide 2) |
| Edge findings | 0 |
| Source lint: literal `thick` / `line width` / scale / absolute node / no text width / dup node coord / dup path / font below `\footnotesize` | 7 / 0 / 2 / 149 / 146 / 5 / 0 / 73 |

## What the automated checks cannot catch (and what was checked visually)

- Box-box overlap without word overlap (e.g. `s1-L180`, `s3-L92`, `s4-L10`, `s4-L46`,
  `s4-L86`, `s6-L134`) — confirmed visually from the PNGs; final Step 4 will re-check visually.
- Text drawn over a shape border/fill or an arrow/arrowhead (e.g. `s1-L105`, `s2-L83`,
  `s2-L118`, `s3-L53`, `s4-L125` window lines, `s4-L184`, `s4-L223`).
- Arrow geometry that turns around when nodes overlap (`s4-L10`), or arrowheads squeezed
  between boxes (`s3-L168`, `s5-L212`, `s6-L134`).
- Legibility of very small text at quarter scale (`480x270`) — will be inspected in Step 4.
- Semantic correctness (meaning, claims, numbers, colour semantics) — untouched by the audit;
  the fixes will preserve text content and palette semantics.

## Step 3 fix status (2026-12-17)

All findings in this audit are fixed. Final `make figures-check` (exit 0): 49 figures / 51 pages, 0 LaTeX log warnings, 0 text-text overlap pairs, 0 edge findings, 0 source-lint findings; full deck 73 pages, 0 overlap pairs. Before/after PNG pairs: `audit/before/<id>.png` and `audit/after/<id>.png` (same id); the same after image at quarter size is `audit/quarter/<id>.png`. Current render ids in the machine report are the right column below (line numbers shifted after edits).

| Audit id (before) | Current render id | After PNG | Quarter PNG |
|---|---|---|---|
| `s4-L86-step2` | `s4-L97-step2` | [audit/after/s4-L86-step2.png](audit/after/s4-L86-step2.png) | [audit/quarter/s4-L86-step2.png](audit/quarter/s4-L86-step2.png) |
| `s3-L135` | `s3-L157` | [audit/after/s3-L135.png](audit/after/s3-L135.png) | [audit/quarter/s3-L135.png](audit/quarter/s3-L135.png) |
| `s3-L168` | `s3-L197` | [audit/after/s3-L168.png](audit/after/s3-L168.png) | [audit/quarter/s3-L168.png](audit/quarter/s3-L168.png) |
| `s2-L43` | `s2-L45` | [audit/after/s2-L43.png](audit/after/s2-L43.png) | [audit/quarter/s2-L43.png](audit/quarter/s2-L43.png) |
| `s2-L157` | `s2-L199` | [audit/after/s2-L157.png](audit/after/s2-L157.png) | [audit/quarter/s2-L157.png](audit/quarter/s2-L157.png) |
| `s4-L125` | `s4-L141` | [audit/after/s4-L125.png](audit/after/s4-L125.png) | [audit/quarter/s4-L125.png](audit/quarter/s4-L125.png) |
| `s4-L10` | `s4-L10` | [audit/after/s4-L10.png](audit/after/s4-L10.png) | [audit/quarter/s4-L10.png](audit/quarter/s4-L10.png) |
| `s4-L46-step2` | `s4-L52-step2` | [audit/after/s4-L46-step2.png](audit/after/s4-L46-step2.png) | [audit/quarter/s4-L46-step2.png](audit/quarter/s4-L46-step2.png) |
| `s1-L41` | `s1-L41` | [audit/after/s1-L41.png](audit/after/s1-L41.png) | [audit/quarter/s1-L41.png](audit/quarter/s1-L41.png) |
| `s1-L72` | `s1-L72` | [audit/after/s1-L72.png](audit/after/s1-L72.png) | [audit/quarter/s1-L72.png](audit/quarter/s1-L72.png) |
| `s1-L105` | `s1-L106` | [audit/after/s1-L105.png](audit/after/s1-L105.png) | [audit/quarter/s1-L105.png](audit/quarter/s1-L105.png) |
| `s1-L180` | `s1-L191` | [audit/after/s1-L180.png](audit/after/s1-L180.png) | [audit/quarter/s1-L180.png](audit/quarter/s1-L180.png) |
| `s2-L14` | `s2-L14` | [audit/after/s2-L14.png](audit/after/s2-L14.png) | [audit/quarter/s2-L14.png](audit/quarter/s2-L14.png) |
| `s2-L83` | `s2-L109` | [audit/after/s2-L83.png](audit/after/s2-L83.png) | [audit/quarter/s2-L83.png](audit/quarter/s2-L83.png) |
| `s2-L118` | `s2-L155` | [audit/after/s2-L118.png](audit/after/s2-L118.png) | [audit/quarter/s2-L118.png](audit/quarter/s2-L118.png) |
| `s2-L195` | `s2-L244` | [audit/after/s2-L195.png](audit/after/s2-L195.png) | [audit/quarter/s2-L195.png](audit/quarter/s2-L195.png) |
| `s2-L238` | `s2-L287` | [audit/after/s2-L238.png](audit/after/s2-L238.png) | [audit/quarter/s2-L238.png](audit/quarter/s2-L238.png) |
| `s3-L11` | `s3-L11` | [audit/after/s3-L11.png](audit/after/s3-L11.png) | [audit/quarter/s3-L11.png](audit/quarter/s3-L11.png) |
| `s3-L18` | `s3-L18` | [audit/after/s3-L18.png](audit/after/s3-L18.png) | [audit/quarter/s3-L18.png](audit/quarter/s3-L18.png) |
| `s3-L25` | `s3-L25` | [audit/after/s3-L25.png](audit/after/s3-L25.png) | [audit/quarter/s3-L25.png](audit/quarter/s3-L25.png) |
| `s3-L53` | `s3-L53` | [audit/after/s3-L53.png](audit/after/s3-L53.png) | [audit/quarter/s3-L53.png](audit/quarter/s3-L53.png) |
| `s3-L92` | `s3-L98` | [audit/after/s3-L92.png](audit/after/s3-L92.png) | [audit/quarter/s3-L92.png](audit/quarter/s3-L92.png) |
| `s3-L206` | `s3-L239` | [audit/after/s3-L206.png](audit/after/s3-L206.png) | [audit/quarter/s3-L206.png](audit/quarter/s3-L206.png) |
| `s3-L242` | `s3-L280` | [audit/after/s3-L242.png](audit/after/s3-L242.png) | [audit/quarter/s3-L242.png](audit/quarter/s3-L242.png) |
| `s4-L46-step1` | `s4-L52-step1` | [audit/after/s4-L46-step1.png](audit/after/s4-L46-step1.png) | [audit/quarter/s4-L46-step1.png](audit/quarter/s4-L46-step1.png) |
| `s4-L86-step1` | `s4-L97-step1` | [audit/after/s4-L86-step1.png](audit/after/s4-L86-step1.png) | [audit/quarter/s4-L86-step1.png](audit/quarter/s4-L86-step1.png) |
| `s4-L184` | `s4-L242` | [audit/after/s4-L184.png](audit/after/s4-L184.png) | [audit/quarter/s4-L184.png](audit/quarter/s4-L184.png) |
| `s4-L223` | `s4-L292` | [audit/after/s4-L223.png](audit/after/s4-L223.png) | [audit/quarter/s4-L223.png](audit/quarter/s4-L223.png) |
| `s4-L259` | `s4-L335` | [audit/after/s4-L259.png](audit/after/s4-L259.png) | [audit/quarter/s4-L259.png](audit/quarter/s4-L259.png) |
| `s5-L11` | `s5-L11` | [audit/after/s5-L11.png](audit/after/s5-L11.png) | [audit/quarter/s5-L11.png](audit/quarter/s5-L11.png) |
| `s5-L47` | `s5-L58` | [audit/after/s5-L47.png](audit/after/s5-L47.png) | [audit/quarter/s5-L47.png](audit/quarter/s5-L47.png) |
| `s5-L93` | `s5-L112` | [audit/after/s5-L93.png](audit/after/s5-L93.png) | [audit/quarter/s5-L93.png](audit/quarter/s5-L93.png) |
| `s5-L162` | `s5-L184` | [audit/after/s5-L162.png](audit/after/s5-L162.png) | [audit/quarter/s5-L162.png](audit/quarter/s5-L162.png) |
| `s5-L168` | `s5-L190` | [audit/after/s5-L168.png](audit/after/s5-L168.png) | [audit/quarter/s5-L168.png](audit/quarter/s5-L168.png) |
| `s5-L175` | `s5-L197` | [audit/after/s5-L175.png](audit/after/s5-L175.png) | [audit/quarter/s5-L175.png](audit/quarter/s5-L175.png) |
| `s5-L181` | `s5-L203` | [audit/after/s5-L181.png](audit/after/s5-L181.png) | [audit/quarter/s5-L181.png](audit/quarter/s5-L181.png) |
| `s5-L212` | `s5-L234` | [audit/after/s5-L212.png](audit/after/s5-L212.png) | [audit/quarter/s5-L212.png](audit/quarter/s5-L212.png) |
| `s5-L252` | `s5-L280` | [audit/after/s5-L252.png](audit/after/s5-L252.png) | [audit/quarter/s5-L252.png](audit/quarter/s5-L252.png) |
| `s6-L15` | `s6-L15` | [audit/after/s6-L15.png](audit/after/s6-L15.png) | [audit/quarter/s6-L15.png](audit/quarter/s6-L15.png) |
| `s6-L56` | `s6-L60` | [audit/after/s6-L56.png](audit/after/s6-L56.png) | [audit/quarter/s6-L56.png](audit/quarter/s6-L56.png) |
| `s6-L101` | `s6-L108` | [audit/after/s6-L101.png](audit/after/s6-L101.png) | [audit/quarter/s6-L101.png](audit/quarter/s6-L101.png) |
| `s6-L134` | `s6-L147` | [audit/after/s6-L134.png](audit/after/s6-L134.png) | [audit/quarter/s6-L134.png](audit/quarter/s6-L134.png) |
| `s6-L175` | `s6-L194` | [audit/after/s6-L175.png](audit/after/s6-L175.png) | [audit/quarter/s6-L175.png](audit/quarter/s6-L175.png) |
| `s7-L68` | `s7-L68` | [audit/after/s7-L68.png](audit/after/s7-L68.png) | [audit/quarter/s7-L68.png](audit/quarter/s7-L68.png) |
| `s7-L325` | `s7-L316` | [audit/after/s7-L325.png](audit/after/s7-L325.png) | [audit/quarter/s7-L325.png](audit/quarter/s7-L325.png) |
| `s8-L8` | `s8-L8` | [audit/after/s8-L8.png](audit/after/s8-L8.png) | [audit/quarter/s8-L8.png](audit/quarter/s8-L8.png) |
| `s8-L18` | `s8-L18` | [audit/after/s8-L18.png](audit/after/s8-L18.png) | [audit/quarter/s8-L18.png](audit/quarter/s8-L18.png) |
| `s8-L95` | `s8-L95` | [audit/after/s8-L95.png](audit/after/s8-L95.png) | [audit/quarter/s8-L95.png](audit/quarter/s8-L95.png) |
| `macro-progress` | `macro-progress` | [audit/after/macro-progress.png](audit/after/macro-progress.png) | [audit/quarter/macro-progress.png](audit/quarter/macro-progress.png) |
| `macro-recapbox` | `macro-recapbox` | [audit/after/macro-recapbox.png](audit/after/macro-recapbox.png) | [audit/quarter/macro-recapbox.png](audit/quarter/macro-recapbox.png) |
| `paper-f3_funnel` | `paper-f3_funnel` | [audit/after/paper-f3_funnel.png](audit/after/paper-f3_funnel.png) | [audit/quarter/paper-f3_funnel.png](audit/quarter/paper-f3_funnel.png) |

### Redesigns and root-cause fixes

- **Style library** - `presentation/preamble/tikz-styles.tex` is now the single source (old `presentation/figures/tikz-lib.tex` removed); `deck.tex` and `scripts/figures-check.pl` load it. Arrows: one `line width=0.8pt` and one absolute `Stealth[length=2.2mm,width=1.6mm]` tip; only `liArrow`, `liArrowStrong`, `liArrowFaint`. Nodes: `liBox` base with align, text width, minimum width/height, inner sep, rounded corners, `\small`, 0.6pt outline; vocabulary styles `liFile`, `liRowGroup`, `liColumnChunk`, `liPage`, `liSkipped`, `liSkippedLabel`, `liRead`, `liNote`, `liLegend`, `liEdgeLabel`; `liDiagram` spacing 5mm (4mm floor); chart styles in the same file; `\debugdiagramstrue` outlines every node's bounding box in red (default off).
- **Redesigned `s4-L86` (pages overlay, -> `s4-L97`)** - one set of page boxes; step 2 uses `\uncover<2->` keep/skip chips and note (space reserved, no redraw, no layout jump).
- **Redesigned `s4-L125` (sorting, -> `s4-L141`)** - one named coordinate grid defined once; window bands on the background layer; compact 4-row panels; merged window label/note; no lines through text.
- **Redesigned `s4-L223` (false positives, -> `s4-L292`)** - removed `scale=0.92, transform shape`; relative/named-coordinate layout; long `missing/truncated/null/NaN` label breakable above the arrow; gaps restored.
- **Redesigned `s4-L46`, `s4-L10`, `s4-L184`, `s5-L112`, `s5-L234`** - structural positioning, equal-height/wrapping boxes, notes placed below the lowest box (midpoint of south edges), edge labels with white background; `\onslide` keeps step-2 space reserved.
- **All other figures** - migrated to shared styles/vocabulary, explicit/style-derived text widths, relative positioning or named grids, labels with white backing, `\footnotesize`/`\small` floor; `\progress` rewritten as 8 explicit shared-style nodes, `\toylabel` no negative vspace and small positive spacing, `\recapbox` unchanged.
- **Shared paper figure** - `paper/figures/f3_funnel.tex` fixed once: `\footnotesize`, `text width=7.8cm`; `make paper` exit 0, still 5 pages, 0 overfull.
- **Builds** - `make slides` 73 pages, `make slides-short` 41, `make slides-handout` 134, `make slides-notes` 71 (new target), `make slides-lint` OK, `make paper` 5 pages; all exit 0. Remaining log warning: one pre-existing prose `Underfull \hbox` in a speaker note, not a figure.
