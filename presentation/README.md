# presentation/ — long explanatory talk (Phase R-slides, Phase F)

Contract: `BRIEF.md`; outline `OUTLINE.md`; teach-back `TEACHBACK.md`; review `REVIEW.md`.
Entry point: `deck.tex` (do not compile directly). Look/theme/colours: `preamble/theme.tex`.
One shared TikZ style source for every diagram: **`preamble/tikz-styles.tex`**.
Diagram audit and fix log: `figures/AUDIT.md`; machine report: `figures/audit/figures-check-report.md`.

## Build commands (TeX Live 2026; `scripts/build-tex.sh`; no Tectonic, no Python, no shell-escape)

```bash
make slides          # full 16:9 deck -> presentation/slides.pdf (73 pages)
make slides-short    # trimmed \ifshort ~20-minute path -> slides-short.pdf (41 pages)
make slides-handout  # handout + speaker notes -> slides-handout.pdf (134 pages)
make slides-notes    # speaker-notes-only PDF -> slides-notes.pdf (71 pages)
make slides-lint     # notes on every frame, glossary order, no TODO/placeholder, no Bengali
make slides-script   # regenerate talk-script.md from the notes
make figures-check   # audit every TikZ figure + the full deck (see below)
make paper           # paper/main.pdf (shared figures fixed at paper/figures/)
```

`make figures-check` (`scripts/figures-check.pl`) extracts every `tikzpicture` in
`presentation/sections/*.tex`, the shared paper figure pulled in with `\input`
(`paper/figures/f3_funnel.tex`), and the TikZ macros in `preamble/macros.tex` (`\progress`,
`\recapbox`). Each figure is compiled alone as a plain 16:9 Beamer frame (column context
reproduced), every overlay page is rendered to 1920x1080 PNG plus a 480x270 gray raster, and
these checks run: LaTeX log overfull/underfull/`Dimension too large`; word-box text overlaps
(`pdftotext -bbox-layout`); edge margins; and source lint (thick/very thick/ultra thick/
`line width` outside the style file, `\resizebox`/`scale`/`transform shape`, numeric absolute
node coordinates, nodes without `text width`, duplicate node coordinates across overlays,
font sizes below `\footnotesize`). It also builds `slides.pdf` and checks word-box overlaps
on all pages. Exit 0 means all figures and the deck are clean. Renders go to
`figures/audit/render/` (gitignored); nothing in the audit directory is a source file.

## Diagram rules (apply to every slide figure)

1. **One style source.** Put all node/arrow/plot styles in `preamble/tikz-styles.tex`. Never
   define a local `/.style` in a figure; use the shared styles. Legacy colour-family names
   (`liIceberg`, `liParquet`, `liPruned`, `liCost`, `liNeutral`) remain for colour semantics.
   Vocabulary styles: `liFile`, `liRowGroup`, `liColumnChunk`, `liPage`, `liSkipped`
   (hatched), `liSkippedLabel` (dashed, readable label), `liRead`, `liNote`, `liLegend`.
   State styles follow a role, e.g. `[liFile, liRead]` or `[liPage, liSkippedLabel]`.
2. **Arrows:** one line width, `0.8pt`, and one absolute tip
   `Stealth[length=2.2mm,width=1.6mm]`. Only `liArrow`, `liArrowStrong`, `liArrowFaint` exist
   (dark grey default, black strong, light-grey faint); all share the same width/tip. No
   `thick`/`very thick`/`ultra thick`, no global `every path`/`every picture` line width.
3. **Nodes:** start from `liBox` (align=center, `text width`, minimum width/height, inner
   sep, rounded corners, `\small`, 0.6pt outline) or a style derived from it. Every text node
   must have a text width (explicitly or via a shared style) so long text wraps instead of
   growing asymmetrically. Use `liNote` for grey text-only notes/labels and `liEdgeLabel` for
   white-backed arrow labels.
4. **Spacing/layout:** use `\begin{tikzpicture}[liDiagram]` (5mm node distance) or `[liGrid]`
   (`on grid`); keep at least **4mm** between boxes. Prefer positioning (`right=of`,
   `below=of`, `below left=...`), matrices/chains, `fit`, or a named coordinate grid defined
   once. No numeric `at (x,y)` for node placement; named coordinates (no commas/operators) are
   fine. Boxes must not touch or overlap accidentally (visual check).
5. **Fonts:** nothing below `\footnotesize`; `\small` is the diagram default. If a diagram
   cannot fit legibly, split it across overlay steps or slides; never shrink it.
6. **Edge labels:** place with `above`/`below`/`auto`/`midway`/`sloped` and a white background
   (`liEdgeLabel`, `fill=white`, small `inner sep`); never let an arrow shaft or box border
   cross label text. Use numbered callouts + legend if crowded.
7. **Scaling is forbidden:** no `\resizebox`, `scale=` or `transform shape` on pictures with
   text. Design to `\textwidth` x free frame height from the start.
8. **Overlays:** place every node once at its final position from the first step and reveal
   with `\uncover<n->`/`\onslide<n->` (space is reserved, so no layout jump); never redraw a
   node or path an earlier step already drew. First-step blank space is normal; hidden content
   must not cause later movement.
9. **Debug mode:** put `\debugdiagramstrue` after loading the style file to outline every
   node's bounding box in red; it is off by default and must be off in real builds. Do not
   leave it in `deck.tex`, wrappers or figures.
10. **Shared paper figures:** fix once in `paper/figures/` and confirm `make paper` builds
    with the same page count. Paper-only figures (f1, f2, f4) are out of slide scope.

## Colours and semantics

Colours live in `preamble/theme.tex` (Okabe–Ito, colourblind-safe): blue = Iceberg-level
metadata/planning, orange = Parquet-level structures, green = kept/saved/read (hatched =
skipped), vermillion = cost/index bytes, grey = neutral/notes. Never change colour semantics
in a diagram fix; labels and patterns carry the same information as colour.
