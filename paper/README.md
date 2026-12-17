# paper/ — research paper (Phase R)

Contract: `BRIEF.md` (saved verbatim; gates G1–G5). Checklist and open decisions: `PLAN.md`
Phase R and D37–D40. Verified venue facts: `VENUE.md`. Claim-to-source ledger: `CLAIMS.md`.
Open items: `TODO.md`. References: `refs.bib` (verified entries only).

## Layout

- `main.tex` — paper entry point, built with the official CIDR class (see `VENUE.md`)
- `cidr-2027.cls` — official CIDR 2027 LaTeX class, downloaded verbatim (never hand-edit)
- `sections/` — section files included with `\input` (filled from Gate G5)
- `figures/` — TikZ figures included with `\input` (F1–F4+)
- `data/` — committed summary CSVs + the generated `numbers.tex` (from G3 onward)
- `data/raw/` — raw run outputs (gitignored; summary CSVs are committed)
- `smoke/` — toolchain smoke documents: TikZ, pgfplots, BibTeX (via natbib), Beamer
- `refs.bib`, `CLAIMS.md`, `TODO.md`, `VENUE.md`, `BRIEF.md`, `README.md`

## Toolchain (measured 2026-12-16; PLAN D37)

TeX Live 2026, user install at `~/texlive` (`bin/universal-darwin`): pdfTeX
3.141592653-2.6-1.40.29; `pdflatex`, `bibtex`, `lualatex`, `biber` present. Beamer, TikZ
(pgf 3.1.12), pgfplots 1.18.2, listings, booktabs, natbib, hyperref present.

- Tectonic is NOT installed and is not used (the brief assumed it was; the user chose TeX Live).
- No `latexmk` and no `xelatex` on this machine, hence the explicit recipe below.
- Installed via `tlmgr` on 2026-12-16 because the official CIDR class requires them: `newtx`
  (`newtxmath.sty`), `inconsolata` (`zi4.sty`), `acmart` (for `ACM-Reference-Format.bst`).
  Additional packages: `tlmgr install <pkg>` only when a template requires them.
- Pinned as `TEXLIVE_VERSION` in `versions.env`.

## Exact build commands

`make paper` runs `scripts/build-tex.sh paper/main.tex`, which performs:

```
cd paper
pdflatex -interaction=nonstopmode -halt-on-error -file-line-error main.tex
bibtex main      # only when main.aux contains \citation
pdflatex -interaction=nonstopmode -halt-on-error -file-line-error main.tex
pdflatex -interaction=nonstopmode -halt-on-error -file-line-error main.tex
```

`make slides` builds the long explanatory talk `presentation/slides.tex` the same way;
`make slides-short` builds its `\ifshort` ~20-minute path, `make slides-handout` builds the
handout + speaker-notes PDF, and `make slides-lint` checks frame notes, glossary first-use
order and placeholder markers. `make slides-script` regenerates `presentation/talk-script.md`
from the speaker notes (the Bengali translation is `presentation/talk-script.bn.md`). The talk
contract is `presentation/BRIEF.md`, outline `presentation/OUTLINE.md`, teach-back
`presentation/TEACHBACK.md`, review `presentation/REVIEW.md`. `make paper-smoke` builds the
four smoke documents. `make paper-clean` removes LaTeX artifacts and PDFs under `paper/` and
`presentation/`.

Constraints: BibTeX, not biber; no shell-escape packages (no `minted`; use `listings`); no
version literals in build scripts.

Note on the official class: `cidr-2027.cls` is a 2021 acmart v1.78 docstrip. Current (TeX Live
2026) `hyperxmp` refuses to load unless `hyperref` comes first, while the old class loads them in
the opposite order, so `paper/main.tex` preloads `hyperref` (with the class's own options)
before `\documentclass`; the class file stays verbatim.
