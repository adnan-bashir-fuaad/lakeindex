#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# Build one LaTeX document with the classic pdflatex -> bibtex -> pdflatex x2 recipe.
# TeX Live 2026 has no latexmk and Tectonic is not installed (PLAN D37). No shell-escape is used.
set -euo pipefail

if [ "$#" -ne 1 ]; then
  echo "usage: $0 <main.tex>" >&2
  exit 2
fi
src="$1"
if [ ! -f "$src" ]; then
  echo "missing $src" >&2
  exit 2
fi

dir="$(dirname "$src")"
name="$(basename "$src" .tex)"

(
  cd "$dir"
  # A stale .bbl from an earlier run is parsed by the first pdflatex pass; drop it whenever the
  # document has a bibliography so BibTeX always regenerates it from the current .bib.
  if grep -q '\\bibliography{' "$name.tex" 2>/dev/null; then
    rm -f "$name.bbl"
  fi
  run_tex() {
    if ! pdflatex -interaction=nonstopmode -halt-on-error -file-line-error "$name.tex" >"$name.pdflatex.out" 2>&1; then
      tail -n 30 "$name.pdflatex.out"
      echo "pdflatex failed for $src (full log: $dir/$name.log)" >&2
      exit 1
    fi
  }
  run_tex
  # BibTeX only when the aux actually cites something (documents without citations skip it).
  if grep -q '^\\citation{' "$name.aux" 2>/dev/null; then
    if ! bibtex "$name" >"$name.bibtex.out" 2>&1; then
      tail -n 30 "$name.bibtex.out"
      echo "bibtex failed for $src (full log: $dir/$name.blg)" >&2
      exit 1
    fi
  fi
  run_tex
  run_tex
)

echo "$dir/$name.pdf"
