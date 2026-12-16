# TODO.md — open items for the paper

Per `paper/BRIEF.md` §0: anything missing from the paper is written as `TODO` in the source and
listed here.

- ~~Author block~~ — supplied by the user 2026-12-16; set in `paper/main.tex` (city/country
  defaulted to Dhaka, Bangladesh for the class; adjust on request).
- ~~Venue facts and template~~ — recorded at G1 in `paper/VENUE.md`.
- ~~Related work, gap statement, status-quo table~~ — Gate G2; see `paper/related-work-notes.md`
  and `paper/refs.bib` (23 verified entries, BibTeX-checked 2026-12-16).
- G5 check: ACM-Reference-Format prints the `note = {verified ...}` field in the rendered
  bibliography (observed in the G2 BibTeX check). Decide how to suppress verification notes in
  the final PDF while keeping them in `refs.bib` (e.g. strip notes into a temp .bib during build).
- Writer emission of ColumnIndex/OffsetIndex on our stack: measured at R3.5 (documented options
  state no default).
- Unverified leads kept out of the citations: Sun et al. SIGMOD 2014 (DBLP blocked, Semantic
  Scholar rate-limited), the "Trino reader overview" page (not located), FloeScan/FloeDB (no
  public source found), a Firebolt file-format specification (none public). Re-check or drop
  before Related Work is written.
- Motivation context (user note, 2026-12-16): FloeScan (component of FloeDB) and Firebolt's
  proprietary file format — recorded in `paper/related-work-notes.md`; only the Firebolt vendor
  blog posts are citable so far.
- Experiments, numbers (`paper/data/numbers.tex`), and figures: Gates G3–G4.
- Paper body: only after G4 approval.
