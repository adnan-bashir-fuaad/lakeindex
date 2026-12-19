# TODO.md — open items for the paper

Per `paper/BRIEF.md` §0: anything missing from the paper is written as `TODO` in the source and
listed here. Resolved items are struck through, not deleted.

## Open

- Artifact link in the Reproducibility paragraph is a placeholder; fill it with the
  reproducibility-package URL before submission (required at initial submission). The license
  decision is still open in `REPRODUCE.md`.
- Re-check typed configuration numbers (target file sizes, page-row limits, selectivity design
  points, and the versions Trino 484 / Iceberg 1.12.0 / DuckDB 2.0) if any pinned version
  changes before submission; they are stated in prose, not macros.

## Resolved

- ~~Author block~~ — supplied by the user 2026-12-16; set in `paper/main.tex` (city/country
  defaulted to Dhaka, Bangladesh for the class; adjust on request).
- ~~Venue facts and template~~ — recorded at G1 in `paper/VENUE.md`.
- ~~Related work, gap statement, status-quo table~~ — Gate G2; see `paper/related-work-notes.md`
  and `paper/refs.bib` (23 verified entries, BibTeX-checked 2026-12-16).
- ~~G5 check: ACM-Reference-Format prints the `note = {verified ...}` field~~ — resolved in
  `paper/main.tex`: `\providecommand{\shownote}[1]{}` makes the note printer a no-op while
  `refs.bib` keeps the verification notes.
- ~~Writer emission of ColumnIndex/OffsetIndex~~ — measured at R3.5 (2026-12-16): Trino 484
  writer emits none (0/16 chunks); Spark/Iceberg 1.12.0 emits both on every chunk (16/16,
  ~0.11 % of data chunk bytes). See `paper/data/writer-study.csv`.
- ~~G4 thesis approval~~ — approved (b) conditional gains on 2026-12-16; paper body written.
- ~~Stock-Trino end-to-end reference~~ — measured 2026-12-16 (`paper/data/trino-reference.csv`;
  30 rows, 5 reps, alternating order).
- ~~SF10 metadata-only analysis~~ — measured 2026-12-16 (`make paper-sf10`,
  `paper/data/sf10-metadata-potential.csv`, 14 rows; sorted point 3 of 27 pages, 60,000 rows,
  est. bytes 4,948 → 3,696; unsorted no pruning).
- ~~Real dataset (D39)~~ — NYC TLC Yellow Taxi 2024-01+02 measured 2026-12-16 (`make
  paper-taxi`, `paper/data/taxi-sweep.csv`, `paper/DATASETS.md` with verified source/terms;
  no explicit per-dataset license text found — recorded as a limitation).
- ~~G4 gaps to declare as limitations at G5 unless run~~ — declared in the Discussion
  Limitations paragraph (six-query end-to-end, object-store latency model, measurement driver latency
  repetitions, Hilbert clustering).
- ~~G4 metric presentation: requests and pages_total~~ — Threats states that read calls on the
  instrumented stream are not HTTP requests; the RQ1 unsorted baseline states that files
  without a page index cannot be page-pruned, so no page count is reported for them.
- ~~G4 factor note~~ — resolved by the sweep: at the 16 MiB profile each file is one row group;
  the `sorted_rg4m` layout (6 RGs/file) shows L2 row-group pruning capturing part of the gain.
- ~~Paper body, figures, slides~~ — written at G5; figures F1–F4 from CSV.
- ~~Unverified leads kept out of the citations~~ — related work was written without them; they
  remain uncited (Sun et al. SIGMOD 2014, the "Trino reader overview" page, a Firebolt
  file-format specification).
- ~~FloeScan / FloeDB public sources~~ — found and recorded 2026-12-19 (Floe blog update, CMU
  Database Group event pages, secondary talk writeup) in `paper/related-work-notes.md` and
  `paper/refs.bib`; vendor/talk material, not cited in the paper body.
- ~~Motivation context (user note, 2026-12-16)~~ — FloeScan/Firebolt notes are in
  `paper/related-work-notes.md`; only the verified Firebolt vendor blog posts are cited in the
  paper body, with an explicit "vendor systems" qualifier.
- ~~Experiments, numbers (`paper/data/numbers.tex`), and figures~~ — Gates G3–G4 complete.
- ~~Paper body: only after G4 approval~~ — done.
- ~~Hand-typed numbers in abstract/intro/results~~ — post-G5 writing pass macro-ized all
  measured numbers (149 generated macros); see `CLAIMS.md`.
