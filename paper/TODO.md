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
- ~~Writer emission of ColumnIndex/OffsetIndex~~ — measured at R3.5 (2026-12-16): Trino 484
  writer emits none (0/16 chunks); Spark/Iceberg 1.12.0 emits both on every chunk (16/16,
  ~0.11 % of data chunk bytes). See `paper/data/writer-study.csv`.
- ~~G4 thesis approval~~ — approved (b) conditional gains on 2026-12-16; paper body may start
  in G5.
- ~~Stock-Trino end-to-end reference~~ — measured 2026-12-16 (`paper/data/trino-reference.csv`;
  30 rows, 5 reps, alternating order).
- ~~SF10 metadata-only analysis~~ — measured 2026-12-16 (`make paper-sf10`,
  `paper/data/sf10-metadata-potential.csv`, 14 rows; sorted point 3 of 27 pages, 60,000 rows,
  est. bytes 4,948 → 3,696; unsorted no pruning).
- ~~Real dataset (D39)~~ — NYC TLC Yellow Taxi 2024-01+02 measured 2026-12-16 (`make
  paper-taxi`, `paper/data/taxi-sweep.csv`, `paper/DATASETS.md` with verified source/terms;
  no explicit per-dataset license text found — recorded as a limitation).
- G4 gaps to declare as limitations at G5 unless run: six-query TPC-H end-to-end suite;
  object-store latency/bandwidth model with sensitivity ranges; latency/CPU repetitions of
  the harness; Hilbert clustering (z-order ran).
- G4 metric presentation: `requests` counts stream read calls (not HTTP requests — S3FileIO
  buffers; Thrift page-index decoding is byte-wise); `pages_total` is 0 when a writer emitted no
  OffsetIndex (Trino files). Decide how to present both in the paper without overstating.
- G4 factor note (resolved by the sweep): at the 16 MiB file profile each file is one row group;
  the `sorted_rg4m` layout (6 RGs/file) shows L2 row-group pruning capturing part of the gain.
- Paper body, figures, slides: after thesis approval (G5).
- Unverified leads kept out of the citations: Sun et al. SIGMOD 2014 (DBLP blocked, Semantic
  Scholar rate-limited), the "Trino reader overview" page (not located), FloeScan/FloeDB (no
  public source found), a Firebolt file-format specification (none public). Re-check or drop
  before Related Work is written.
- Motivation context (user note, 2026-12-16): FloeScan (component of FloeDB) and Firebolt's
  proprietary file format — recorded in `paper/related-work-notes.md`; only the Firebolt vendor
  blog posts are citable so far.
- Experiments, numbers (`paper/data/numbers.tex`), and figures: Gates G3–G4.
- Paper body: only after G4 approval.
