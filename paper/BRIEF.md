# PAPER_PROMPT.md — one master prompt for the research paper + presentation

How to use: start Claude Code in the LakeIndex repo root (CLAUDE.md, ARCHITECTURE.md, PLAN.md present),
use plan mode, and paste everything below the line. The prompt tells Claude Code to save itself as
`paper/BRIEF.md` and to work through checkpointed gates, so you can stop and resume in later sessions
with: "Read paper/BRIEF.md and PLAN.md Phase R, then continue from the first unchecked item."

---

# TASK: research paper (+ talk) on page-level indexing for Iceberg tables

You are helping me turn the LakeIndex project into a research paper for **VLDB (PVLDB) or CIDR**, written in
**LaTeX + TikZ**, built with **Tectonic**, plus a **Beamer presentation**. Paper in `paper/`, slides in
`presentation/`. Today is mid-December 2026. My machine is a MacBook Air M5, 24 GB RAM, 1 TB SSD.

First actions, before anything else:
1. Save this entire brief verbatim to `paper/BRIEF.md`.
2. Read CLAUDE.md, ARCHITECTURE.md, PLAN.md. Add a **Phase R — Research paper** to PLAN.md (checkboxes, low-risk
   items first, `Verify:` lines, the gates G1–G5 below, a Decision-log entry per open question) and add a short
   "Research paper" pointer plus `make paper` / `make slides` / `make paper-experiments` to CLAUDE.md. Do this in plan mode and
   show me the plan before executing.

## 0. Non-negotiable rules

- **No fabrication.** Never invent results, numbers, citations, venues, deadlines or quotes. Every number in the paper
  must come from a file in `paper/data/` (or a cited source). Anything missing is written as `TODO` and listed in
  `paper/TODO.md`. Placeholder figures must be visibly labeled "ILLUSTRATIVE — not measured".
- **Every reference must be verified** against its publisher / DBLP / ACM DL / arXiv page. Keep `paper/refs.bib` with
  a `note` field `verified <url> <date>`. Unverifiable entries are deleted, not guessed.
- **Be honest about the result.** The research question may have a negative or modest answer. Do not tune the
  experiments until the answer looks good, and do not claim novelty you have not checked against related work.
- Follow CLAUDE.md: first-party code is Scala/JVM; no Python in the repo. Figures come from TikZ/pgfplots reading CSV.
  The measurement driver is Scala. Do not fork Trino or Polaris in the main repo.
- Claims ledger: maintain `paper/CLAIMS.md` mapping each factual/numeric claim → its data file+row or citation.
- Paper numbers are injected through a generated `evidence/numbers.tex` (`\newcommand` macros written by a Scala tool),
  never typed by hand.

## 1. Research question

**Does using Parquet's page-level index (ColumnIndex/OffsetIndex) together with Iceberg metadata improve scan
efficiency compared with typically used Iceberg (file-level pruning from manifests + row-group statistics)?**

Sub-questions:
- **RQ1 (benefit):** How much additional data (bytes fetched, pages, rows decoded, requests) can page-level pruning
  skip beyond Iceberg file-level + Parquet row-group pruning?
- **RQ2 (dependence):** How does the benefit depend on physical layout (unsorted vs sorted by the predicate column,
  optionally multi-column clustering), page size/page-row limits, row-group size, file size, predicate type and selectivity?
- **RQ3 (cost):** What does it cost — extra metadata bytes (column index + offset index), extra requests, planning
  overhead — and is the *net* benefit positive? Always report net, not just gross savings.
- **RQ4 (status quo):** What do stock engines and writers do today (do writers emit page indexes? do engines use
  them on Iceberg tables)? Where is the gap?
- **RQ5 (design, optional):** Would surfacing page-level summaries through Iceberg-side metadata (e.g. a sidecar or a
  Puffin blob) enable planning-time pruning into byte-range splits? Check what the Iceberg spec permits for custom
  blob types; prototype only if it is cheap, otherwise present it as design + analytic estimate. Never claim an engine
  consumes a sidecar unless tested.

Leads to re-verify (do not cite from memory): Trino's documentation states that `parquet.use-column-index` is only
supported by the Delta Lake and Hive connectors (check the pinned Trino version's docs for the Iceberg connector);
a Trino reader overview describes row-group pruning, data-page filtering and bloom filters; AWS announced Athena
support for reading Parquet column indexes on Iceberg tables in November 2025. Also verify what Iceberg's own Parquet
reader does with column indexes, what Spark/Iceberg and DuckDB do, and which writers (Trino, Spark/Iceberg, others) emit
page indexes by default.

## 2. Gate G1 — tooling and venue facts (do first, then STOP and report)

Tectonic is already installed on my machine; re-verify anyway:
- `tectonic --version`; compile a minimal document using TikZ, pgfplots, BibTeX and Beamer. Tectonic downloads its bundle
  on first use, so network may be needed. Tectonic does not run biber → use **BibTeX**. No packages that need shell-escape
  (no `minted`); use `listings`.
- Add Make targets: `make paper`, `make slides`, `make paper-clean`; document the exact tectonic command in `paper/README.md`.
- Download the **official** template for the target venue from the official site (never hand-recreate a style file) and make
  it compile under Tectonic. If the download is impossible (no network), stop and tell me what to fetch.
- Venue facts: re-check the official sites now, and write them (with URL + access date) to `paper/VENUE.md`. As of my own
  check in December 2026: PVLDB Volume 20 uses a rolling deadline on the 1st of each month with a mandatory abstract by the
  25th of the previous month; the final Volume 20 deadline is March 1, 2027; later papers go to the next volume (check its page);
  research-track Regular and EA&B papers are up to 12 pages excluding references; PVLDB is single-blind (names on the first
  page); the **initial submission must include a link to the full reproducibility package**; the template is ACM-based and
  mandatory blocks must not be omitted. CIDR 2027's deadline (Aug 2026) has passed; find the CIDR 2028 call when it exists.
  Propose a backward timeline from the deadline I choose.
- Author block: use `TODO` placeholders for name, affiliation and email; ask me. Do not guess.
- STOP after G1: report the tool status, template status, verified venue facts, and a recommendation (PVLDB vs CIDR 2028).

## 3. Gate G2 — literature and gap check (then STOP and report)

Survey, with verified citations only: Iceberg specification and scan planning; Delta Lake and Hudi data skipping; Parquet
format specification and the page-index feature; zone maps / small materialized aggregates and imprints; clustering
(z-order, Hilbert) in lakehouses; columnar-format empirical studies; lakehouse papers; learned/sidecar indexes for Parquet.
Search leads (verify each before citing): the CIDR 2021 lakehouse paper, the Delta Lake VLDB 2020 paper, Moerkotte's
small-materialized-aggregates paper (VLDB 1998), and the VLDB empirical study of columnar storage formats.
Produce `paper/related-work-notes.md` (one paragraph per work: what it does, what it does not do for page-level
pruning on Iceberg) and a one-paragraph **gap statement**. If the gap is already closed in the literature or in engines, say so;
we then reframe. STOP and report.

## 4. Experimental design (implement in a new Scala module `lakeindex-research`; nothing depends on it)

### 4.1 Compared configurations
- **B0 "typical Iceberg":** table written with default layout; Iceberg manifest/file-level pruning (use Iceberg Java
  `TableScan` planning so the baseline is genuinely Iceberg's), then Parquet row-group statistics. Also measure real
  end-to-end with **stock Trino** on the same tables.
- **B1 "typical Iceberg + sort maintenance":** Iceberg sort rewrite on the predicate column (the LakeIndex layout; also
  common practice).
- **T "page-level":** same plans plus page-level pruning via ColumnIndex/OffsetIndex.
- Because stock Trino's Iceberg connector may not use page indexes (verify), build an **I/O-accounting measurement driver**
  (Scala, Iceberg Java planning + parquet-mr reader with toggles) with pruning levels:
  L1 file-level (Iceberg) → L2 + row-group stats (+ dictionary, optional bloom) → L3 + page-level. It counts files opened,
  footer/index bytes, row groups, pages, bytes fetched (instrument the input stream and count ranged reads and requests),
  rows decoded, and verifies results. Verify the exact parquet-mr option names from its docs/source.
- Add real engines where they honestly apply (Spark+Iceberg; DuckDB if it uses page filters — check its docs). Report them
  as measured reference points, not as ablations of the measurement driver.

### 4.2 Factors
- Layout: unsorted · sorted by predicate column · (optional) multi-column Hilbert/z-order if the pinned Iceberg Spark action supports it.
- Page size / page-row limit sweep (default plus several smaller values), row-group size, target file size (16 MiB benchmark profile vs 128 MiB).
- Data: TPC-H `lineitem`/`orders` (SF1 end-to-end; SF10 for metadata-only pruning-potential analysis, and selected end-to-end
  runs if feasible); **plus one real dataset** with realistic skew/time correlation (e.g. public taxi-trip data — find and verify
  the official source and license; do not guess URLs). Document any dataset you cannot obtain.
- Predicates: point lookups; ranges at several selectivities (e.g. 0.1 %, 1 %, 10 %, 50 %); a correlated column
  (e.g. `l_receiptdate` when sorted on `l_shipdate`); two-column conjunctions; plus the six-query TPC-H regression suite for realism.
- Writer study: inspect the files that our stack actually produces (Trino writer, Spark/Iceberg writer) with the Phase 3 Parquet
  inspector: are ColumnIndex/OffsetIndex present, and what is their size relative to the file?

### 4.3 Metrics and accounting
- Hardware-independent first: files/row groups/pages touched, bytes fetched, request count, rows decoded, metadata bytes.
- **Net benefit** = bytes (and requests) saved − extra index/metadata fetched. Also report a clearly labeled *model* of
  object-store latency/bandwidth with sensitivity ranges (local RustFS has no network latency — state this as a threat to validity).
- Latency and CPU as secondary metrics: ≥ 5 repetitions, report median and IQR, randomized order, record power/thermal state.
  A fanless laptop can throttle: mark suspect runs; never mix throttled and clean runs.
- Correctness gate: every pruning level must return results identical to a full scan; include property-based tests with random
  predicates and the NaN / null / truncated-statistics cases from CLAUDE.md §3.
- Every run writes a metadata JSON (git commit, versions, hardware, container runtime, thermal/power state) next to its CSV.

### 4.4 Machine limits
Follow ARCHITECTURE §11: Spark and Trino never run at the same time, no other heavy apps during runs, AC power. Long jobs
(SF10 generation) must checkpoint/resume. Keep raw outputs in gitignored `paper/data/raw/`; commit only summary CSVs.
Provide `make paper-experiments` and an exact `REPRODUCE.md` (commands, expected runtime, disk use).

## 5. Gate G3 — pilot, then Gate G4 — decision (STOP and report at each)

- **G3:** small pilot on SF1 (a few predicates, three pruning levels, two layouts). Show me raw numbers, confirm the measurement driver's
  I/O accounting against an independent check (e.g. object-store access counts or file-size arithmetic), and the correctness gate.
- **G4 (decision gate):** after the full runs, write a one-page results summary and a proposed thesis statement. Choose honestly:
  (a) page-level pruning gives material net gains under stated conditions → Regular/CIDR-style paper;
  (b) gains are modest or conditional → Experiment/Analysis/Benchmark paper "when do page indexes help Iceberg";
  (c) no net gain → say so; a negative-result paper only if the analysis is strong. **Do not start writing the paper body until I
  approve G4.**

## 6. Paper (`paper/`)

Layout: `main.tex`, `sections/*.tex`, `figures/*.tex` (TikZ, included with `\input`), `data/` (CSV, `evidence/numbers.tex`),
`refs.bib`, `CLAIMS.md`, `TODO.md`, `VENUE.md`, `README.md`. Page budget: 12 pages excluding references (re-check at G1).

Proposed structure (adapt to the G4 outcome): Abstract · 1 Introduction (problem, gap, contributions stated as verified results) ·
2 Background (Iceberg metadata and scan planning; Parquet row group / column chunk / page / ColumnIndex / OffsetIndex; what
engines and writers do today — a verified table) · 3 Approach (pruning levels, I/O-accounting measurement driver, correctness argument,
optional Iceberg-side summary design) · 4 Methodology (datasets, layouts, factors, metrics, hardware, threats to validity) ·
5 Results (one subsection per RQ) · 6 Discussion (when it pays off, cost model, recommendations to writers, engines and the
Iceberg spec) · 7 Related work · 8 Conclusion · Artifact/reproducibility statement as required by the template.

TikZ figures (grayscale-safe, readable at column width, consistent fonts): (F1) the Iceberg metadata hierarchy
(table metadata → manifest list → manifests → data files) next to the Parquet hierarchy (row groups → column chunks → pages),
marking where each pruning level acts; (F2) a layout illustration — page min/max ranges in unsorted vs sorted data, showing
why sorting changes page skippability; (F3) the pruning funnel (files → row groups → pages → bytes); (F4+) pgfplots result
charts read from `paper/data/*.csv`.

Writing rules: plain, precise, no hype; define terms once; state limitations plainly; no "novel/first" claims unless G2 supports them;
cite for every non-obvious statement; keep the abstract and introduction consistent with the actual results.

## 7. Presentation (`presentation/`)

Beamer, 16:9, a ~20-minute talk of about 15–18 slides (also a trimmed 10-minute variant behind a flag). Story: problem → gap →
approach → key results → takeaways. Reuse the paper's TikZ figures (shared `figures/` via `\graphicspath` or `\input`), add speaker
notes, introduce no number that is not in the paper. `make slides` must build with Tectonic.

## 8. Gate G5 — final quality checks (then STOP and report)

- `make paper` and `make slides` build cleanly under Tectonic; list remaining warnings.
- Page count within the limit excluding references; mandatory template blocks present; fonts embedded; figures legible at print size.
- Every `\cite` resolves; every bib entry is verified; `CLAIMS.md` covers every number and factual claim; no `TODO` left in the paper body.
- Reproducibility package ready (`REPRODUCE.md`, scripts, license, artifact-link placeholder) — PVLDB v20 requires the link at initial submission.
- Final report: what was run, what was not, known weaknesses, and a reviewer-style critique of the paper's weakest claims.

## 9. Working agreement

Work in plan mode first. After each gate, stop, summarize in under 40 lines, and wait for my go-ahead. Tick PLAN.md Phase R
checkboxes only after their `Verify:` ran. Keep commits small. If an assumption in this brief is wrong (for example an engine
*does* use page indexes on Iceberg), report it immediately instead of working around it.
