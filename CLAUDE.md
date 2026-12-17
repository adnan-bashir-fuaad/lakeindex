# CLAUDE.md — LakeIndex

LakeIndex is a Scala 2.13 / JVM, Iceberg-native storage optimization layer. It joins Iceberg
metadata, Parquet physical layout and observed query workload to recommend and safely apply
storage-layout improvements (sort / bin-pack rewrites).

It is **not** a database, SQL engine, catalog replacement or new data-file format.

Read before architectural changes:

- `ARCHITECTURE.md` — boundaries, invariants (§7–8), benchmark design (§10), local profile (§11).
- `PLAN.md` — phases, checkboxes, decision log. **Start at its "Current focus" section.**

If code and docs disagree, do not silently pick one. Name the inconsistency and fix the doc in
the same change.

## 1. Commands

The commands below are the contract established in Phase 0a. If one does not exist yet, say so
and fix the build — do not invent a substitute and do not document a different command.

```bash
# --- build / test (no infra needed) ---
sbt compile
sbt test                              # unit tests only (excludes lakeindex.tags.Integration)
sbt fmtCheck                          # alias: scalafmtCheckAll + scalafmtSbtCheck
sbt scalafmtAll                       # format
sbt ci                                # alias: fmtCheck; compile; test
sbt "advisor/test"                    # one module
sbt "advisor/testOnly *CostModelSpec" # one suite
sbt evicted                           # run after ANY dependency change

# --- integration tests (need `make infra-up`) ---
sbt itest                             # alias: runs tests tagged lakeindex.tags.Integration

# --- local infra + benchmark (see ARCHITECTURE §11 for the machine profile) ---
make doctor                           # checks JDK, arch, Docker VM memory, power source; run first
make infra-up
make infra-down                       # keeps seeded volumes
make bench-seed                       # ONE-TIME SF1 materialization; outside the 30-min budget
make bench-quick                      # full evaluation; hard deadline 27 min, ceiling 30 min
make bench-clean CONFIRM=yes          # benchmark-only tables/volumes; never customer data

# --- CLI (after `sbt controlPlane/stage` there is a ./lakeindex launcher; prefer it over sbt run) ---
./lakeindex sync --catalog polaris --namespace bench_base
./lakeindex workload ingest --source trino-events
./lakeindex advisor plan --workload bench/tpch-sf1-quick/workload.yaml \
                         --policy bench/tpch-sf1-quick/policy.yaml --dry-run
./lakeindex maintenance apply --plan <PLAN_ID> --confirm
```

CLI safety: `sync` never mutates tables; `advisor plan` is dry-run by default; `maintenance apply`
needs a plan ID and explicit confirmation; `bench clean` is explicit.

```bash
# --- research paper (Phase R; contract: paper/BRIEF.md) ---
make paper                            # paper/ via TeX Live 2026 (pdflatex + bibtex)
make slides                           # long explanatory talk (Phase R-slides, presentation/slides.tex)
make slides-short                     # trimmed ~20-minute path (\ifshort)
make slides-handout                   # handout + speaker-notes PDF
make slides-notes                     # speaker-notes-only PDF (Phase F, F1.2)
make slides-lint                      # frame notes / glossary order / placeholder check
make slides-script                    # English talk-script.md from speaker notes
make figures-check                    # diagram audit: every TikZ figure + full deck (Phase F)
make paper-smoke                      # toolchain smoke documents
make paper-clean                      # remove LaTeX build outputs
make paper-experiments                # SF1 pilot scans + writer study (needs infra + bench-seed)
make paper-sf10                       # SF10 metadata-only pruning analysis (long job)
make paper-taxi                       # NYC TLC taxi real-dataset sweep (downloads 2 files)
```

## 2. Hard constraints

- First-party code is Scala 2.13 on JDK 21 (LakeIndex service and Spark job). No Rust, C++,
  Python or other native runtime in first-party MVP modules. No Velox native integration.
- Trino runs in its own container with its own JDK. Never load Trino classes into the LakeIndex
  JVM; talk to it over JDBC/HTTP only.
- Apache Polaris via Iceberg REST / Iceberg Java abstractions only. PostgreSQL holds LakeIndex
  operational state only, never the authoritative catalog.
- Iceberg v2 + Parquet only. No proprietary file format. No forks of Trino or Polaris.
- Versions live **only** in `versions.env` and `project/Dependencies.scala`. Exact pins, no
  floating `latest` tags. Do not repeat version numbers in docs or scripts.
- Spark dependencies only in `lakeindex-maintenance-spark`. Dependencies point inward to
  `lakeindex-model`; no cycles. Shared types move into the model module.
- No ML in the advisor. No automatic partition-spec changes. No immediate file cleanup after rewrite.

## 3. Iceberg correctness (overrides performance; details in ARCHITECTURE §7–8)

- Iceberg metadata is the authority for table state. Never list object-store prefixes to find live files.
- Identity = table UUID + field IDs (never names). Key derived state by table UUID, data-file
  identity, field ID and inspector/index version.
- Every plan records its exact source snapshot ID. Verify the table still matches before commit;
  on incompatible change, replan or fail safely. Never blindly retry non-idempotent commits.
- Pruning is conservative: false positives fine, false negatives are correctness bugs. Unknown,
  null, NaN, truncated or unsupported stats are never proof that a file/page is irrelevant.
- Missing, stale or corrupt index metadata means a normal scan, never missing rows.
- Preserve delete-file semantics, partition specs, schema IDs and sort-order metadata. Never
  delete files that any live snapshot/branch/tag may reference.

## 4. Coding standards

- Immutable case classes, pure functions for domain logic. Typed IDs (`TableUuid`, `SnapshotId`,
  `FieldId`, `DataFileId`, `QueryFingerprint`, `OptimizationPlanId`), not raw strings.
- `Either` / typed error ADTs for expected failures; exceptions only for unexpected infrastructure errors.
- IO boundaries explicit; bounded concurrency and explicit timeouts on catalog, object-store and JDBC calls.
- Structured logs with table UUID, snapshot ID, job ID, query ID. Never log credentials, tokens or
  unredacted query literals.
- SQL and benchmark queries live in resource files, never concatenated into source.
- Comments explain invariants and non-obvious Iceberg behavior, not syntax.
- Time-dependent code takes an injectable monotonic clock (needed for deadline tests).

## 5. Testing: add the narrowest useful test

| Behavior | Test |
|---|---|
| Pure transformations, advisor, deadline logic, result comparison | unit |
| Parquet metadata handling | fixture files with known statistics |
| Polaris / Iceberg API / snapshot / concurrent commit | integration (`sbt itest`); never mock Iceberg transaction semantics |
| SQL parsing | fixture tests for all six TPC-H queries |
| Rewrite | Spark local-mode rewrite → Trino read → result comparison |
| Benchmark | deadline, partial-report, result-equivalence tests |

## 6. Workflow for every task

1. Re-read the relevant `ARCHITECTURE.md` / `PLAN.md` sections; identify impacted modules and invariants.
2. Pick the next unchecked item in `PLAN.md`. Make the smallest coherent change.
3. Add or update tests. Run `sbt ci` (plus `sbt itest` if Iceberg/Polaris/Spark/Trino behavior is touched).
4. Tick a `PLAN.md` checkbox **only** after its `Verify:` command actually passed. Update "Current
   focus". Record decisions in the Decision log; record measured numbers in the Measurements log.
5. Update docs and CLI examples if behavior changed.
6. Report what was run and what was **not** run. Never claim a benchmark or integration test
   passed unless it was executed. Never invent metrics — mark them `unavailable`.

## 7. Machine profile (target: MacBook Air M5, 24 GB, 1 TB)

- The 30-minute evaluation is a hard requirement on this machine. Do not add stages or
  repetitions without updating the budget table in `PLAN.md` and `ARCHITECTURE.md` §10.6.
- Memory is tight: Spark maintenance and the paired Trino query phase never run concurrently.
  Heap/limit numbers are in ARCHITECTURE §11; change them only with a measurement in the
  Measurements log.
- Images must be arm64-native (no emulation). Benchmarks run on AC power; `make bench-quick`
  wraps `caffeinate`. Do not run other heavy applications during a measured run.
- Benchmark numbers from a thermally throttled or battery-powered run are marked suspect, not reported as clean.

## 8. Research paper (Phase R)

- Contract: `paper/BRIEF.md` (gates G1–G5; STOP and report after each gate). Checklist, gates and
  open decisions D37–D40 live in `PLAN.md` Phase R; verified venue facts in `paper/VENUE.md`.
- No fabricated numbers or citations: every paper number comes from `paper/data/` (generated
  `numbers.tex`) or a verified citation; `paper/CLAIMS.md` maps each claim to its source.
  Unverified bib entries are deleted, not guessed. Missing items are `TODO` (`paper/TODO.md`).
- Honest result: a modest or negative answer is acceptable; the thesis is chosen at G4 and the
  user approves it before any paper body is written.
- Toolchain: TeX Live (D37); BibTeX, not biber; no shell-escape packages, `listings` not `minted`;
  figures are TikZ/pgfplots reading CSV; the experiment harness is Scala (`lakeindex-research`);
  no Python in the repo.
- Long explanatory talk (Phase R-slides): contract `presentation/BRIEF.md`; gates S1–S4 and
  checklist in `PLAN.md` Phase R-slides (D42: TeX Live, not the brief's Tectonic assumption).
  Theme in `presentation/preamble/theme.tex`, shared TikZ styles in
  `presentation/preamble/tikz-styles.tex`; speaker notes on every frame; numbers only via
  `paper/data/numbers.tex`; `make slides-lint` must stay green.
- Slide diagrams (Phase F): all rules for arrows/nodes/spacing/fonts/labels/scaling/overlays,
  the shared vocabulary styles and `\debugdiagramstrue` mode are in
  `presentation/README.md` "Diagram rules"; the single style source is
  `presentation/preamble/tikz-styles.tex`. Run `make figures-check` before committing any
  diagram change; `make slides-notes` is the notes-only build.
