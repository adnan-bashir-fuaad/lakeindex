# CLAUDE.md — LakeIndex

LakeIndex is a Scala 2.13 / JVM, Iceberg-native, index-first data-skipping layer for lakehouse
workloads (including agentic probe workloads). It joins Iceberg metadata, Parquet physical layout
and observed query workload to build derived, immutable sidecar indexes without rewriting data,
serve conservative lookup/synopsis results, and (only when policy opts in) recommend safe
Iceberg layout rewrites.

It is **not** a database, SQL engine, catalog replacement or new data-file format. Sidecars are
derived, rebuildable LakeIndex metadata (never Iceberg table state). A first-party reference scan
adapter (`lakeindex-adapter`, HTTP protocol consumer reading candidate Parquet row ranges) exists
and is tested end to end; a Trino/DuckDB plugin or Velox native connector is not claimed.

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
sbt headerCreateAll                   # write/refresh SPDX headers in Scala sources (Phase L)
sbt headerCheckAll                    # header gate; part of sbt ci (Phase L)
sbt ci                                # alias: fmtCheck; headerCheckAll; compile; test
sbt "advisor/test"                    # one module
sbt "advisor/testOnly *CostModelSpec" # one suite
sbt evicted                           # run after ANY dependency change
make license-check                    # headers + dependency licenses vs deny list + completeness (Phase L)

# --- integration tests (need `make infra-up`) ---
sbt itest                             # alias: runs tests tagged lakeindex.tags.Integration

# --- local infra + benchmark (see ARCHITECTURE §11 for the machine profile) ---
make doctor                           # checks JDK, arch, Docker VM memory, power source; run first
make infra-up
make infra-down                       # keeps seeded volumes
make bench-seed                       # ONE-TIME SF1 materialization; outside the 30-min budget
make bench-quick                      # full evaluation; hard deadline 27 min, ceiling 30 min
make bench-clean CONFIRM=yes          # placeholder only: exits "not implemented" (deletes nothing)
# bench-quick needs user-supplied TPC-H queries; see bench/tpch-sf1-quick/queries/README.md

# --- sidecar/agentic evaluation profiles (not the 30-min bench contract) ---
make index-experiment                 # local, no infra
make wide-sensitivity                 # local wide-table point-projection fixture (Phase 8.8b)
make bench-agentic                    # local fixture agentic probe trace over HTTP lookup service + gates
make bench-agentic-real               # real-dataset agentic profile (needs live infra + registered tables)

# --- CLI (after `sbt controlPlane/stage` there is a ./lakeindex launcher; prefer it over sbt run) ---
./lakeindex sync --catalog polaris --namespace bench_base
./lakeindex workload ingest --source trino-events
./lakeindex advisor plan --workload bench/tpch-sf1-quick/workload.yaml \
                         --policy bench/tpch-sf1-quick/policy.yaml --dry-run
./lakeindex index build --catalog polaris --namespace bench_base [--bloom-fields 1,2]
./lakeindex index watch --catalog polaris --namespace bench_base --interval-seconds 30
./lakeindex index status --namespace bench_base
./lakeindex index lookup --request request.json
./lakeindex index serve --host 127.0.0.1 --port 8092 [--max-concurrent-requests 8]
./lakeindex maintenance rewrite --table ns.name --sort-column col \
                                --policy policy.limited.yaml [--dry-run | --confirm]
./lakeindex-adapter query --lookup-url http://127.0.0.1:8092 \
                          --request request.json [--out report.json] [--skip-baseline]

# --- quickstart: NYC TLC + DuckDB + Iceberg (see PLAN-quickstart.md, quickstart/README.md) ---
# Separate 4 GB Docker/Colima VM, mutually exclusive with the 12 GiB product stack.
# Prerequisite once: python3.12 -m venv quickstart/.venv && \
#                    quickstart/.venv/bin/pip install -r quickstart/requirements.txt
cp .env.example .env
docker compose --env-file versions.env --env-file .env -f quickstart/compose.yaml up -d --build --wait
quickstart/.venv/bin/python quickstart/load_data.py
quickstart/.venv/bin/python quickstart/build_indexes.py
quickstart/.venv/bin/python quickstart/run_queries.py --mode both
```

`PLAN-quickstart.md` is the quickstart plan, Phase 0 audit findings and decision log;
`quickstart/README.md` documents prerequisites, the memory contract, troubleshooting and
teardown. The five quickstart commands above are verified. Host-side Python under `quickstart/`
is the documented exception to the Python restriction below.

CLI safety: `sync` never mutates tables; `advisor plan` is dry-run by default and recommends
sidecar index actions + guidance (no data rewrites unless a policy sets
`recommend_rewrites: true` or `limited_rewrites: true`; the TPC-H benchmark profile opts into
the legacy path and `policy.limited.yaml` enables bounded limited rewrites); `index build`
writes only derived sidecar artifacts under the LakeIndex prefix plus registry rows and never
commits, rewrites or deletes Iceberg data files; `index serve` exposes the engine-neutral
lookup/synopsis protocol v1 over HTTP (`LAKEINDEX_LOOKUP_TOKEN` enables optional bearer auth);
`maintenance rewrite` is dry-run by default and only `--confirm` executes a policy-gated Spark
rewrite; `bench clean` is explicit. Sidecar storage needs LakeIndex-owned S3 credentials
(`LAKEINDEX_INDEX_S3_ACCESS_KEY`/`SECRET`; static-mode or local RustFS fallback); table-vended
Polaris credentials are table-scoped and cannot access the `_lakeindex` prefix.

Note on the pre-existing CLI contract: `maintenance apply --plan <PLAN_ID> --confirm` was listed
from Phase 0a but was never wired into `lakeindex-control-plane` and still does not exist. Do
not document or claim that command as available. Manual rewrite execution is
`maintenance rewrite` (limited/legacy policy preview and `--confirm`) or the maintenance backend
classes / `SortedLayoutPrep` (programmatic / test paths).

```bash
# --- research paper (Phase R; contract: paper/BRIEF.md) ---
make paper                            # paper/ via TeX Live 2026 (pdflatex + bibtex)
make whitepaper                       # practitioner white paper (Phase W); TeX Live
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

Packaging (Phase P): `make package` builds the Spark assembly JAR and Spark-free CLI staging; `make docker` builds the local image; `.github/workflows/release.yml` is the tag-only release pipeline.

## 2. Hard constraints

- First-party code is Scala 2.13 on JDK 21 (LakeIndex service and Spark job). No Rust, C++,
  Python or other native runtime in first-party MVP modules. No Velox native integration.
- Python is allowed only inside `video/`, a documentation artifact outside the sbt build, and
  the host-side `quickstart/` scripts documented in `PLAN-quickstart.md`.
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
- Agentic telemetry stays literal-free: probe/session IDs and intent are bounded labels;
  lookup telemetry stores predicate shape + SHA-256 hash only; never persist raw briefs,
  literals or predicates. Lookup auth tokens (`LAKEINDEX_LOOKUP_TOKEN`) are never logged or
  echoed.
- Licensing (Phase L, §9): never add a dependency on the deny list (GPL, AGPL, SSPL, BSL/BUSL,
  Commons Clause, any NonCommercial license; LGPL only if dynamically linked and approved by the
  user) — re-run `make license-check` in the same change; never paste third-party code, queries,
  data or configs without recording the upstream license and keeping its notices.

## 3. Iceberg correctness (overrides performance; details in ARCHITECTURE §7–8)

- Iceberg metadata is the authority for table state. Never list object-store prefixes to find live files.
- Identity = table UUID + field IDs (never names). Key derived state by table UUID, data-file
  identity, field ID and inspector/index version.
- Every plan records its exact source snapshot ID. Verify the table still matches before commit;
  on incompatible change, replan or fail safely. Never blindly retry non-idempotent commits.
- Pruning is conservative: false positives fine, false negatives are correctness bugs. Unknown,
  null, NaN, truncated or unsupported stats are never proof that a file/page is irrelevant.
- Missing, stale, corrupt, incomplete, unsupported-version or identity-mismatched sidecar index
  metadata means a normal-scan fallback, never missing rows. Sidecars are keyed by table UUID +
  file identity (path, size) + field ID + index type + format/builder version, are never
  authoritative table state, and never bypass Iceberg authorization. Never delete sidecars whose
  data file is referenced by any live snapshot/branch/tag.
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
| SQL parsing | first-party fixture tests for workload SQL patterns |
| Rewrite | Spark local-mode rewrite → Trino read → result comparison |
| Benchmark | deadline, partial-report, result-equivalence tests |
| New-file license declarations, dependency license changes | `sbt headerCreateAll`; `make license-check` |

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
  figures are TikZ/pgfplots reading CSV; the measurement driver is Scala (`lakeindex-research`);
  no Python in the repo outside `video/`.
- Long explanatory talk (Phase R-slides): contract `presentation/BRIEF.md`; gates S1–S4 and
  checklist in `PLAN.md` Phase R-slides (D42: TeX Live, not the brief's Tectonic assumption).
  Theme in `presentation/preamble/theme.tex`, shared TikZ styles in
  `presentation/preamble/tikz-styles.tex`; speaker notes on every frame; numbers only via
  `evidence/numbers.tex`; `make slides-lint` must stay green.
- Slide diagrams (Phase F): all rules for arrows/nodes/spacing/fonts/labels/scaling/overlays,
  the shared vocabulary styles and `\debugdiagramstrue` mode are in
  `presentation/README.md` "Diagram rules"; the single style source is
  `presentation/preamble/tikz-styles.tex`. Run `make figures-check` before committing any
  diagram change; `make slides-notes` is the notes-only build.

## 9. Licensing (Phase L)

- License map (reasons and exceptions in `LICENSING-AUDIT.md`; machine-readable in `REUSE.toml`):
  first-party code, build files, scripts and configs → **Apache-2.0** (`LICENSE`); repository
  documentation and `presentation/` sources and diagrams → **CC-BY-4.0**; benchmark result data
  (`paper/data/`, benchmark report fixtures) → **CC-BY-4.0**; `paper/` is an unlicensed draft
  manuscript — © 2026 Adnan Bashir, all rights reserved, the venue rights block governs the
  published version (`paper/LICENSE-NOTE.md`, `LicenseRef-LakeIndex-Paper-Draft`). License texts
  live in `LICENSES/`.
- Headers: every code file carries the short SPDX form (`SPDX-FileCopyrightText: 2026 Adnan Bashir`
  + `SPDX-License-Identifier: Apache-2.0`). New or edited Scala files: run `sbt headerCreateAll`;
  `sbt ci` fails without the header (`headerCheckAll`). Files that cannot carry comments (CSV,
  JSON goldens, `.tex`, `.bib`, `.cls`, `.gitkeep`) stay annotation-only in `REUSE.toml`.
- Never add comment headers to `infra/trino/jvm.config` (each line is a JVM argument) or
  `modules/**/db/migration/*.sql` (the runner checksums applied files); `REUSE.toml` covers them.
- Completeness: every tracked file must carry in-file SPDX tags or match a `REUSE.toml`
  annotation (REUSE spec 3.2; the last matching annotation wins). `make license-check` enforces
  this together with `headerCheckAll` and the dependency license report against the deny list.
- Dependencies: a missing or unknown license in the report fails the check — resolve it
  explicitly, never ignore it; re-run `make license-check` in the same change as any dependency
  addition.
- Third-party material: keep it visibly separate from first-party content — `LicenseRef-*` in
  `REUSE.toml`, its text in `LICENSES/`, upstream notices preserved. Known in-tree third-party:
  `paper/cidr-2027.cls` (verbatim, never edit). TPC-H query text is not distributed; users supply
  it locally under TPC's terms (D48), and the files are gitignored.
