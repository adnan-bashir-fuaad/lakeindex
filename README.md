# LakeIndex

**Iceberg-native storage optimization for analytical lakehouses.**

LakeIndex joins three knowledge planes — Iceberg table state, Parquet physical layout, and the
observed query workload — to recommend and safely apply storage-layout improvements (sorted and
bin-packed rewrites). The point is that **stock** Iceberg/Parquet readers already exploit good
physical layout: no custom reader, no forked engine, no new file format.

> **Research prototype — not production-ready.** The evidence comes from single-laptop
> benchmarks on small datasets. No support, SLA or production compatibility guarantee is offered.

Status: research prototype. Product track through the Phase 7 exit gate (paired evaluation
pipeline); paper track through Gate G5. See [Status](#status) below.

**License:** mixed by content type — Apache-2.0 for code, CC-BY-4.0 for documentation,
the white paper and benchmark data, and all rights reserved for the `paper/` draft. See
[License](#license) for the full map; TPC-H query text is not distributed.

## What LakeIndex is — and is not

LakeIndex provides the storage-side intelligence that analytical databases normally couple to a
proprietary storage engine: Iceberg snapshot/manifest intelligence, Parquet layout inspection,
workload capture and analysis, query-aware layout recommendations, and Iceberg-safe compaction
and sorting.

It is deliberately **not**:

- a SQL database or execution engine (Trino stays the engine, unmodified);
- a catalog replacement (Apache Polaris stays the catalog, used via Iceberg REST only);
- a new data-file format (Iceberg v2 + Parquet only, no proprietary layout);
- a general-purpose ETL platform.

First-party code is Scala 2.13 on JDK 21. Trino runs in its own container with its own JDK and
is reached over JDBC/HTTP only. Exact dependency versions live only in `versions.env` and
`project/Dependencies.scala`.

## How it works

| Plane | Authority | What LakeIndex learns |
|---|---|---|
| Logical table state | Iceberg + Polaris | Snapshots, schema/field IDs, partition specs, manifests, data/delete files, file metrics |
| Physical layout | Parquet files + object store | Row groups, column chunks, encodings, min/max/null stats, page indexes when present, real sort locality |
| Observed workload | Engine telemetry + SQL | Predicate/projection frequency, join keys, bytes read, CPU and elapsed time |

The pipeline (all steps driven by the `./lakeindex` CLI):

1. **`sync`** — read-only inventory of snapshots, manifests and data files from the catalog.
2. **`workload ingest`** — Trino query events, parsed best-effort and normalized into
   predicate/projection observations.
3. **`advisor plan`** — a deterministic, policy-driven cost model ranks candidate sort /
   bin-pack rewrites into a versioned, immutable plan. Dry-run by default.
4. **`maintenance apply`** — a Spark (local-mode) job rewrites data files through Iceberg's own
   rewrite operations, behind explicit plan ID + confirmation.
5. **`bench-quick`** — a paired baseline/optimized evaluation with result-equivalence gates and a
   hard deadline, producing a JSON/CSV/Markdown report.

### Iceberg correctness (non-negotiable)

- Iceberg metadata is the authority for table state; object-store listings are never used to
  find live files.
- Identity is table UUID + field IDs, never names; derived state is keyed by table, data-file,
  field and inspector/index version.
- Every plan records its exact source snapshot ID and is re-verified before commit.
- Pruning is conservative: unknown, null, NaN, truncated or unsupported stats are never proof of
  irrelevance. Missing or corrupt index metadata means a normal scan, never missing rows.
- Delete-file semantics, partition specs, schema IDs and sort-order metadata are preserved; files
  referenced by any live snapshot/branch/tag are never deleted.

Full invariants: `ARCHITECTURE.md` §7–8.

## Status

- **Product track — Phase 7 exit gate passed (2026-12-16).** The full `make bench-quick`
  evaluation completed twice on AC power on the target machine (MacBook Air M5, 24 GB): 63 s and
  56 s wall (budget ≤ 30 min), 6/6 TPC-H SF1 queries result-equivalent, bytes-read reduction
  0.611 / 0.612, latency ratio 0.953 / 1.028 — latency is a trend signal, no fixed speedup is
  promised. Measured numbers live in the `PLAN.md` Measurements log; reports under
  `bench/results/` are gitignored.
- **Deferred:** the standard-compatible index registry (Phase 8) and engine integration roadmap
  (Phase 9) wait for a benchmark-backed need.
- **Research track — Phase R, all gates G1–G5 complete (2026-12-17).** See
  [Research paper](#research-paper-phase-r).

## Quick start

Prerequisites: macOS arm64, JDK 21, `sbt`, and a Docker/Colima VM. `make doctor` checks the
profile (JDK, arch, VM memory, power source, free disk); the full machine profile and memory
caps are in `ARCHITECTURE.md` §11. All containers are arm64-native (no emulation) and
memory-capped.

```bash
cp .env.example .env   # local Polaris / PostgreSQL / RustFS settings
make doctor            # run this first
make infra-up          # Trino, Polaris, PostgreSQL, RustFS
make bootstrap         # Polaris catalog + object-store bucket (idempotent)
make bench-seed        # TPC-H SF1 -> Iceberg v2/Parquet in bench_base (one-time, outside the eval budget)
make bench-quick       # full evaluation: profile -> plan -> rewrite -> paired runs -> report
```

`make bench-quick` also needs the six TPC-H query files. They are not distributed with this
repository because TPC's public terms grant no license for the query text; obtain them from TPC
under TPC's terms and place them as described in `bench/tpch-sf1-quick/queries/README.md`.

Build and test without infrastructure:

```bash
sbt compile
sbt test        # unit tests only
sbt fmtCheck    # scalafmtCheckAll + scalafmtSbtCheck
sbt ci          # fmtCheck; compile; test
sbt evicted     # run after ANY dependency change
```

With `make infra-up` running: `sbt itest` (tests tagged `lakeindex.tags.Integration`), and the
benchmark above. `make bench-clean CONFIRM=yes` removes benchmark tables/volumes only — never
point this pipeline at customer data.

## CLI

After `sbt controlPlane/stage` there is a `./lakeindex` launcher (prefer it over `sbt run`):

```bash
./lakeindex sync --catalog polaris --namespace bench_base
./lakeindex workload ingest --source trino-events
./lakeindex advisor plan --workload bench/tpch-sf1-quick/workload.yaml \
                         --policy bench/tpch-sf1-quick/policy.yaml --dry-run
./lakeindex maintenance apply --plan <PLAN_ID> --confirm
```

Safety model: `sync` never mutates tables; `advisor plan` is dry-run by default;
`maintenance apply` needs a plan ID and explicit confirmation.

## Evaluation contract

- `make bench-quick` must finish — start to report written — in **≤ 30 minutes** on the target
  machine. The runner enforces a 27-minute hard deadline and writes a partial report on timeout.
  Image pulls, container setup and SF1 seeding are one-time bootstrap, outside the budget.
- Correctness (result equivalence) is a hard gate; latency is a trend signal. The benchmark
  proves or disproves the hypothesis — no speedup is promised in advance.
- Memory is tight: the Spark maintenance phase and the paired Trino query phase never run
  concurrently. `make bench-quick` wraps `caffeinate`; benchmarks run on AC power only, and
  numbers from throttled or battery-powered runs are marked suspect.
- The stage budget allocation is in `PLAN.md` (Evaluation contract).

## Repository layout

| Path | Content |
|---|---|
| `modules/` | SBT modules: `lakeindex-model` (typed IDs, pure domain), `lakeindex-catalog-iceberg`, `lakeindex-parquet`, `lakeindex-workload`, `lakeindex-metadata`, `lakeindex-advisor`, `lakeindex-maintenance-spark`, `lakeindex-control-plane`, `lakeindex-benchmark`, `lakeindex-research` (measurement driver) |
| `bench/` | TPC-H SF1 quick suite: SQL queries, `workload.yaml`, `policy.yaml` |
| `infra/` | Container definitions and bootstrap configuration |
| `scripts/` | Bench, paper-experiment and LaTeX build scripts |
| `paper/`, `presentation/` | Research paper and slides (Phase R) |
| `policy.default.yaml` | Default advisor policy |
| `versions.env`, `project/Dependencies.scala` | the only version sources |

Module dependency direction (details in `ARCHITECTURE.md` §3.2) — `lakeindex-model` has no
infrastructure dependencies; everything points inward; no cycles.

## Research paper (Phase R)

`paper/` holds a complete draft (built with the official CIDR 2027 LaTeX class) and
`presentation/` the matching slide deck. Every paper number is generated from committed CSV
summaries into `paper/data/numbers.tex`; each claim maps to a source in `paper/CLAIMS.md`;
unverified bibliography entries are deleted rather than guessed.

```bash
make paper-experiments   # SF1 pilot scans + factor sweep + writer study + stock-Trino reference
make paper-sf10          # SF10 metadata-only pruning-potential analysis (long job)
make paper-taxi          # NYC TLC Yellow Taxi real-dataset sweep (downloads 2 files)
make paper               # build paper/ via TeX Live (pdflatex + bibtex)
make slides              # build the long explanatory talk (Phase R-slides)
make slides-short        # trimmed ~20-minute \ifshort path
make slides-handout      # handout + speaker-notes PDF
make slides-lint         # frame notes / glossary order / placeholder check
make slides-script       # regenerate English talk-script.md from speaker notes
```

The talk contract is `presentation/BRIEF.md`; outline, teach-back and review records are
`presentation/OUTLINE.md`, `presentation/TEACHBACK.md` and `presentation/REVIEW.md`; talk scripts
are `presentation/talk-script.md` and `presentation/talk-script.bn.md`.

Exact reproduction steps, runtimes, disk use and enforced gates: `REPRODUCE.md`. Venue facts:
`paper/VENUE.md`.

## Documentation index

| Doc | Purpose |
|---|---|
| `ARCHITECTURE.md` | Boundaries, invariants (§7–8), benchmark design (§10), machine profile (§11) |
| `PLAN.md` | Phases, checkboxes, decision log, measurements log — start at "Current focus" |
| `REPRODUCE.md` | Reproducing the paper experiments |
| `CLAUDE.md` | Working contract for Claude Code sessions on this repo |
| `PROMPTS.md` | Step-by-step Claude Code prompts that execute `PLAN.md` |
| `paper/BRIEF.md` | Research paper contract (gates G1–G5) |

## License

- **Apache-2.0** (`LICENSE`) for first-party code, build files, scripts and configuration.
- **CC-BY-4.0** (`LICENSES/CC-BY-4.0.txt`) for repository documentation, `whitepaper/`,
  presentation sources and diagrams, and benchmark result data.
- **Draft, all rights reserved** for the `paper/` manuscript (`paper/LICENSE-NOTE.md`), except
  `paper/data/**` (CC-BY-4.0) and `paper/cidr-2027.cls`, which keeps its own notice.
- **TPC-H query text is not distributed.** Users supply those files locally under TPC's terms;
  see `bench/tpch-sf1-quick/queries/README.md`. The benchmark runner and configuration are
  first-party Apache-2.0 code.

`REUSE.toml` is the machine-readable file map and `LICENSING-AUDIT.md` records the reasons and
the dependency findings. Build dependencies are resolved from Maven Central under their own
licenses and screened against the deny list (GPL, AGPL, SSPL, BSL/BUSL, Commons Clause,
NonCommercial; LGPL only with explicit approval). `make license-check` verifies the SPDX headers,
the dependency report and the file map. See `NOTICE` for the repository-level notice.
