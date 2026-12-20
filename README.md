# LakeIndex

**Iceberg-native, index-first data skipping for analytical and agentic lakehouses.**

LakeIndex joins four knowledge planes — Iceberg table state, Parquet physical layout, the
observed query workload (with optional agent probe annotations), and a derived sidecar index
plane — to reduce data scan volume without rewriting data. It builds immutable, rebuildable
sidecar indexes incrementally from new/changed Iceberg files, serves conservative lookup and
synopsis results over an engine-neutral HTTP protocol, and recommends index actions plus writer/
reader guidance by default. Layout rewrites (sort / bin-pack) remain manual maintenance tools;
they are recommended only when a policy explicitly opts in. The point is that **stock**
Iceberg/Parquet readers remain the baseline and benefit from in-file page indexes, bloom
filters and layout guidance: no forked engine, no new data-file format. An optional first-party
reference scan adapter consumes the HTTP lookup protocol and reads candidate Parquet row ranges;
Trino/DuckDB plugins remain future work.

> **Research prototype — not production-ready.** The evidence comes from single-laptop
> benchmarks on small datasets. No support, SLA or production compatibility guarantee is offered.

Status: research prototype. Product track through the Phase 7 exit gate (paired evaluation
pipeline); Phase 8 index-first sidecar layer implemented as a first MVP (2026-12-19); paper track
through Gate G5. See [Status](#status) below.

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
| Observed workload | Engine telemetry + SQL (+ optional probe labels) | Predicate/projection frequency, join keys, bytes read, CPU and elapsed time, metadata-exploration vs solution-formulation phase |
| Derived index plane | LakeIndex sidecars + registry (rebuildable) | Per-file row-block bounds (`range-blocks`), chunk byte spans (`xray`), equality filters (`bloom-blocks`), column `synopsis`, coverage/fallback |

The pipeline (steps driven by the `./lakeindex` CLI):

1. **`sync`** — read-only inventory of snapshots, manifests and data files from the catalog.
2. **`workload ingest`** — Trino query events, parsed best-effort and normalized into
   predicate/projection observations; optional bounded probe phase/intent labels are accepted.
3. **`advisor plan`** — a deterministic, policy-driven cost model emits a versioned, immutable
   plan (v2) with sidecar index actions (`build-sidecar-index`) and non-executable guidance
   (writer page indexes/bloom filters, stock-reader settings, optional multi-column layout).
   Data rewrites are off by default and only recommended under an explicit legacy policy opt-in
   (the TPC-H quick benchmark profile); rewrites remain manual maintenance tools.
4. **`index build`** — incrementally builds sidecars from new/changed data files (footer/page
   index metadata tier, optional column-read bloom tier) and registers immutable rows. It never
   commits, rewrites or deletes Iceberg data files.
5. **`index lookup` / `index serve`** — conservative candidate row blocks/byte spans and
   synopses with explicit `coverage`, `fallback` and `truncated` fields over the engine-neutral
   protocol v1 (`POST /v1/lookup`, `GET /v1/synopsis`, `GET /v1/status`). The optional
   `lakeindex-adapter query` reference adapter consumes protocol v1, scans only candidate
   files/row ranges through parquet-mr's row-range filtered reader, and verifies against a
   full-scan digest; stock Trino stays the baseline and no Trino/DuckDB plugin is claimed.
6. **`bench-quick`** — the unchanged paired baseline/optimized evaluation with
   result-equivalence gates and a hard deadline, producing a JSON/CSV/Markdown report; the
   separate `make index-experiment` runs a local, no-infrastructure sidecar experiment,
   `make wide-sensitivity` runs a local wide-table point-projection fixture,
   `make bench-agentic` runs the separate agentic probe-trace evaluation profile (HTTP lookup
   service, cache/redundancy, fallback, truncation, snapshot isolation, auth and concurrency
   gates; not part of the 30-minute contract), and `make bench-agentic-real` runs the
   real-dataset profile against registered Iceberg tables (SF1/SF10/taxi unsorted and sorted;
   live Polaris/PostgreSQL/RustFS required; includes a modeled object-store RTT sensitivity
   block, never reported as measured network RTT).
7. **Freshness/probe telemetry** — `index watch` (optional polling scheduler) or external
   triggers keep ingest current; `index status`/`GET /v1/status` expose last snapshot/time and
   ingest counts; `lookup_probe_events` records literal-free predicate shapes, coverage and
   cache outcomes, while `workload_query_events` carries optional bounded probe/session labels.
   Lookup endpoints support optional bearer auth (`LAKEINDEX_LOOKUP_TOKEN`) and bounded
   concurrency; arbitrary branch/tag/time-travel snapshots resolve membership read-only from the
   catalog when inventory has not walked them.

### Iceberg correctness (non-negotiable)

- Iceberg metadata is the authority for table state; object-store listings are never used to
  find live files.
- Identity is table UUID + field IDs, never names; derived state is keyed by table, data-file,
  field and inspector/index version.
- Every plan records its exact source snapshot ID and is re-verified before commit.
- Pruning is conservative: unknown, null, NaN, truncated or unsupported stats are never proof of
  irrelevance. Missing, stale, corrupt, incomplete, unsupported-version or identity-mismatched
  sidecar index metadata means a normal-scan fallback, never missing rows. Lookup candidates are
  a conservative superset; delete-file semantics still apply at read time.
- Sidecars are derived, rebuildable metadata keyed by table UUID + file identity (path, size) +
  field ID + index type + format/builder version, stored outside the table's data namespace;
  they are never authoritative table state. Data files are never rewritten for indexing.
- Delete-file semantics, partition specs, schema IDs and sort-order metadata are preserved; files
  referenced by any live snapshot/branch/tag are never deleted.

Full invariants: `ARCHITECTURE.md` §7–8.

## Status

- **Product track — Phase 7 exit gate passed (2026-12-16).** The full `make bench-quick`
  evaluation completed twice on AC power on the target machine (MacBook Air M5, 24 GB): 63 s and
  56 s wall (budget ≤ 30 min), 6/6 TPC-H SF1 queries result-equivalent, bytes-read reduction
  fraction 0.611 / 0.612 (≈61 % fewer physical bytes), latency ratio 0.953 / 1.028 — latency
  is a trend signal, no fixed speedup is promised. Measured numbers live in the `PLAN.md` Measurements log; reports under
  `bench/results/` are gitignored.
- **Index-first MVP (Phase 8, 2026-12-19):** derived sidecar index registry (`index_artifacts`,
  `index_ingest_state`), incremental ingester (metadata tier + bloom tier), conservative
  lookup/synopsis HTTP protocol v1, advisor plan v2 with index actions/guidance and rewrites off
  by default, optional probe phase/intent annotations, and a local sidecar experiment
  (`make index-experiment`). Builder v2 emits page-level xray byte spans when a Parquet page
  index exists (with the dictionary page span) and falls back to one row-group chunk span
  otherwise; lookup loads only the field/type artifacts needed for each request. Builder v2
  bloom blocks are deflate-compressed when smaller (sidecar format v2) and `--bloom-fields`
  restricts bloom construction to selected fields; the real-dataset workload selects bloom
  only for equality fields. The wide-table point-projection fixture (`make wide-sensitivity`)
  and the explicit sidecar-FileIO object-store sensitivity model in `make bench-agentic-real`
  are implemented and measured (modeled RTT rows are labeled, not measured network latency).
  Limitations: no engine adapter/claim; `make bench-quick` was re-run on 2026-12-20 (status
  Completed, equivalence equivalent; see `PLAN.md`). Real-dataset agentic evidence was later run
  with `make bench-agentic-real` (see below).
- **Agentic workload extension (Phase 8, 2026-12-19):** bounded probe/session identifiers and
  lookup probe telemetry (literal-free predicate shape/hash, coverage, cache hit, latency) in
  migration V5; branch/tag/time-travel snapshot membership resolved read-only from the catalog
  when inventory has not walked it; ingest freshness in `index status`/`GET /v1/status`;
  `index watch` polling scheduler and manual triggers; optional bearer auth
  (`LAKEINDEX_LOOKUP_TOKEN`) and `--max-concurrent-requests`; separate `make bench-agentic`
  evaluation profile with deterministic trace, HTTP lookup/synopsis exercise, auth, cache/
  redundancy, fallback, truncation, snapshot-isolation, false-negative and concurrency gates.
- **Real-dataset agentic evidence (Phase 8.8, 2026-12-20):** `make bench-agentic-real` built
  sidecars through the product ingester and ran the HTTP lookup/synopsis service on SF1/SF10
  lineitem (unsorted and sorted) and NYC TLC Yellow Taxi (unsorted and sorted) with exact
  row-level no-false-negative verification on real Parquet data; all build/snapshot/HTTP/
  fallback/truncation/auth/no-false-negative/concurrency gates passed. Object-store RTT is
  unavailable locally (no injected latency); the report includes a modeled per-call RTT
  sensitivity block based on measured sidecar FileIO call counts plus a controlled
  `--injected-rtt-ms` experiment, and `make wide-sensitivity` measures wide-projection candidate
  bytes. The same profile was also run on a live 129-column Iceberg table created from the wide
  fixture and evolved with `RENAME COLUMN` (field IDs preserved), passing all gates with 0 false
  negatives. Measurements are in `PLAN.md`; run output is under the gitignored `bench/results/`.
- **Reference scan adapter (Phase 9, 2026-12-20):** new optional `lakeindex-adapter` module;
  `./lakeindex-adapter query --lookup-url ... --request lookup-request.json` consumes HTTP
  protocol v1, reads only candidate files/row ranges with `ParquetFileReader.readFilteredRowGroup`
  and the catalog FileIO, evaluates the predicate locally, and compares row count + SHA-256
  digest against a full scan. It fails closed on truncated responses, unknown candidate files
  and delete files. Verified live on limited-rewrite SF1/SF10/Taxi and the live wide-evolved
  table (all `equivalent=true`); this is a first-party reference adapter, not a Trino plugin or
  DuckDB extension.
- **Adapter vs stock Trino (Phase 9, 2026-12-20):** direct head-to-head over 14 `limited_rw.*`
  queries with identical predicates and projections (local RustFS, warm page cache, 1 warm-up +
  3 reps). All adapter full-scan digest checks passed and Trino result rows matched on all 14;
  the adapter read 1.1–46.2× fewer data bytes and scanned 1.0–47.7× fewer rows (up to 47.7× on
  uncorrelated equality predicates), but stock Trino 484 was 3.7–18.6× faster end-to-end
  (adapter query path 0.47–1.98 s vs Trino 0.026–0.429 s). Fewer bytes did not translate into
  lower latency in the single-JVM row-at-a-time reference scanner. Numbers in `PLAN.md`
  Measurements log.
- **Limited rewrite mode (Phase 8, 2026-12-20):** `policy.limited.yaml` sets
  `limited_rewrites: true`; the advisor keeps sidecar index actions and adds bounded sort-rewrite
  recommendations only for unsorted tables with positive net value under rewrite budgets (never
  `already_sorted_by_field`). Manual execution is `lakeindex maintenance rewrite` (dry-run
  preview by default; `--confirm` runs `SparkMaintenanceBackend` with snapshot/field/budget
  validation). Live evaluation on copies of unsorted SF1/SF10/Taxi tables rewrote 18→9 files
  (SF1, 160 MB), 118→100 files (SF10, 1.68 GB) and 7→6 files (Taxi, 95 MB) with unchanged row
  counts; the subsequent agentic run passed all gates and reduced date point/range candidate
  rows from full-table scans to 20k/80k (SF1), 40k/628k (SF10), 20k/20k (Taxi pickup windows).
- **Later:** in-engine adapters (Trino plugin / DuckDB extension) and Velox native adapter;
  `maintenance apply --plan` remains unimplemented (manual limited rewrites use
  `maintenance rewrite`).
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

## Try it in 10 minutes

Prerequisites: Apple-silicon Mac (or another linux/arm64 host) with Docker/Colima and at least 16 GB RAM; JDK 21 and `sbt` only for seeding the benchmark tables. The local stack uses the arm64-native images and memory caps from `ARCHITECTURE.md` §11 (12 GiB container VM; Trino 5.5 GiB, Polaris 2 GiB, PostgreSQL/RustFS 0.5 GiB each). The `.env.example` credentials are local-only and unsafe for production — never point this profile at real data.

```bash
cp .env.example .env              # local-only credentials; never commit .env
make infra-up                     # Trino, Polaris, PostgreSQL, RustFS
make bootstrap                    # Polaris catalog + object-store bucket (idempotent)
make bench-seed                   # one-time TPC-H SF1 seed into bench_base
set -a; . ./versions.env; set +a  # loads image pins needed by docker compose
export LAKEINDEX_IMAGE="lakeindex:$LAKEINDEX_VERSION"
make docker                       # build the local arm64 image (multi-stage)
docker compose --profile lakeindex run --rm lakeindex sync --catalog polaris --namespace bench_base
docker compose --profile lakeindex run --rm lakeindex advisor plan \
  --workload /bench/workload.yaml --policy /bench/policy.yaml --dry-run
make infra-down                   # stop containers; keep seeded volumes
```

Cleanup including volumes: `docker compose down -v`. The image contains only the Spark-free CLI/control plane (no Trino or Spark runtime); `maintenance rewrite` is not available in the container — use the Spark assembly JAR described in `docs/COMPATIBILITY.md`. `make docker` builds only the host architecture (linux/amd64 is built in CI). Status: the local arm64 image (non-root user, no Spark/Trino runtime jars, `--version` and `--help` working), the container `sync` (8 `bench_base` tables unchanged), and the dry-run `advisor plan` were verified on 2026-12-20; see `docs/COMPATIBILITY.md`. The stack commands (`make infra-up`, `make bootstrap`, `make bench-seed`) were not re-run in that verification — the existing local stack was used.

## CLI

After `sbt controlPlane/stage` there is a `./lakeindex` launcher (prefer it over `sbt run`):

```bash
./lakeindex sync --catalog polaris --namespace bench_base
./lakeindex workload ingest --source trino-events
./lakeindex advisor plan --workload bench/tpch-sf1-quick/workload.yaml \
                         --policy bench/tpch-sf1-quick/policy.yaml --dry-run
./lakeindex index build --catalog polaris --namespace bench_base \
                        [--fields 1,2] [--bloom-fields 1] \
                        [--types range-blocks,xray,synopsis,bloom-blocks]
./lakeindex index watch --catalog polaris --namespace bench_base --interval-seconds 30
./lakeindex index status --namespace bench_base
./lakeindex index lookup --request request.json
./lakeindex index serve --host 127.0.0.1 --port 8092 [--max-concurrent-requests 8]
./lakeindex maintenance rewrite --table ns.name --sort-column col \
                                --policy policy.limited.yaml [--dry-run | --confirm]
```

After `sbt adapter/stage` there is a separate `./lakeindex-adapter` launcher:

```bash
./lakeindex-adapter query --lookup-url http://127.0.0.1:8092 \
  --request request.json --out report.json
```

`index serve` reads an optional bearer token from `LAKEINDEX_LOOKUP_TOKEN`; `index status` and
`GET /v1/status` include ingest freshness (last snapshot/time, counts, bytes read).
`make bench-agentic` runs the separate local agentic evaluation profile; `make wide-sensitivity`
runs the local wide-table point-projection fixture; `make bench-agentic-real` runs the
live-infrastructure real-dataset agentic profile (it needs registered SF1/SF10/Taxi tables and
uses the configured Polaris/PostgreSQL/RustFS stack; its object-store RTT sensitivity rows are
modeled, not measured network latency); the 30-minute `bench-quick` budget is unchanged.

Safety model: `sync` never mutates tables; `advisor plan` is dry-run by default and recommends
sidecar index actions + guidance (data rewrites are off by default; the TPC-H benchmark policy
opts into the legacy rewrite path, and `policy.limited.yaml` enables bounded limited-rewrite
recommendations); `index build` writes derived sidecars under the LakeIndex prefix and registry
rows only and never commits, rewrites or deletes Iceberg data files; `index serve` exposes the
lookup/synopsis protocol v1; `maintenance rewrite` is dry-run by default (validates policy
budgets, snapshot, sort field and row count) and only `--confirm` runs the Spark rewrite.
`maintenance apply --plan` does not exist; manual rewrite execution uses `maintenance rewrite`
or the maintenance backend classes / `SortedLayoutPrep` (programmatic/test paths). The
`lakeindex-adapter` is read-only against table data and the lookup service: it never commits,
rewrites or deletes files; missing/truncated lookup answers trigger full-scan fallback or fail
closed.

A lookup request is a small JSON document, for example:

```json
{"table":"ns.tbl","snapshotId":123,
 "predicate":{"and":[{"fieldId":1,"op":"ge","literal":{"type":"date","value":100}},
                     {"fieldId":1,"op":"le","literal":{"type":"date","value":200}}]},
 "fields":[1,2],"maxBlocks":10000,"phase":"metadata_exploration","intent":"filter_lookup"}
```

The response carries `coverage` (`totalFiles`, `indexedFiles`, `fallbackFiles`, `prunedFiles`,
`complete`), `candidates` (file + `rowRanges` + `byteRanges` + `fallback`) and `truncated`.
Exit/interoperability notes: `index lookup` needs PostgreSQL + Polaris/S3 configuration; the
snapshot must be present in the LakeIndex inventory (`sync`) or resolvable from the catalog
(branch/tag/time-travel); artifacts are read from the object-store prefix recorded in the
registry. Sidecar reads/writes use LakeIndex-owned S3
credentials (`LAKEINDEX_INDEX_S3_ACCESS_KEY`/`SECRET`, static-mode, or the local RustFS fallback
when unset) because table-vended Polaris credentials are scoped to the table location and cannot
access the separate `_lakeindex` prefix; `LAKEINDEX_INDEX_PREFIX` optionally overrides the prefix. `make index-experiment` runs the local
no-infrastructure sidecar experiment (`--rows`, `--rows-per-group`, `--rows-per-page`,
`--repeats`, `--out` via `ARGS`); `make wide-sensitivity` runs the local wide-table fixture
(`--rows`, `--payload-columns`, `--rows-per-group`, `--rows-per-page`, `--repeats`, `--out`,
`--fixture-out` to persist the Parquet fixture). `make bench-agentic-real` accepts
`--injected-rtt-ms N` for the controlled sidecar-read latency experiment.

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
| `modules/` | SBT modules: `lakeindex-model` (typed IDs, pure domain), `lakeindex-catalog-iceberg`, `lakeindex-parquet`, `lakeindex-workload`, `lakeindex-index` (shared pruning types, sidecar codec/builder/lookup planner + cache), `lakeindex-metadata` (inventory, telemetry, index registry/ingester), `lakeindex-advisor`, `lakeindex-maintenance-spark`, `lakeindex-control-plane` (CLI + lookup server), `lakeindex-benchmark`, `lakeindex-research` (measurement driver + index experiment) |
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
