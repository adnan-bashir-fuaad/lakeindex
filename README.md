# LakeIndex

**Iceberg-native, index-first data skipping for lakehouse queries.**

LakeIndex is a derived sidecar index layer for Apache Iceberg tables. It combines Iceberg table
state, Parquet physical layout and observed query workload to build immutable, rebuildable
sidecar indexes and serve conservative lookup and synopsis results over an engine-neutral HTTP
protocol. It never rewrites data files for indexing and never replaces the query engine or
catalog.

> **Research prototype — not production-ready.** The evidence comes from single-laptop
> benchmarks on small datasets. No support, SLA or production compatibility guarantee is offered.

## Quickstart

New to LakeIndex? Start with [QUICKSTART.md](QUICKSTART.md), the step-by-step NYC TLC + DuckDB
tutorial. It builds the `lakeindex:quickstart` Docker image from source, loads 6 million NYC
TLC rows into Iceberg, creates the sorted layout, builds sidecar indexes, and uses the Python
API, DuckDB and the bundled reference adapter to measure reduced scanned bytes/rows and the
latency tradeoff. End users only need Docker and Python — no host JDK or build tools.

For prerequisites, the memory contract, troubleshooting and teardown, see
[quickstart/README.md](quickstart/README.md). For the full product stack and TPC-H benchmark
tutorial, see [README_extended.md](README_extended.md).

## What LakeIndex is — and is not

LakeIndex provides storage-side indexing intelligence: Iceberg snapshot and manifest analysis,
Parquet layout inspection, workload capture, query-aware guidance and Iceberg-safe layout
rewrites only when policy opts in.

It is deliberately **not**:

- a SQL database or execution engine — Trino (or another reader) stays the engine, unmodified;
- a catalog replacement — Apache Polaris stays the catalog, used via Iceberg REST;
- a new data-file format — Iceberg v2 + Parquet only, no proprietary layout;
- a general-purpose ETL platform.

First-party code is Scala 2.13 on JDK 21.

## How it works

| Plane | Authority | What LakeIndex derives |
|---|---|---|
| Logical table state | Iceberg + Polaris | Snapshots, schema/field IDs, manifests, data/delete files, file metrics |
| Physical layout | Parquet files + object store | Row groups, column chunks, statistics, page indexes, sort locality |
| Observed workload | Engine telemetry + SQL (+ optional probe labels) | Predicate/projection frequency, join keys, bytes read, latency |
| Derived index plane | LakeIndex sidecars + registry (rebuildable) | `range-blocks`, `xray`, `bloom-blocks`, `synopsis`, coverage/fallback |

The pipeline (driven by the `lakeindex` CLI):
`sync` → `workload ingest` → `advisor plan` → `index build` → `index lookup`/`index serve` →
`bench-quick`. Sidecars are derived, rebuildable metadata keyed by table UUID, file identity and
field ID; they are never authoritative Iceberg table state. Full boundaries and invariants:
[ARCHITECTURE.md](ARCHITECTURE.md).

## Status

Research prototype. The NYC TLC + DuckDB quickstart is verified, the Phase 7 product-track
evaluation passed, the Phase 8 sidecar and agentic index layer is implemented as a first MVP,
the Phase 9 reference scan adapter is verified, and the research paper track has passed gates
G1–G5. See [README_extended.md#status](README_extended.md#status) for full status history and
measured results; see [PLAN.md](PLAN.md) for the phase checklist and measurements log.

## Repository layout and documentation

| Path / document | Purpose |
|---|---|
| `modules/` | Scala modules: model, catalog, Parquet, workload, index, metadata, advisor, maintenance, control plane, benchmark, research |
| `quickstart/` | NYC TLC + DuckDB + LakeIndex demo (Compose, host Python, memory contract) |
| `bench/`, `infra/` | TPC-H benchmark profile and local container infrastructure |
| `paper/`, `presentation/`, `whitepaper/` | Research paper, slides and practitioner white paper |
| [QUICKSTART.md](QUICKSTART.md) | Step-by-step NYC TLC + DuckDB + LakeIndex tutorial |
| [quickstart/README.md](quickstart/README.md) | Quickstart reference, memory contract, troubleshooting |
| [PLAN-quickstart.md](PLAN-quickstart.md) | Quickstart plan, audit findings and decision log |
| [ARCHITECTURE.md](ARCHITECTURE.md) | Architecture, invariants, benchmark design, machine profile |
| [PLAN.md](PLAN.md) | Phases, checkboxes, decision log, measurements log |
| [REPRODUCE.md](REPRODUCE.md) | Reproduction steps for the paper experiments |
| [README_extended.md](README_extended.md) | Extended documentation: status history, CLI, tutorials, evaluation contract, license map |

## License

Mixed by content type: **Apache-2.0** for first-party code, build files, scripts and
configuration; **CC-BY-4.0** for repository documentation, the white paper, presentation
sources and diagrams, and benchmark result data; the `paper/` draft manuscript is all rights
reserved (its `paper/data/**` data is CC-BY-4.0). TPC-H query text is not distributed. See
[README_extended.md#license](README_extended.md#license), [REUSE.toml](REUSE.toml) and
[NOTICE](NOTICE) for the full map.
