# PLAN-quickstart.md — LakeIndex + DuckDB + Iceberg local quickstart

> **Relation to other docs.** This is a quickstart plan, not the product plan. Keep the existing `PLAN.md` (measurements log) and `ARCHITECTURE.md` unchanged except for a short pointer. Put this file at the repo root as `PLAN-quickstart.md`.
> **Execution rule for Claude Code:** Phase 0 first. Do not implement Phase 1 until the Phase 0 questions are answered. One commit per phase. Every checkbox closes only after its verification command passes.

## 0. Memory contract (hard ceiling)

This quickstart must run on a 24 GB Apple Silicon Mac while a ~9.8 GB local GGUF model is loaded. The quickstart itself must stay within **6 GB total live memory**. Target: **≤ 5.5 GB**.

| Budget item | Hard cap | Notes |
|---|---:|---|
| Docker Desktop VM (all containers + daemon) | **4.0 GB** | Set in Docker Desktop → Settings → Resources → Advanced → Memory. Do not leave the 50% default: on a 24 GB Mac that is 12 GB. |
| Container service caps (sum) | **3.0 GB** | 768 MB object store + 512 MB catalog + 512 MB registry + 1.25 GB LakeIndex. The remaining ~1 GB in the VM is Docker daemon/page cache. |
| Host Python + DuckDB (loader or query) | **1.5 GB** | `SET memory_limit='1.5GB'`; target actual RSS ≤ 1.2 GB. |
| **Total quickstart ceiling** | **5.5 GB** | 4.0 GB VM + 1.5 GB host. 0.5 GB headroom under the 6 GB hard ceiling. |

**Host model budget (separate):** Q2_K_XL is ~9.8 GB total (8.86 GB weights + 0.93 GB embedding). With 4 GB Docker VM + 1.5 GB host DuckDB, the quickstart uses ~5.5 GB; model + quickstart ≈ 15.3 GB, leaving ~8.7 GB for macOS and Claude Code on a 24 GB machine. If you raise llama.cpp context/KV cache, lower the Docker VM or the host DuckDB limit; never raise the quickstart total above 6 GB.

**Rules:**
1. The sum of Compose service `mem_limit` values must stay ≤ 3.0 GB. Rebalance, never raise the total.
2. Use service-level `mem_limit` and `memswap_limit`; `deploy.resources.limits` may be ignored by `docker compose up` outside Swarm.
3. Docker Desktop VM memory is the real ceiling on macOS. A container `mem_limit` does not raise it.
4. If any service OOMs, move memory from another service or reduce host DuckDB. Do not silently increase the total.
5. If the catalog audit forces Polaris and it needs more memory, re-budget within 6 GB and record the new table in the decision log.

## 1. Outcome

A developer with Docker, Python and this checkout can run:

```bash
cp .env.example .env
docker compose build lakeindex
docker compose up -d
python quickstart/load_data.py
python quickstart/run_queries.py --mode both
```

and see:

- the local object store, the catalog, the LakeIndex registry and the LakeIndex service running within the memory contract;
- exactly **12 Parquet files × 500,000 rows = 6,000,000 rows** registered as one Iceberg table;
- the same 5 SQL queries run twice — native Iceberg and LakeIndex-assisted — with **identical result digests**;
- a report with candidate files, bytes/row-groups where observable, planning latency, execution latency, total latency and peak memory.

**What success is:** correctness, reproducibility, staying under 6 GB, and a truthful measurement of whether LakeIndex reduces the data DuckDB must open. **What success is not:** a promised speedup. A negative latency result is a valid outcome.

## 2. Topology (minimum viable, locked in Phase 0)

```
host: DuckDB + Python quickstart client
        |  Iceberg REST (baseline)
        |  HTTP protocol v1 (assisted)
        v
  +----------------+      +------------------+      +------------------+
  | object store   |<---->| catalog          |<---->| LakeIndex        |
  | S3 API :9000   |      | REST :8181       |      | :8080            |
  +----------------+      +------------------+      +------------------+
                                                          |
                                                   +------+------+
                                                   | registry DB  |
                                                   | PostgreSQL   |
                                                   +--------------+
```

- **3 primary services + 1 registry service** is the honest default. The registry is not optional while `index build` writes registry rows.
- The catalog is the Iceberg REST fixture **only if** LakeIndex's catalog adapter accepts a generic REST catalog. If it only accepts `--catalog polaris`, Polaris replaces the fixture and the topology is unchanged in shape (still 4 services; Polaris and the registry can share one PostgreSQL instance with separate databases).
- The object store is S3-compatible. Prefer the store the repo's own profiles already pin (RustFS). MinIO-from-source is the fallback only if the demo must say "MinIO".
- No Trino, Spark, Jupyter, DuckDB container, or Polaris in the default path unless the catalog audit forces Polaris.
- Memory caps in §0 apply to this topology.

## 3. Verified facts (re-verify on the checked-out branch)

These are known from the public repository and tool docs at planning time. They are listed so Phase 0 does not re-discover them from zero; **re-verify each one before relying on it.**

| Fact | Evidence | Consequence |
|---|---|---|
| LakeIndex is Scala 2.13 / JDK 21 with a CLI (`./lakeindex`). | repo README | Reuse the existing launcher and image. |
| CLI has `sync`, `index build`, `index lookup`, `index serve`, `index status`. | repo README | No new service or API is needed for the quickstart. |
| Protocol v1 is `POST /v1/lookup`, `GET /v1/synopsis`, `GET /v1/status`. | repo README | Do **not** add `/v1/plan`; use protocol v1. |
| Sidecars live under the `_lakeindex` prefix; registry rows are in PostgreSQL (migrations through V5). | repo README | A registry DB is required. SQLite is a code change, not a config flag. |
| `index build` takes `--fields <ids>` and `--bloom-fields <ids>`; field IDs come from the Iceberg schema. | repo README tutorial | Loader/query code must resolve field IDs at runtime, never hardcode. |
| Lookup request has `table`, `snapshotId`, `predicate{fieldId,op,literal{type,value}}`, `fields`, optional `phase`/`intent`; response has `protocolVersion`, `coverage{totalFiles,indexedFiles,fallbackFiles,prunedFiles,complete}`, candidates with row ranges, `truncated`. | repo README tutorial | The client can fail closed on `complete=false`, `truncated=true`, unknown files. |
| The existing image is Spark/Trino-free, non-root, and built locally by `make docker`. | repo README | Reuse it; do not build a second image unless a quickstart target is needed. |
| The repo's real-dataset profile already uses NYC TLC Yellow Taxi, Polaris, PostgreSQL and RustFS. | repo README status | TLC utilities and the Polaris path may already exist; reuse before rewriting. |
| `apache/iceberg-rest-fixture` has a `1.10.1` tag; `latest` is a nightly, unreleased build. | Apache Iceberg mailing list / Docker Hub | Pin `1.10.1`; do not use `latest`. |
| The REST fixture defaults to a SQLite JdbcCatalog at `/tmp/iceberg_catalog.db?journal_mode=WAL`; `CATALOG_*` env vars configure it. | fixture docs / PR #16007 | Mount `/data` and set `CATALOG_URI=jdbc:sqlite:/data/iceberg.db?journal_mode=WAL` for persistence. |
| MinIO community images are gone: repo archived 25 Apr 2026, `minio/minio` removed from Docker Hub, quay.io requires auth. Last release tag `RELEASE.2025-10-15T17-29-55Z`. Official advice is to build from source. | MinIO releases / repo archive | Do not plan on a pullable official MinIO image. Use the repo-pinned store or build from source. |
| DuckDB 2.0.1 LTS can write the Parquet page index with `COPY ... (WRITE_PAGE_INDEX true)` (opt-in) and reads it by default; `URI` is the canonical Iceberg `ATTACH` option (`ENDPOINT` is a deprecated alias). | DuckDB 2.0 release notes / docs | Prefer DuckDB's writer; verify page index and field IDs on the pinned version before writing 6M rows. PyArrow is the fallback. |
| DuckDB's Parquet writer allocates dictionary memory up front from `DICTIONARY_SIZE_LIMIT`, not from actual rows. | duckdb/duckdb#29461 | Never leave a huge `DICTIONARY_SIZE_LIMIT`; set it explicitly or disable dictionary encoding. |
| DuckDB `FILE_SIZE_BYTES` can use ~3× more memory. | duckdb/duckdb#16390 | Do not use `FILE_SIZE_BYTES` for this quickstart. Use one `COPY` per file and `ROW_GROUP_SIZE`. |
| NYC TLC 2024-01 is ~2.9M rows; three months are enough for 6M clean rows. | TLC public data | Use 2024-01..03; extend only if cleaning drops too many rows. |
| LakeIndex's own TPC-H run: ~61% fewer physical bytes, latency ratio 0.95–1.03; reference adapter read fewer bytes but was slower than Trino. | repo README measurements | Report bytes and latency separately; do not promise speedup. |

## 4. Decisions (defaults; Phase 0 may change with evidence)

| ID | Topic | Default | Fallback / reason |
|---|---|---|---|
| D1 | Catalog | `apache/iceberg-rest-fixture:1.10.1`, SQLite file on a named volume, `AUTHORIZATION_TYPE 'none'` | If LakeIndex has no generic REST adapter and only `--catalog polaris`, use Polaris. Record which one and why. Re-budget memory if Polaris needs more. |
| D2 | Object store | The store the repo already pins for its real-dataset profile (RustFS) | If MinIO is a hard requirement, build from `RELEASE.2025-10-15T17-29-55Z` source; README states archived/no security fixes. Never an unpinned third-party image. |
| D3 | Registry | PostgreSQL 16 (pinned) as a 4th service, separate DB from Polaris if both are needed | A SQLite quickstart backend is a product change. Do it only if the audit finds an existing persistence abstraction and the work is bounded; otherwise ask the user before relaxing the 3-service goal. Do not embed Postgres in the LakeIndex image. |
| D4 | LakeIndex image | Reuse the existing multi-stage `make docker` / `docker/...` build; add a quickstart target only if the entrypoint must be `index serve` | Do not create a second application. No Spark/Trino/SBT/source/tests in the runtime stage. |
| D5 | Integration | Host-side Python client + DuckDB Python API + protocol v1 | No DuckDB extension, no SQL parser, no new `/plan` endpoint. |
| D6 | Assisted scan | `read_parquet([candidate files])` with the full original WHERE | File-level pruning only. Row ranges from the lookup response are reported but not enforced by DuckDB. Do not claim row-group/page execution. |
| D7 | Dataset | NYC TLC Yellow Taxi 2024-01..03, 6M usable rows, 12 files × 500k, 10-column subset | Expand months only if clean rows < 6M. Preserve source order. |
| D8 | Writer + registration | DuckDB `COPY` with `FIELD_IDS`, `WRITE_PAGE_INDEX true`, `ROW_GROUP_SIZE 100000`, `DICTIONARY_SIZE_LIMIT 10000`; PyIceberg creates the table and `add_files` registers the 12 files | Verify page index and field-ID mapping. If the page index is absent, write with PyArrow `write_page_index=True` and log it. |
| D9 | Sidecar prefix | `s3://warehouse/_lakeindex/...` (the repo's existing configurable prefix) | Must stay outside the table's data/metadata namespace. |
| D10 | Client location | DuckDB + Python on the host; LakeIndex in the container | Host S3 endpoint (`localhost:9000`) and container endpoint (`http://object-store:9000`) are different; configure both explicitly. |
| D11 | Versions | Pin images, DuckDB, PyIceberg, PyArrow, Python packages, DuckDB extensions; centralize in one file | Avoid `latest`. Record arm64/amd64 support. |
| D12 | Queries | 3 selective predicates on different columns (including a time window), 1 multi-predicate, 1 non-selective control | Choose constants after inspecting actual file statistics. One query must be a control that LakeIndex cannot prune. |
| D13 | Memory | Docker VM 4 GB; container caps sum 3 GB; host DuckDB 1.5 GB; total quickstart ≤ 5.5 GB, hard ceiling 6 GB | See §0. Rebalance within the 3 GB service budget if a service OOMs. Do not raise the total. |

## 5. Non-negotiable invariants

1. **No false negatives.** Candidate sets are conservative supersets. Never omit a file/row that could match.
2. **Full predicate stays in DuckDB.** The original WHERE is always applied; pruning never weakens SQL.
3. **Snapshot identity.** Every lookup is tied to the table UUID and exact snapshot ID. Re-check the current snapshot before execution; if it changed, re-plan or fall back.
4. **Iceberg is authoritative.** Data-file membership comes from Iceberg metadata/manifests, never from an object-store listing.
5. **Sidecars are separate.** `_lakeindex` objects are not Iceberg data files and are never treated as table state.
6. **Fail open to baseline.** Incomplete coverage, `truncated=true`, unknown files, unsupported predicates/types, stale snapshots, delete files, or protocol errors → full Iceberg scan (or a hard failure in strict test mode). Never an incomplete result.
7. **Delete semantics.** The demo is append-only and must assert the selected snapshot has no delete files. If delete files exist, fall back.
8. **No benchmark theatre.** Do not sort, rewrite, partition, or hand-pick data to make LakeIndex look good. Preserve and document source order. Report cases where it does not help.
9. **Local image provenance.** Compose uses `build:` only. No Docker Hub/GHCR pull, tag or push of LakeIndex. Do not add a publishing CI job.
10. **Lean, not fragile.** Runtime image excludes build tools, SBT, source, tests, paper, benchmarks, Trino, Spark and host-side DuckDB/Python. Do not delete correctness code to shrink the image.
11. **Memory ceiling.** The quickstart must not exceed 6 GB total live memory. Docker VM = 4 GB; service caps sum ≤ 3 GB; host DuckDB ≤ 1.5 GB. A run that OOMs a service or exceeds the host RSS cap is a failed run, even if query results are correct.

## 6. Phase 0 — Audit (read-only)

Goal: resolve the architecture unknowns and the memory baseline before writing infrastructure.

- [x] Read `CLAUDE.md`, `ARCHITECTURE.md`, `PLAN.md` (do not modify), `README.md`, `versions.env`, `build.sbt`, `project/Dependencies.scala`, `docker/`, `Makefile`, `controlPlane/`, `adapter/`, `bench/`.
- [x] Answer **Q1–Q9** in the Audit findings section.
- [x] Re-verify the facts in §3 on this branch; mark each as confirmed / changed.
- [x] Check whether `PLAN-quickstart.md` already exists; do not overwrite `PLAN.md`.

**Q1 (blocking).** Does the catalog adapter accept a generic Iceberg REST catalog, or only Polaris?
- Look for a catalog type enum/factory and CLI `--catalog` accepted values.
- If only Polaris: use Polaris in Phase 1 and drop the fixture; record the extra dependency (OAuth client, realm) and re-budget memory.

**Q2 (blocking).** Is the registry PostgreSQL-only?
- Inventory DAOs, migrations, connection config and startup wiring.
- Is there a persistence interface with a second implementation? Is a SQLite quickstart backend a bounded change, or does it duplicate migrations and locking?
- If bounded, propose it; if not, keep PostgreSQL as a 4th service and say so.

**Q3.** What exact lookup request/response JSON does this branch emit?
- Confirm `coverage.complete`, `fallbackFiles`, `truncated`, candidate file identity, row-range shape.
- Confirm whether one request can carry multiple predicates or only one. If only one, the client will call once per predicate and intersect file sets.

**Q4.** Which object store does the repo's real-dataset profile pin, and is the image pullable for arm64 and amd64?
- Check `versions.env`, compose profiles and `make bench-agentic-real`.
- If MinIO is not available as a pinned image, confirm the RustFS or alternative path.

**Q5.** Does the existing image already support `index serve` as its entrypoint, or is it CLI-only?
- Inspect the Dockerfile, compose profile and `docker history`.
- Record image size, build time, user, entrypoint, and whether curl/wget exists for health checks.

**Q6.** Does the pinned DuckDB version write Parquet page indexes and field IDs in one pass?
- Run a 10k-row test with `ROW_GROUP_SIZE 100000`, `DICTIONARY_SIZE_LIMIT 10000`, `WRITE_PAGE_INDEX true`.
- Inspect with PyArrow: `has_column_index`, `has_offset_index`, and Parquet `field_id`.
- Confirm PyIceberg `add_files` reads the file with the table's Name Mapping.

**Q7.** Do existing TLC utilities exist?
- Search for taxi/TLC loaders, cleaning rules, field mappings and row-count assertions.
- Reuse before writing a new loader.

**Q8 (memory).** What is the current runtime RSS of LakeIndex and the catalog?
- Run `index serve` idle and `index build` on a tiny table; record peak RSS.
- Confirm whether `JAVA_TOOL_OPTIONS` or an equivalent env controls the JVM heap for LakeIndex and the catalog fixture.
- Record the object store's and PostgreSQL's baseline RSS.

**Q9 (memory).** Does the existing Compose/`make infra-up` set any `mem_limit` or Docker VM assumptions?
- Check for `deploy.resources`, `mem_limit`, and documented Docker Desktop settings.
- Do not break the product/benchmark stack when adding quickstart caps.

**Gate 0:** audit report committed; Q1–Q3 answered; Q4–Q9 answered or explicitly blocked; memory baseline recorded; no functional code changed. If Q1 or Q2 forces a topology or memory-budget change, stop and confirm with the user before Phase 1.

## 7. Phase 1 — Local infrastructure

- [x] Add `quickstart/compose.yaml` (separate from the product stack) or a clearly isolated compose profile. Do not break `make infra-up`.
- [x] Services, per the Phase 0 topology:
  - object store (pinned, healthcheck, volume, ports 9000/9001, `mem_limit: 768m`);
  - catalog (Polaris per audit Q1; pinned; healthcheck; port 8181; `mem_limit: 512m`);
  - registry PostgreSQL (pinned; healthcheck; volume; `mem_limit: 512m`);
  - lakeindex (`build:` local, `image: lakeindex:quickstart`, depends_on healthy/bootstrap, port 8080; `mem_limit: 1280m`).
- [x] Set `memswap_limit` equal to `mem_limit` for each service to prevent swap use.
- [x] Do not use `deploy.resources.limits` as the only mechanism; service-level `mem_limit` is the default for `docker compose up`.
- [x] Catalog JVM: `JAVA_TOOL_OPTIONS="-Xms128m -Xmx256m -XX:MaxMetaspaceSize=128m"`.
- [x] LakeIndex JVM: `JAVA_TOOL_OPTIONS="-Xms256m -Xmx768m -XX:MaxMetaspaceSize=192m -XX:ReservedCodeCacheSize=64m"`.
- [x] PostgreSQL: `shared_buffers=128MB`, `work_mem=8MB`, `maintenance_work_mem=64MB`, `max_connections=20`.
- [x] Configure the catalog with the container-internal object-store endpoint, path-style access and the same dev credentials.
- [x] Persist catalog state: Polaris → its dedicated `polaris` database in registry PostgreSQL (relational-jdbc; schema applied on first registry init).
- [x] Configure LakeIndex with container-internal catalog/object-store endpoints, sidecar prefix, registry URL and HTTP port.
- [x] Add `.env.example`; `.env` stays ignored. No secrets in the image.
- [x] Bucket bootstrap: one-shot `bootstrap` Compose job; no permanent `mc`/CLI container.
- [x] Health checks: do not assume `curl` exists in the LakeIndex image. Use a JVM health command or a tool already present.
- [x] `docker compose down` preserves volumes; `down -v` removes all quickstart state.

**Compose cap example:**
```yaml
services:
  object-store:
    mem_limit: 768m
    memswap_limit: 768m
  catalog:
    mem_limit: 512m
    memswap_limit: 512m
    environment:
      JAVA_TOOL_OPTIONS: "-Xms128m -Xmx256m -XX:MaxMetaspaceSize=128m"
  registry:
    mem_limit: 512m
    memswap_limit: 512m
    command: ["postgres", "-c", "shared_buffers=128MB", "-c", "work_mem=8MB", "-c", "maintenance_work_mem=64MB", "-c", "max_connections=20"]
  lakeindex:
    mem_limit: 1280m
    memswap_limit: 1280m
    environment:
      JAVA_TOOL_OPTIONS: "-Xms256m -Xmx768m -XX:MaxMetaspaceSize=192m -XX:ReservedCodeCacheSize=64m"
```

**Verification:** `docker compose config` succeeds; `docker compose build lakeindex` uses only local source; `docker compose up -d` reaches healthy; `docker stats --no-stream` shows every container within its cap; `curl localhost:8080/v1/status` is OK; PyIceberg creates a namespace; DuckDB `ATTACH` lists no tables; host reaches the S3 endpoint and the catalog endpoint; a restart preserves state.

**Gate 1:** clean start, correct topology, LakeIndex healthy, no hidden service, all containers within the §0 caps.

## 8. Phase 2 — Lean LakeIndex runtime image

- [x] Reuse the existing SBT stage/stage task and Dockerfile. Add a `quickstart` target only if the runtime command must differ.
- [x] Runtime command: `index serve --host 0.0.0.0 --port 8080`. One-shot build uses `docker compose run --rm lakeindex index build ...`.
- [x] Multi-stage: pinned JDK/SBT builder → pinned minimal JRE runtime. Copy only the runnable artifact, required config/resources and CA certificates.
- [x] Exclude SBT, source, `.git`, `paper/`, `presentation/`, benchmarks, tests, compiler caches, Spark/Trino assemblies and Python packages.
- [x] Non-root UID; read-only root where practical; writable only for registry/temp/log paths.
- [x] JVM flags via `JAVA_TOOL_OPTIONS`: `-Xms256m -Xmx768m -XX:MaxMetaspaceSize=192m -XX:ReservedCodeCacheSize=64m`.
- [x] If `index build` OOMs under 1.25 GB, run it as a one-shot with `mem_limit: 2g` while the `lakeindex` service is stopped. This still fits the 6 GB total because only one LakeIndex process runs. Do not raise the long-running service cap. (No OOM; one-shot stayed within the 1.25 GiB service cap.)
- [x] Record: compressed and unpacked size, build time, top 3 layers, architectures. Do not set a hard size gate before measuring; aim small without removing required runtime classes.

**Verification:** fresh local build; service starts; `/v1/status` healthy; `docker stats --no-stream` shows LakeIndex ≤ 1.25 GB; `index build` runs as a one-shot; no registry pull of LakeIndex.

**Gate 2:** image builds and runs; image contains only the LakeIndex runtime; service stays within its memory cap.

## 9. Phase 3 — NYC TLC loader

**Contract:** exactly 12 Parquet objects, 500,000 rows each, 6,000,000 rows total, under the table's data location; registered in Iceberg; no delete files.

**Memory contract:** host loader peak RSS ≤ 1.5 GB; DuckDB `memory_limit='1.5GB'`; `threads=2`; no `FILE_SIZE_BYTES`.

- [x] Add `quickstart/requirements.txt` with pinned `duckdb`, `pyiceberg`, `pyarrow`, `boto3`, `requests`.
- [x] Add `quickstart/config.py` for host endpoints, container endpoints and credentials.
- [x] Add `quickstart/load_data.py` with `--reset`, `--rows` (default 6,000,000), `--rows-per-file` (default 500,000), `--months` and `--verify-only`.
- [x] Download TLC months with retries, atomic rename and cache reuse under `quickstart/.cache/` (gitignored).
- [x] At the start of the loader, set:
  ```sql
  SET memory_limit='1.5GB';
  SET threads=2;
  SET preserve_insertion_order=false;
  SET temp_directory='/tmp/duckdb-quickstart';
  ```
- [x] Read with DuckDB, apply minimal cleaning (null/invalid pickup-dropoff timestamps, dropoff < pickup), keep source order, materialize exactly 12 chunks. Document any stable sort if one is required for deterministic boundaries.
- [x] Create the Iceberg table with PyIceberg: explicit schema, stable field IDs, unpartitioned.
- [x] Write each chunk with **one `COPY` per file**:
  ```sql
  COPY (SELECT ... FROM ... WHERE ... LIMIT 500000)
  TO 's3://warehouse/nyc/taxi/data/part-00.parquet'
  (FORMAT parquet,
   FIELD_IDS {...},
   WRITE_PAGE_INDEX true,
   ROW_GROUP_SIZE 100000,
   DICTIONARY_SIZE_LIMIT 10000);
  ```
  Do **not** use `FILE_SIZE_BYTES`; it can use ~3× more memory. Do **not** use `PER_THREAD_OUTPUT`; it makes the 12-file layout harder to guarantee.
- [x] If memory is still high, reduce `ROW_GROUP_SIZE` to 50000 and `DICTIONARY_SIZE_LIMIT` to 0 (disable dictionary encoding). Record the deviation. (Not triggered: 50k verify-only peak RSS 799.3 MiB and full 6M load peak 1259.5 MiB, both below the 1.5 GB gate; settings kept at `ROW_GROUP_SIZE 100000`, `DICTIONARY_SIZE_LIMIT 10000`.)
- [x] If the page index is missing on the pinned DuckDB, write with PyArrow `write_page_index=True` and `PARQUET:field_id`; log the deviation. PyArrow must also stream batch-by-batch, not materialize 500k rows at once. (Triggered for all 12 files: DuckDB COPY at `ROW_GROUP_SIZE 100000` produced no page index; each COPY output was rewritten in 100k-row streaming batches with `write_page_index=True` and field IDs preserved. Logged per file and recorded in `deviations` in the manifest; all 12 files now have page indexes on all 50 column chunks.)
- [x] Register the 12 files with `add_files`; do not rewrite or compact.
- [x] Assert: 12 distinct data-file paths in the current snapshot; total rows = 6,000,000; no delete files; PyIceberg `scan().to_arrow()` reads correct values; DuckDB-Iceberg `count(*)` = 6,000,000.
- [x] Save a manifest JSON: source URLs/months, byte sizes, raw rows, dropped rows, final rows, schema, field IDs, file list, page-index presence, loader version, **loader peak RSS**.
- [x] `--reset` drops the table and deletes only `s3://warehouse/nyc/` and `_lakeindex` prefixes; never arbitrary prefixes. (Verified warm-cache repeat: dropped `nyc.taxi`, deleted 16 objects under `s3://warehouse/nyc/`, 0 under `_lakeindex/`; reloaded 12 × 500k in 5.6 s.)

**Verification:** 12 × 500k rows; `docker stats` shows object store ≤ 768 MB and catalog ≤ 512 MB; loader peak RSS ≤ 1.5 GB; DuckDB `memory_limit` confirmed with `SELECT current_setting('memory_limit')`; page index present; no delete files.

**Gate 3:** 12 × 500k rows in distinct objects, registered in Iceberg, no delete files, loader repeatable, warm-cache run ≤ 3 min, loader peak RSS ≤ 1.5 GB.

## 10. Phase 4 — Query definitions and baseline

- [x] Add `quickstart/queries.py` with a typed `QueryCase`: query ID, SQL, projected columns, predicate field IDs, operators, typed literals, expected selectivity rationale, `is_control`.
- [x] Do not build a SQL parser. Author SQL and LakeIndex predicate together in the same case to avoid translation drift.
- [x] Include 5 cases:
  1. equality on a location/category column;
  2. numeric range on fare/distance;
  3. one-hour pickup-time window;
  4. multi-predicate conjunction;
  5. non-selective control (`trip_distance >= 0` or equivalent).
- [x] Choose constants after inspecting Parquet file statistics; confirm at least one selective case can prune a file before treating it as useful. (q3 pickup-hour window prunes 8 of 12 files by footer min/max; only part-03/05 contain matches; DuckDB baseline conservatively reads part-03/05/06/07 = 4 files, 7/20 row groups, 4.9 MB. q1/q2/q5 scan 12 files, 60/60 row groups.)
- [x] Run baseline through DuckDB's Iceberg REST catalog attachment, fully qualified table name. Pin DuckDB and the iceberg extension version; `INSTALL AND LOAD iceberg` explicitly.
- [x] For every DuckDB connection (baseline and assisted), set:
  ```sql
  SET memory_limit='1.5GB';
  SET threads=2;
  SET preserve_insertion_order=false;
  SET temp_directory='/tmp/duckdb-quickstart';
  ```
- [x] Capture 1 warm-up + 5 measured runs; median and spread. Use the same threads, memory limit and cache protocol for baseline and assisted. (Protocol: fresh DuckDB connection + one warm-up per query, fresh child process per query for isolated peak RSS; `enable_external_file_cache=false` shared cache protocol; OS page cache warm; Python GC disabled during timing. Stability gate uses MAD/median ≤ 10%; IQR, min/max range and max deviation are recorded per query.)
- [x] Record row count, canonical result digest and **peak RSS**. For unordered queries, canonicalize rows before hashing; do not compare raw order unless SQL has a total `ORDER BY`.
- [x] Capture `EXPLAIN ANALYZE`; distinguish engine-reported files/bytes/row groups from LakeIndex candidate estimates.

**Gate 4:** baseline stable within ~10% run to run; query definitions shared with the future adapter; digests reproducible; baseline peak RSS ≤ 1.5 GB.

## 11. Phase 5 — Sidecar indexes and DuckDB integration

### 5.1 Build sidecars

- [x] Resolve field IDs from the Iceberg schema at runtime; never hardcode. (`quickstart/build_indexes.py` resolves the query columns from the live Iceberg schema; `queries.py` predicates bind by name; `PULocationID`=6 is the only equality/bloom field.)
- [x] Invoke the existing `index build` with `--fields` for the query fields and `--bloom-fields` only for equality fields where the index implementation supports it. (Fields 1–10; bloom `PULocationID`=6.)
- [x] Run as a one-shot: `docker compose run --rm lakeindex index build --catalog ... --table nyc.taxi --fields ... --bloom-fields ...`. (One-shot via `--no-deps`; Compose `tmpfs: /tmp:exec` is required because snappy-java extracts `libsnappyjava.so` into `java.io.tmpdir` and the default tmpfs is `noexec`.)
- [x] Verify coverage complete for all 12 files before benchmarking; `index status` must show indexed = 12, fallback = 0. (`index status` shows bloom-blocks 12, range-blocks 120, synopsis 120, xray 120 and ingest filesConsidered=12; status has no fallback field, so protocol v1 lookup coverage verified all 10 predicate lookups: totalFiles=12, indexedFiles=12, fallbackFiles=0, complete=true, truncated=false.)
- [x] Re-running is incremental/idempotent; record indexed/skipped counts and source snapshot ID. (Fresh build: snapshot 6881787705409101852, considered=12 indexed=12 skipped=0 failed=0 artifacts=372 bytes_read=6,282,907; rerun: indexed=0 skipped=12 failed=0 artifacts=0 bytes_read=0.)
- [x] Record build peak RSS and confirm the one-shot stays within the allowed cap (service cap 1.25 GB, or one-shot 2 GB with the service stopped). (Fresh 12-file build on a scratch identical table: cgroup `memory.peak` 481,841,152 B = 459.5 MiB, `memory.max` 1,342,177,280 B = 1280 MiB cap; no-work incremental one-shot 201.9 MiB; scratch removed.)

### 5.2 Python adapter

- [x] Add `quickstart/lakeindex_client.py` (stdlib + `requests` only): `lookup(request)`, response validation.
- [x] Build the request from `QueryCase` and the current snapshot ID. One predicate per request; for multi-predicate, call once per predicate and intersect file sets at file level. Do not intersect row ranges across different fields.
- [x] Validate: `protocolVersion == 1`, table identity, snapshot ID, `coverage.complete == true`, `truncated == false`, candidate paths exist in the current snapshot's authoritative file list, no unknown paths.
- [x] Resolve candidates against Iceberg snapshot membership; reject unknown files.
- [x] Fail closed to the Iceberg baseline on: fallback, incomplete coverage, unsupported predicate/type, truncation, stale snapshot, delete files, protocol error, registry error.
- [x] Re-check the current snapshot immediately before execution; if it changed, re-plan once or fall back.
- [x] Map candidate file paths to host-accessible S3 URLs for DuckDB. Do not leak container DNS names into host config.
- [x] Execute `read_parquet([...])` with the full original SQL and projection. Keep the WHERE even after pruning.
- [x] Use the same DuckDB memory settings as baseline.
- [x] Row ranges from the response are reported but not enforced by DuckDB. Do not claim row-group/page execution.
- [x] Unit tests: request serialization, typed literals, timestamp/decimal conversion, response validation, stale snapshot, fallback, path allowlisting. (16 unit tests pass.)

**Gate 5:** coverage complete; candidates conservative; adapter fails closed; every assisted result equals baseline; no-false-negative test passes; assisted peak RSS ≤ 1.5 GB. (Passed: all 10 predicate lookups complete; no-false-negative checks pass; every assisted digest equals baseline; assisted peak RSS 388.9 MiB.)

## 12. Phase 6 — Paired measurement

- [x] `run_queries.py --mode {baseline,lakeindex,both}`; `both` uses the same snapshot and DuckDB configuration.
- [x] Report per query: candidate files / 12, candidate rows if available, DuckDB files/row groups/bytes if exposed, baseline ms, plan ms, execute ms, total ms, speedup, digest match, **peak RSS**.
- [x] Use the same repetition count and query order; alternate or deterministically randomize order to reduce cache bias. Label cache state. (Deterministic per-query mode alternation documented in `mode_order`; cache protocol recorded.)
- [x] Include the non-selective control; if LakeIndex selects nearly all files, report no pruning benefit and the lookup overhead. (q5 control selects 12/12 and is slower with planning overhead; q1/q2 also select 12/12; q3/q4 select 4/12, the same file count DuckDB's baseline scans.)
- [x] Correctness stress: for each selective query, run `read_parquet(all files, filename=true)`, group matching rows by `filename`, and assert every matching file is in the candidate set. Add ~10 deterministic random predicates within observed column ranges. (`quickstart/verify_assisted.py`, seed 20261222: 4 selective queries + 10 synthetic predicates all no-false-negative; all lookups complete.)
- [x] Fallback test: stop the registry or point at an unindexed table; expect all files and a correct result. (Temporary unindexed Iceberg table with copied files: lookup reported incomplete coverage 12 fallback files; adapter fell back to all 12 files and returned the same q3 digest/4,809 rows; scratch table and objects cleaned up.)
- [x] Memory gate: during the `both` run, capture `docker stats --no-stream` and host peak RSS. Assert:
  - every container is within its §0 cap;
  - Docker Desktop VM memory is set to 4 GB;
  - host DuckDB/Python peak RSS ≤ 1.5 GB;
  - no service was OOM-killed.
  (Passed: host peak 388.9 MiB / 407,797,760 B; user hard gate 1.9 GiB and plan 1.5 GB both pass; Colima VM MemTotal 4,094,013,440 B ≤ 4 GiB; caps inspected sum 3,221,225,472 B = 3072 MiB; container peaks object-store 88.2, catalog 324.4, registry 41.5, lakeindex 316.0 MiB; no OOM events/restarts.)
- [x] Write `quickstart/results.json` and `results.md`, including `peak_rss_mb` and `docker_mem_peak_mb`. Generated results are gitignored; commit only a labelled reference run with machine/version metadata if desired.
- [x] Do not set a minimum speedup gate. The hard gates are correctness, memory ceiling and honest measurement.

**Gate 6:** all equivalence and no-false-negative checks pass; report includes planning overhead and a control; no unsupported acceleration claims; **memory gate passes**. (Passed: all digest/equivalence, stress, fallback and memory gate checks pass; total latency is slower than baseline on every query in this natural layout.)

## 13. Phase 7 — Documentation and clean-machine verification

- [x] `quickstart/README.md` (50–100 lines): prerequisites, 5 commands, sample output, teardown, caveats.
- [x] Root README: a short quickstart entry and topology diagram; do not replace product docs.
- [x] Document: Docker Compose v2, Python version, disk/RAM, architecture, internet access for TLC download.
- [x] Document the memory contract: Docker Desktop VM = 4 GB, service caps, host DuckDB = 1.5 GB, total ≤ 6 GB. Warn that the macOS default 50% VM memory is 12 GB on a 24 GB Mac and must be changed.
- [x] Document the coexistence with a local llama.cpp model (~9.8 GB for Q2_K_XL): 4 GB Docker + 1.5 GB DuckDB + 9.8 GB model ≈ 15.3 GB, leaving ~8.7 GB for macOS/Claude Code. If context/KV cache is increased, lower the Docker VM or DuckDB limit.
- [x] Document the exact services and why there are 4 (registry), the catalog choice, the object-store choice, and the archived-MinIO caveat if applicable.
- [x] Explain baseline vs assisted in plain language; state that this is file-level pruning and that DuckDB may prune row groups itself.
- [x] Troubleshooting: port collisions, catalog readiness, S3 path-style, credentials, DuckDB extensions, missing dataset URLs, stale snapshots, page-index absence, container OOM, host DuckDB OOM.
- [x] State: local demo credentials only; no TLS, HA, backup, multi-tenancy or production support.
- [x] Update `CLAUDE.md` with a pointer to this plan and the verified commands.
- [x] Fresh checkout: remove containers/volumes/images, follow the README verbatim, time it; fix doc gaps.
- [x] Record first-run time, image build time/size, data download/load time, machine profile, Docker VM setting and peak memory.

**Gate 7 = Done.**

## 14. Definition of done

- [x] The 5 commands work from a fresh clone; LakeIndex is never pulled or pushed.
- [x] LakeIndex image is built locally, non-root, lean; size and build time recorded.
- [x] 6,000,000 rows in exactly 12 × 500k Parquet files; readable through plain Iceberg.
- [x] Sidecar coverage is complete for all 12 files.
- [x] Assisted results are identical to baseline on all 5 queries; digests match.
- [x] Report makes candidate pruning, planning overhead, total latency and peak memory transparent, including a non-selective control.
- [x] **Memory ceiling holds:** Docker VM 4 GB, container caps sum ≤ 3 GB, host DuckDB ≤ 1.5 GB, total quickstart ≤ 6 GB, no OOM kills.
- [x] Natural-layout result is reported even if LakeIndex shows no gain.

## 15. Non-goals

Publishing LakeIndex images; Kubernetes/Helm/TLS/OAuth; DuckDB inside the LakeIndex container; a native DuckDB extension or SQL parser; all Iceberg delete/update/branch/time-travel semantics in the assisted path; replacing Polaris/MinIO/Iceberg; Spark or Trino in the default quickstart; page-level or row-group-level LakeIndex pruning through DuckDB; rewriting/sorting data to force a positive result; replacing the existing TPC-H/agentic evaluations; running the local LLM inside Docker.

## 16. Risks and required responses

| Risk | Response |
|---|---|
| Docker Desktop default VM is 50% of RAM (12 GB on a 24 GB Mac) | Set VM memory to 4 GB before `docker compose up`. Record it in the README. |
| LakeIndex catalog adapter is Polaris-only | Use Polaris; record the topology change and OAuth setup. Re-budget memory within 6 GB; do not fake a generic REST adapter. |
| Registry is PostgreSQL-only | Keep PostgreSQL as a 4th service. A SQLite backend is a separate bounded change; do not duplicate migrations silently. |
| No pinned official MinIO image | Use the repo-pinned S3-compatible store. MinIO-from-source only with the archived/no-security-fixes caveat. |
| Iceberg fixture `1.10.1` incompatible with the adapter | Prove create/write/read with a tiny table first. If it fails, switch to Polaris before building the loader. |
| DuckDB page index absent on pinned version | PyArrow fallback. If neither works, LakeIndex's page tier falls back to row-group spans; report that. |
| DuckDB baseline already uses the page index | Report the observed baseline; LakeIndex's edge is file/footer-level. Do not claim page-level benefit. |
| DuckDB Parquet writer OOM | Reduce `ROW_GROUP_SIZE` to 50000; set `DICTIONARY_SIZE_LIMIT` to 0; `threads=1`; write one file per `COPY`; never use `FILE_SIZE_BYTES`. |
| LakeIndex JVM OOM | Lower `-Xmx`; move memory from object store/catalog; or run `index build` as a one-shot with 2 GB while the service is stopped. Do not raise the long-running service cap. |
| Host DuckDB query OOM | `memory_limit='1.5GB'` and `temp_directory` to spill. If still OOM, reduce query result size or raise host limit only by lowering Docker VM within the 6 GB total. |
| Field-ID/Name-Mapping mismatch | Inspect Parquet schema and Iceberg mapping. Fix explicitly; never silently rewrite/merge files. |
| Fewer files but higher total latency | Report it. Planning latency counts against LakeIndex. A negative result is valid evidence. |
| TLC source changes row count | Pin months and checksums; fail clearly if the 6M contract cannot be met. |
| Delete files or snapshot change | Fall back to native Iceberg scan. |
| Image too large | Record real size and top contributors; optimize dependencies/layers without removing required classes. |

## 17. Audit findings (Phase 0 fills)

_Phase 0 audit run on branch `develop` (HEAD `df270d5`), 2026-12-22, with the existing Colima
product stack running. No source, build or Compose file was changed. Measurement-only containers,
the temporary 10k-row audit table, its sidecars and registry rows were removed afterwards; the
comparison fixture image pulled during the audit was removed. RSS is MiB unless stated; `docker
stats` is the Docker working set (MiB), host JVM RSS is from `/usr/bin/time -l` (maximum resident
set size) and `ps -o rss= -p PID`._

### Q1–Q9 answers

- **Runtime language/JDK and runnable artifact:** Scala 2.13.18 / JDK 21 (`versions.env`). The
  staged launcher `./lakeindex` (target/stage/lib, 227 jars) works with Homebrew JDK 21
  (`JAVA_HOME=/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home`); `sbt` is not on
  `PATH` but is installed via Coursier at `~/Library/Application Support/Coursier/bin/sbt`
  (`project/build.properties` sbt 1.10.7). A local `lakeindex:0.1.0-SNAPSHOT` image (arm64)
  already exists from `make docker`, built at revision `9600a62`; only research/dependency-pin
  files changed since, not the control-plane/catalog/index/metadata application modules.
- **Minimum service modules/dependencies:** controlPlane `Main` pulls in advisor, metadata,
  catalog-iceberg (Iceberg 1.12.0 core/aws, `RESTCatalog`), index + parquet (Parquet 1.18.2 and
  Hadoop client runtime), workload (Calcite/Jackson), PostgreSQL JDBC 42.7.15 and Jackson. The
  runtime image has 227 jars under `/opt/lakeindex/target/stage/lib`; no third-party
  `spark-*`, `iceberg-spark-*` or `trino-*` jars are copied (imageStage filter), but the
  first-party `lakeindex-maintenance-spark_2.13-0.1.0-SNAPSHOT.jar` (209 KiB) is still present.
  `index serve` needs PostgreSQL, Polaris and sidecar S3 access.
- **Q1 — Catalog adapter type and accepted `--catalog` values:** **Polaris only.** The only
  `CatalogAdapter` implementation is `PolarisIcebergCatalogAdapter`
  (`modules/lakeindex-catalog-iceberg/.../PolarisIcebergCatalogAdapter.scala`). Both
  `SyncCommand` and `IndexCommand` accept only `--catalog polaris` (default `polaris`). It
  creates an Iceberg `RESTCatalog` with OAuth2 credential (`POLARIS_ROOT_CLIENT_ID`:`_SECRET`),
  scope, `header.Polaris-Realm`, warehouse and `X-Iceberg-Access-Delegation:
  vended-credentials`; `SyncConfig.fromEnv` requires `POLARIS_ROOT_CLIENT_ID`,
  `POLARIS_ROOT_CLIENT_SECRET`, `POLARIS_CATALOG`, and uses `LAKEINDEX_POLARIS_REST_URI` or
  `POLARIS_URL` + `/api/catalog`. There is no generic/no-auth REST catalog path. Per D1's
  fallback, **use Polaris 1.9.1 and drop the fixture** (no code change required).
  Current local Polaris (compose) runs **in-memory** (D12): no JDBC persistence env is set, the
  provisioned `polaris` database has no relations, and the Cmd is
  `run-java.sh` → `java -XX:MaxRAMPercentage=80.0 ... -jar /deployments/quarkus-run.jar`.
  Phase 1 must configure Polaris PostgreSQL persistence (the image includes
  `jdbc-postgresql`) if restart-preserves-state verification is kept, and restart Trino after a
  Polaris recreation (D41 operational note).
- **Q2 — Registry backend and SQLite feasibility:** **PostgreSQL-only.** `PostgresSettings.jdbcUrl`
  is fixed to `jdbc:postgresql://...`; `BoundedConnectionPool` uses `DriverManager` directly;
  DAOs (`InventoryDao`, `IndexRegistryDao`, `LookupTelemetryDao`, `WorkloadTelemetryDao`) are
  concrete classes taking the pool; migrations V1–V5 live in
  `modules/lakeindex-metadata/src/main/resources/db/migration` and use PostgreSQL constructs
  (`pg_advisory_xact_lock`, `hashtext`, `UUID`, `TIMESTAMPTZ`, `ON CONFLICT`, `now()`). There
  is no persistence interface or second implementation. A SQLite backend would duplicate
  migrations, SQL dialect, locking and type handling — not a bounded quickstart change. Keep
  PostgreSQL as the 4th service. Note the repo pin is **`postgres:17.12-bookworm`**
  (`versions.env` digest `1eff563f...`, arm64), not PostgreSQL 16; the existing init script
  creates both `lakeindex` and `polaris` databases, so one PostgreSQL service can host the
  registry DB (and Polaris's DB if persisted) without adding a service.
- **Q3 — Lookup request/response shape, multi-predicate support:** Protocol v1 over HTTP
  (`POST /v1/lookup`, `GET /v1/synopsis`, `GET /v1/status`; no `/v1/plan`). **Request:**
  `table` (namespace.name), optional `tableUuid`, `snapshotId` (integer, required),
  `predicate` (optional; leaf `{fieldId, op, literal:{type, value}}`, or `{and:[...]}` /
  `{or:[...]}`; `op` ∈ `lt,le,gt,ge,eq,in`; `in` uses `literals:[...]`; literal types `int`,
  `long`, `double`, `date` (epoch days or `yyyy-MM-dd`), `timestamp` (epoch microseconds),
  `string` (UTF-8 bytes literal); ops also accept `< <= > >= =`), `fields` (positive field-id
  array), optional `maxBlocks`, `maxBytes`, `phase` (`metadata_exploration` |
  `solution_formulation`), `intent` (bounded label), `probeId`, `sessionId`. **Response:**
  `protocolVersion` (1), `tableUuid`, `snapshotId`, `coverage{totalFiles, indexedFiles,
  fallbackFiles, prunedFiles, complete}` where `complete = fallbackFiles == 0`, `candidates[]
  {file (full Iceberg data-file path), fileSizeBytes, fallback, rowRanges[{startRow,rowCount}],
  byteRanges[{offset,length}], estimatedRows}`, `truncated`. **One request can carry multiple
  predicates** via `and`/`or`; `And` intersects row ranges across fields (an unindexed conjunct
  is ignored conservatively) and `Or` falls back if any term lacks indexes. A live lookup on
  the audit table returned `complete=true`, `truncated=false`, `file` = full `s3://...` path
  and `rowRanges`/`byteRanges`. Missing/stale/corrupt artifacts yield `fallback=true` for that
  file, never an error/drop. **Status caveat:** `index status`/`ingestStatus` LEFT JOIN
  `iceberg_tables` (populated by `sync`); without a prior `lakeindex sync --namespace ...` the
  audit namespace's status output was empty even after `index build`. `index lookup` did work
  without `sync` (coverage resolved from catalog snapshot membership + registry artifacts) and
  reported `complete=true`. `index status` emits artifact counts and ingest
  `filesConsidered/filesIndexed/filesFailed`, not a `fallbackFiles` field; Phase 5's
  "index status must show indexed = 12, fallback = 0" needs either a `sync` step or a check of
  the lookup `coverage` response.
- **Q4 — Object store pinned by the repo; image availability for arm64/amd64:**
  **RustFS** `rustfs/rustfs:1.0.7@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c`
  (`versions.env`; local digest matches). Registry manifest lists `linux/amd64` and
  `linux/arm64`; local image is arm64, size 444 MB (`docker images`), runs as UID 10001 with
  `/usr/bin/rustfs /data`; compose healthcheck `curl --fail http://127.0.0.1:9000/health`;
  ports 9000/9001; `RUSTFS_ACCESS_KEY`/`RUSTFS_SECRET_KEY`; path-style S3 on `us-east-1`.
  MinIO re-check: `docker.io` returns `denied: requested access to the resource is denied`;
  `quay.io/minio/minio:RELEASE.2025-10-15T17-29-55Z` returns `no such manifest`. Use RustFS;
  no MinIO-from-source path needed.
- **Q5 — Existing image entrypoint, size, layers, health-check tooling:**
  `ENTRYPOINT ["/opt/lakeindex/lakeindex"]`, `CMD ["--help"]`, `USER 10001:10001`, workdir
  `/opt/lakeindex`; the launcher is generic `Main`, so **`index serve` works directly** as
  container args (verified with `docker run ... lakeindex:0.1.0-SNAPSHOT index serve --host
  0.0.0.0 --port 8080` on the compose network: `GET /v1/status` returned HTTP 200, container
  idle 144.9 MiB, no OOM). Image `lakeindex:0.1.0-SNAPSHOT` (same ID as
  `ghcr.io/adnan-bashir-fuaad/lakeindex:0.1.0-SNAPSHOT`, no pull involved) created
  2026-12-20T22:03:48+06:00: `docker image ls` 1.11 GB total (426.2 MB unique, 684.1 MB shared
  base; `docker image inspect .Size` 427,931,319 B). Base
  `eclipse-temurin:21.0.13.1_2-jre-noble`. Top layers: staged `/opt/lakeindex` COPY 354 MB,
  Temurin JRE 166 MB, Ubuntu base 110 MB, curl/wget/ca-cert apt layer 51.4 MB. Tools present:
  `curl`, `wget`, `bash`, `sh`, `java`; `jcmd`/`jshell` absent (JRE only). No HEALTHCHECK in
  the LakeIndex image; `curl` is available for a health check against `/v1/status` (or use a
  JVM-level check). Build time of the pre-existing image was not measured (Phase 2 records a
  fresh build time). `make docker` builds only host arch.
- **Q6 — DuckDB page-index + field-ID test result (DuckDB 2.0.1, PyArrow 27.0.0, PyIceberg
  0.12.0 on Python 3.12 arm64):** `SET memory_limit='1.5GB'` and `SET threads=2` accepted
  (`current_setting('memory_limit')` reports `1.3 GiB` — DuckDB renders the decimal 1.5 GB as
  GiB; `threads=2`). `COPY ... (FORMAT parquet, FIELD_IDS {col: id, ...}, WRITE_PAGE_INDEX
  true, ROW_GROUP_SIZE 100000, DICTIONARY_SIZE_LIMIT 10000)` parses and runs; `FIELD_IDS` map
  syntax is `{column_name: integer}` (quoted names also accepted; `{1: 'name'}` is a parser
  error). **10k-row test:** 1 row group, 10,000 rows, 253,248 bytes, Parquet format version 1.0,
  created by DuckDB v2.0.1. All five `field_id`s are written (1–5) and read via PyArrow
  `schema_arrow` field metadata `PARQUET:field_id` (PyArrow 27 does not expose a
  `ColumnSchema.field_id` attribute). **`has_column_index=false` and `has_offset_index=false`
  for all five columns at 10k rows / `ROW_GROUP_SIZE 100000`.** Probe across layouts: DuckDB
  2.0.1 only emits the Parquet page index for column chunks that span **more than one page**.
  A 500,000-row TLC-shaped 10-column file with `ROW_GROUP_SIZE 100000` had **0/10** columns
  with column/offset index; with `ROW_GROUP_SIZE 500000` (one row group) **4/10** columns
  (pickup/dropoff timestamps, vendor_id, trip_distance) had both indexes, 6/10 (low-cardinality
  dictionary-encoded columns) did not. `parquet_use_page_index` is `true` by default; the
  DuckDB `iceberg` extension loaded successfully (cached download, 18 s); `ATTACH` URI vs
  ENDPOINT option was not exercised. **Peak RSS of the complete 10k test process:** 85.2 MiB
  max resident set size (89,309,184 B), 39.3 MiB peak memory footprint (41,206,432 B), 0.28 s;
  this is a 10k smoke, not the 6M loader peak. **PyArrow fallback:** writing the same 10k schema
  with `write_page_index=True` and field metadata `PARQUET:field_id` produced
  `has_column_index=true`, `has_offset_index=true` for all columns (even single-page row
  group) and preserved field IDs. **PyIceberg:** `SqlCatalog` (SQLite, SQLAlchemy 2.1.10)
  `create_table` auto-populates `schema.name-mapping.default`; `add_files` of the DuckDB file
  (field IDs) succeeded and `scan().to_arrow()` returned 10,000 correct rows; `add_files` of a
  PyArrow file **without field IDs** also succeeded and read correctly via Name Mapping (3
  rows). **D8 implication:** DuckDB COPY at the planned `ROW_GROUP_SIZE 100000` does not
  produce a page index for TLC numeric/timestamp columns; choose between the PyArrow fallback
  (works; must stream batches and set field metadata), a larger `ROW_GROUP_SIZE` (still partial
  coverage), or accept page-index absence and report row-group fallback.
- **Q7 — Existing TLC loader/utilities:** No Python/DuckDB TLC loader exists. Reusable pieces:
  `scripts/paper-taxi.sh` downloads `yellow_tripdata_2024-01.parquet` and `2024-02.parquet`
  from `https://d37ci6vzurychx.cloudfront.net/trip-data/` into
  `paper/data/raw/taxi-download/` (cached, ~50 MB each), then materializes via Spark
  `SortedLayoutPrep --source-parquet` into `paper_taxi.yellow` (unsorted) and
  `paper_taxi_sorted.yellow` (sorted by `tpep_pickup_datetime`, 16 MiB target files).
  `TaxiSweepMain` defines the predicate set and column names (`tpep_pickup_datetime`,
  `tpep_dropoff_datetime`, `fare_amount`). `paper/DATASETS.md` records source and terms.
  `paper/data/taxi-sweep.csv` records `table_rows = 5,972,150` for Jan+Feb 2024 (3 data files
  after Spark rewrite). No cleaning rules, dropped-row accounting, field-ID mapping helper,
  12×500k chunking or row-count assertions exist; write the new loader, reusing the download
  URL/pattern, column names and predicate shapes. March 2024 was not downloaded; Jan+Feb
  5.97M raw rows suggest ~8.9M raw for three months, so 6M clean rows is plausible but must be
  verified after cleaning.
- **Q8 — LakeIndex/catalog/object-store/PostgreSQL baseline RSS and JVM heap controls:**
  measured with the existing product stack running (no benchmark timing context).

  | Component / command | Measurement | Result |
  |---|---|---:|
  | LakeIndex `index serve` idle (host staged launcher, default `-Xmx3g`) | `ps` 5 s after listen; `/usr/bin/time -l` over 6.4 s run | 182.5 MiB RSS; max RSS **183.5 MiB** (192,397,312 B); peak footprint 160.8 MiB |
  | LakeIndex `index serve` idle (container, `mem_limit 1280m`) | `docker stats --no-stream` (2 samples) | **144.9 MiB** / 1.25 GiB (11.3 %); `/v1/status` HTTP 200 |
  | LakeIndex `index serve` with `JAVA_TOOL_OPTIONS='-Xmx256m -Xms64m -XX:MaxMetaspaceSize=96m'` | `jcmd VM.flags`; `ps`; `time -l` | MaxHeapSize stayed **3 GiB**; max RSS 170.5 MiB |
  | LakeIndex `index serve` with `_JAVA_OPTIONS='-Xmx256m -Xms64m'` | `jcmd VM.flags`; `ps`; `time -l` | MaxHeapSize **256 MiB**; 162.0 MiB RSS; max RSS 162.7 MiB |
  | LakeIndex `index build` on 10k-row table (1 file, 3 artifacts, 1945 B read) | `/usr/bin/time -l`, 2.16 s wall | max RSS **254.3 MiB** (266,665,984 B); peak footprint 232.4 MiB |
  | Catalog — Polaris product container (2 GiB cap, long-lived with bench data) | `docker stats --no-stream` (3 samples) | **863.4 MiB** / 2 GiB (42.2 %); 876.7 MiB after audit activity |
  | Catalog — fresh Polaris, 512 MiB cap, in-memory, bootstrapped | `docker stats --no-stream`; health | 205.5 → **199.8 MiB** / 512 MiB; health 200 after 3 s; no OOM |
  | Catalog fixture `apache/iceberg-rest-fixture:1.10.1` (512 MiB cap, heap 256m; comparison only, dropped) | `docker stats --no-stream` | 92.8 → **91.2 MiB** / 512 MiB; `/v1/config` 200 after 2 s |
  | Object store — RustFS product container (512 MiB cap) | `docker stats --no-stream` (3 samples) | **290.1–290.4 MiB** / 512 MiB (56.7 %); 296.4 MiB after audit cleanup I/O |
  | Registry — PostgreSQL 17.12 product container (512 MiB cap) | `docker stats --no-stream` (3 samples) | **40.1–40.3 MiB** / 512 MiB (7.9 %); V1–V5 applied |

  Prior product evidence (D41, PLAN measurements): Polaris idle 417.1 MiB at a 1 GiB limit,
  OOM-killed at 1 GiB during `bench-quick` stage 6, 815.6 MiB at 2 GiB after a full run —
  Polaris needs headroom; a fresh 512 MiB container fits idle but the 512 MB catalog row in §0
  is not safe for a data-bearing Polaris. **JVM heap controls:** `JAVA_TOOL_OPTIONS` cannot
  control LakeIndex's heap because the staged/image launcher hardcodes `-Xmx3g` on the command
  line (JVM applies command-line options after `JAVA_TOOL_OPTIONS`; verified `jcmd
  MaxHeapSize=3221225472` even with `JAVA_TOOL_OPTIONS='-Xmx256m'`; `-Xms`, `MaxMetaspaceSize`
  and code-cache options from it **are** applied). `JDK_JAVA_OPTIONS` also does not override
  it. **The only env var that overrides the current launcher is `_JAVA_OPTIONS`** (HotSpot
  applies it last; verified on the actual `./lakeindex`: MaxHeapSize became 268,435,456 with
  `_JAVA_OPTIONS='-Xmx256m'`; it prints `Picked up _JAVA_OPTIONS: ...` to stderr). Recommended
  Phase 1/2 fix: make the launcher/image JVM options configurable (or remove the fixed `-Xmx3g`
  from the image launcher) rather than depend on the OpenJDK-specific `_JAVA_OPTIONS`;
  until then the plan's LakeIndex `JAVA_TOOL_OPTIONS` line does **not** cap heap. For the
  catalog: the fixture image has no `-Xmx` in its `java -jar` Cmd, so `JAVA_TOOL_OPTIONS`
  fully controls its heap (verified MaxHeapSize 134,217,728 with `-Xmx128m` in the image);
  Polaris's `run-java.sh` adds `-XX:MaxRAMPercentage=80.0`, and an explicit `-Xmx` in
  `JAVA_TOOL_OPTIONS` overrides it (verified inside the image: 268,435,456 with
  `JAVA_TOOL_OPTIONS='-Xms128m -Xmx256m'`). Do not set `JAVA_OPTS` for Polaris: run-java.sh
  uses it to replace all computed JVM options; use `JAVA_TOOL_OPTIONS` or `JAVA_OPTS_APPEND`.
- **Q9 — Existing Compose memory settings and Docker Desktop assumptions:** Product
  `docker-compose.yml` uses service-level `mem_limit` only (no `deploy.resources`, no
  `memswap_limit`): postgres 512m (`shm_size: 256mb`, `shared_buffers=128MB`,
  `max_connections=100`), rustfs 512m, polaris 2g (D41), trino 5632m, `lakeindex` profile 4g.
  Runtime on this machine is **Colima** (`vz`, aarch64, 4 CPUs, 12 GiB, 100 GiB; `PLAN D8`),
  not Docker Desktop; `docker info` reports 12,513,980,416 B (11.65 GiB) guest-visible;
  Docker 29.10.2, Compose v5.8.1. `scripts/doctor.sh` expects the 12 GiB plan (0.5 GiB
  tolerance) and README documents 12 GiB. The current product stack is already using ~4.9 GiB
  of container working set (Trino 3.73 GiB + Polaris 0.86 GiB + RustFS 0.29 GiB + Postgres
  0.04 GiB), so a **4 GB quickstart VM cannot run the product/benchmark stack and will make
  `make doctor` fail**; changing Colima memory is global (`colima stop` then `colima start
  --memory 4`, or edit the Colima profile) and stops the product stack. The quickstart plan's
  "Docker Desktop → Settings → Memory" wording must become the Colima setting; quickstart must
  be a separate compose file/profile, with docs stating the two stacks are mutually exclusive
  at 4 GiB. Existing compose has no `memswap_limit`; quickstart sets it equal to `mem_limit`.
- **Confirmed changes to §3 facts:** see the re-verification table below. Key changes:
  fixture default `CATALOG_URI` has no `?journal_mode=WAL` by default and defaults to
  `HadoopFileIO`; DuckDB 2.0.1 accepts `WRITE_PAGE_INDEX` but only emits page indexes for
  multi-page column chunks (10k/RG100000 has none); `index status` needs `sync` inventory;
  PostgreSQL pin is 17.12, not 16; the runtime image retains the first-party maintenance-spark
  module jar; the runtime is Colima 12 GiB, not Docker Desktop.
- **Topology decision (catalog, object store, registry) — pending user confirmation:**
  object store **RustFS 1.0.7**; catalog **Polaris 1.9.1** (Q1 forces it; fixture dropped),
  with PostgreSQL persistence configured on the same PostgreSQL service's `polaris` database
  (the registry uses `lakeindex` database) unless the user accepts an in-memory catalog;
  registry **PostgreSQL 17.12-bookworm** as the 4th service; LakeIndex built locally from the
  existing Dockerfile/image staging, entrypoint supports `index serve`. Four services total;
  no fifth service. This is the D1 fallback and is a topology change from the fixture default.
- **Memory-budget decision and any rebalancing — proposed, pending user confirmation:** keep
  the 6 GB total (VM 4.0 GB + host DuckDB 1.5 GB = 5.5 GB target). With Polaris replacing the
  fixture, the 512 MB catalog cap is too small under data-bearing use (fresh idle 200 MiB,
  long-lived 863 MiB, D41 OOM at 1 GiB during heavy work). Proposed service caps within the
  3.0 GiB sum: object store **512 MiB** (measured 290 MiB), catalog **1024 MiB** (Polaris;
  verify no OOM under the 12-file quickstart), registry **384 MiB** (measured 40 MiB),
  LakeIndex **1152 MiB** (measured serve 145–183 MiB, tiny build 254 MiB; heap must be capped
  as in Q8) — sum 3072 MiB. Alternative: keep 1280 MiB LakeIndex and 512 MiB object store
  trade elsewhere; do not raise the 3 GB service sum. Polaris persistence/JDBC connection
  memory and Phase 5 bloom-build peak on 6M rows remain to be measured in Phases 1/5.

### Re-verification of §3 facts

| # | Fact | Status on this branch / evidence |
|---|---|---|
| 1 | Scala 2.13 / JDK 21 + `./lakeindex` | **Confirmed**: versions.env 2.13.18 / 21; staged `./lakeindex --version` works with JDK 21. `sbt` is via Coursier, not PATH. |
| 2 | CLI has `sync`, `index build`, `index lookup`, `index serve`, `index status` | **Confirmed**: `Main`, `SyncCommand`, `IndexCommand`. |
| 3 | Protocol v1: `POST /v1/lookup`, `GET /v1/synopsis`, `GET /v1/status`; no `/v1/plan` | **Confirmed**: `LookupHttpServer`; live `/v1/status` 200. |
| 4 | Sidecars `_lakeindex`; registry in PostgreSQL migrations through V5 | **Confirmed**: `SidecarPaths` default `<scheme>://<authority>/_lakeindex/indices` (overridable by `--index-prefix`/`LAKEINDEX_INDEX_PREFIX`); V1–V5 applied in live DB. |
| 5 | `index build` `--fields`, `--bloom-fields`; field IDs from Iceberg schema | **Confirmed**: `IndexCommand` parse; defaults all current-schema fields; `--bloom-fields` implies bloom-blocks; IDs positive ints resolved by client from schema. |
| 6 | Lookup request/response shape | **Confirmed + additions** (Q3): optional `tableUuid`/`maxBlocks`/`maxBytes`/`probeId`/`sessionId`, multi-predicate `and`/`or`/`in`, literal types `int/long/double/date/timestamp/string`, response `tableUuid`/`snapshotId`, candidate `file` (full path), `rowRanges`, `byteRanges`, `estimatedRows`; `complete = fallbackFiles == 0`. |
| 7 | Existing image Spark/Trino-free, non-root, built locally by `make docker` | **Confirmed with caveat**: third-party spark/iceberg-spark/trino jars absent; non-root 10001:10001; local image exists; however first-party `lakeindex-maintenance-spark_2.13` jar (209 KiB) is present. `curl`/`wget` present, `jcmd` absent. |
| 8 | Real-dataset profile uses TLC, Polaris, PostgreSQL, RustFS | **Confirmed**: `bench/agentic/real-datasets.json`, `scripts/paper-taxi.sh`, versions/compose pins. |
| 9 | `apache/iceberg-rest-fixture` 1.10.1 tag exists; latest nightly | **Tag confirmed** (arm64+amd64 manifest; pulled/measured); "latest is nightly" not independently re-verified; fixture unused per Q1. |
| 10 | Fixture defaults SQLite `/tmp/iceberg_catalog.db?journal_mode=WAL`, `CATALOG_*` env | **Changed detail**: image default `CATALOG_URI=jdbc:sqlite:/tmp/iceberg_catalog.db` (no WAL param; set it explicitly), `CATALOG_CATALOG__IMPL=org.apache.iceberg.jdbc.JdbcCatalog`, `CATALOG_JDBC_STRICT__MODE=true`, JDK 17 zulu, `REST_PORT=8181`; default FileIO is `HadoopFileIO` (S3 FileIO must be configured); healthcheck `curl /v1/config`. |
| 11 | MinIO community images gone | **Re-verified**: docker.io denied/unauthorized; quay.io no such manifest. Use RustFS. |
| 12 | DuckDB 2.0.1 page index + `URI` ATTACH option | **Partially confirmed / changed**: 2.0.1 exists (PyPI arm64); `SET`/`COPY` options accepted; field IDs written; page index only when a column chunk has >1 page (10k/RG100000: none; 500k TLC-like @RG100000: 0/10, @RG500000: 4/10); PyArrow fallback writes indexes for all columns incl. 10k; `parquet_use_page_index=true` default; `iceberg` extension loads; `ATTACH` URI/ENDPOINT not exercised. |
| 13 | Dictionary memory reserved up front from `DICTIONARY_SIZE_LIMIT` | **Not re-verified** (external issue reference); option accepted and 10k COPY peak RSS 85.2 MiB. |
| 14 | `FILE_SIZE_BYTES` ~3× memory | **Not re-verified** (external issue); avoided by plan. |
| 15 | NYC TLC 2024-01 ~2.9M rows; 3 months give 6M clean rows | **Partially confirmed**: local Jan+Feb materialized `table_rows = 5,972,150` (`paper/data/taxi-sweep.csv`); Jan/Feb files ~50 MB each; 3-month raw ~8.9M; March not downloaded and cleaning drop unmeasured. |
| 16 | LakeIndex TPC-H ~61% fewer bytes, ratio 0.95–1.03; adapter slower | **Not re-measured** in Phase 0 (documented in README/PLAN results); no benchmark run. |

**D8 decision needed:** DuckDB COPY with `ROW_GROUP_SIZE 100000` does not produce page indexes
for TLC numeric/timestamp columns. Choose the PyArrow fallback (recommended if page-level
sidecars are required; stream batches, set `PARQUET:field_id` metadata, `write_page_index=True`)
or explicitly accept missing page indexes and LakeIndex row-group tiers for the demo. This is
the only §3/D8 fact change that affects the loader implementation beyond D1/memory.

**Gate 0 status:** audit recorded here; Q1–Q3 answered; Q4–Q9 answered; memory baseline
recorded; no functional code or Compose file changed. Waiting for user confirmation of the
Polaris topology, persisted-Polaris approach and rebalanced memory table (and the DuckDB
writer choice) before Phase 1. No commit made.

## 18. Decision log

| ID | Decision / deviation | Evidence | Date |
|---|---|---|---|
| QS-D1 | Quickstart catalog is Polaris 1.9.1 (audit Q1: LakeIndex accepts only `--catalog polaris`), persisted with `polaris.persistence.type=relational-jdbc` in the registry PostgreSQL `polaris` database. The PostgreSQL schema (Polaris 1.9.1 `postgres/schema.sql`, Apache-2.0, verbatim in `quickstart/init/polaris-schema.inc`) is applied on first registry init; `polaris.persistence.auto-bootstrap-types=relational-jdbc` bootstraps the realm on startup. The fixture is not used. | `quickstart/compose.yaml`, `quickstart/init/02-polaris-schema.sql`, `quickstart/init/polaris-schema.inc`; fresh `up -d --wait` 18.6 s | 2026-12-22 |
| QS-D2 | Quickstart bucket + Polaris catalog + role grants are bootstrapped by a one-shot `bootstrap` Compose job (pinned `AWS_CLI_IMAGE`, no permanent mc/CLI container; exits 0) that LakeIndex depends on with `service_completed_successfully`. | `quickstart/bootstrap-container.sh`; bootstrap logs show bucket created, catalog created, `CATALOG_MANAGE_CONTENT` grant ready | 2026-12-22 |
| QS-D3 | Memory caps verified: object-store 768m/768m, catalog 512m/512m, registry 512m/512m, lakeindex 1280m/1280m (sum 3072 MiB = 3.0 GiB). Observed after restart: lakeindex 153.3 MiB / 1.25 GiB, catalog 255.1 MiB / 512 MiB, registry 24.85 MiB / 512 MiB, object-store 24.18 MiB / 768 MiB; no OOM kills. `docker info` MemTotal 4,094,013,440 B (3.81 GiB guest-visible; Colima 4 GiB configured). | `docker stats --no-stream`; `docker inspect` memory limits | 2026-12-22 |
| QS-D4 | Host `127.0.0.1:8080` on this Mac is occupied by the local MLX server (and an SSH listener on `*:8080`), so the quickstart compose publishes `${QUICKSTART_LAKEINDEX_HTTP_PORT:-8080}:8080` (default remains 8080) and the local untracked `.env` sets `QUICKSTART_LAKEINDEX_HTTP_PORT=18080`. Verified `curl http://localhost:18080/v1/status` = HTTP 200; via the host LAN IP port 8080 also returned HTTP 200 from LakeIndex. | local `.env` override; host `lsof -nP -iTCP:8080 -sTCP:LISTEN` | 2026-12-22 |
| QS-D5 | LakeIndex `JAVA_TOOL_OPTIONS` is set exactly as required, but the existing launcher's command-line `-Xmx3g` still overrides its `-Xmx768m` (audit Q8); the container `mem_limit: 1280m` is the effective hard cap. Phase 2 must make the image launcher honor the heap setting. | `Picked up JAVA_TOOL_OPTIONS` container log; audit Q8 `jcmd MaxHeapSize` evidence | 2026-12-22 |
| QS-D6 | Phase 2 lean image: runtime base switched to pinned `eclipse-temurin:21.0.13.1_2-jre-ubi9-minimal` (amd64+arm64 manifest; base inspect 119,274,356 B). Image staging now builds the runtime classpath from the control-plane modules without `maintenanceSpark` (96 jars, 181 MiB unpacked; removes Spark/Trino/netty/arrow/orc/rocksdb/json4s/jersey jars and the maintenance module; `Main` help decoupled via `MaintenanceUsage` and maintenance returns a clean Spark-free error). Image launcher no longer hardcodes `-Xmx3g`; it defaults `JAVA_TOOL_OPTIONS` only when unset, and inside the image `JAVA_TOOL_OPTIONS` yields MaxHeapSize 805,306,368 B (768 MiB), MaxMetaspaceSize 192 MiB, code cache 64 MiB. Compose adds `read_only: true` and `tmpfs: /tmp`; non-root UID 10001. Fresh local build 317.32 s; image inspect .Size 292,190,774 B (278.6 MiB); docker save tar 279 MB / gzip 276.4 MiB (docker image ls reports 861 MB virtual); top history layers: app COPY 190 MB, Temurin JRE 166 MB, UBI base 116 MB; local arch linux/arm64. | `docker compose build lakeindex` 2026-12-22; `docker image inspect`, `docker history`, `docker save`, container `--version`/`--help`/`--status`/one-shot `index build` | 2026-12-22 |
| QS-D7 | Polaris catalog storage config sets only `endpointInternal=http://object-store:9000` (no external `endpoint`), so Polaris `loadTable` does not send an `s3.endpoint` override: host clients use their configured `http://localhost:9000` and the LakeIndex container uses `http://object-store:9000` (PLAN D10). Verified host PyIceberg create/append, LakeIndex one-shot `index build` (1 file, 6 artifacts, 1.64 s; rerun considered=2 indexed=1 skipped=1), and fresh `down -v`/`up -d --wait` bootstrap. Host DuckDB ATTACH lists the table; querying its files needs the DuckDB S3 secret configuration in Phase 4 (observed HTTP 403 in the Phase 2 probe). | `quickstart/bootstrap-container.sh`; host/container probes 2026-12-22 | 2026-12-22 |
| QS-D8 | Phase 3 NYC TLC loader: 10-column subset `VendorID`(1), `tpep_pickup_datetime`(2), `tpep_dropoff_datetime`(3), `passenger_count`(4), `trip_distance`(5), `PULocationID`(6), `DOLocationID`(7), `payment_type`(8), `fare_amount`(9), `total_amount`(10) in the explicit Iceberg schema (`nyc.taxi`, unpartitioned, location `s3://warehouse/nyc/taxi`). Sources 2024-01..03: raw 9,554,778, dropped 180 (null 0, invalid 0, dropoff<pickup 180), clean 9,554,598, first 6,000,000 loaded in source order (month order, Parquet row order via `file_row_number`; staged per source file to bound sort memory). `--verify-only` runs the full write/register/verify cycle in disposable `nyc.taxi_verify` under `nyc/_verify/` then drops table and prefix. DuckDB 2.0.1 COPY with `WRITE_PAGE_INDEX true`, `ROW_GROUP_SIZE 100000`, `DICTIONARY_SIZE_LIMIT 10000` emitted **no** page index on all 12 files (Phase 0 Q6 confirmed); each file was rewritten from its COPY output with PyArrow streaming 100k-row batches (`write_page_index=True`, `PARQUET:field_id`, `row_group_size=100000`, `dictionary_pagesize_limit=10000`) → 5 row groups/file, page indexes on all 50 column chunks/file, field IDs 1–10. Host DuckDB `ATTACH` to Polaris needs `ACCESS_DELEGATION_MODE 'none'` with the static S3 secret: vended Polaris credentials returned HTTP 403 InvalidAccessKeyId from RustFS in DuckDB (`H6GH...` vended key), while PyIceberg uses them successfully; static mode makes DuckDB-Iceberg `count(*)` read 6,000,000. 50k verify-only peak RSS 799.3 MiB (`/usr/bin/time -l` 838,139,904 B); full 6M load peak RSS 1259.5 MiB (1,320,681,472 B, first run; warm-cache `--reset` repeats 1076.2 and 1163.9 MiB) ≤ 1.5 GB gate; warm-cache elapsed 5.5–5.6 s ≤ 3 min. During loader: `docker stats --no-stream` max object-store 100.1 MiB / 768 MiB, catalog 300.0 MiB / 512 MiB, registry 43.35 MiB / 512 MiB, LakeIndex 136.9 MiB / 1.25 GiB. Manifest: `quickstart/.cache/loader-manifest.json` (12 files × 500,000 rows, 6,000,000 total, delete files 0, all page indexes present). | `quickstart/load_data.py`, `quickstart/config.py`, `quickstart/requirements.txt`; runs 2026-12-22 | 2026-12-22 |
| QS-D9 | Phase 4 baseline: `quickstart/queries.py` defines 5 typed `QueryCase`s with SQL and LakeIndex predicates co-authored (field IDs 1–10): q1 `PULocationID = 132` (273,353 rows), q2 `trip_distance in [10,11)` (70,150), q3 one-hour pickup window 2024-01-22 12:00–13:00 (4,809; q3/q4 project all 10 columns), q4 conjunction window + `trip_distance in [5,10)` (354), q5 control `trip_distance >= 0` (6,000,000). `quickstart/run_queries.py --mode baseline` attaches DuckDB 2.0.1 with the pinned iceberg extension `f979b5b28a` (asserted) and httpfs `f71cfdb4bf`, explicitly `INSTALL`/`LOAD`s them, sets the four mandatory DuckDB settings plus `enable_external_file_cache=false`, and queries fully qualified `lakeindex."nyc"."taxi"` snapshot `6881787705409101852`. One warm-up + 5 measured runs per query, each query in its own child process for isolated peak RSS; canonical SHA-256 digests sort projected columns, repeat identically within a run and across invocations. Medians (run 5): q1 167.57 ms, q2 184.17 ms, q3 32.17 ms, q4 33.66 ms, q5 77.15 ms; MAD/median 2.84%/1.37%/2.31%/5.58%/1.33% (≤10% stability metric; IQR 6.84/1.80/5.30/6.80/2.01%; q4 max-min range 21.16% from one 37.99 ms outlier); cross-invocation medians within 6%. Baseline peak RSS 333.9 MiB (≤1.5 GB). Engine-reported EXPLAIN ANALYZE: q1 12 files/60 of 60 row groups/65.4 MB; q2 12/60 of 60/80.0 MB; q3 4/7 of 20/4.9 MB; q4 4/7 of 20/4.9 MB; q5 12/60 of 60/20.1 MB. LakeIndex candidate estimates are not collected in Phase 4. Results in gitignored `quickstart/.cache/baseline-results.json`. `--mode lakeindex`/`both` intentionally unimplemented until Phase 5/6. | `quickstart/queries.py`, `quickstart/run_queries.py`; runs 2026-12-22 | 2026-12-22 |
| QS-D10 | Phase 5 sidecars + adapter: field IDs resolved at runtime from the Iceberg schema (`VendorID`=1 … `total_amount`=10; bloom only for equality field `PULocationID`=6). One-shot `index sync --catalog polaris --namespace nyc` then `index build --catalog polaris --table nyc.taxi --fields 1,2,3,4,5,6,7,8,9,10 --bloom-fields 6` (via `docker compose run --rm --no-deps`). **Compose fix:** `tmpfs: /tmp` is mounted `noexec`, so snappy-java could not load `libsnappyjava.so` for the bloom tier (`Could not initialize class org.xerial.snappy.Snappy`); changed to `/tmp:exec` and recreated LakeIndex (`up -d --wait`). Fresh build on `nyc.taxi` UUID `8d856fa5-6ab7-4c61-93cd-44f85b8334a9` snapshot `6881787705409101852`: considered=12 indexed=12 skipped=0 failed=0 artifacts=372 bytes_read=6,282,907; rerun considered=12 indexed=0 skipped=12 failed=0 artifacts=0 bytes_read=0. `index status`: bloom-blocks 12, range-blocks 120, synopsis 120, xray 120, ingest filesConsidered=12; status has no fallback field, so 10 protocol v1 predicate lookups verified totalFiles=12 indexedFiles=12 fallbackFiles=0 complete=true truncated=false. Fresh build peak measured on a temporary identical scratch table via cgroup `memory.peak`: 481,841,152 B = 459.5 MiB (`memory.max` 1,342,177,280 B = 1280 MiB cap; within cap); incremental/no-work one-shot 201.9 MiB; scratch table/prefix/sidecars/registry rows removed (16 objects + 372 sidecars, registry rows 0). Adapter: `quickstart/lakeindex_client.py` (stdlib+`requests`; protocol literal conversion timestamp→epoch micros, date→epoch days, Decimal→numeric; strict response parsing/validation; path allowlisting; fail-closed reasons), `quickstart/assisted.py` (one lookup per predicate, file-level intersection, row ranges reported not enforced, snapshot re-check with one replan or fallback), `quickstart/iceberg_state.py`, `quickstart/docker_memory.py`, `quickstart/build_indexes.py`, `quickstart/test_lakeindex_client.py` (16 unit tests pass). Manifests: `quickstart/.cache/index-build-manifest.json`, `quickstart/.cache/build-peak-measurement.json`. | `quickstart/compose.yaml`, `quickstart/build_indexes.py`, `quickstart/lakeindex_client.py`, `quickstart/assisted.py`, `quickstart/iceberg_state.py`, `quickstart/docker_memory.py`, `quickstart/test_lakeindex_client.py`; runs 2026-12-22 | 2026-12-22 |
| QS-D11 | Phase 6 paired measurement: `run_queries.py --mode both` on snapshot `6881787705409101852`, 1 warm-up + 5 measured runs per query/mode, fresh child process per query/mode, deterministic mode order alternating by query, same DuckDB settings and `enable_external_file_cache=false`. Results (`quickstart/results.json`, `results.md`; gitignored): q1 candidate 12/12, est. 6,000,000 rows, baseline 168.33 ms, plan 16.65 ms, execute 163.01 ms, total 180.12 ms, speedup(total) 0.9345, execute speedup 1.0326, baseline/assisted engine 12 files/60 row groups/65.4 MB, peak 236.6 MiB; q2 12/12, 6,000,000, 191.97/22.22/185.46/207.35 ms, 0.9258, 1.0351, 12/60/80.0 MB vs 12/60/82.3 MB, 204.3 MiB; q3 4/12, est. 620,000, 32.08/22.24/31.84/52.97 ms, 0.6056, 1.0074, 4/7/4.9 MB both, 178.3 MiB; q4 4/12, est. 620,000, 33.34/34.32/33.98/68.01 ms, 0.4902, 0.9812, 4/7/4.9 MB vs 4/7/4.4 MB, 174.4 MiB; q5 control 12/12, 6,000,000, 75.52/15.14/74.01/89.26 ms, 0.8460, 1.0204, 12/60/20.1 MB both, 388.9 MiB. All digests reproducible and equal to baseline; no fallbacks. Honest result: file-level pruning occurs only for q3/q4 (4/12, same as DuckDB baseline's 4 files); q1/q2/q5 select all 12; total latency is slower than baseline on every query (planning overhead ~15–34 ms) with execute-only speedup ~0.98–1.04×; no acceleration claimed. Memory gate (all pass): `peak_rss_mb` 388.9 MiB (407,797,760 B host peak; hard 1.9 GiB and plan 1.5 GB pass); `docker_mem_peak_mb` object-store 88.2, catalog 324.4, registry 41.5, lakeindex 316.0 MiB (caps 768/512/512/1280; inspected limits sum 3,221,225,472 B = 3072 MiB); VM `MemTotal` 4,094,013,440 B (3904.4 MiB) ≤ 4 GiB; `docker stats --no-stream` snapshots captured per query; no OOM events or restarts. Stress/fallback (`quickstart/verify_assisted.py`, `quickstart/.cache/adapter-verification.json`, seed 20261222): selective q1–q4 matching files 12/12/2/2 (candidate sets 12/12/4/4) all within candidates; 10 deterministic random predicates all no-false-negative with complete lookups; unindexed scratch table lookup reported incomplete coverage (indexed 0, fallback 12), adapter fell back to all 12 files and q3 returned same 4,809 rows and digest as reference; scratch cleanup complete (16 objects, 0 registry rows remaining). Gate 5 and Gate 6 pass. | `quickstart/run_queries.py`, `quickstart/verify_assisted.py`, `quickstart/results.json`, `quickstart/results.md`; runs 2026-12-22 | 2026-12-22 |
| QS-D12 | Phase 7 docs and clean-checkout verification: added `quickstart/README.md` (prerequisites, 5 commands, sample output, Memory contract, coexistence, 12 troubleshooting entries, teardown, caveats), root README quickstart entry with topology diagram, layout/docs index rows, and `CLAUDE.md` pointer with the verified 5 commands (plus the host `quickstart/` Python exception). Clean-checkout run 2026-12-22: removed quickstart containers/volumes/network, `lakeindex:quickstart` image, `quickstart/.venv` and `quickstart/.cache`; `python3.12 -m venv quickstart/.venv` + `pip install -r quickstart/requirements.txt` 6 s; `cp .env.example .env` with the documented `QUICKSTART_LAKEINDEX_HTTP_PORT=18080` override (host 8080 occupied by MLX); `docker compose --env-file versions.env --env-file .env -f quickstart/compose.yaml up -d --build --wait` 332 s including image build (`lakeindex:quickstart` 292,190,767 B = 278.6 MiB, arm64); `load_data.py` 80 s wall (76.9 s internal) including first-run ~155 MB TLC download and load, snapshot 3550866403801187512, 12 files x 500k = 6,000,000 rows, 0 delete files, page indexes present, fresh-loader peak RSS 1501.6 MiB (1,574,518,784 B = 1.47 GiB, worst observed; under the 1.6 GiB loader gate); `build_indexes.py` 6 s (fresh build 2.939 s, considered=12 indexed=12 skipped=0 failed=0 artifacts=372 bytes_read=6,282,907, one-shot cgroup peak 511.5 MiB vs 1280 MiB cap; incremental rerun skipped=12; status and lookup coverage ok for 10 predicates); `run_queries.py --mode both` 31 s, all gate checks pass, all 5 digests match, candidates q1/q2/q5 12/12 and q3/q4 4/12, host peak 397.8 MiB, container peaks object-store 187.4, catalog 368.0, registry 80.3, lakeindex 312.9 MiB vs caps 768/512/512/1280, VM MemTotal 4,094,013,440 B (3904.4 MiB), no OOM events or restarts. Machine: MacBook Air M5, 24 GB RAM, macOS Darwin 25.6.0 arm64, Colima 4 GiB (aarch64, 4 CPUs), Docker 29.10.2, Compose 5.8.1, Python 3.12.15; total fresh flow ~455 s (~7.6 min) plus 6 s venv/pip prerequisite. `quickstart/README.md` exceeded the 50-100 line guideline at Phase 7 (156 lines; extended by QS-D13) because each required memory-contract/troubleshooting entry is explicit. | `quickstart/README.md`, `README.md`, `CLAUDE.md`; fresh-state run 2026-12-22 | 2026-12-22 |
| QS-D13 | Paper-aligned optional quickstart (user-requested after Phase 7; default natural file-level 5-command flow unchanged): `quickstart/run_adapter.py` runs the five queries through `./lakeindex-adapter` against the natural table vs its own same-reader full-scan baseline; `quickstart/create_sorted_layout.py` creates a separate `nyc.taxi_sorted` table (12 x 500k rows sorted by `tpep_pickup_datetime` with all columns as tie-breaker; natural `nyc.taxi` untouched; DuckDB 1.5GB/threads 2 with spill, PyArrow page-index rewrite, aggregate signature matches natural); `build_indexes.py --table`, `run_queries.py --table` and `run_adapter.py --table` generalize to it; `quickstart/summarize_aligned.py` renders `aligned-results.md`. Natural adapter (1 warm-up + 3 measured runs, all `equivalent=true`, all gates pass): q3/q4 candidate 4/12 files, 42.30 MB candidate bytes, bytes fetched 126.58 MB -> 13.98 MB (ratio 0.110422, -89.0%), rows decoded 6,000,000 -> 620,000 (-89.7%), lookup + candidate scan total 752/744 ms vs same-reader full scan 3200/3180 ms (4.26x/4.27x faster); q1/q2/q5 no pruning (12/12, 0.0% byte/row reduction), total 0.67x-0.87x baseline; adapter host peak RSS 710.9 MiB. Sorted layout: snapshot 4568869071300563848, UUID 718046a7-16f5-4956-b284-8110fa4583ec, per-file pickup ranges non-overlapping, peak RSS 1779.6 MiB (5.26 s; above the 1.5 GB host budget, still within the 6 GB quickstart ceiling; Colima VM left at 4 GiB, no need for the allowed 12 GB relaxation); sorted sidecars needed one retry after a transient Parquet dictionary-decode failure on part-09 (first attempt exit 1; retry indexed that file, status and 10-predicate lookup coverage ok; manifest reflects the incremental retry). Sorted adapter (3 measured runs, all equivalent/gates pass): q3/q4 candidate 1/12 files (10.14 MB), bytes 121.60 MB -> 2.10 MB (ratio 0.017257, -98.3%), rows decoded 6,000,000 -> 100,000 (-98.3%), total 308/297 ms vs 3123/3102 ms (10.14x/10.44x); q1/q2/q5 no pruning, total 0.62x-0.86x; adapter peak 717.4 MiB. Sorted DuckDB paired run (`sorted-results.json`, all gates pass): baseline q3 18.50 ms and q4 16.71 ms (natural 35.51/35.85), baseline engine-reported data read 591.6 kB and 1 file (1/5 row groups) vs natural 4.9 MB and 4 files (7/20); assisted execute 8.56/10.00 ms (execute speedup 2.16x/1.67x), but plan 19.68/30.98 ms makes total 28.01/39.89 ms (total speedup 0.66x/0.42x); q1/q2/q5 remain 12/12 and 0.88x-0.90x total; host peak 395.5 MiB, containers within caps (object-store 343.0, catalog 387.4, registry 82.1, lakeindex 376.2 MiB). Attribution: sorting improves the DuckDB baseline too; the adapter enforced candidate ranges provide the additional LakeIndex-specific byte/row reduction. Latency vs DuckDB is still planning-bound; no speedup is claimed for the default file-level DuckDB path. | `quickstart/run_adapter.py`, `quickstart/create_sorted_layout.py`, `quickstart/build_indexes.py`, `quickstart/run_queries.py`, `quickstart/summarize_aligned.py`, `QUICKSTART.md`, `quickstart/README.md`; runs 2026-12-22 | 2026-12-22 |
| QS-D14 | sbt-free, PyIceberg-style quickstart (user-requested): `build.sbt` `controlPlane/imageStage` now bundles the `lakeindex-adapter` module jar and a `/opt/lakeindex/lakeindex-adapter` launcher in the locally built `lakeindex:quickstart` image (same staged lib dir, JVM options and image env), so end users need only Docker and Python. `quickstart/run_adapter.py` removed the host launcher/JDK path and runs each request via `docker compose run --rm --no-deps -v <cache>:/work:ro --entrypoint /bin/bash lakeindex -c <cgroup-wrapped /opt/lakeindex/lakeindex-adapter query>` against container endpoints (`http://lakeindex:8080`), parsing the adapter JSON report from stdout and cgroup `memory.peak`/`memory.max` markers; the shared wrapper/parser moved to `quickstart/docker_memory.py` (reused by `build_indexes.py`). Adapter gates now check container peak against the 1280 MiB `lakeindex` service cap (`adapter_container_peak_within_cap`). Added `quickstart/lakeindex/__init__.py` (`connect()`, lazy `LakeIndexSession` with `catalog`/`table`/`client`/`state`, `status()`, `query_ids()`, `plan()`, `baseline_sql()`, `duckdb()`, `compare()`, `summarize_compare()`), reusing existing config/PyIceberg/client/assisted/run_queries code; `run_queries._configure_table` made public as `configure_table`. Rewrote `QUICKSTART.md` in PyIceberg Getting Started style (`Getting started with LakeIndex` → `Installation` → `Connecting to a catalog` → `Load the NYC TLC dataset` → `Build LakeIndex sidecar indexes` → `Query with DuckDB` → `More details`) with no host sbt/JDK instructions; updated `quickstart/README.md`, `README.md` and `summarize_aligned.py`. Verified 2026-12-23: quickstart Python unit tests 31 pass (new `test_lakeindex_api.py` covers summarize/compare, container path/report parsing, cgroup helpers); `sbt "controlPlane/imageStage"` staged 97 jars including `lakeindex-adapter_2.13-0.1.0-SNAPSHOT.jar` + launcher; rebuilt `lakeindex:quickstart` and `up -d --build --wait` healthy; live natural adapter run all gates pass, q3/q4 4/12 candidates, bytes 126.58→13.98 MB (-89.7%), rows 6,000,000→620,000 (-89.7%), totals 799/708 ms vs full-scan 2977/3037 ms (3.73×/4.29×), container peak 451.7 MiB; live sorted adapter run all gates pass, q3/q4 1/12 candidates, bytes 121.60→2.10 MB (-98.3%), rows -98.3%, totals 290/292 ms vs 2963/2986 ms (10.22×/10.23×), container peak 451.2 MiB; fresh natural DuckDB paired run all gates pass, host peak 398.6 MiB; fresh sorted DuckDB run all gates pass, host peak 398.4 MiB; live Python API smoke test (`connect`, namespaces, snapshot 3550866403801187512/12 files/6,000,000 rows, `plan` 4/12 fallback=False, `compare` digest_match=True, `duckdb()` memory_limit 1.3 GiB). Not re-run: loader or sorted-layout creation (existing data and `nyc.taxi_sorted` reused). | `build.sbt`, `quickstart/docker_memory.py`, `quickstart/run_adapter.py`, `quickstart/lakeindex/__init__.py`, `quickstart/test_lakeindex_api.py`, `quickstart/summarize_aligned.py`, `quickstart/run_queries.py`, `QUICKSTART.md`, `quickstart/README.md`, `README.md`; runs 2026-12-23 | 2026-12-23 |
| QS-D15 | Paper-aligned QUICKSTART (user-requested follow-up to QS-D14): `QUICKSTART.md` main tutorial now presents only paper-aligned examples — load `nyc.taxi`, create the paper's sorted `nyc.taxi_sorted` layout, build sidecars for both tables, run the sorted-layout DuckDB baseline/assisted comparison via `run_queries.py --mode both --table nyc.taxi_sorted`, and run the Docker-bundled reference adapter (enforced candidate row ranges) on natural and sorted tables, with the verified byte/row reduction and latency tradeoff. The natural-layout file-level DuckDB negative result is no longer a QUICKSTART example; it remains documented as the default 5-command reference and honest negative control in `quickstart/README.md`, `results.json`/`results.md` and this log. Verified 2026-12-23 from the fresh runs in QS-D14: sorted DuckDB q3/q4 candidates 1/12, execution 8.75/9.66 ms vs baseline 17.53/18.52 ms (execute speedup 2.00×/1.92×), total 28.45/41.94 ms vs 17.53/18.52 ms (0.62×/0.44×; all 5 queries 0.44–0.93×), host peak 398.4 MiB, all gates pass; sorted adapter q3/q4 bytes 121.60→2.10 MB (-98.3%), rows -98.3%, totals 290/292 ms vs full-scan 2963/2986 ms (10.22×/10.23×), container peak 451.2 MiB; live API `connect("nyc.taxi_sorted")`, `plan("q3_pickup_hour_window")` returned 1/12 candidate files, fallback=False, `compare` digest_match=True. Sorted-layout creation was not re-run (existing `nyc.taxi_sorted` reused). | `QUICKSTART.md`, `PLAN-quickstart.md`; runs 2026-12-23 | 2026-12-23 |

## 19. Open issues

- [x] Confirm whether the 3-service requirement is strict if the registry is PostgreSQL-only. (Resolved: the registry stays a 4th service; the backend is PostgreSQL-only and SQLite is not a bounded change.)
- [x] Confirm whether the catalog must be the Iceberg REST fixture or may be Polaris. (Resolved: Polaris, because LakeIndex accepts only `--catalog polaris`; the fixture is dropped.)
- [x] Confirm object store: repo-pinned store vs MinIO-from-source. (Resolved: repo-pinned RustFS; MinIO community images are gone/archived.)
- [x] Confirm pinned DuckDB version and whether it writes page indexes with field IDs. (DuckDB 2.0.1 + iceberg extension `f979b5b28a`; COPY writes field IDs but no page index at ROW_GROUP_SIZE 100000; PyArrow fallback used and page indexes present.)
- [x] Confirm TLC month range that yields ≥ 6M clean rows. (2024-01..03: 9,554,778 raw rows, 180 dropped, 9,554,598 clean; first 6,000,000 loaded in source order.)
- [x] Confirm that Docker Desktop VM can be set to 4 GB without breaking the existing product/benchmark Compose stack. (Resolved: the quickstart and the 12 GiB product stack are mutually exclusive; Colima was changed to 4 GiB for the quickstart and the product-stack docs/doctor are unchanged. Documented in `quickstart/README.md`.)
- [x] Confirm LakeIndex `index serve` and `index build` RSS under the 1.25 GB / 2 GB one-shot caps. (Observed `index serve` peak 316.0 MiB during the paired run; fresh one-shot `index build` cgroup peak 459.5 MiB against the 1280 MiB container cap; no OOM.)