# PLAN-quickstart.md — LakeIndex + DuckDB + Iceberg local quickstart

> **Mode:** execution contract for a small local coding model. Read the whole phase before editing.
> **Scope:** local, single-machine quickstart only. This is not the product benchmark plan.
> **Doc rule:** do **not** modify `PLAN.md` or `ARCHITECTURE.md` except an optional one-line pointer. If a
> fact here disagrees with `README.md`, `versions.env`, `Dockerfile`, or executable source/tests, the
> source wins; stop and fix this plan before coding.
> **Commit rule:** one commit per phase. Run the phase verification command before ticking a box or
> committing. Never claim a command, benchmark, or integration run that was not executed.
> **Unverified items:** every item tagged `[VERIFY IN PHASE 0]` must be resolved by the exact command in
> §5 (Phase 0 Audit Playbook) and recorded in §17 (`Audit findings`). If a verification fails, take the
> Stop/Escalate action in the task; do not guess a substitute.

---

## 1. Contract & Budgets Table

### 1.1 Verified repo constraints / corrections to the draft

These are checked against this checkout; Phase 0 re-verifies them.

| Draft assumption | Checked repository fact | Consequence |
|---|---|---|
| Iceberg REST fixture catalog | `IndexCommand.supportedCatalogs = Set("polaris")`; CLI accepts only `--catalog polaris` | **Use Polaris.** Do not add a fixture catalog or a generic REST adapter. |
| Registry could be SQLite | Registry uses `jdbc:postgresql`, `pg_advisory_xact_lock`, migrations V1–V5 under `modules/lakeindex-metadata/src/main/resources/db/migration/` | **PostgreSQL is required** as the registry service. No SQLite attempt. |
| Object store maybe MinIO | `versions.env` pins `RUSTFS_IMAGE`; `docker-compose.yml` uses RustFS; no pullable official MinIO image is planned here | **Use RustFS.** MinIO-from-source is not the default path. |
| Add `docker/...` build files | Image build is repo-root `Dockerfile` via `make docker`; there is no `docker/` directory | Reuse root `Dockerfile`; create only `quickstart/compose.yaml` with a local `build:` context. |
| `JAVA_TOOL_OPTIONS` caps image heap | Image entrypoint is `/opt/lakeindex/lakeindex`, which execs `java -Xmx3g ...`; `JAVA_TOOL_OPTIONS` is prepended and cannot override the later `-Xmx3g` | **Override Compose `entrypoint`** with explicit JVM flags; do not modify the product launcher. |
| Product stack memory profile | Product `README.md`/`ARCHITECTURE.md` §11 use a 12 GiB VM (Trino 5.5 GiB, Polaris 2 GiB, etc.); `scripts/doctor.sh` expects 12 GiB | Quickstart uses a **4 GiB VM**. Stop the product stack before switching; restore the VM setting before `make infra-up`/`make bench-quick`. `make doctor` is not a quickstart gate. |
| LakeIndex on host port 8080 | Product Trino maps `8080:8080` | Quickstart maps LakeIndex **host 8092 → container 8080**. Client URL is `http://127.0.0.1:8092`. |
| Python is already allowed | `CLAUDE.md` §2 says Python is allowed only inside `video/` | **Blocking approval item.** Phase 0 must obtain user approval for a narrow `quickstart/` + `tests/quickstart/` exception and update `CLAUDE.md`; otherwise STOP at Gate 0. |

### 1.2 Services, ports, caps, healthchecks

Compose project name: `lakeindex-quickstart`. All images are resolved from repo-root `versions.env`
(never repeat version numbers here). Service-level `mem_limit` and `memswap_limit` are mandatory;
never use `deploy.resources.limits` as the only limit.

| Compose service | Image / build | Host ports | `mem_limit` = `memswap_limit` | Key env / command | Healthcheck |
|---|---|---|---:|---|---|
| `postgres` | `${POSTGRES_IMAGE}` (from `versions.env`) | none | **256m** | `POSTGRES_USER/PASSWORD/DB` from `.env`; `-c shared_buffers=64MB -c work_mem=4MB -c maintenance_work_mem=32MB -c max_connections=20`; mount `../infra/postgres/init/01-create-databases.sql` to `/docker-entrypoint-initdb.d/01-create-databases.sql`; named volume `postgres-data` | `pg_isready -U $$POSTGRES_USER -d $$POSTGRES_DB` |
| `rustfs` | `${RUSTFS_IMAGE}` | `9000:9000`, `9001:9001` | **512m** | `RUSTFS_ACCESS_KEY`, `RUSTFS_SECRET_KEY`, `RUSTFS_VOLUMES=/data`, `RUSTFS_ADDRESS=:9000`, `RUSTFS_CONSOLE_ENABLE=true`, `RUSTFS_CONSOLE_ADDRESS=:9001`; named volume `rustfs-data` | `curl -fsS http://127.0.0.1:9000/health` |
| `polaris` | `${POLARIS_IMAGE}` | `8181:8181`, `8182:8182` | **2048m** | `POLARIS_BOOTSTRAP_CREDENTIALS=POLARIS,${POLARIS_ROOT_CLIENT_ID},${POLARIS_ROOT_CLIENT_SECRET}`, `polaris.realm-context.realms=${POLARIS_REALM}`, `quarkus.otel.sdk.disabled=true`, `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`; relational persistence candidate env `[VERIFY IN PHASE 0]`: `POLARIS_PERSISTENCE_TYPE=relational-jdbc`, `QUARKUS_DATASOURCE_USERNAME=${POSTGRES_USER}`, `QUARKUS_DATASOURCE_PASSWORD=${POSTGRES_PASSWORD}`, `QUARKUS_DATASOURCE_JDBC_URL=jdbc:postgresql://postgres:5432/polaris?currentSchema=public` (verify with restart in T1.3; image defaults contain `polaris.persistence.type=relational-jdbc` and say the JDBC URL's `currentSchema` takes precedence) | `curl -fsS http://localhost:8182/q/health` |
| `lakeindex` (always-on) | `build: {context: .., dockerfile: Dockerfile, args: {VERSION: ${LAKEINDEX_VERSION}, REVISION: ${LAKEINDEX_REVISION:-local}, JDK_BASE_IMAGE: ${JDK_BASE_IMAGE}, JRE_BASE_IMAGE: ${JRE_BASE_IMAGE}}}`; `image: lakeindex:quickstart`; `pull_policy: never` | `8092:8080` | **768m** | Container env in §1.4; direct `java` entrypoint with `-Xms192m -Xmx448m -XX:MaxMetaspaceSize=128m -XX:ReservedCodeCacheSize=48m` plus the `--add-opens` list copied from repo-root `lakeindex`; command `index serve --host 0.0.0.0 --port 8080 --max-concurrent-requests 4` | `curl -fsS http://127.0.0.1:8080/v1/status` (JRE base image has `curl`, verified in local image; re-check T0.4) |
| `lakeindex-one-shot` (`profiles: ["oneshot"]`) | same `build:` / `image: lakeindex:quickstart`; `pull_policy: never` | none | **1280m** | same env; entrypoint same class, JVM `-Xms256m -Xmx768m -XX:MaxMetaspaceSize=192m -XX:ReservedCodeCacheSize=64m`; user supplies command (`sync`, `index build`, `index status`). Escalate to **2048m / -Xmx1280m** only if OOM at 1280m, with `lakeindex` stopped and deviation recorded in §18 | none |
| `bootstrap-bucket` (`profiles: ["tools"]`) | `${AWS_CLI_IMAGE}` | none | **128m** | Copy the service block from repo-root `docker-compose.yml` (`entrypoint: ["/bin/sh","-c"]`, `command: ["true"]`, AWS env from RustFS keys) | none |

**Always-on container cap sum:** `256 + 512 + 2048 + 768 = 3584 MiB = 3.5 GiB`. VM configured
memory = **4.0 GiB**; the remaining **0.5 GiB** is reserved for the VM kernel/Docker daemon/page cache.
The 3.5 GiB always-on sum replaces the draft's 3.0 GiB sum because Polaris requires 2 GiB (existing
measured OOM at 1 GiB; see `PLAN.md` D41). During an `index build`, `lakeindex` (768m) must be stopped
before `lakeindex-one-shot` (default 1280m; sum with Polaris/RustFS/Postgres = 4096 MiB = 4.0 GiB cap,
actual usage much lower) starts; measure actual peak and require no OOM kill. If 1280m OOMs, use the
draft's documented escalation to 2048m with `lakeindex` stopped, record it in §18, and verify actual
combined usage stays under the 4 GiB VM; never run both LakeIndex processes at once.

### 1.3 Memory, disk, cache, and dataset budgets

| Budget item | Hard cap / gate | Target / notes |
|---|---:|---|
| Container VM configured memory | **4.0 GiB** | `docker info --format '{{.MemTotal}}'` guest-visible must be 3.4–4.2 GiB; Colima configured value must be 4 GiB (Docker Desktop: Memory 4 GB). Check runtime with `docker context show`. |
| Always-on Compose caps sum | **≤ 3.5 GiB** | 3,584 MiB exact in §1.2; verify from `docker compose config` and `docker inspect`. |
| Host Python + DuckDB | **`SET memory_limit='1.5GB'`; host peak RSS ≤ 1.5 GB** | Python **3.11+** (or minimum supported by pinned wheels; `[VERIFY IN PHASE 0]` in T0.5; use `quickstart/.venv/bin/python`); set `SET threads=2; SET preserve_insertion_order=false; SET temp_directory='/tmp/lakeindex-quickstart'` on every connection; target RSS ≤ 1.2 GB. |
| Total quickstart live memory | **≤ 6.0 GiB hard; target ≤ 5.5 GiB** | 4.0 GiB VM + 1.5 GiB host. Any OOM-kill or RSS over cap = failed run, even with correct results. |
| Local model coexistence | Separate, not in quickstart budget | Draft model budget: Q2_K_XL ≈ 9.8 GB weights+embedding. `5.5 + 9.8 ≈ 15.3 GB`, leaving ≈ 8.7 GB on a 24 GB Mac for macOS/Claude Code. Do not run model + build/load at the same time if memory pressure is high. |
| Free disk before build | **≥ 12 GiB free** (`df -Pk .`) | Check in T0.5. |
| TLC raw download cache | ≤ 300 MiB expected for 3 months; measure in T3.2 | `quickstart/.cache/tlc/`; gitignored. No Parquet/data committed. |
| Iceberg data + sidecars + registry volumes | Target ≤ 750 MiB + ≤ 100 MiB | Measure; named volumes kept by `compose down`, removed by `down -v`. |
| DuckDB temp/spill | ≤ 1.5 GiB; delete `/tmp/lakeindex-quickstart` after runs | `dbtemp` spills under memory limit; never use `FILE_SIZE_BYTES` (known ~3× memory amplification). |
| Docker images + build cache | Measure and record; target ≤ 5 GiB added | Includes Polaris, RustFS, PostgreSQL, AWS CLI, JDK/JRE, LakeIndex; no hard size gate before measurement. |
| Dataset contract | **12 Parquet files × 500,000 rows = 6,000,000 rows**; 10 columns; one Iceberg table `nyc.taxi`; unpartitioned; v2; **0 delete files**; page index present in every file; Parquet field IDs match Iceberg schema; **source order preserved** (months 2024-01, 2024-02, 2024-03; within each file source row order) | No sort, rewrite, compaction, partition trick, or hand-picked files. Exact row count is a hard gate. |
| Table / prefix isolation | Table location `s3://warehouse/nyc/taxi`; sidecar prefix **`s3://warehouse/_lakeindex/quickstart`** | Sidecars never under table data/metadata namespace. Reset deletes only `s3://warehouse/nyc/` and `s3://warehouse/_lakeindex/quickstart/`. |
| Dataset columns (10) | `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `PULocationID`, `DOLocationID`, `passenger_count`, `trip_distance`, `fare_amount`, `tip_amount`, `total_amount`, `payment_type` | Field IDs assigned explicitly by schema order 1..10; query code resolves by **name** at runtime. Source types verified in T3.2. |
| Dataset license/terms | TLC public data: official URL pattern in `paper/DATASETS.md`; no explicit per-dataset license found there; attribution recorded; no redistribution | Keep raw files out of git; cite source/terms in `quickstart/README.md`. |

### 1.4 Environment contract

**`.env` (create from `.env.example` only if absent: `[ -f .env ] || cp .env.example .env`; never overwrite an existing `.env`; gitignored, local-only credentials):**

| Variable | Required value / role |
|---|---|
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | `lakeindex` local values from `.env.example`; `POSTGRES_DB=lakeindex`; init script also creates DB `polaris`. |
| `RUSTFS_ACCESS_KEY`, `RUSTFS_SECRET_KEY` | Local RustFS credentials. |
| `POLARIS_ROOT_CLIENT_ID`, `POLARIS_ROOT_CLIENT_SECRET`, `POLARIS_REALM` | Polaris bootstrap principal/realm (used by `scripts/bootstrap.sh`). |
| `POLARIS_CATALOG`, `POLARIS_WAREHOUSE_BUCKET`, `S3_REGION` | `lakeindex`, `warehouse`, region from `.env.example`. |
| `POLARIS_CLIENT_ID`, `POLARIS_CLIENT_SECRET` | Client credentials for host DuckDB/PyIceberg; local root principal in dev. |
| `LAKEINDEX_S3_CREDENTIALS` | `vended` (default) for table IO; sidecars use LakeIndex-owned keys below. |
| `LAKEINDEX_INDEX_PREFIX` | `s3://warehouse/_lakeindex/quickstart` (quickstart isolation). |
| `LAKEINDEX_INDEX_S3_ACCESS_KEY`, `LAKEINDEX_INDEX_S3_SECRET_KEY` | Dedicated local RustFS keys added to `.env.example` in T1.2; never printed. |
| Host URLs read by `config.py` (defaults, may be omitted from `.env`) | `LAKEINDEX_URL=http://127.0.0.1:8092`, `POLARIS_URL=http://localhost:8181`, `S3_HOST_ENDPOINT=http://localhost:9000`, `LAKEINDEX_TABLE=nyc.taxi`, `QUICKSTART_DUCKDB_MEMORY_LIMIT=1.5GB`, `QUICKSTART_DUCKDB_THREADS=2`, `QUICKSTART_TMP_DIR=/tmp/lakeindex-quickstart`. |
| `LAKEINDEX_LOOKUP_TOKEN` | Optional bearer token for `index serve`; if set, client sends `Authorization: Bearer ...`; never log or echo. |

**Container environment for `lakeindex` / `lakeindex-one-shot` (explicit in Compose):**
`POSTGRES_HOST=postgres`, `POSTGRES_PORT=5432`, `POSTGRES_DB=lakeindex`, `POSTGRES_USER`,
`POSTGRES_PASSWORD`, `POLARIS_URL=http://polaris:8181`,
`LAKEINDEX_POLARIS_REST_URI=http://polaris:8181/api/catalog`, `POLARIS_CATALOG=lakeindex`,
`POLARIS_REALM=POLARIS`, `POLARIS_ROOT_CLIENT_ID`, `POLARIS_ROOT_CLIENT_SECRET`,
`S3_HOST_ENDPOINT=http://rustfs:9000`, `S3_PATH_STYLE_ACCESS=true`, `S3_REGION`,
`LAKEINDEX_S3_CREDENTIALS=vended`, `RUSTFS_ACCESS_KEY`, `RUSTFS_SECRET_KEY`,
`LAKEINDEX_INDEX_PREFIX=s3://warehouse/_lakeindex/quickstart`,
`LAKEINDEX_INDEX_S3_ACCESS_KEY`, `LAKEINDEX_INDEX_S3_SECRET_KEY`.
`SyncConfig.fromEnv` reads these exact names; do not rename them.

**Host endpoints:** S3 API `http://127.0.0.1:9000` (console `9001`); Polaris REST
`http://127.0.0.1:8181/api/catalog` (health `8182`); LakeIndex `http://127.0.0.1:8092`;
PostgreSQL is internal only (no host port published; use `compose exec` for checks).

### 1.5 Protocol contract (do not add fields/endpoints)

- Service: `index serve --host 0.0.0.0 --port 8080 [--max-concurrent-requests N]`; optional bearer auth
  via `LAKEINDEX_LOOKUP_TOKEN`.
- Endpoints: `POST /v1/lookup`, `GET /v1/synopsis`, `GET /v1/status`. **No `/v1/plan`; no new endpoint.**
- Lookup request fields: `table`, optional `tableUuid`, `snapshotId`, optional `predicate`, optional
  `fields`, optional `maxBlocks`, optional `maxBytes`, optional `phase`
  (`metadata_exploration` | `solution_formulation`), optional `intent` (bounded
  `[A-Za-z0-9][A-Za-z0-9_-]{0,63}`), optional `probeId`/`sessionId`.
- Predicate: leaf `{fieldId, op, literal}` or `{fieldId, op:"in", literals:[...]}`; logical
  `{"and":[expr,...]}` / `{"or":[expr,...]}` (non-empty). `op` = `lt|le|gt|ge|eq|in`.
- Literal: `{"type": <int|long|double|date|timestamp|string>, "value": ...}`. `date` accepts epoch
  days (int) or `yyyy-MM-dd` string; `timestamp` accepts **integer epoch microseconds** only;
  `double` must be finite.
- Lookup response: `protocolVersion` (must be integer `1`), `tableUuid`, `snapshotId`,
  `coverage{totalFiles,indexedFiles,fallbackFiles,prunedFiles,complete}`,
  `candidates[{file,fileSizeBytes,fallback,rowRanges[{startRow,rowCount}],byteRanges[{offset,length}],estimatedRows}]`,
  `truncated` (bool).
- Status response: `protocolVersion`, `tables[{namespace,tableName,indexType,artifacts,artifactBytes}]`,
  `ingest[{tableUuid,namespace,tableName,lastSnapshotId,lastIngestedAt,filesConsidered,filesIndexed,filesFailed,artifactsWritten,bytesRead}]`.
- Error response: `{"error":{"code":"...","message":"..."}}` with HTTP 400/401/404/405/413/500/503.
- Client may send one `and` for a single-field range; for a multi-field conjunction the quickstart
  client sends one request per field-group and intersects **file sets** (never row ranges across
  fields). Whole-expression protocol `and` is supported but not required by this client.

---

## 2. Exact File Tree

No new files under `docker/`; reuse root `Dockerfile`. All new files carry the short SPDX header
(`SPDX-FileCopyrightText: 2026 Adnan Bashir` + `SPDX-License-Identifier: Apache-2.0`) in a comment
suitable to the file type; `quickstart/README.md` carries an HTML-comment SPDX header.

```text
PLAN-quickstart.md                         # this file; Phase 0 fills §17/§18; Phase 7 fills §20
.env.example                               # TOUCH: add LAKEINDEX_INDEX_PREFIX / _S3_ACCESS_KEY / _S3_SECRET_KEY
.gitignore                                 # TOUCH: ignore quickstart/.venv, quickstart/.cache,
                                           #        quickstart/results.json, quickstart/results.md
Dockerfile                                 # NO CHANGE: reuse root multi-stage build
docker/                                    # DOES NOT EXIST / DO NOT CREATE: root Dockerfile is the only build
quickstart/
  compose.yaml                             # new: quickstart project, 4 always-on + 2 profile services
  compose.sh                               # new: sources versions.env + .env, execs docker compose -f ...
  requirements.txt                        # new: exact Python pins (DuckDB/PyIceberg/PyArrow/boto3/requests)
  config.py                                # new: env, Settings, DuckDB config, PyIceberg catalog/membership
  load_data.py                             # new: TLC download/cache, clean, 12-file write, register, verify, reset
  queries.py                               # new: QueryCase/5 cases/stress cases/render_sql/index args
  lakeindex_client.py                      # new: protocol v1 client + validation + fail-open decision
  run_queries.py                           # new: baseline/lakeindex/both runner, digest, stress, memory report
  README.md                                # new: 50–100 lines, exact commands + measured results reference
tests/
  quickstart/
    test_lakeindex_client.py               # new: stdlib unittest suite (§7)
README.md                                  # TOUCH: short quickstart entry + topology diagram; keep product docs
CLAUDE.md                                  # TOUCH: pointer + verified commands + approved Python exception
```

**Generated / never committed:** `quickstart/.venv/`, `quickstart/.cache/` (TLC downloads,
`manifest.json`, staging DuckDB file, logs), `quickstart/results.json`, `quickstart/results.md`.
`PLAN.md` and `ARCHITECTURE.md`: no edits (optional single-line pointer only if the user asks).

---

## 3. Non-Negotiable Invariants (all phases)

1. **No false negatives.** Every candidate file set is a conservative superset of files that can
   contain matching rows. Never omit a file/row that could match.
2. **Full predicate stays in DuckDB.** Assisted SQL replaces only the `FROM` source with
   `read_parquet([...])`; `WHERE` text is byte-for-byte identical to baseline. Pruning never weakens SQL.
3. **Snapshot identity.** Every lookup is bound to the table UUID + exact snapshot ID. Re-read Iceberg
   membership immediately before execution; if the snapshot/table UUID/membership changed, discard the
   lookup and run baseline. Never compare baseline and assisted results from different snapshots.
4. **Iceberg is authoritative.** Data-file membership and delete-file status come from Iceberg
   metadata/manifests (via PyIceberg/catalog), never from object-store listing. The object store is
   listed only to delete explicit quickstart prefixes during `--reset`.
5. **Sidecars are separate.** LakeIndex artifacts live only under
   `s3://warehouse/_lakeindex/quickstart/`; they are never Iceberg table state and never queried as data.
6. **Fail open to baseline.** Incomplete coverage, `truncated=true`, fallback candidates, unknown file
   paths, size mismatch, unsupported predicate/type, stale snapshot, delete files, or HTTP/registry
   errors → full baseline scan (or raise in explicit strict test mode). Never execute a partial answer.
7. **Delete semantics.** Assert the selected snapshot has zero delete files before assisted execution;
   if any delete file exists, baseline only (strict mode fails).
8. **No benchmark theatre.** Preserve TLC source order; no sort, rewrite, compaction, partitioning, file
   filtering, or hand-tuned layout. Report the non-selective control and any no-pruning/slower result.
   No minimum speedup gate; a negative latency result is valid.
9. **Local image provenance.** Quickstart Compose uses `build:` only for LakeIndex with a local
   `image: lakeindex:quickstart` tag and `pull_policy: never`. Never pull, tag-push, or publish it; do
   not add a CI publishing job.
10. **Lean image.** Reuse root `Dockerfile`/`imageStage`; runtime contains only the LakeIndex CLI/control
    plane, not SBT/source/tests/paper/benchmarks/Trino/Spark/host Python.
11. **Memory ceiling.** Container VM 4 GiB; always-on service caps sum 3.5 GiB; host DuckDB ≤ 1.5 GB;
    total quickstart ≤ 6 GiB hard. An OOM-killed container or host RSS over cap fails the run.
12. **Truthful reporting.** Never invent numbers, timings, or “unavailable” values. Every result comes
    from `results.json`; missing measurements are explicitly `null`/`unavailable` and fail the relevant
    gate if required. Do not modify `PLAN.md`/`ARCHITECTURE.md` beyond an optional one-line pointer.

---

## 4. Micro-Tasks (Phases 0–7)

Each task has: **Files**, **Inputs**, **Deliverables/interfaces**, **Verify**, **Stop/Escalate**.
A task may edit only the listed files (max 2). One commit per phase after all phase tasks pass.

### Phase 0 — Audit (read-only; no functional code)

#### T0.1 — Preconditions and repo read

- **Files:** none (read-only; audit notes go into §17 in T0.6).
- **Inputs:** `CLAUDE.md`; `ARCHITECTURE.md` §7–8, §11; `PLAN.md` D41 and Measurements (do not edit);
  `README.md`; `versions.env`; `Dockerfile`; `docker-compose.yml`; `build.sbt`;
  `scripts/{infra-up,wait-for-services,bootstrap,doctor,paper-taxi}.sh`;
  `modules/lakeindex-control-plane/src/main/scala/lakeindex/controlplane/{Main,IndexCommand,SyncCommand,LookupJson,LookupHttpServer,IndexLookupEngine}.scala`;
  `modules/lakeindex-catalog-iceberg/src/main/scala/lakeindex/catalog/{CatalogAdapter,PolarisIcebergCatalogAdapter,SidecarStorageFileIO}.scala`;
  `modules/lakeindex-metadata/src/main/scala/lakeindex/metadata/config/SyncConfig.scala`;
  `modules/lakeindex-metadata/src/main/scala/lakeindex/metadata/persistence/{IndexRegistryDao,Migrations}.scala`;
  `modules/lakeindex-metadata/src/main/resources/db/migration/`;
  `modules/lakeindex-research/src/main/scala/lakeindex/research/pilot/TaxiSweepMain.scala`;
  `bench/agentic/real-datasets.json`; `paper/DATASETS.md`.
- **Deliverables:** confirm no conflicting untracked/modified files except the pre-existing untracked
  file(s); confirm you are not overwriting `PLAN.md`; list files missing from the list above.
- **Verify:** `git status --short` → record output; `test -f PLAN-quickstart.md` is true; `rg -n 'Python is allowed only inside' CLAUDE.md` finds the existing restriction.
- **Stop/Escalate:** dirty working tree with overlapping edits, or repo layout differs from the listed
  inputs → stop and ask the user before editing.

#### T0.2 — Q1/Q2: catalog adapter + registry backend

- **Files:** none (read-only; record in §17).
- **Inputs:** Q1/Q2 commands in §5.
- **Deliverables:** exact accepted `--catalog` values; confirmation of PostgreSQL-only registry and
  migration count; any existing persistence abstraction or SQLite code with file:line evidence.
- **Verify:** run Q1 and Q2 commands in §5; pass = answers recorded with command + observed output.
- **Stop/Escalate:** any non-Polaris generic catalog path, or a registry backend other than PostgreSQL
  that would change the 4-service topology → stop before Phase 1; record the decision.

#### T0.3 — Q3/Q4: protocol shape + object store

- **Files:** none (read-only; record in §17).
- **Inputs:** Q3/Q4 commands in §5.
- **Deliverables:** exact request/response field list; confirm multi-predicate `and`/`or` support; exact
  pinned RustFS/Postgres/Polaris image refs and arm64 availability; confirm no MinIO image is required.
- **Verify:** run Q3/Q4 commands; pass = field names match §1.5 and `docker buildx imagetools inspect`
  shows `linux/arm64` (or local `docker image inspect` shows arm64 if registry offline).
- **Stop/Escalate:** protocol fields differ from §1.5, or pinned images lack arm64 → stop and update this
  plan after user review; do not emulate amd64.

#### T0.4 — Q5/Q6: image, DuckDB page index/field IDs, PyIceberg API

- **Files:** none in repo; temporary files only under `/tmp/lakeindex-qs-audit/` (delete after).
- **Inputs:** Q5/Q6 commands in §5; `Dockerfile`; `build.sbt` `imageStage`.
- **Deliverables:** image user/entrypoint/launcher heap finding; JRE-base tool availability; exact
  DuckDB/PyArrow/PyIceberg versions from `pip freeze`; exact page-index/field-ID inspection result; exact
  `ATTACH`/S3-secret SQL syntax and PyIceberg `load_catalog`/`add_files` API snippets to reuse in
  `config.py`/`load_data.py`; Polaris PostgreSQL persistence keys if verifiable.
- **Verify:** run Q6 command block in §5; pass = 10k-row Parquet has column + offset indexes and field IDs
  equal to schema; `pip freeze` saved; PyIceberg API call exists; no output claims untested syntax.
- **Stop/Escalate:** page index and PyArrow fallback both unavailable, field IDs cannot be preserved, or
  the PyIceberg API is unavailable → stop. If live Polaris REST auth/`add_files` cannot be exercised until
  Phase 1, record it as a roll-forward gate in T3.1/T3.3 and do not write 6M rows until it passes.

#### T0.5 — Q7: TLC utilities, Python/runtime, memory/disk preflight, Python exception

- **Files:** none (read-only; record in §17/§18).
- **Inputs:** Q7 commands in §5; `CLAUDE.md` §2; `versions.env`; `scripts/doctor.sh`.
- **Deliverables:** confirm no existing Python/TLC loader to reuse; Python executable + version and
  pinned-wheel arm64 availability `[VERIFY IN PHASE 0]`; current Docker runtime and VM memory; free disk;
  decision request for the narrow Python exception in `CLAUDE.md`.
- **Verify:** run Q7 commands; pass = Python ≥ required version (or blocker recorded), free disk ≥ 12 GiB,
  runtime/VM current setting recorded, exception explicitly approved/denied by user.
- **Stop/Escalate:** Python exception denied, Python/wheels unavailable for arm64, or free disk < 12 GiB →
  stop at Gate 0; do not install dependencies or write Python code.

#### T0.6 — Record audit and Gate 0

- **Files:** `PLAN-quickstart.md` only (§17, §18; no code).
- **Inputs:** T0.1–T0.5 outputs.
- **Deliverables:** §17 `Audit findings` populated for Q1–Q7 with command + observed evidence; §18
  decision log rows with date/evidence; all `[VERIFY IN PHASE 0]` items marked resolved or blocker.
- **Verify:** `rg -n 'Q1|Q2|Q3|Q4|Q5|Q6|Q7' PLAN-quickstart.md` shows each answered; `git status --short`
  shows only `PLAN-quickstart.md` changed in Phase 0 (plus any pre-existing unrelated file).
- **Stop/Escalate:** any unresolved blocking item (Q1/Q2 topology, Q6 DuckDB/PyIceberg, Python exception,
  VM memory) → stop and ask user; **Gate 0 is not passed** if any blocker remains.

**Gate 0 checklist:** Q1–Q7 answered; facts re-verified; Python exception approved or plan halted;
topology = Polaris + PostgreSQL + RustFS + LakeIndex; memory baseline recorded; no functional code changed;
commit Phase 0.

### Phase 1 — Local infrastructure

#### T1.1 — Compose stack + wrapper

- **Files:** create `quickstart/compose.yaml`, `quickstart/compose.sh`.
- **Inputs:** §1.2–§1.4; repo-root `Dockerfile`, `docker-compose.yml`, `versions.env`;
  `infra/postgres/init/01-create-databases.sql`; T0.4 audit (Polaris persistence keys).
- **Deliverables:**
  - `quickstart/compose.yaml` with project `lakeindex-quickstart`, services and exact caps/ports/env/
    healthchecks from §1.2; volumes `postgres-data`, `rustfs-data`; root `Dockerfile` build context `..`;
    `pull_policy: never` for LakeIndex; `bootstrap-bucket` profile `tools` copied from root compose;
    Polaris relational-JDBC env block from §1.2 `[VERIFY IN PHASE 0]` (candidate keys verified against
    the Polaris image's `application.properties`; if restart persistence fails in T1.3, STOP at Gate 1
    and record the exact error; do not leave Polaris in-memory).
  - `lakeindex-one-shot.depends_on` is only `postgres`, `rustfs`, `polaris` (healthy) — **never**
    `lakeindex`, so `compose run` cannot start the long-running service while the one-shot runs.
  - `quickstart/compose.sh` (executable, `set -euo pipefail`): refuses if `.env` missing; sources
    `versions.env` and `.env` with `set -a`; runs
    `exec docker compose -f "$ROOT/quickstart/compose.yaml" --env-file "$ROOT/.env" "$@"`.
  - Entrypoint override for `lakeindex`: `java` + exact flags in §1.2 + `--add-opens` list from
    repo-root `lakeindex` + `-cp /opt/lakeindex/target/stage/lib/*` +
    `lakeindex.controlplane.Main`; command `index serve --host 0.0.0.0 --port 8080 --max-concurrent-requests 4`.
- **Verify:** `quickstart/compose.sh config --quiet` exits 0; `quickstart/compose.sh config --services`
  lists `postgres rustfs polaris lakeindex`; `rg -n 'mem_limit|memswap_limit|pull_policy|image:' quickstart/compose.yaml`
  shows caps and local-only image; `docker compose version` supports used keys (if `pull_policy` is
  unsupported, stop and record). `quickstart/compose.sh config` sum of always-on `mem_limit` values = 3584 MiB.
- **Stop/Escalate:** Compose rejects anchors/profiles/`pull_policy`; port 9000/8181/8182/8092 busy from a
  non-quickstart stack; Polaris persistence keys unknown after T0.4 → stop; do not start with wrong memory.

#### T1.2 — Env template + ignore rules

- **Files:** edit `.env.example`, `.gitignore`.
- **Inputs:** §1.4; existing `.env.example` and `.gitignore`.
- **Deliverables:**
  - `.env.example` adds uncommented local quickstart keys:
    `LAKEINDEX_INDEX_PREFIX=s3://warehouse/_lakeindex/quickstart`,
    `LAKEINDEX_INDEX_S3_ACCESS_KEY=lakeindex`,
    `LAKEINDEX_INDEX_S3_SECRET_KEY=lakeindex_dev_only_secret` (local-only, same style as existing values).
  - `.gitignore` adds: `quickstart/.venv/`, `quickstart/.cache/`, `quickstart/results.json`,
    `quickstart/results.md`, `quickstart/**/__pycache__/`, `tests/quickstart/**/__pycache__/`.
- **Verify:** `cp .env.example /tmp/lakeindex-env-check` and `rg -n 'LAKEINDEX_INDEX_' /tmp/lakeindex-env-check`
  shows all three keys; `git check-ignore -v quickstart/.cache/x quickstart/.venv/x quickstart/results.json quickstart/results.md`
  shows all four ignored; `git diff -- .env.example .gitignore` contains only these additions.
- **Stop/Escalate:** any secret printed in logs/diff beyond local placeholder values, or `.gitignore` would
  ignore `.env.example`/source files → stop and fix.

#### T1.3 — Start, bootstrap, restart persistence

- **Files:** none (record timings/RSS in §20 if desired; otherwise no file).
- **Inputs:** T1.1/T1.2; `scripts/bootstrap.sh`, `scripts/wait-for-services.sh`.
- **Deliverables:** running healthy `postgres`, `rustfs`, `polaris`, `lakeindex`; Polaris catalog
  `lakeindex` + bucket `warehouse`; persisted catalog across Polaris restart; LakeIndex `/v1/status` ready.
- **Verify (copy-paste):**
  ```bash
  [ -f .env ] || cp .env.example .env
  # If .env already existed, verify it has the keys added in T1.2; append only missing keys, never overwrite.
  rg -n 'LAKEINDEX_INDEX_PREFIX|LAKEINDEX_INDEX_S3_ACCESS_KEY|LAKEINDEX_INDEX_S3_SECRET_KEY' .env
  quickstart/compose.sh build lakeindex
  quickstart/compose.sh up -d postgres rustfs polaris
  set -a; . ./versions.env; . ./.env; set +a
  COMPOSE_FILE="$PWD/quickstart/compose.yaml" bash scripts/bootstrap.sh
  quickstart/compose.sh up -d lakeindex
  set -a; . ./versions.env; . ./.env; set +a
  COMPOSE_FILE="$PWD/quickstart/compose.yaml" bash scripts/bootstrap.sh   # idempotent: catalog already exists
  quickstart/compose.sh restart polaris postgres rustfs lakeindex
  COMPOSE_FILE="$PWD/quickstart/compose.yaml" bash scripts/bootstrap.sh   # must still say already exists
  ```
  Pass conditions: every `curl -fsS` healthcheck returns 0; `curl -fsS http://127.0.0.1:8181/api/catalog/v1/config?warehouse=lakeindex`
  returns JSON (or the T0.4 verified equivalent); `curl -fsS http://127.0.0.1:8092/v1/status` contains
  `"protocolVersion":1`; Polaris restart does not lose the catalog; all containers healthy.
- **Stop/Escalate:** Polaris loses catalog after restart (persistence keys wrong/unverified) → stop at
  Gate 1; any container OOM/restart loop → reduce nothing silently; stop and rebalance only per §1.3.

#### T1.4 — Memory baseline and runtime checks

- **Files:** none (record in §20 measurements).
- **Inputs:** running quickstart stack.
- **Deliverables:** configured VM memory, guest-visible memory, per-container RSS at idle, host idle
  RSS, and confirmation of no OOM kills.
- **Verify:**
  ```bash
  docker context show
  docker info --format '{{.MemTotal}} {{.Architecture}}'
  docker stats --no-stream --format '{{.Name}}\t{{.MemUsage}}' | sort
  for c in lakeindex-quickstart-postgres-1 lakeindex-quickstart-rustfs-1 lakeindex-quickstart-polaris-1 lakeindex-quickstart-lakeindex-1; do
    docker inspect -f '{{.Name}} RAM={{.HostConfig.Memory}} OOM={{.State.OOMKilled}} RESTARTS={{.RestartCount}}' "$c"
  done
  ```
  Pass: configured VM = 4.0 GiB (Colima value/guest-visible range 3.4–4.2 GiB); each container
  `HostConfig.Memory` equals §1.2 cap; `OOM=false`, `RESTARTS=0`; `/v1/status` OK. Record numbers in §20.
- **Stop/Escalate:** VM ≠ 4 GiB, any OOM, or RSS near/over cap → stop; fix runtime memory before Phase 2.

**Gate 1 checklist:** clean start; exact 4 services + 2 optional profiles; LakeIndex healthy; Polaris
catalog persists across restart; no hidden service; all caps from §1.2 enforced; no OOM; commit Phase 1.

### Phase 2 — Lean LakeIndex runtime image

#### T2.1 — Reuse root Dockerfile; verify image and heap override

- **Files:** `quickstart/compose.yaml` only if a fix is required (otherwise none).
- **Inputs:** root `Dockerfile`, `build.sbt` `imageStage`, `quickstart/compose.sh`.
- **Deliverables:** local image `lakeindex:quickstart` built from repo source; runtime user non-root;
  image contains no SBT/source/tests/paper/benchmarks/Spark/Trino/Python; actual JVM command uses
  `-Xmx448m` (not `-Xmx3g`); image size/build time/top layers recorded in §20.
- **Verify:**
  ```bash
  /usr/bin/time -l quickstart/compose.sh build lakeindex 2> /tmp/lakeindex-build-time.txt
  docker image inspect lakeindex:quickstart --format '{{.Config.User}} {{json .Config.Entrypoint}} {{json .Config.Cmd}} {{.Size}} {{.Architecture}}'
  docker run --rm --entrypoint /bin/sh lakeindex:quickstart -c \
    'find /opt/lakeindex -maxdepth 4 -type f | sort; \
     if find /opt/lakeindex -iname "*spark*" -o -iname "*trino*" -o -iname "*.scala" | grep -q .; then echo FORBIDDEN; exit 1; fi'
  docker compose -f quickstart/compose.yaml exec -T lakeindex sh -c 'tr "\0" " " < /proc/1/cmdline; echo'
  ```
  Pass: User contains `10001`; output has no forbidden files; `/proc/1/cmdline` contains `-Xmx448m`,
  `lakeindex.controlplane.Main`, and NOT `-Xmx3g`; build log exists; image architecture `arm64`.
- **Stop/Escalate:** image pulls from a registry, contains forbidden artifacts, or heap is still 3g → stop;
  do not delete correctness classes or modify product launcher just to shrink.

#### T2.2 — Verify one-shot service profile

- **Files:** `quickstart/compose.yaml` only if a fix is required.
- **Inputs:** T2.1 image; `quickstart/compose.sh`.
- **Deliverables:** `lakeindex-one-shot` accepts a one-shot command with `--profile oneshot`, uses
  `-Xmx768m` (default cap 1280m; 2048m escalation only when documented), and has no host port/healthcheck;
  no image pull.
- **Verify:**
  ```bash
  quickstart/compose.sh --profile oneshot run --rm --no-deps lakeindex-one-shot --version
  quickstart/compose.sh --profile oneshot run --rm --no-deps lakeindex-one-shot --help >/tmp/lakeindex-help.txt
  docker inspect -f '{{.Name}} RAM={{.HostConfig.Memory}}' lakeindex-quickstart-lakeindex-one-shot-1 2>/dev/null || true
  ```
  Pass: `--version` prints a `lakeindex` version; `--help` lists `index build|serve|status`; image is
  `lakeindex:quickstart`; no pull; one-shot cap in `compose config` is 1280m (2048m only after a
  documented OOM escalation). `docker stats` during a later build must show no OOM (T5.3).
- **Stop/Escalate:** Compose `run` does not pass args to the java entrypoint, or one-shot starts/pulls
  another image → stop and fix entrypoint/`image`; do not add a second application.

**Gate 2 checklist:** image builds locally and runs; only LakeIndex runtime is present; non-root; service
stays within 768m cap; one-shot satisfies 1280m cap (or documented 2048m escalation); commit Phase 2.

### Phase 3 — NYC TLC loader

#### T3.1 — Pinned requirements + config helpers

- **Files:** create `quickstart/requirements.txt`, `quickstart/config.py`.
- **Inputs:** §1.4; §1.5; T0.4/T0.6 audit (versions, DuckDB/PyIceberg/PyArrow/HTTPFS/ATTACH syntax,
  PyIceberg REST catalog kwargs, Polaris table location); `paper/DATASETS.md`; `scripts/paper-taxi.sh`.
- **Deliverables:**
  - `requirements.txt`: exact `==` pins for `duckdb`, `pyiceberg`, `pyarrow`, `boto3`, `requests`; record
    Python version support and arm64 wheel availability in §18 (do not use unpinned ranges).
  - `config.py` exact public interface:
    ```python
    class Settings: ...  # frozen dataclass; host/container URLs, catalog/table, creds, DuckDB settings
    def load_settings(env_path: pathlib.Path | None = None) -> Settings
    def configure_duckdb(conn: duckdb.DuckDBPyConnection, *, with_iceberg: bool = False) -> None
    def configure_duckdb_s3(conn: duckdb.DuckDBPyConnection, settings: Settings) -> None
    def load_rest_catalog(settings: Settings): ...
    def load_table(settings: Settings): ...
    def resolve_field_ids(table, columns: Sequence[str]) -> dict[str, int]
    def current_membership(table) -> SnapshotMembership
    def s3_uri_for_duckdb(path: str, settings: Settings) -> str
    ```
    `SnapshotMembership` fields: `table_ref: str`, `table_uuid: str`, `snapshot_id: int`,
    `data_files: dict[str, int]` (`path -> size_bytes`), `delete_files: tuple[str, ...]`,
    `total_rows: int`. `configure_duckdb` executes exactly:
    `SET memory_limit='1.5GB'`, `SET threads=2`, `SET preserve_insertion_order=false`,
    `SET temp_directory='/tmp/lakeindex-quickstart'` (values from Settings). `configure_duckdb` also runs
    `INSTALL iceberg; LOAD iceberg;` + the exact T0.4 `ATTACH` only when `with_iceberg=True`.
    `configure_duckdb_s3` uses the T0.4-verified httpfs/S3 settings and never prints secrets.
  - `load_settings` reads `.env` (simple `KEY=VALUE`, ignore blank/#; env vars override) and validates
    required keys; never logs secret values. `resolve_field_ids` raises `KeyError` naming the missing
    column; **never** hardcodes field IDs.
- **Verify:**
  ```bash
  python3 -m venv quickstart/.venv
  mkdir -p quickstart/.cache
  quickstart/.venv/bin/python -m pip install --upgrade pip
  quickstart/.venv/bin/pip install -r quickstart/requirements.txt
  quickstart/.venv/bin/python -m pip freeze > quickstart/.cache/installed-freeze.txt
  quickstart/.venv/bin/python -m compileall -q quickstart/config.py
  PYTHONPATH=quickstart quickstart/.venv/bin/python - <<'PY'
  from config import load_settings, configure_duckdb
  s = load_settings()
  assert s.duckdb_memory_limit == "1.5GB" and s.duckdb_threads == 2
  print(s.lakeindex_url, s.catalog, s.table)
  PY
  ```
  Pass: venv/install succeeds on arm64 (use the Python 3.11+ executable recorded in T0.5); compile OK;
  settings load; no secret printed; `quickstart/.cache/installed-freeze.txt` matches
  `quickstart/requirements.txt` pins (record).
- **Stop/Escalate:** pinned wheel fails on arm64 or Python version, PyIceberg REST auth cannot be
  demonstrated, or `ATTACH`/S3 SQL cannot be resolved from T0.4 → stop before writing data.

#### T3.2 — Loader CLI, TLC download/cache, clean + staging + memory contract

- **Files:** `quickstart/load_data.py` (create).
- **Inputs:** `config.py`; T0.4/T0.5; §1.3; TLC URLs pattern from `paper/DATASETS.md`;
  `scripts/paper-taxi.sh` (only for source URL/pattern, not as a loader to copy).
- **Deliverables:**
  - CLI: `--reset`, `--rows` (default `6000000`), `--rows-per-file` (default `500000`), `--months`
    (default `2024-01,2024-02,2024-03`), `--verify-only`, `--check-source-count`, `--cache-dir`
    (default `quickstart/.cache/tlc`), `--manifest` (default `quickstart/.cache/manifest.json`).
    `--check-source-count` downloads/caches the selected months, applies the cleaning filter, prints
    `raw_rows`, `dropped_rows`, `clean_rows`, exits 0 iff `clean_rows >= --rows`, and writes no table/data.
  - Download each month from
    `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{YYYY-MM}.parquet` into cache with
    streamed write, retries ≥3 with backoff, timeout 900 s, `.part` → atomic rename, reuse cached file;
    compute SHA-256 and record it in manifest. Never commit cache files.
  - Cleaning SQL (allow only this minimal filter): timestamps non-null; `tpep_dropoff_datetime >=
    tpep_pickup_datetime`; `trip_distance >= 0`; `fare_amount` non-null; pickup within
    `[2024-01-01, 2024-04-01)`. Project exactly the 10 columns in §1.3 with explicit casts to the Iceberg
    logical types; preserve source order by `source_month` ascending, then `file_row_number`.
  - Use a disk-backed staging DuckDB file under `.cache` (`ATTACH`), with `row_key = row_number() OVER
    (ORDER BY source_month, file_row_number)`; never use `preserve_insertion_order=true` or
    `FILE_SIZE_BYTES`. Construct source unions by reading the three cached local Parquet files separately
    (one `source_month` literal each), not by listing a bucket.
  - Before downloading/cleaning, configure DuckDB with §1.3 memory settings and assert
    `SELECT current_setting('memory_limit'), current_setting('threads')` = `1.5GB`, `2`.
- **Verify:**
  ```bash
  quickstart/.venv/bin/python quickstart/load_data.py --help
  /usr/bin/time -l quickstart/.venv/bin/python quickstart/load_data.py \
    --months 2024-01,2024-02,2024-03 --check-source-count 2> /tmp/load-count-time.txt
  quickstart/.venv/bin/python quickstart/load_data.py --verify-only
  ```
  `--verify-only` before a table exists must exit 2 with a clear "table not found" message and not write.
  `--check-source-count` must exit 0 with `clean_rows >= 6,000,000` across default months. Pass: `--help`
  shows flags; source count ≥ 6,000,000; memory settings print `1.5GB`, `2`; no table/data writes in
  `--check-source-count`/`--verify-only`.
- **Stop/Escalate:** source columns/types missing, clean rows < 6,000,000 after all three months, download
  fails repeatedly, or staging cannot stay under 1.5 GB → stop and report; extend months only per D7 with
  user approval and record; never silently sort or drop extra rows to hit 6M.

#### T3.3 — Write 12 files, register in Iceberg, manifest, verify, reset

- **Files:** `quickstart/load_data.py` (complete write/register/verify/reset paths; may edit `config.py`
  only if the T0.4 API check requires a signature correction).
- **Inputs:** T3.1/T3.2; T1.3 bootstrap; T0.4 page-index/field-ID/PyIceberg findings; §1.3.
- **Deliverables:**
  - 12 chunks of 500,000 rows from staged `row_key` ranges; **one `COPY` per file**, to
    `s3://warehouse/nyc/taxi/data/part-00.parquet` … `part-11.parquet`, with:
    `FORMAT parquet`, `FIELD_IDS` mapping all 10 schema field IDs (exact syntax from T0.4),
    `WRITE_PAGE_INDEX true`, `ROW_GROUP_SIZE 100000`, `DICTIONARY_SIZE_LIMIT 10000`.
    **No** `FILE_SIZE_BYTES`, **no** `PER_THREAD_OUTPUT`, no extra writes/sorts.
  - If page index is absent/broken on pinned DuckDB: switch to PyArrow streaming writer with
    `write_page_index=True` and Parquet `PARQUET:field_id` metadata; record deviation in §18. If memory
    still high: `ROW_GROUP_SIZE=50000`, `DICTIONARY_SIZE_LIMIT=0`, `threads=1`; record deviation.
  - Iceberg table creation via PyIceberg REST catalog: namespace `nyc`, table `taxi`, explicit
    `Schema` with field IDs 1..10 in the order of §1.3, format version 2, unpartitioned, location
    `s3://warehouse/nyc/taxi` (verify assigned location). Register the 12 data files with `add_files`
    in one transaction (no rewrite/compaction). Verify new snapshot has exactly 12 data files, 0 delete
    files, sum rows = 6,000,000.
  - Manifest JSON at `quickstart/.cache/manifest.json` with exactly:
    `loader_version`, `source{months,urls,sha256}`, `table{catalog,table,table_uuid,snapshot_id,location}`,
    `schema{field_ids,types}`, `files[{path,bytes,rows,page_index_present,row_groups}]`,
    `rows{raw,dropped,final,per_file}`, `delete_files`, `loader_peak_rss_mb`,
    `duckdb_memory_limit`, `duckdb_threads`, `page_index_present_all`.
  - `--verify-only` reads the catalog and asserts all contract values + prints the manifest JSON;
    `--reset` drops `nyc.taxi` if present and deletes **only** objects under `s3://warehouse/nyc/` and
    `s3://warehouse/_lakeindex/quickstart/` using boto3 (host endpoint, path-style); never deletes other
    prefixes/buckets.
- **Verify:** run full load (use `--reset` only for the quickstart table/prefixes if a prior attempt left state):
  ```bash
  /usr/bin/time -l quickstart/.venv/bin/python quickstart/load_data.py --reset 2> /tmp/load-time.txt
  /usr/bin/time -l quickstart/.venv/bin/python quickstart/load_data.py --verify-only 2> /tmp/verify-time.txt
  quickstart/.venv/bin/python - <<'PY'
  import json
  m = json.load(open("quickstart/.cache/manifest.json"))
  assert m["rows"]["final"] == 6_000_000 and m["rows"]["per_file"] == 500_000
  assert len(m["files"]) == 12 and {f["rows"] for f in m["files"]} == {500_000}
  assert m["delete_files"] == 0 and m["page_index_present_all"] is True
  print("manifest contract OK", m["table"]["snapshot_id"], m["loader_peak_rss_mb"])
  PY
  PYTHONPATH=quickstart quickstart/.venv/bin/python - <<'PY'
  from config import load_settings, load_table, current_membership
  s = load_settings(); t = load_table(s); m = current_membership(t)
  assert m.total_rows == 6_000_000 and m.delete_files == () and len(m.data_files) == 12, m
  assert t.scan(limit=5).to_arrow().num_rows == 5
  print("pyiceberg OK", m.table_uuid, m.snapshot_id)
  PY
  PYTHONPATH=quickstart quickstart/.venv/bin/python - <<'PY'
  import duckdb
  from config import load_settings, configure_duckdb
  s = load_settings(); c = duckdb.connect(); configure_duckdb(c, with_iceberg=True)
  print(c.execute("SELECT count(*) FROM iceberg.nyc.taxi").fetchone())
  PY
  docker inspect -f '{{.Name}} OOM={{.State.OOMKilled}}' lakeindex-quickstart-rustfs-1 lakeindex-quickstart-polaris-1
  ```
  Pass: 12×500k, manifest contract OK, PyIceberg readable (5-row probe), DuckDB Iceberg count =
  `6000000` using the T0.4 attach, page index present or documented PyArrow deviation, no delete files,
  loader peak RSS ≤ 1.5 GB, containers within caps and no OOM.
- **Stop/Escalate:** row count ≠ 6,000,000, add_files registration fails, field IDs/name mapping mismatch,
  page index + PyArrow fallback both fail, or memory cap exceeded after documented reductions → stop; do
  not load 6M rows again with an unverified writer. **Gate 3** passes only after full verification.

**Gate 3 checklist:** exact 12×500k rows; one Iceberg snapshot; zero delete files; page index status
recorded; field IDs confirmed; loader repeatable/idempotent; warm-cache load ≤ 3 min target; loader peak
RSS ≤ 1.5 GB; commit Phase 3.

### Phase 4 — Query definitions and baseline

#### T4.1 — Query cases and deterministic stress predicates

- **Files:** `quickstart/queries.py` (create).
- **Inputs:** §1.5 protocol; T3.3 manifest; `paper/DATASETS.md`; `TaxiSweepMain.scala` (only for known
  taxi column names/range patterns).
- **Deliverables:**
  - Dataclasses `LeafSpec(column, op, literal_type, literal_value)`, `GroupSpec(terms: tuple[LeafSpec,...])`,
    `QueryCase(id, select_list, where_sql, digest_columns, columns, predicate_groups, is_control)`.
  - `QUERY_CASES` exactly 5 cases with full SQL `select_list`/`where_sql` and protocol groups:
    1. `q1_eq_location`: `WHERE PULocationID = 1` (equality; int literal); select/digest columns include
       `tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, trip_distance, fare_amount, total_amount`.
    2. `q2_fare_range`: `WHERE fare_amount >= 100.0 AND fare_amount < 101.0` (double range, one field).
    3. `q3_pickup_hour`: `WHERE tpep_pickup_datetime >= TIMESTAMP '2024-01-15 12:00:00' AND
       tpep_pickup_datetime < TIMESTAMP '2024-01-15 13:00:00'` (timestamp micros
       `1705320000000000` / `1705323600000000`; one field).
    4. `q4_conj_pickup_fare`: `WHERE tpep_pickup_datetime >= TIMESTAMP '2024-01-15 00:00:00' AND
       tpep_pickup_datetime < TIMESTAMP '2024-01-16 00:00:00' AND fare_amount >= 10.0 AND fare_amount < 30.0`
       (two predicate groups: pickup field then fare field; multi-predicate intersection).
    5. `q5_control`: `SELECT COUNT(*) AS row_count`, `WHERE trip_distance >= 0.0` (`is_control=True`,
       non-selective; no pruning expected).
  - `render_sql(case, source: str) -> str` returns exactly
    `f"SELECT {case.select_list} FROM {source} WHERE {case.where_sql}"` (no SQL parser, no WHERE rewrite).
  - `resolve_group(group, field_ids) -> dict` builds protocol v1 predicate JSON (using `field_id` from
    column name; `and` for multi-term same-field range; never hardcode IDs).
  - `stress_cases() -> tuple[QueryCase,...]`: deterministic seed `20260101`; 10 cases = 5 pickup-time
    windows (1h/6h/24h widths; starts sampled in `[2024-01-01, 2024-04-01)` minus width), 3 fare ranges
    (widths 5–20% of 0–500), 2 trip_distance ranges (widths 5–20% of 0–100); each is one predicate group
    with typed literals; select `COUNT(*) AS row_count`; used only for candidate-set superset checks.
  - `print_index_args(manifest_path) -> str` reads `schema.field_ids`, prints exactly
    `--fields 1,2,...,10 --bloom-fields <PULocationID id>` (all 10 schema field IDs for metadata tier;
    bloom only for the equality field `PULocationID`); numeric IDs only.
- **Verify:**
  ```bash
  PYTHONPATH=quickstart quickstart/.venv/bin/python - <<'PY'
  import queries
  assert len(queries.QUERY_CASES) == 5
  assert sum(c.is_control for c in queries.QUERY_CASES) == 1
  assert all(c.where_sql.strip() for c in queries.QUERY_CASES)
  assert len(queries.QUERY_CASES[0].predicate_groups) == 1
  assert len(queries.QUERY_CASES[3].predicate_groups) == 2
  assert queries.QUERY_CASES[4].is_control is True
  assert len(queries.stress_cases()) == 10
  print(queries.print_index_args("quickstart/.cache/manifest.json"))
  PY
  ```
  Pass: prints 5 cases, 1 control, 10 stress cases, and a numeric `--fields ... --bloom-fields ...`
  string; `render_sql` keeps WHERE unchanged. Before measuring, inspect Parquet file min/max statistics and
  confirm at least one selective case prunes ≥1 file (q3 expected); if not, choose one documented constant
  adjustment and record in §18 **before** running LakeIndex queries.
- **Stop/Escalate:** a referenced column is absent from the Iceberg schema, no selective case can prune
  any file after one documented adjustment, or query SQL drifts from §1.3 columns → stop; do not add a
  SQL parser or change WHERE per mode.

#### T4.2 — Baseline runner, DuckDB settings, digests, timing skeleton

- **Files:** `quickstart/run_queries.py` (create); `quickstart/config.py` only if DuckDB helper fixes
  are required.
- **Inputs:** T3.3 manifest/table; T4.1 cases; T0.4 DuckDB attach/S3/httpfs syntax; §1.3/§1.5.
- **Deliverables:**
  - CLI: `--mode {baseline,lakeindex,both}` (default `both`), `--only ID[,ID]`, `--reps` (default 5),
    `--warmup` (default 1), `--out` (default `quickstart/results.json`), `--markdown` (default
    `quickstart/results.md`), `--skip-stress`, `--strict` (default false).
  - Baseline connection: `configure_duckdb(..., with_iceberg=True)` using exact T0.4 `ATTACH`; catalog
    alias `iceberg`; table source `iceberg.nyc.taxi` (verify naming in T0.4). Execute only
    `render_sql(case, "iceberg.nyc.taxi")`.
  - `execute_case(conn, case, source) -> QueryResult(row_count, digest_sha256, rows_fetched, elapsed_ms)`:
    fetch at most `250_000` rows; raise `TooManyRows` above that (never hash partial results). For row
    queries, canonicalize each row as compact JSON (`datetime` ISO microseconds, floats `repr`, `None`
    null), sort serialized rows lexicographically, SHA-256 over `b"\n".join(rows)`. For control, one
    aggregate row: `row_count = int(rows[0][0])`, digest over that row. Use `time.perf_counter()`.
  - Run baseline warm-up + `reps` measured; record each run, median/min/max; capture raw
    `EXPLAIN ANALYZE` for each case in results (engine-reported counts, not LakeIndex estimates).
  - Results JSON skeleton includes `protocol:"quickstart-v1"`, `meta` (versions/machine/table snapshot),
    `memory`, `queries[]`, `stress`, `fallback_check: null`, `gates`.
- **Verify:**
  ```bash
  quickstart/.venv/bin/python quickstart/run_queries.py --mode baseline --only q1_eq_location,q2_fare_range,q3_pickup_hour,q4_conj_pickup_fare,q5_control
  ```
  Pass: all 5 complete; digests print; baseline query results are reproducible across reps; host peak
  RSS ≤ 1.5 GB (from `results.json` / `/usr/bin/time -l`); for queries with median ≥ 50 ms,
  `(max-min)/median ≤ 0.10`; shorter queries record spread and may be labeled `noise_limited` (do not
  hide it). Record baseline timings in §20. `EXPLAIN ANALYZE` present or explicitly `unavailable`.
- **Stop/Escalate:** `ATTACH`/table reference fails, DuckDB extension cannot be installed/loaded,
  baseline peak RSS > 1.5 GB or OOM, or long-query spread > 10% after rerun on AC power/cool machine →
  stop; do not change dataset/layout to stabilize timings.

**Gate 4 checklist:** baseline stable within the stated bound; 5 shared query definitions; digests
reproducible; baseline peak RSS ≤ 1.5 GB; commit Phase 4.

### Phase 5 — Sidecars, client, DuckDB integration

#### T5.1 — `lakeindex_client.py` protocol client and validation

- **Files:** `quickstart/lakeindex_client.py` (create).
- **Inputs:** §1.5; T0.3 protocol audit; `LookupJson.scala`, `LookupHttpServer.scala` (read-only behavior
  reference).
- **Deliverables:** stdlib + `requests` only; exact public interface:
  ```python
  LITERAL_TYPES = ("int","long","double","date","timestamp","string")
  OPS = ("lt","le","gt","ge","eq")
  ALLOWED_PHASES = ("metadata_exploration","solution_formulation")

  class LakeIndexError(Exception): ...
  class ProtocolError(LakeIndexError): ...
  class SnapshotMismatch(LakeIndexError): ...
  class UnknownFileError(LakeIndexError): ...
  class IncompleteCoverage(LakeIndexError): ...
  class TruncatedResponse(LakeIndexError): ...
  class LookupTransportError(LakeIndexError): ...

  @dataclass(frozen=True)
  class Candidate:
      file: str; file_size_bytes: int; fallback: bool
      row_ranges: tuple[tuple[int,int], ...]; estimated_rows: int
  @dataclass(frozen=True)
  class Coverage:
      total_files: int; indexed_files: int; fallback_files: int; pruned_files: int; complete: bool
  @dataclass(frozen=True)
  class ValidatedLookup:
      table_uuid: str; snapshot_id: int; coverage: Coverage
      candidates: tuple[Candidate, ...]; truncated: bool; candidate_files: tuple[str, ...]
  @dataclass(frozen=True)
  class LookupDecision:
      use_candidates: bool; candidate_files: tuple[str, ...]
      reason: str | None; responses: tuple[ValidatedLookup, ...]; plan_ms: float

  def literal(type_name: str, value) -> dict
  def comparison(field_id: int, op: str, literal: dict) -> dict
  def conjunction(*terms: dict) -> dict
  def disjunction(*terms: dict) -> dict
  def in_list(field_id: int, literals: Sequence[dict]) -> dict
  def build_request(table: str, table_uuid: str, snapshot_id: int, predicate: dict,
                    fields: Sequence[int], *, phase: str | None = None,
                    intent: str | None = None) -> dict
  class LakeIndexClient:
      def __init__(self, base_url: str, *, timeout_s: float = 10.0,
                   token: str | None = None, session: requests.Session | None = None)
      def lookup(self, request: dict) -> dict
      def status(self) -> dict
  def validate_lookup_response(response: dict, *, expected_table_uuid: str,
                               expected_snapshot_id: int,
                               authoritative_files: Mapping[str, int]) -> ValidatedLookup
  def intersect_file_sets(responses: Sequence[ValidatedLookup]) -> tuple[str, ...]
  def safe_lookup(client: LakeIndexClient, requests: Sequence[dict], *,
                  expected_table_uuid: str, expected_snapshot_id: int,
                  authoritative_files: Mapping[str, int],
                  strict: bool = False) -> LookupDecision
  ```
  Behavior requirements:
  - `literal`: validates type/bounds; `date` accepts int epoch days or `YYYY-MM-DD` string; `timestamp`
    accepts UTC `datetime` or int epoch microseconds and serializes integer microseconds; rejects NaN,
    infinity, bool-as-int, int32 overflow for `int`; `string` requires str; `in` requires non-empty list;
    `phase`/`intent` validated before sending.
  - `lakeindex_client` never logs tokens, literals, or raw query text; sends bearer only if token set.
  - `validate_lookup_response`: requires integer (not bool) `protocolVersion == 1`; response `tableUuid`
    matches expected (case-insensitive UUID string); `snapshotId` matches expected; candidate `file` in
    `authoritative_files` and `fileSizeBytes` (when present) equals authoritative size; parses
    `coverage` all fields as non-negative ints; `candidates` list validation; `truncated` bool.
  - `validate_lookup_response` raises `IncompleteCoverage` if `coverage.complete is not True` or
    `coverage.fallbackFiles != 0` or any candidate `fallback` is true; raises `TruncatedResponse` if
    `truncated` true; raises `UnknownFileError` for unknown path/size mismatch; raises `SnapshotMismatch`
    for UUID/snapshot mismatch; raises `ProtocolError` for malformed/missing/invalid-version response.
  - `intersect_file_sets`: intersection of candidate files from all valid responses, sorted tuple; never
    intersects row ranges across fields (response row ranges are retained for reporting only).
  - `safe_lookup`: times lookup(s)+validation; calls `lookup` once per request; catches the listed
    `LakeIndexError` exceptions (and HTTP/transport errors from `lookup`) and returns
    `LookupDecision(use_candidates=False, candidate_files=(), reason=<stable code>, responses=..., plan_ms=...)`;
    if `strict=True`, re-raise instead. Reason codes: `protocol_version`, `snapshot_mismatch`,
    `unknown_file`, `incomplete_coverage`, `truncated`, `lookup_error`, `empty_candidates`.
    Successful intersection with non-empty files returns `use_candidates=True`, `reason=None`.
- **Verify:**
  ```bash
  PYTHONPATH=quickstart quickstart/.venv/bin/python -m compileall -q quickstart/lakeindex_client.py
  PYTHONPATH=quickstart quickstart/.venv/bin/python - <<'PY'
  from lakeindex_client import build_request, literal
  r = build_request("nyc.taxi", "00000000-0000-0000-0000-000000000001", 7,
                    {"fieldId": 1, "op": "eq", "literal": literal("int", 5)}, [1],
                    phase="solution_formulation", intent="quickstart_lookup")
  assert r["table"] == "nyc.taxi" and r["snapshotId"] == 7
  print(r)
  PY
  ```
  Pass: compile and import OK; request keys match §1.5 exactly; no extra fields.
- **Stop/Escalate:** observed protocol differs from §1.5, or token/literal logging is unavoidable → stop;
  do not add unknown response fields or silently accept unsupported protocol versions.

#### T5.2 — Client unit tests

- **Files:** create `tests/quickstart/test_lakeindex_client.py`.
- **Inputs:** `lakeindex_client.py`; §7 exact cases.
- **Deliverables:** stdlib `unittest` suite implementing every case in §7; uses fake/monkeypatched
  `LakeIndexClient.lookup` or `requests.Session`; no network/container dependency; no real credentials.
- **Verify:**
  ```bash
  PYTHONPATH=quickstart quickstart/.venv/bin/python -m unittest discover -s tests/quickstart -p 'test_*.py' -v
  ```
  Pass: exit 0; all tests `ok`; expected cases listed in §7 present (assert count/no skips).
- **Stop/Escalate:** a test reveals real protocol disagreement or an untestable interface → stop and fix
  client/plan; never weaken assertions to pass.

#### T5.3 — Build sidecars and verify coverage

- **Files:** none (record commands/results in §20; optional plan measurement row).
- **Inputs:** T3.3 table; T4.1 `print_index_args`; T1/T2 Compose; `IndexCommand` flags.
- **Deliverables:** one-shot `sync` + `index build` using resolved field IDs; artifacts only under
  `s3://warehouse/_lakeindex/quickstart`; registry rows in Postgres; rerun is incremental/idempotent;
  coverage complete for all 12 files; build peak/caps recorded.
- **Verify:**
  ```bash
  quickstart/compose.sh stop lakeindex
  quickstart/compose.sh --profile oneshot run --rm --no-deps lakeindex-one-shot \
    sync --catalog polaris --namespace nyc
  ARGS=$(quickstart/.venv/bin/python quickstart/queries.py --print-index-args)
  echo "$ARGS"
  (while sleep 2; do docker stats --no-stream --format '{{.Name}} {{.MemUsage}}'; done) > /tmp/quickstart-build-mem.txt &
  SAMPLER=$!
  /usr/bin/time -l quickstart/compose.sh --profile oneshot run --rm --no-deps lakeindex-one-shot \
    index build --catalog polaris --table nyc.taxi --index-prefix s3://warehouse/_lakeindex/quickstart $ARGS \
    2> /tmp/index-build-time.txt
  kill $SAMPLER; wait $SAMPLER 2>/dev/null || true
  quickstart/compose.sh --profile oneshot run --rm --no-deps lakeindex-one-shot \
    index status --namespace nyc
  quickstart/compose.sh --profile oneshot run --rm --no-deps lakeindex-one-shot \
    index build --catalog polaris --table nyc.taxi --index-prefix s3://warehouse/_lakeindex/quickstart $ARGS
  quickstart/compose.sh start lakeindex
  ```
  Pass: first build prints `considered=12 indexed=12 skipped=0 failed=0`; rerun prints `indexed=0 skipped=12
  failed=0`; `index status` ingest shows `filesIndexed: 12`, `filesFailed: 0`, `lastSnapshotId` equal to
  manifest snapshot; no OOM; actual peak within the 1280m one-shot cap (or documented 2048m escalation
  with `lakeindex` stopped); `/v1/status` healthy after restart.
  Check registry snapshot coverage via `index status`/`/v1/status`; do not print credentials.
- **Stop/Escalate:** any file failed, `filesIndexed != 12`, snapshot mismatch, sidecars outside the
  prefix, or OOM at current one-shot cap → stop; report; do not mark coverage complete manually.

#### T5.4 — Assisted query path + snapshot guard + fail-open execution

- **Files:** `quickstart/run_queries.py` (edit); `quickstart/queries.py` only if a resolver/rendering fix
  needed.
- **Inputs:** T5.1/T5.2/T5.3; T4.2 baseline; `config.current_membership`; §3 invariants.
- **Deliverables:**
  - For `--mode lakeindex`/`both`, read current membership via Iceberg (PyIceberg), resolve field IDs
    from current schema by name, build each predicate-group request with `snapshotId` and `tableUuid`,
    call `safe_lookup`; `plan_ms` measured inside `safe_lookup`.
  - For `--mode lakeindex` (and per measured assisted run in `both`), execute the baseline SQL to obtain
    the reference digest on the same snapshot; never claim assisted correctness without a baseline digest
    comparison.
  - If `not decision.use_candidates` (any reason: protocol/transport/unknown/fallback/truncated/stale/
    empty) or membership has delete files: run **baseline SQL** on all files and set
    `fallback_used=true` with the reason; never run `read_parquet` on a partial candidate set.
  - If candidates valid: re-read membership immediately before execution; if snapshot/table UUID/file
    membership differs, fall back to baseline (or abort pair in `both` mode) and record reason. Render
    `read_parquet([...])` source from candidate paths; validate every path is from authoritative
    membership and starts with `s3://{warehouse_bucket}/`; pass list through `s3_uri_for_duckdb`; execute
    `render_sql(case, source)` with the identical WHERE/projection on a DuckDB connection configured by
    §1.3.
  - Report per query: `candidate_files/total_files`, `candidate_rows` (sum `estimatedRows`), per-request
    coverage (complete/fallbackFiles/prunedFiles), `fallback_used`, `fallback_reason`, `delete_files`,
    `plan_ms`, `execute_ms`, `total_ms`, digest, row count, peak RSS. Row ranges are reported, not
    enforced; never claim row-group/page execution.
- **Verify:**
  ```bash
  quickstart/.venv/bin/python quickstart/run_queries.py --mode lakeindex
  ```
  Pass: all 5 queries complete; every assisted digest equals baseline digest; no unknown paths/fallback
  errors on complete coverage (unless a documented condition is tested); candidate sets conservative;
  q5 control returns 12/12 candidates (or documented reason) and is reported as no-pruning; host peak RSS
  ≤ 1.5 GB; snapshot unchanged before/after every pair. Record in §20. **Gate 5** passes.
- **Stop/Escalate:** any digest mismatch, unknown path accepted, assisted executes with incomplete/
  truncated/fallback/delete state, snapshot changes mid-query, or OOM → stop; never remove the WHERE or
  skip fail-open logic to make a query “work”.

**Gate 5 checklist:** coverage complete 12/12; candidates conservative; adapter/client fails closed
(fail-open to baseline); every assisted result equals baseline; no-false-negative unit/live check passes;
assisted RSS ≤ 1.5 GB; commit Phase 5.

### Phase 6 — Paired measurement and correctness stress

#### T6.1 — Paired `both` mode, report, memory sampler

- **Files:** `quickstart/run_queries.py` (edit).
- **Inputs:** T4.2/T5.4; §1.3; `run_queries.py` baseline/assisted pieces.
- **Deliverables:**
  - `--mode both` runs baseline + LakeIndex on the **same snapshot** and DuckDB settings, one warm-up +
    `reps` measured; alternate order deterministically (rep odd: baseline→assisted; rep even:
    assisted→baseline); check membership before and after every pair; if snapshot changes, abort that
    pair and retry once or fail clearly (never compare across snapshots).
  - Background memory sampler: every 2 s runs
    `docker stats --no-stream --format '{{.Name}}|{{.MemUsage}}'`; parses `used / limit` for containers
    whose names start `lakeindex-quickstart-`; records peak MiB per container; checks `OOMKilled` via
    `docker inspect` after run. Host peak RSS from `resource.getrusage(RUSAGE_SELF).ru_maxrss`
    (macOS bytes; Linux KiB; handle platform). Sampler failure makes `memory.sampler_available=false`
    and the memory gate fails (do not silently skip).
  - `results.json` exact top-level keys:
    `protocol`, `meta{machine,arch,docker_vm_limit_gib,duckdb_version,pyiceberg_version,lakeindex_image,table,snapshot_id,table_uuid,field_ids}`, `memory{host_peak_rss_mb,host_memory_limit,docker_peak_mem_mb,container_caps_mb,oom_killed,sampler_available}`, `queries[{id,sql,is_control,predicate_groups,total_files,candidate_files,candidate_rows,coverage_complete,fallback_used,fallback_reason,truncated,baseline{row_count,digest_sha256,runs_ms,median_ms,min_ms,max_ms,explain_analyze},lakeindex{row_count,digest_sha256,plan_ms,execute_ms,total_ms,runs_ms,median_ms,min_ms,max_ms,explain_analyze},digest_match,speedup_total,notes}]`, `stress{checked,random_predicates,false_negatives,passed}`, `fallback_check`, `gates{correctness,memory,no_false_negative,complete}`.
    `speedup_total = baseline.median_ms / lakeindex.total_ms` (≤0/null if zero; do not hide slower results).
  - `results.md` table one row per query: candidate files/12, candidate rows, baseline median, plan median,
    execute median, total median, speedup, digest match, fallback/notes, plus memory line. Include control
    explicitly and state this is file-level pruning only.
- **Verify:**
  ```bash
  caffeinate -i quickstart/.venv/bin/python quickstart/run_queries.py --mode both
  python3 -m json.tool quickstart/results.json >/dev/null
  ```
  Pass: exit 0; `gates.correctness == true` and `gates.memory == true`; all 5 `digest_match == true`;
  control reported; results JSON validates; every container peak ≤ its cap and `oom_killed` all false;
  host peak RSS ≤ 1.5 GB; Sampler available; no fabricated fields. Record numbers in §20. A slower
  LakeIndex is accepted; do not tune data/layout/queries to force a speedup.
- **Stop/Escalate:** any mismatch, snapshot change, OOM, memory gate failure, or missing measurement →
  stop; report failure; rebalance within §1.3 (never raise total >6 GiB); do not drop the control.

#### T6.2 — No-false-negative stress + fallback test hook

- **Files:** `quickstart/run_queries.py` (edit).
- **Inputs:** T4.1 `stress_cases`; T6.1; T5.1 validation.
- **Deliverables:**
  - For every measured query and the 10 deterministic stress cases, compute **matching files** by
    scanning all authoritative files in DuckDB:
    `SELECT DISTINCT filename FROM read_parquet([...all 12...], filename=true) WHERE <same where_sql>`.
    Compare to LakeIndex candidate file set; assert `matching_files ⊆ candidate_files` (0 false
    negatives). Normalize filename path to the exact Iceberg path; verify in T4/T5. Record
    `stress{checked,random_predicates,false_negatives,passed}` and per-case evidence in results.
  - If any case returns unknown path, fallback/incomplete/truncated when complete expected, or a candidate
    superset failure → set gate false and exit nonzero. `--skip-stress` skips only for a documented
    development run and must set `stress.passed=false`/`skipped=true` (never counts as Gate 6 pass).
  - Add `fallback_check` result slot for T6.3 (`null` until run).
- **Verify:**
  ```bash
  quickstart/.venv/bin/python quickstart/run_queries.py --mode both --only q1_eq_location,q2_fare_range,q3_pickup_hour,q4_conj_pickup_fare,q5_control
  python3 - <<'PY'
  import json
  r=json.load(open("quickstart/results.json"))
  assert r["stress"]["checked"] == 15, r["stress"]
  assert r["stress"]["false_negatives"] == 0 and r["stress"]["passed"] is True
  print("stress OK", r["stress"])
  PY
  ```
  Pass: 15 checked (5 measured + 10 random), 0 false negatives; if a random case yields empty candidates
  and no matching files, `subset` holds (do not fail on empty); if candidates empty but matching files
  non-empty, fail.
- **Stop/Escalate:** any false negative, path normalization ambiguity, or scan row-limit error → stop;
  do not re-run with different seed until it passes (seed is fixed).

#### T6.3 — Live fallback test

- **Files:** none (record result in `quickstart/results.json`/`results.md` via a rerun or separate
  `--out quickstart/.cache/fallback-result.json`; update §20).
- **Inputs:** running stack + sidecars; T5.4 fail-open path.
- **Deliverables:** demonstrate lookup failure → full baseline result, correct digest, reason recorded.
- **Verify:**
  ```bash
  quickstart/compose.sh stop lakeindex
  quickstart/.venv/bin/python quickstart/run_queries.py --mode lakeindex --only q3_pickup_hour \
    --out quickstart/.cache/fallback-result.json --markdown quickstart/.cache/fallback-result.md
  quickstart/compose.sh start lakeindex
  python3 - <<'PY'
  import json
  r=json.load(open("quickstart/.cache/fallback-result.json"))
  q=r["queries"][0]
  assert q["fallback_used"] is True and q["fallback_reason"]
  assert q["digest_match"] is True
  print("fallback OK", q["fallback_reason"])
  PY
  ```
  Also test an unindexed/stopped registry reason via unit tests (T5.2); do not modify table state to
  trigger fallback. Pass: `fallback_used=true`, digest matches baseline, service restored healthy; copy
  evidence into §20 and set `fallback_check` in the final paired results.
- **Stop/Escalate:** client errors out instead of falling back, or fallback returns wrong digest → stop;
  do not weaken fail-open; fix client/runner.

**Gate 6 checklist:** all equivalence + no-false-negative checks pass; planning overhead and control
reported; no unsupported acceleration claims; memory gate passes (VM 4 GiB, caps, host ≤1.5 GB, no OOM);
commit Phase 6.

### Phase 7 — Documentation, licensing, clean-machine verification

#### T7.1 — `quickstart/README.md`

- **Files:** create `quickstart/README.md`; edit `quickstart/README.md` only for fixes.
- **Inputs:** verified commands/results; §1.3/§1.4; `paper/DATASETS.md` terms; T7.3 clean run.
- **Deliverables:** 50–100 lines, copy-pasteable, exact commands; prerequisites (Docker Compose v2,
  Colima/Docker Desktop VM 4 GiB, Python version, arm64, disk/RAM, internet for TLC, `jq`/`curl` for
  bootstrap); topology (4 services + why Postgres registry + Polaris catalog + RustFS store); 4 GiB VM
  warning (macOS default 50% = 12 GB on 24 GB must be changed; restore 12 GiB for product stack; never
  run both stacks at once); local model coexistence math (≈9.8 GB model + 5.5 GB quickstart = 15.3 GB,
  ~8.7 GB left; lower VM/DuckDB if context/KV grows; never >6 GB quickstart); baseline vs assisted in
  plain language (file-level pruning only; DuckDB may also prune row groups/pages); memory contract
  table; dataset source/license/terms; caveats (local-only creds, no TLS/HA/backup/multi-tenancy);
  troubleshooting table (ports, catalog readiness, S3 path-style, creds, extensions, TLC URLs, stale
  snapshots, page-index absence, container/host OOM); `down` preserves volumes, `down -v` removes
  quickstart volumes, reset deletes only quickstart prefixes. Measured numbers reference
  `results.json`/§20; no invented speedups or latency guarantees.
- **Verify:** `wc -l quickstart/README.md` → 50–100; `rg -n '5\.5|6\.0|4 GiB|1\.5GB|8092' quickstart/README.md`
  shows budget/URLs; `rg -n -i 'speedup|guarantee|faster' quickstart/README.md` contains no unqualified
  claim; every command appears verbatim in §4 tasks or was run in T7.3.
- **Stop/Escalate:** README cannot be verified against a fresh run or claims unsupported acceleration →
  stop; fix docs, never invent results.

#### T7.2 — Root README + CLAUDE pointer/exception

- **Files:** edit `README.md`, `CLAUDE.md`.
- **Inputs:** T7.1; approved Python exception from T0.5; §1.1 corrections.
- **Deliverables:**
  - `README.md`: short `### LakeIndex + DuckDB + Iceberg quickstart` entry (~20 lines) with topology
    diagram, 4-step command list, link to `quickstart/README.md`, explicit 4 GiB VM profile warning and
    “file-level pruning only” caveat. Do not replace existing product Quickstart/tutorial.
  - `CLAUDE.md`: add pointer to `PLAN-quickstart.md` and verified command block (copy exact from T7.1);
    if user approved, add narrow exception under §2: Python is allowed only in `video/` **and** the
    local-demo `quickstart/` + `tests/quickstart/` (outside sbt build; not first-party product runtime).
  - Do **not** edit `PLAN.md` or `ARCHITECTURE.md` (optional one-line pointer only with explicit user
    approval; verify diff line count ≤1 each).
- **Verify:** `rg -n 'PLAN-quickstart|quickstart/README|4 GiB|DuckDB' README.md CLAUDE.md` finds new
  entries; `git diff --stat -- PLAN.md ARCHITECTURE.md` shows no changes or one-line pointer only;
  `rg -n 'Python is allowed only' CLAUDE.md` shows approved exception wording if approved.
- **Stop/Escalate:** any request to change product docs beyond the pointer, or Python exception not
  granted → stop; do not bypass CLAUDE.md.

#### T7.3 — Clean-machine run, measurements, license check; Gate 7 Done

- **Files:** update `quickstart/README.md` with verified-run notes/links; update `PLAN-quickstart.md`
  §20 (measurements) and §18 if a deviation occurred; no code changes unless a doc gap is found (then
  loop back to the owning task and re-run that verification).
- **Inputs:** all prior phases; `make license-check`; root `.gitignore`.
- **Deliverables:** fresh-checkout run following `quickstart/README.md` verbatim; measured first-run
  time, image build time/size, TLC download/load time, machine/runtime/VM profile, peak memory;
  `quickstart/results.json` (gitignored) with all gates true; §20 filled; `make license-check` pass.
- **Verify (exact cleanup is limited to quickstart resources):**
  ```bash
  quickstart/compose.sh down -v --remove-orphans
  docker image rm lakeindex:quickstart 2>/dev/null || true
  rm -rf quickstart/.venv quickstart/.cache quickstart/results.json quickstart/results.md
  ```
  Then follow the documented commands from a clean checkout; time each phase. Verify
  `./quickstart/README.md` line count 50–100; `python3 -m json.tool quickstart/results.json`; all gates
  true; `docker stats` snapshot; `git status --short` contains only intended files. Before the phase
  commit, stage new files (so `license-check` sees them) and run:
  ```bash
  git add .env.example .gitignore quickstart tests README.md CLAUDE.md PLAN-quickstart.md
  make license-check
  ```
  Pass: `license-check` exit 0 (SPDX headers, dependency licenses, REUSE coverage); all Phase 0–7 gates
  true; measurements recorded with no invented numbers.
- **Stop/Escalate:** fresh run fails, license check fails, doc commands drift, or measurements can’t be
  recorded truthfully → fix and rerun only affected steps; do not claim Gate 7 = Done until clean run
  passes end to end.

**Gate 7 = Done.** Commit Phase 7 (one commit per phase; never commit before a phase gate passes).

---

## 5. Phase 0 Audit Playbook (Q1–Q7)

Run these from the repo root. Record exact command outcome (not just “yes”) in §17. `[VERIFY IN PHASE 0]`
items are resolved here or in T0.4/T0.6.

### Q1 (blocking) — catalog adapter accepted values

```bash
rg -n 'supportedCatalogs|unknown catalog profile|--catalog' \
  modules/lakeindex-control-plane/src/main/scala/lakeindex/controlplane/{IndexCommand,SyncCommand,MaintenanceCommand}.scala
rg -n 'class PolarisIcebergCatalogAdapter|trait CatalogAdapter|RESTCatalog' \
  modules/lakeindex-catalog-iceberg/src/main/scala/lakeindex/catalog
```
Expected/record: supported set is `polaris`; no generic REST profile. If more exists, record exact factory
and supported values; use that profile only if it is a real supported path.

### Q2 (blocking) — registry backend and SQLite feasibility

```bash
rg -n 'jdbc:postgresql|pg_advisory_xact_lock|CREATE TABLE IF NOT EXISTS index_artifacts' \
  modules/lakeindex-metadata/src/main
ls -1 modules/lakeindex-metadata/src/main/resources/db/migration
rg -n 'new PolarisIcebergCatalogAdapter|new BoundedConnectionPool|Migrations.apply' \
  modules/lakeindex-control-plane/src/main/scala/lakeindex/controlplane/IndexCommand.scala
rg -n -i 'sqlite|jdbc:|BoundedConnectionPool|IndexRegistryDao' \
  modules/lakeindex-metadata/src/main/scala modules/lakeindex-control-plane/src/main/scala
```
Expected/record: PostgreSQL JDBC + advisory lock; migrations V1–V5; no SQLite implementation. Confirm
`docker-compose`/init script creates `lakeindex` + `polaris` DBs:
`cat infra/postgres/init/01-create-databases.sql`.

### Q3 — exact lookup request/response + multi-predicate support

```bash
rg -n 'parseLookupRequest|parseExpression|parsePredicateLeaf|parseLiteral|renderLookup|renderSynopsis|renderStatus' \
  modules/lakeindex-control-plane/src/main/scala/lakeindex/controlplane/LookupJson.scala
rg -n 'createContext|/v1/' \
  modules/lakeindex-control-plane/src/main/scala/lakeindex/controlplane/LookupHttpServer.scala
sed -n '300,430p' modules/lakeindex-control-plane/src/main/scala/lakeindex/controlplane/LookupJson.scala
```
Expected/record: fields in §1.5; `and`/`or` supported with arrays; ops/literal types as §1.5; response
`coverage.complete = (fallbackFiles == 0)`; candidate `file` is file path; row range `{startRow,rowCount}`.
Record any difference, especially if multi-predicate requires a different structure.

### Q4 — object store pinned and arch availability

```bash
set -a; . ./versions.env; set +a
rg -n 'RUSTFS_IMAGE|POLARIS_IMAGE|POSTGRES_IMAGE|AWS_CLI_IMAGE|JDK_BASE_IMAGE|JRE_BASE_IMAGE' versions.env
rg -n 'image:|platform:|mem_limit' docker-compose.yml
docker buildx imagetools inspect "$RUSTFS_IMAGE" | sed -n '1,25p'   # requires network; else use local image
docker buildx imagetools inspect "$POLARIS_IMAGE" | sed -n '1,25p'
docker buildx imagetools inspect "$POSTGRES_IMAGE" | sed -n '1,25p'
docker image inspect "$RUSTFS_IMAGE" --format '{{.Architecture}} {{.Size}}' 2>/dev/null || true
```
Expected/record: RustFS/Postgres/Polaris pinned in `versions.env`; `linux/arm64` available; MinIO not
required. If registry unreachable, record local image arch and mark pullability `[VERIFY IN PHASE 0]`
until network check; do not substitute an unpinned image.

### Q5 — image entrypoint, contents, health tools, heap caveat

```bash
sed -n '1,120p' Dockerfile
rg -n 'imageStage|stageLauncher|SparkHostJvmOptions' build.sbt
rg -n -- '-Xmx3g' lakeindex
set -a; . ./versions.env; set +a
docker image inspect "lakeindex:${LAKEINDEX_VERSION}" --format \
  '{{.Config.User}} {{json .Config.Entrypoint}} {{json .Config.Cmd}} {{.Size}} {{.Architecture}}' 2>/dev/null || true
docker run --rm --entrypoint /bin/sh "$JRE_BASE_IMAGE" -c \
  'command -v curl; command -v bash; command -v wget; command -v tr'
docker history --no-trunc "lakeindex:${LAKEINDEX_VERSION}" 2>/dev/null | head -20 || true
```
Expected/record: root Dockerfile multi-stage, runtime non-root UID 10001, entrypoint
`/opt/lakeindex/lakeindex`, launcher hardcodes `-Xmx3g` (record exact line); JRE base has `curl`/`bash`;
`imageStage` excludes Spark jars. Record actual image size if image exists; if not, build/measure in T2.1.
Baseline RSS: record existing `PLAN.md` D41 Polaris evidence (2 GiB required, idle 417.1 MiB at 1 GiB,
815.6 MiB at 2 GiB after full run) as prior measurement; quickstart live baseline is measured T1.4/T5.3.

### Q6 — DuckDB page index + field IDs + PyIceberg add_files

All items below are `[VERIFY IN PHASE 0]` until the command passes. Exact pins are chosen here and
written to `quickstart/requirements.txt` in T3.1.

```bash
python3 -m venv /tmp/lakeindex-qs-audit
/tmp/lakeindex-qs-audit/bin/pip install --upgrade pip
/tmp/lakeindex-qs-audit/bin/pip install duckdb pyarrow pyiceberg boto3 requests
/tmp/lakeindex-qs-audit/bin/pip freeze > /tmp/lakeindex-qs-audit/freeze.txt
/tmp/lakeindex-qs-audit/bin/python - <<'PY'
import sys, duckdb, pyarrow, pyiceberg
print("python", sys.version)
print("duckdb", duckdb.__version__, "pyarrow", pyarrow.__version__, "pyiceberg", pyiceberg.__version__)
con = duckdb.connect()
con.execute("SET memory_limit='1.5GB'; SET threads=2")
print("settings", con.execute("SELECT current_setting('memory_limit'), current_setting('threads')").fetchall())
con.execute("INSTALL iceberg; LOAD iceberg;")
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute("SET s3_endpoint='localhost:9000'; SET s3_use_ssl=false; SET s3_url_style='path'; SET s3_region='us-east-1';")
# [VERIFY IN PHASE 0] exact FIELD_IDS syntax on the selected DuckDB version:
con.execute("""
COPY (SELECT i::INTEGER AS id, TIMESTAMP '2024-01-01' + i * INTERVAL 1 SECOND AS ts
      FROM range(10000) t(i))
TO '/tmp/duckdb-page-index-test.parquet'
(FORMAT parquet, FIELD_IDS {id: 1, ts: 2}, WRITE_PAGE_INDEX true,
 ROW_GROUP_SIZE 100000, DICTIONARY_SIZE_LIMIT 10000)
""")
import pyarrow.parquet as pq
pf = pq.ParquetFile('/tmp/duckdb-page-index-test.parquet')
print("rows", pf.metadata.num_rows, "row_groups", pf.metadata.num_row_groups)
for i, f in enumerate(pf.schema_arrow):
    print("field", i, f.name, f.type, f.metadata)
for i in range(pf.metadata.num_columns):
    c = pf.metadata.row_group(0).column(i)
    print("col", c.path_in_schema, "column_index", getattr(c, "has_column_index", None),
          "offset_index", getattr(c, "has_offset_index", None))
PY
/tmp/lakeindex-qs-audit/bin/python - <<'PY'
from pyiceberg.catalog import load_catalog
import inspect
print(inspect.signature(load_catalog))
PY
```
Pass condition to record: 10k-row file has `has_column_index=True`, `has_offset_index=True`, field IDs
1/2 preserved (if PyArrow doesn't expose, record exact alternative inspection command that prints
`PARQUET:field_id`/metadata); `pip freeze` saved with exact versions; `pyiceberg` `load_catalog` exists.
After T1.3, run the tiny-table PyIceberg add_files/scan smoke against Polaris using the kwargs captured
here (`load_catalog` + create namespace/table + `add_files` + `scan().to_arrow()`); record exact snippet
in §17. This live Polaris smoke is a roll-forward gate in T3.1/T3.3 (do not load 6M rows before it
passes). If DuckDB `FIELD_IDS` syntax differs, record the working syntax next to the command.

### Q7 — TLC utilities, Python/runtime, memory/disk

```bash
rg -n 'yellow_tripdata|TaxiSweepMain|paper_taxi|tlc' \
  scripts modules/lakeindex-research bench/agentic/real-datasets.json --glob '!**/target/**'
rg -n 'tpep_pickup_datetime|tpep_dropoff_datetime|fare_amount|PULocationID|trip_distance' \
  modules/lakeindex-research/src/main/scala/lakeindex/research/pilot/TaxiSweepMain.scala \
  bench/agentic/real-datasets.json
rg -n 'python3|duckdb|pyiceberg|Python is allowed only' README.md CLAUDE.md
find quickstart tests -maxdepth 3 -type f 2>/dev/null | sort || true
python3 --version; python3 -c 'import sys; print(sys.executable, sys.version_info)'
command -v python3.11 python3.12 python3.13 2>/dev/null || true
command -v jq curl docker
set -a; . ./versions.env; set +a
docker info --format '{{.MemTotal}} {{.Architecture}}'
docker context show
colima list --json 2>/dev/null || true
df -Pk . | awk 'NR==1 || NR==2'
```
Expected/record: no existing DuckDB/Python TLC loader; `scripts/paper-taxi.sh` downloads 2024-01/02 and
uses Spark CTAS (not reusable as quickstart loader); column names confirmed; Python version must satisfy
pinned wheels (or escalate install); `jq`/`curl`/`docker` present (bootstrap prerequisites); current
VM/context/disk recorded; Python exception approval recorded in §18.

### Populating §17 / §18

For every Q write: **command executed**, **observed output/line reference**, **answer**, **plan impact**.
Do not write “assumed” or “probably”. For every `[VERIFY IN PHASE 0]` item, replace the tag with
`VERIFIED (command, result)` or `BLOCKED (reason, stop point)`. If blocked, Gate 0 fails.

---

## 6. Failure-Mode Decision Matrix

Use exact actions. “Baseline” means execute the original SQL with `FROM iceberg.nyc.taxi` and the same
WHERE on the current authoritative snapshot.

| If condition | Detection | Exact action / fallback |
|---|---|---|
| Catalog adapter is not a generic REST catalog; only Polaris supported | Q1 command output (`supportedCatalogs`) | Use the pinned Polaris image from `versions.env`; keep 4 services; do not add fixture or fake REST adapter. Record in §18. |
| Catalog/table identity mismatch (`tableUuid` or `snapshotId` differs) | `validate_lookup_response` | Non-strict: `safe_lookup` returns `use_candidates=False, reason="snapshot_mismatch"`; run baseline. Strict: raise `SnapshotMismatch`. Never use the response. |
| Polaris catalog state is lost on restart / persistence keys unverified | T1.3 restart + `scripts/bootstrap.sh` idempotent check | **STOP at Gate 1.** Do not proceed with in-memory catalog; find/verify PostgreSQL persistence keys or escalate. |
| Registry is PostgreSQL-only (verified) | Q2 | Keep PostgreSQL service at 256m with §1.2 settings; do not try SQLite. If a SQLite backend is requested, STOP: separate bounded product change, not quickstart. |
| MinIO image is archived/unavailable/unpinned | Q4 + `versions.env` | Use pinned RustFS from `versions.env`; never pull `minio/minio` or unpinned image. If user insists on MinIO, STOP and request source-build approval with archive/no-security-fixes caveat. |
| DuckDB writes no page index / `WRITE_PAGE_INDEX` unsupported | T3.3 manifest `page_index_present=false` / inspection | Use PyArrow streaming writer with `write_page_index=True` and `PARQUET:field_id`; record deviation. If still absent, proceed only with `page_index_present_all=false` in manifest/README and report row-group fallback; never claim page-level index. |
| Parquet field IDs do not match Iceberg schema, or `add_files` rejects files | T0.4/T3.3 verification | **STOP.** Do not load 6M rows again or silently rewrite/merge files. Fix schema/field-ID mapping or escalate. |
| PyIceberg REST auth / `add_files` cannot be demonstrated on Polaris | T0.4/T3.1 tiny-table smoke | **STOP before writing 6M rows**; do not substitute object-store listing or commit via another tool without plan update/user approval. |
| Stale snapshot: current Iceberg snapshot/table UUID/membership differs from lookup snapshot | `config.current_membership` recheck before/after execution | Discard lookup; if condition occurred before selecting baseline/assisted, re-read membership and run baseline on current snapshot (or replan once); if baseline and assisted would be on different snapshots, abort pair and rerun. Never compare digests across snapshots. Strict: raise. |
| `coverage.complete=false`, `coverage.fallbackFiles>0`, or any candidate `fallback=true` | `validate_lookup_response` | `IncompleteCoverage`; non-strict `safe_lookup` returns `use_candidates=False` → baseline on all files; strict raises. Never execute partial candidates. |
| `truncated=true` | `validate_lookup_response` | `TruncatedResponse`; non-strict → baseline; strict raises. Never treat truncated answer as complete. |
| Candidate path not in authoritative snapshot file list | `validate_lookup_response` | `UnknownFileError`; non-strict → baseline and record; strict raises. Never pass path to DuckDB. |
| Candidate `fileSizeBytes` differs from Iceberg membership | `validate_lookup_response` | Treat as unknown/stale file (`UnknownFileError`); non-strict → baseline; strict raises. |
| Lookup returns valid empty candidate set (`candidates=[]`, complete=true, truncated=false) | `safe_lookup` / runner | Since `read_parquet([])` is not a valid source, return `use_candidates=False, reason="empty_candidates"` → baseline; report truly pruned coverage. Do not synthesize schema. |
| Snapshot has any delete files | `current_membership.delete_files` non-empty | Baseline only; strict raises `DeleteFilesUnsupported`; do not call assisted path. |
| Lookup HTTP error / connection refused / timeout / 4xx / 5xx | client `lookup` raises `LookupTransportError` | Non-strict `safe_lookup` records `lookup_error` → baseline; strict raises. Verified live in T6.3 by stopping `lakeindex`. |
| Any selected query's assisted digest differs from baseline | T5.4/T6.1 | **STOP.** Do not ship or tune data; inspect snapshot/predicates/candidate validation; keep gate false. |
| TLC clean rows < 6,000,000 after 2024-01..03 | T3.2 source count | STOP and report; only with user approval extend months (e.g., 2024-04), pin/checksum new files, record in §18; never trim/duplicate rows or sort to hit count. |
| Loader/DuckDB host RSS > 1.5 GB or OOM | `/usr/bin/time -l`, `resource`, process failure | Reduce `ROW_GROUP_SIZE` to 50000, `DICTIONARY_SIZE_LIMIT` to 0, `threads=1`; write one file per COPY; use temp_directory for spill; record deviation. Never raise total quickstart >6 GiB. |
| LakeIndex service/OOM or one-shot build OOM | `OOMKilled=true`, RSS cap | Stop service; lower heap/flags within cap; for one-shot ensure `lakeindex` stopped and try the documented 2048m escalation (record in §18); verify actual combined usage <4 GiB VM; if still OOM, STOP and report; never silently raise total. |
| Any container OOMKilled or host RSS > 1.5 GB in `both` run | memory sampler + `docker inspect` | Failed run (`gates.memory=false`); stop, rebalance within §1.3, rerun; report failure honestly. |
| Docker runtime VM cannot be set to 4 GiB or product stack collision | T0.5/T1.3 | Stop; do not risk thrash. Document switch procedure and ask user; never run product 12 GiB stack and quickstart stack together. |
| Image tries to pull LakeIndex / missing build | T1.1/T2.1 `pull_policy`, `docker image inspect` | Stop; require `build:` local `lakeindex:quickstart`; do not pull/push/tag remote. |

---

## 7. Unit Test Specs — `lakeindex_client.py`

File: `tests/quickstart/test_lakeindex_client.py`. Run with:
`PYTHONPATH=quickstart quickstart/.venv/bin/python -m unittest discover -s tests/quickstart -p 'test_*.py' -v`.
Use `unittest`; no network; fake responses exactly per §1.5; authoritative files fixture e.g.
`{"s3://warehouse/nyc/taxi/data/part-00.parquet": 100, "s3://warehouse/nyc/taxi/data/part-01.parquet": 200}`.

### Required exact test cases

1. **`test_request_schema_and_typed_literals`**
   - Build `build_request(table="nyc.taxi", table_uuid="...", snapshot_id=42, predicate={"and":[...]}, fields=[1,2], phase="solution_formulation", intent="quickstart_lookup")`.
   - Assert keys exactly `table`, `tableUuid`, `snapshotId`, `predicate`, `fields`, `phase`, `intent`; types
     (int snapshot, list fields, strings); no unknown keys.
   - Assert literal JSON:
     `literal("int", 7) == {"type":"int","value":7}`;
     `literal("long", 2**40) == {"type":"long","value":1099511627776}`;
     `literal("double", 1.5) == {"type":"double","value":1.5}`;
     `literal("date", "2024-01-15") == {"type":"date","value":"2024-01-15"}`;
     `literal("date", 19737) == {"type":"date","value":19737}`;
     `literal("timestamp", datetime(2024,1,15,12,0,tzinfo=timezone.utc)) == {"type":"timestamp","value":1705320000000000}`;
     `literal("string", "JFK") == {"type":"string","value":"JFK"}`.
   - Assert `in_list(3, [literal("int",1), literal("int",2)])` -> `{"fieldId":3,"op":"in","literals":[...]}`;
     `conjunction`/`disjunction` -> `{"and":[...]}` / `{"or":[...]}`.

2. **`test_typed_literal_builder_rejects_invalid_values`**
   - Raises `ValueError` (or subclass) for: unknown type; `literal("int", 2**31)` / `literal("int", True)`;
     `literal("double", float("nan"))` / `float("inf")`; `literal("date","2024-13-99")`;
     `literal("timestamp","2024-01-15 12:00:00")` (string not allowed); `literal("string", 5)`;
     `in_list(1, [])`; unknown op; invalid phase/intent in `build_request`.

3. **`test_protocol_version_must_be_1`**
   - Base valid response with `protocolVersion=1` validates.
   - `protocolVersion=2`, missing, `"1"`, `True` each raise `ProtocolError` and message/code does not echo
     unknown fields.

4. **`test_response_snapshot_and_table_uuid_mismatch`**
   - Valid base validates with expected UUID/snapshot.
   - Wrong `snapshotId` -> `SnapshotMismatch`.
   - Wrong `tableUuid` -> `SnapshotMismatch`.
   - `safe_lookup` converts to `LookupDecision(use_candidates=False, candidate_files=(), reason="snapshot_mismatch")`;
     `strict=True` re-raises.

5. **`test_unknown_candidate_path_rejected`**
   - Candidate path `s3://warehouse/nyc/taxi/data/not-in-snapshot.parquet` -> `UnknownFileError`.
   - Known path with wrong `fileSizeBytes` -> `UnknownFileError`.
   - Non-string/empty candidate file -> `ProtocolError`.
   - `safe_lookup` returns `use_candidates=False` (`reason="unknown_file"`) in non-strict mode; `strict=True` raises.

6. **`test_fallback_incomplete_or_truncated_fails_open`**
   - For each malformed/incomplete response, assert `safe_lookup` returns `use_candidates=False` and does
     not expose candidate files, and `strict=True` raises the expected error:
     - `coverage.complete=false` (with `fallbackFiles=1`) -> `IncompleteCoverage`, reason
       `incomplete_coverage`;
     - `coverage.fallbackFiles=1` even if `complete` falsely true -> `IncompleteCoverage`;
     - candidate `fallback=true` -> `IncompleteCoverage`;
     - `truncated=true` -> `TruncatedResponse`, reason `truncated`;
     - fake client raises `LookupTransportError` / HTTP 500 -> `lookup_error`.
   - Assert `safe_lookup` with complete valid response uses candidates (`reason is None`).

7. **`test_multi_predicate_intersection_keeps_only_common_files`**
   - Fake client returns two valid complete responses: response 1 candidates `[part-00, part-01]`,
     response 2 candidates `[part-01, part-02]`; authoritative set has all three.
   - `safe_lookup(client, [req1, req2], ...)` -> `use_candidates=True`,
     `candidate_files == ("s3://.../part-01.parquet",)`, `reason is None`.
   - Assert row ranges from response 1/2 are retained per response for reporting but are **not**
     intersected/combined across fields (e.g., response 1 `rowRanges [(0,10)]`, response 2 `[(2,3)]`; no
     arithmetic range intersection assertion; candidate file stays common).
   - If one response has empty candidates, intersection is empty -> `use_candidates=False`,
     `reason="empty_candidates"`; if one has fallback/truncated, `use_candidates=False` (fail-open).

8. **`test_valid_response_returns_sorted_candidates`** (guard for deterministic output)
   - Valid response candidates given out of order -> `validated.candidate_files` sorted deterministically;
     `coverage` fields preserved; `fileSizeBytes`/rowRanges parsed; `estimatedRows` integer; unknown
     `byteRanges` accepted/ignored without error if present (forward-compatible additive field).

9. **`test_status_protocol_version_and_auth_header`** (small transport guard)
   - Fake `requests.Session` records `POST /v1/lookup` body/headers and returns 200 valid response; with
     `token="t"` header is `Authorization: Bearer t`; with no token no Authorization header.
   - `status()` parses valid `protocolVersion=1` JSON; response `protocolVersion=2` raises `ProtocolError`.
   - Token never appears in exception text/`repr` of client.

**Expected pass output:** all tests listed above pass (`OK`), zero skips, no network calls, no container
required. If any test fails, fix `lakeindex_client.py`; do not delete/weaken a listed test.

---

## 8. Templates (Sections 17–20; Phase 0/7 fills; never pre-fill invented numbers)

### 17. Audit findings (Phase 0 fills)

```markdown
## 17. Audit findings (Phase 0)

- Q1 Catalog adapter: <answer>; evidence: `<command>` -> `<observed>`
- Q2 Registry backend/migrations/SQLite: <answer>; evidence: ...
- Q3 Lookup schema + multi-predicate: <answer>; evidence: ...
- Q4 Object store pins + arm64 availability: <answer>; evidence: ...
- Q5 Image entrypoint/contents/health tools/heap caveat: <answer>; evidence: ...
- Q6 DuckDB page index/field IDs/PyIceberg add_files: <answer; exact versions + working SQL/API snippets>; evidence: ...
- Q7 Existing TLC utilities/Python/runtime/memory/disk: <answer>; evidence: ...
- Confirmed changes to §1.1 facts: <none or list>
- Topology decision (catalog, object store, registry): Polaris + RustFS + PostgreSQL + LakeIndex
- Memory baseline (Polaris/Postgres/RustFS/LakeIndex idle RSS + VM configured): <measured in T1.4/T5.3>
- Python exception: <approved by user on date / denied -> plan stopped>
- All `[VERIFY IN PHASE 0]`: <VERIFIED/BLOCKED list>
```

### 18. Decision log

| ID | Decision / deviation | Evidence | Date |
|---|---|---|---|
| | | | |

Record at least: topology (Polaris/RustFS/PostgreSQL/LakeIndex); memory re-budget (2 GiB Polaris);
Python exception; DuckDB/PyIceberg/or pinned versions; any page-index/PyArrow/second-writer deviation;
any query constant adjustment made before measurement; any VM/runtime change.

### 19. Open issues (resolve at Gate 0/1)

- [ ] Python exception approved? (blocking; `CLAUDE.md` §2)
- [ ] Polaris PostgreSQL persistence keys verified and catalog survives restart?
- [ ] DuckDB page index + field IDs + PyIceberg `add_files` verified on pinned versions?
- [ ] TLC 2024-01..03 clean rows ≥ 6,000,000?
- [ ] VM can be set to 4 GiB and product stack can be restored to 12 GiB?
- [ ] Quickstart `index build` stays within one-shot cap and no OOM?
- [ ] `tests/quickstart` and `quickstart/` Python exception present in final `CLAUDE.md`?

### 20. Measurements (fill only from actual commands)

| Measurement | Value | Source/command | Date |
|---|---:|---|---|
| Machine / architecture / runtime / VM configured | | `uname -m`, `docker context show`, `docker info` | |
| Image build time / compressed+unpacked size / top layers | | T2.1 `/usr/bin/time -l`, `docker image inspect`, `docker history` | |
| TLC download + load wall time; warm-cache load time | | T3.2/T3.3 | |
| Loader peak RSS; DuckDB settings | | `/usr/bin/time -l`, manifest | |
| Index build peak memory / wall time; index status counts | | T5.3 `docker stats`, `index status` | |
| Baseline median/min/max ms; peak RSS | | `results.json` | |
| Assisted plan/execute/total median/min/max ms; candidate files/rows; peak RSS | | `results.json` | |
| Docker peak memory per container; OOM killed flags | | `results.json` memory sampler + `docker inspect` | |
| No-false-negative checked / false negatives | | `results.json` `stress` | |
| Fallback test reason + digest match | | T6.3 | |
| First-run clean-machine time / doc gaps fixed | | T7.3 | |

**No metric may be marked passed or copied into README/plan unless the corresponding command was run.**
