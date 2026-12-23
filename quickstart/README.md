<!-- SPDX-FileCopyrightText: 2026 Adnan Bashir -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# LakeIndex quickstart — NYC TLC + DuckDB + Iceberg

For a step-by-step tutorial, start with [QUICKSTART.md](../QUICKSTART.md). This page is the
quickstart reference: prerequisites, commands, memory contract, troubleshooting and teardown.

Loads 6,000,000 NYC TLC Yellow Taxi rows into one Iceberg table (12 Parquet files x 500,000 rows),
builds LakeIndex sidecar indexes, and runs five DuckDB queries twice — native Iceberg (baseline)
and LakeIndex candidates (assisted) — with identical result digests and bounded memory. Plan,
audit and decision log: [PLAN-quickstart.md](../PLAN-quickstart.md).

## Prerequisites

- Apple Silicon Mac (linux/arm64 verified; pinned images are multi-arch amd64/arm64), 24 GB
  host RAM design target, Docker Engine and **Docker Compose v2** with a **4 GB** Docker VM
  (see [Memory contract](#memory-contract)).
- **Python 3.10+** (3.12 verified; macOS `/usr/bin/python3` 3.9 is too old for PyIceberg).
- ~4 GB free disk for images, ~155 MB TLC download (cached in `quickstart/.cache/tlc`) and
  ~0.3 GB table/metadata/sidecars in Docker volumes.
- Internet access on first run for the three TLC 2024-01..03 files and DuckDB's pinned
  `iceberg`/`httpfs` extensions. No host JVM/Trino/Spark; LakeIndex is built locally.

```bash
python3.12 -m venv quickstart/.venv
quickstart/.venv/bin/pip install -r quickstart/requirements.txt
```

## Quickstart (5 commands, from the repository root)

```bash
cp .env.example .env
docker compose --env-file versions.env --env-file .env -f quickstart/compose.yaml up -d --build --wait
quickstart/.venv/bin/python quickstart/load_data.py
quickstart/.venv/bin/python quickstart/build_indexes.py
quickstart/.venv/bin/python quickstart/run_queries.py --mode both
```

**Services (4 long-running + one-shot `bootstrap`):** `object-store` is pinned **RustFS** (the
repo-pinned S3-compatible store; MinIO community images are gone/archived); `catalog` is pinned
**Apache Polaris** because LakeIndex's catalog adapter is Polaris-only (`--catalog polaris`);
`registry` is pinned **PostgreSQL** for LakeIndex operational state (PostgreSQL-only; SQLite is
not a drop-in); `lakeindex` runs `index serve` from the locally built `lakeindex:quickstart`
image (never pulled or pushed). The one-shot `bootstrap` job creates the bucket, catalog and
grants, then exits. `down` keeps volumes; `down -v` removes all quickstart state.

**Baseline vs assisted.** Baseline attaches DuckDB's Iceberg extension to Polaris and scans the
table normally. Assisted asks LakeIndex protocol v1 (`POST /v1/lookup`) for candidate files per
predicate, validates them against the current Iceberg snapshot, then runs `read_parquet([...])`
with the **full original WHERE clause**. Pruning is **file-level only**: LakeIndex row ranges
are reported but not enforced, and DuckDB may still skip row groups from Parquet statistics. On
this natural layout only the time-window queries prune files (4/12), and planning overhead makes
total latency slower than baseline — no speedup is claimed. `run_queries.py --mode both` exits
non-zero if any digest, no-false-negative or memory gate fails.

## Sample output (verified run on this machine, trimmed)

```text
loader: OK: 12 files, 6000000 rows, snapshot 3550866403801187512, peak RSS 1501.6 MiB, 76.9 s
build:  considered=12 indexed=12 skipped=0 failed=0 artifacts=372 bytes_read=6282907 elapsed_s=2.939
query                                      cand   base ms   plan ms   exec ms  total ms  speedup  match  peak MiB
q1_pu_location_eq                        12/12      160.85     13.92    160.72    176.47    0.911    yes     231.1
q2_trip_distance_range                   12/12      188.74     18.62    183.77    202.30    0.933    yes     208.5
q3_pickup_hour_window                    4/12       33.35     20.68     31.57     52.51    0.635    yes     176.8
q4_pickup_hour_distance_conjunction      4/12       33.51     33.41     33.36     66.77    0.502    yes     174.8
q5_control_trip_distance_nonnegative     12/12       73.56     13.50     70.90     85.67    0.859    yes     398.6
peak_rss_mb=398.6 docker_mem_peak_mb={'object-store': 140.4, 'catalog': 368.9, 'registry': 45.2, 'lakeindex': 337.6} memory_gate_passed=True
all gate checks passed
results: /Users/adnan/Develop/lakeindex/quickstart/results.json
report: /Users/adnan/Develop/lakeindex/quickstart/results.md
```

Snapshot IDs and timings vary per load; the loader's worst observed peak was 1501.6 MiB (1.47 GiB).

Full per-query detail, engine metrics and container memory go to `quickstart/results.json` and
`quickstart/results.md` (gitignored), including `peak_rss_mb` and `docker_mem_peak_mb`.

## Memory contract

Hard ceiling **6 GB** total live memory; target **≤ 5.5 GB**.

| Budget item | Cap |
|---|---:|
| Docker VM (all containers + daemon) | **4 GB** |
| Service caps (sum) | **3 GB** = object-store 768 MB + catalog 512 MB + registry 512 MB + lakeindex 1.25 GB |
| Host Python + DuckDB | **1.5 GB** (`memory_limit='1.5GB'`, `threads=2`; expect peak RSS up to ~1.9 GB) |
| Total quickstart (VM + host) | **≤ 5.5 GB** target, **≤ 6 GB** hard ceiling |

- **Docker Desktop VM must be set to 4 GB.** On a 24 GB Mac the default is 50% = **12 GB** and
  must be changed: Docker Desktop → Settings → Resources → Advanced → Memory → 4 GB → Apply &
  restart. With **Colima** (used here): `colima stop && colima start --memory 4`. Verify with
  `docker info --format '{{.MemTotal}}'` (expect ~4 GiB guest-visible). The product stack in
  `docker-compose.yml` assumes 12 GiB and is mutually exclusive with this quickstart.
- Service caps are `mem_limit` and `memswap_limit` per service in [compose.yaml](compose.yaml);
  rebalance within the 3 GB sum, never raise it.
- Measured on this machine: paired query host peak 398.6 MiB (397.8/388.9 MiB earlier runs);
  full 6M loader 1501.6 MiB on clean checkout (1259.5 MiB first run, 1163.9 MiB warm repeat);
  container peaks during the paired run: object-store 140.4, catalog 368.9, registry 45.2,
  lakeindex 337.6 MiB (caps 768/512/512/1280). Optional aligned experiment peaks: sorted-layout
  writer 1779.6 MiB host RSS (above the 1.5 GB host budget, within 6 GB total), reference
  adapter container peak 451.7 MiB natural / 451.2 MiB sorted (cap 1280 MiB), sorted DuckDB
  run 398.4 MiB host and containers within caps (object-store 140.9, catalog 370.1, registry
  45.3, lakeindex 355.5 MiB).
- **Coexistence with a local llama.cpp model (~9.8 GB, Q2_K_XL):** 4 GB Docker + 1.5 GB host
  DuckDB + 9.8 GB model ≈ **15.3 GB**, leaving ~8.7 GB for macOS and Claude Code on a 24 GB
  machine. If you raise llama.cpp context/KV cache, lower the Docker VM or the DuckDB limit;
  never raise the quickstart total above 6 GB.

## Troubleshooting

- **Docker VM left at 50%:** `docker info --format '{{.MemTotal}}'` shows ~12 GiB; set the VM to
  4 GB as above before `up` (the memory gate fails if the VM exceeds 4 GiB).
- **Port collisions:** host 8080 is often taken (e.g. a local model server). Check
  `lsof -nP -iTCP:8080 -sTCP:LISTEN`; set `QUICKSTART_LAKEINDEX_HTTP_PORT=18080` in `.env`.
  Ports 9000/9001/8181 also collide with the product stack — stop one stack before the other.
- **Catalog readiness:** Polaris bootstraps its realm on first start. Wait for `... up -d --wait`;
  check `... ps` (shows `healthy`) and `... logs catalog registry`. Unauthenticated
  `http://localhost:8181/api/catalog/v1/config` returning 401 is expected; `down -v` resets state.
- **S3 path-style:** host clients use `http://localhost:9000`, containers
  `http://object-store:9000`, with path-style access (`S3_PATH_STYLE_ACCESS=true` /
  `s3.path-style-access=true`) and region `us-east-1`. Polaris's storage config sets only
  `endpointInternal`; an endpoint without path-style will fail.
- **Credentials:** `.env` holds local demo credentials only. `missing <NAME>; copy .env.example to
  .env` means `.env` is absent/incomplete; changing credentials after first start requires
  `down -v`. Never commit `.env`. DuckDB uses the static S3 secret (`ACCESS_DELEGATION_MODE
  'none'`); PyIceberg/LakeIndex use Polaris-vended credentials.
- **DuckDB extensions:** pinned `duckdb` plus `iceberg`/`httpfs` are installed on first use
  (internet needed, then cached). Run scripts with `quickstart/.venv/bin/python` (system Python
  may be 3.9 or carry an unpinned DuckDB).
- **Missing dataset URLs:** TLC download failures (404/network) stop the loader; check
  `quickstart/.cache/tlc/` and re-run. The loader fails clearly if 6M clean rows cannot be met.
- **Stale snapshots:** if the table changes between lookup and execution the adapter re-plans
  once or falls back (`stale_snapshot`); after reloading/resetting data, re-run `build_indexes.py`.
- **Page-index absence:** DuckDB 2.0.1 `COPY` at `ROW_GROUP_SIZE 100000` writes no Parquet page
  index for these columns; the loader rewrites each file with the streaming PyArrow fallback
  (`write_page_index=True`, field IDs preserved) and logs the deviation. Loader verification
  fails if page indexes are missing.
- **Container OOM:** a service near its cap (`docker stats --no-stream`) or `OOMKilled` in
  `docker inspect --format '{{.State.OOMKilled}}' <container>` fails the run. Rebalance caps
  inside the 3 GB sum, lower `ROW_GROUP_SIZE`, or run `index build` one-shot with the service
  stopped; never raise the quickstart total.
- **DuckDB memory_limit overshoot / host OOM:** `memory_limit` does not bound every operator
  (large sorts/hashes/results can overshoot). The runner measures host peak RSS (`/usr/bin/time
  -l` "maximum resident set size" or `resource.getrusage`) and fails above 1.9 GiB. Keep
  `temp_directory='/tmp/duckdb-quickstart'`, reduce result size/threads; if you need headroom,
  lower the Docker VM inside the 6 GB total.
- **llama.cpp context growth:** a larger context/KV cache adds to the ~9.8 GB model; lower the
  Docker VM or host DuckDB limit so Docker + host + model fits the machine, and never raise the
  quickstart total above 6 GB.

## Optional: paper-aligned experiment

The default run measures file-level hints into DuckDB and gives the honest negative result. For
the paper's positive byte/row path, enforce LakeIndex candidate reads with the reference adapter
bundled in the `lakeindex:quickstart` image and/or add a separately sorted table (full steps and
results: [`../QUICKSTART.md`](../QUICKSTART.md)). The adapter runs through the Compose-managed
`lakeindex` image, so no host build tools are needed:

```bash
quickstart/.venv/bin/python quickstart/run_adapter.py
quickstart/.venv/bin/python quickstart/create_sorted_layout.py
quickstart/.venv/bin/python quickstart/build_indexes.py --table nyc.taxi_sorted \
  --manifest quickstart/.cache/sorted-index-build-manifest.json
quickstart/.venv/bin/python quickstart/run_adapter.py --table nyc.taxi_sorted \
  --out quickstart/sorted-adapter-results.json --report quickstart/sorted-adapter-results.md
quickstart/.venv/bin/python quickstart/run_queries.py --mode both --table nyc.taxi_sorted \
  --out quickstart/sorted-results.json
quickstart/.venv/bin/python quickstart/summarize_aligned.py
```

The sorted table (`nyc.taxi_sorted`, sorted by `tpep_pickup_datetime`) leaves the natural
`nyc.taxi` untouched. Adapter and DuckDB gates pass; results are written to
`adapter-results.{json,md}`, `sorted-adapter-results.{json,md}`, `sorted-results.{json,md}` and
`aligned-results.md` (gitignored). Adapter totals and container peaks: 451.7 MiB (natural) and
451.2 MiB (sorted) against the 1280 MiB cap. No sorted-layout speedup is claimed for the default
file-level DuckDB path; sorting helps DuckDB's own baseline too.

## Teardown and caveats

```bash
docker compose --env-file versions.env --env-file .env -f quickstart/compose.yaml down -v
rm -rf quickstart/.cache quickstart/.venv
docker image rm lakeindex:quickstart
```

Local demo credentials only; **no TLS, HA, backup, multi-tenancy or production support**. The
table is unpartitioned and append-only (no delete files); sidecars are derived, rebuildable
`_lakeindex` objects and never Iceberg table state. LakeIndex is built locally and never pulled
or pushed.
