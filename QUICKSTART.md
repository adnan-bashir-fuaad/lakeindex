# Quickstart

LakeIndex is an Iceberg-native, index-first data-skipping layer. It builds derived sidecar
indexes for Parquet data files and serves conservative lookup hints over HTTP, without rewriting
data or replacing the query engine.

This guide walks through the standalone NYC TLC demo in [`quickstart/`](quickstart/README.md).
You will start a local object store, Iceberg catalog, LakeIndex registry and LakeIndex service;
load 6,000,000 NYC TLC Yellow Taxi rows into 12 Parquet files; build LakeIndex sidecar indexes
for the table; and run five DuckDB queries twice — once against the Iceberg table directly
(baseline) and once using LakeIndex candidate files (assisted) — comparing result digests and
memory use. The demo is designed for a 4 GB Docker VM and fits within a 6 GB memory ceiling
alongside a ~9.8 GB local model.

The demo is for local evaluation only. It uses deliberately unsafe credentials and has no TLS,
HA, backup, multi-tenancy or production support. For the full memory contract, troubleshooting
and teardown details, see [quickstart/README.md](quickstart/README.md). For the plan, Phase 0
audit findings and decision log, see [PLAN-quickstart.md](PLAN-quickstart.md).

## Installation

You need Docker Engine with Docker Compose v2, Python 3.10 or newer (3.12 verified), internet
access on first run, and a Docker VM configured for 4 GB. On a 24 GB Mac the default VM size is
50% (12 GB), so lower it first: with Colima run `colima stop && colima start --memory 4`; with
Docker Desktop go to Settings → Resources → Advanced → Memory and set 4 GB. Verify the VM size:

```bash
docker info --format '{{.MemTotal}}'
```

Create a virtual environment and install the pinned Python packages:

```bash
python3.12 -m venv quickstart/.venv
quickstart/.venv/bin/pip install -r quickstart/requirements.txt
```

## Start the local stack

LakeIndex uses Apache Polaris as its Iceberg catalog (`--catalog polaris`), RustFS for table
data and sidecars, and PostgreSQL for its operational state. Copy the local environment template
and start the stack. Compose builds LakeIndex locally from this checkout and runs `index serve`
on port 8080; a one-shot `bootstrap` job creates the bucket, catalog and grants.

```bash
cp .env.example .env
docker compose --env-file versions.env --env-file .env -f quickstart/compose.yaml up -d --build --wait
```

If port 8080 is already in use (for example, by a local model server), set
`QUICKSTART_LAKEINDEX_HTTP_PORT=18080` in `.env` and use that port in the status examples below.

Confirm that the LakeIndex service is up:

```bash
curl -sS http://localhost:8080/v1/status
```

```json
{"protocolVersion":1,"tables":[],"ingest":[]}
```

## Load the NYC TLC dataset

Download the January–March 2024 NYC TLC Yellow Taxi Parquet files, clean them, and register the
first 6,000,000 rows as the unpartitioned Iceberg table `nyc.taxi`, using 12 files of 500,000
rows each:

```bash
quickstart/.venv/bin/python quickstart/load_data.py
```

The loader applies DuckDB's mandatory memory settings (`memory_limit='1.5GB'`, `threads=2`,
`preserve_insertion_order=false` and `temp_directory='/tmp/duckdb-quickstart'`). It writes one
file per `COPY`, then performs a streaming PyArrow rewrite because DuckDB 2.0.1 does not emit
Parquet page indexes for this layout at `ROW_GROUP_SIZE 100000`. The rewrite preserves field IDs
and adds page indexes to every column chunk. The first run downloads about 155 MB and ends with:

```text
INFO OK: 12 files, 6000000 rows, snapshot 3550866403801187512, peak RSS 1501.6 MiB, 76.9 s; manifest .../quickstart/.cache/loader-manifest.json
```

Snapshot IDs and timings vary between runs.

## Connect to the Iceberg catalog

Inspect the table with PyIceberg or any other Iceberg reader. Open a Python REPL from the
repository root using `quickstart/.venv/bin/python`:

```python
import sys
sys.path.insert(0, "quickstart")
import config as qsconfig
from pyiceberg.catalog import load_catalog

cfg = qsconfig.from_env()
catalog = load_catalog("quickstart", **cfg.pyiceberg_properties())
table = catalog.load_table("nyc.taxi")
snapshot = table.current_snapshot()
print(catalog.list_namespaces())
print(snapshot.snapshot_id, len(list(table.scan().plan_files())), snapshot.summary["total-records"])
```

```text
[('nyc',)]
3550866403801187512 12 6000000
```

## Build LakeIndex sidecar indexes

Index the query columns. Field IDs are resolved from the Iceberg schema at runtime, and the bloom
tier is built only for the equality column `PULocationID`:

```bash
quickstart/.venv/bin/python quickstart/build_indexes.py
```

The script runs `lakeindex sync` and a one-shot `lakeindex index build` through Docker Compose,
then checks index status and protocol v1 lookup coverage for all 12 files. Re-running it is
incremental:

```text
build: considered=12 indexed=12 skipped=0 failed=0 artifacts=372 bytes_read=6282907 elapsed_s=2.939
incremental rerun: considered=12 indexed=0 skipped=12 failed=0 artifacts=0 bytes_read=0
one-shot build peak memory: 511.5 MiB scope=fresh_or_partial_build (cap 1280 MiB, within cap=True)
index status checks ok=True; lookup coverage ok=True (10 predicate checks)
```

## Query with DuckDB: baseline vs LakeIndex-assisted

Run the five query cases in both modes:

```bash
quickstart/.venv/bin/python quickstart/run_queries.py --mode both
```

- **Baseline** attaches DuckDB's Iceberg extension and scans `lakeindex."nyc"."taxi"` directly.
- **Assisted** requests candidate data files from LakeIndex (`POST /v1/lookup`) for each
  predicate, validates the response against the current Iceberg snapshot and file list, and then
  runs `read_parquet([...])` with the full original WHERE clause. Pruning is **file-level only**:
  LakeIndex row ranges are reported but not enforced, and DuckDB may still skip row groups using
  Parquet statistics. Incomplete coverage, stale snapshots, delete files or protocol errors fall
  back to a baseline scan.

```text
query                                      cand   base ms   plan ms   exec ms  total ms  speedup  match  peak MiB
q1_pu_location_eq                        12/12      169.69     23.13    161.66    184.14    0.921    yes     233.0
q2_trip_distance_range                   12/12      200.77     29.59    195.40    225.46    0.890    yes     211.6
q3_pickup_hour_window                    4/12       35.51     27.96     30.90     59.21    0.600    yes     177.3
q4_pickup_hour_distance_conjunction      4/12       35.85     48.57     32.49     81.06    0.442    yes     174.9
q5_control_trip_distance_nonnegative     12/12       75.01     19.83     75.73     95.48    0.786    yes     397.8
peak_rss_mb=397.8 docker_mem_peak_mb={'object-store': 187.4, 'catalog': 368.0, 'registry': 80.3, 'lakeindex': 312.9} memory_gate_passed=True
all gate checks passed
results: .../quickstart/results.json
report: .../quickstart/results.md
```

All five result digests match the baseline. On the natural layout the result is negative for
total latency: only the time-window queries prune files (4 of 12, the same files DuckDB already
reads), and planning overhead makes total latency slower than baseline (speedup 0.44–0.92×). No
speedup is claimed.

## Explore the results and index status

`run_queries.py` writes `quickstart/results.json` and `quickstart/results.md`, including per-query
`baseline_ms`, `plan_ms`, `execute_ms`, `total_ms`, `candidate_files`, `digest_match`,
`peak_rss_mb` and per-container `docker_mem_peak_mb`. For example:

```python
import json
results = json.load(open("quickstart/results.json"))
for query in results["queries"]:
    print(query["query_id"], f"{query['candidate_files']}/{query['total_files']}",
          f"total={query['total_ms']:.1f} ms", f"digest_match={query['digest_match']}")
print("host peak:", results["peak_rss_mb"], "MiB")
print("docker peak:", results["docker_mem_peak_mb"])
```

The LakeIndex service also reports its registered tables and artifacts at `/v1/status`:

```python
import requests
status = requests.get("http://localhost:8080/v1/status").json()
print([(t["indexType"], t["artifacts"]) for t in status["tables"]])
```

```text
[('bloom-blocks', 12), ('range-blocks', 120), ('synopsis', 120), ('xray', 120)]
```

Table data, Iceberg metadata and the derived sidecars live in the RustFS `warehouse` bucket,
under `nyc/taxi/data/`, `nyc/taxi/metadata/` and `_lakeindex/indices/`. Sidecars are derived,
rebuildable LakeIndex metadata, not Iceberg table state.

## Optional: paper-aligned experiment (enforced pruning and sorted layout)

The default run above measures file-level hints into DuckDB on the natural layout and shows no
latency gain. Two optional additions reproduce the paper's positive byte and row results: the
reference adapter enforces LakeIndex candidate row ranges, and a separately sorted layout adds
file-level locality. The default path remains unchanged.

Stage the reference adapter once on the host (requires JDK 21 and `sbt`; the default quickstart
does not need either):

```bash
sbt adapter/stage     # creates ./lakeindex-adapter and target/adapter-stage/lib/
```

Run the adapter against the natural table. It sends protocol v1 lookup requests, reads only
candidate files and row ranges through Iceberg FileIO, and compares against its own full-scan
baseline:

```bash
quickstart/.venv/bin/python quickstart/run_adapter.py
```

Create the separate sorted table `nyc.taxi_sorted` — globally ordered by `tpep_pickup_datetime`,
leaving `nyc.taxi` untouched; pass `--replace` to rebuild an existing `nyc.taxi_sorted` — build
its sidecars, and run both readers plus the side-by-side summary:

```bash
quickstart/.venv/bin/python quickstart/create_sorted_layout.py
quickstart/.venv/bin/python quickstart/build_indexes.py --table nyc.taxi_sorted \
  --manifest quickstart/.cache/sorted-index-build-manifest.json
quickstart/.venv/bin/python quickstart/run_adapter.py --table nyc.taxi_sorted \
  --out quickstart/sorted-adapter-results.json --report quickstart/sorted-adapter-results.md
quickstart/.venv/bin/python quickstart/run_queries.py --mode both --table nyc.taxi_sorted \
  --out quickstart/sorted-results.json
quickstart/.venv/bin/python quickstart/summarize_aligned.py
```

Verified numbers (1 warm-up + 3 measured runs; all result digests match their baselines):

| query | natural adapter bytes (full → candidate) | natural rows reduced | sorted candidates | sorted adapter bytes (full → candidate) | sorted rows reduced |
|---|---:|---:|---:|---:|---:|
| q1 | 65.25 → 65.25 MB | 0.0% | 12/12 | 61.99 → 61.99 MB | 0.0% |
| q2 | 79.80 → 79.80 MB | 0.0% | 12/12 | 76.82 → 76.82 MB | 0.0% |
| q3 | 126.58 → 13.98 MB | 89.7% | 1/12 | 121.60 → 2.10 MB | 98.3% |
| q4 | 126.58 → 13.98 MB | 89.7% | 1/12 | 121.60 → 2.10 MB | 98.3% |
| q5 control | 19.97 → 19.97 MB | 0.0% | 12/12 | 20.19 → 20.19 MB | 0.0% |

Against the same adapter's full scan, q3 and q4 run 4.26×/4.27× faster in total time
(`lookup + scan`) on the natural layout and 10.14×/10.44× faster on the sorted layout. DuckDB's
sorted baseline is faster for q3/q4 (35.51 → 18.50 ms and 35.85 → 16.71 ms), and its reported
data read drops from 4.9 MB to 0.59 MB (4 files and 7/20 row groups → 1 file and 1/5). The
assisted path is still slower in total time (0.66×/0.42× speedup) because 20–31 ms of planning
dominates 9–10 ms of execution. Queries q1, q2 and q5 prune nothing and pay only lookup overhead.

Sorting benefits any reader, including DuckDB's baseline; the adapter's enforced ranges are the
LakeIndex-specific reduction. The sorted-layout writer peaked at 1779.6 MiB host RSS — above the
default 1.5 GB host budget, but within the 6 GB quickstart ceiling. The adapter peaked at
710.9 MiB (natural) and 717.4 MiB (sorted). Full per-query detail is in
`quickstart/aligned-results.md` (gitignored).

## Clean up

Stop the services and delete the quickstart volumes (table, catalog and registry state):

```bash
docker compose --env-file versions.env --env-file .env -f quickstart/compose.yaml down -v
rm -rf quickstart/.cache quickstart/.venv
docker image rm lakeindex:quickstart
```

## More details

- [quickstart/README.md](quickstart/README.md) — memory contract, troubleshooting, teardown and
  caveats.
- [PLAN-quickstart.md](PLAN-quickstart.md) — plan, Phase 0 audit findings, measurements and
  decision log.
- [ARCHITECTURE.md](ARCHITECTURE.md) — LakeIndex architecture, invariants and protocol boundaries.
