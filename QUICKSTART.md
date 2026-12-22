# Quickstart

LakeIndex is an Iceberg-native, index-first data-skipping layer: it builds derived sidecar
indexes for Parquet data files and serves conservative lookup hints over HTTP without rewriting
the data or replacing the query engine.

This guide walks through the standalone NYC TLC demo in [`quickstart/`](quickstart/README.md).
You will start a local object store, Iceberg catalog, LakeIndex registry and LakeIndex service;
load 6,000,000 NYC TLC Yellow Taxi rows into 12 Parquet files; build LakeIndex sidecar indexes
for the table; and run five DuckDB queries twice — once against the Iceberg table directly
(baseline) and once using LakeIndex candidate files (assisted) — comparing result digests and
memory use. The demo is sized to run in a 4 GB Docker VM and stay within a 6 GB memory ceiling
while a large local model is loaded.

The demo is for local evaluation only: it uses deliberately unsafe credentials, with no TLS, HA,
backup, multi-tenancy or production support. See
[quickstart/README.md](quickstart/README.md) for the full memory contract, troubleshooting and
teardown details, and [PLAN-quickstart.md](PLAN-quickstart.md) for the plan, audit findings and
decision log.

## Installation

You need Docker Engine with Docker Compose v2, Python 3.10 or newer (3.12 verified), internet
access on first run, and a Docker VM set to 4 GB. On a 24 GB Mac the default 50% VM setting is
12 GB and must be lowered: with Colima use `colima stop && colima start --memory 4`; with Docker
Desktop use Settings → Resources → Advanced → Memory → 4 GB. Verify the VM size with:

```bash
docker info --format '{{.MemTotal}}'
```

Create a virtual environment and install the pinned Python packages:

```bash
python3.12 -m venv quickstart/.venv
quickstart/.venv/bin/pip install -r quickstart/requirements.txt
```

## Start the local stack

LakeIndex talks to Iceberg through Apache Polaris (`--catalog polaris`), stores table data and
sidecars in RustFS, and keeps its operational state in PostgreSQL. Copy the local environment
template and start the stack. LakeIndex is built locally from this checkout and runs `index serve`
on port 8080; a one-shot `bootstrap` job creates the bucket, catalog and grants.

```bash
cp .env.example .env
docker compose --env-file versions.env --env-file .env -f quickstart/compose.yaml up -d --build --wait
```

If something else already listens on host port 8080 (for example a local model server), set
`QUICKSTART_LAKEINDEX_HTTP_PORT=18080` in `.env` and use that port in the status examples below.

Check that the LakeIndex service is up:

```bash
curl -sS http://localhost:8080/v1/status
```

```json
{"protocolVersion":1,"tables":[],"ingest":[]}
```

## Load the NYC TLC dataset

Download the 2024-01..03 NYC TLC Yellow Taxi Parquet files, clean them, and register the first
6,000,000 rows as the unpartitioned Iceberg table `nyc.taxi` using 12 files of 500,000 rows:

```bash
quickstart/.venv/bin/python quickstart/load_data.py
```

The loader uses DuckDB with `memory_limit='1.5GB'`, `threads=2`, `preserve_insertion_order=false`
and `temp_directory='/tmp/duckdb-quickstart'`. It writes one file per `COPY`, then streams a
PyArrow rewrite because DuckDB 2.0.1 does not emit Parquet page indexes for this layout at
`ROW_GROUP_SIZE 100000`; the rewrite preserves field IDs and adds page indexes to every column
chunk. The first run downloads about 155 MB and finishes with:

```text
INFO OK: 12 files, 6000000 rows, snapshot 3550866403801187512, peak RSS 1501.6 MiB, 76.9 s; manifest .../quickstart/.cache/loader-manifest.json
```

Snapshot IDs and timings vary between runs.

## Connect to the Iceberg catalog

The table can be inspected with PyIceberg or any Iceberg reader. From a Python REPL in the
repository root (`quickstart/.venv/bin/python`):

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

- **Baseline** attaches DuckDB's Iceberg extension and scans `lakeindex."nyc"."taxi"` normally.
- **Assisted** asks LakeIndex (`POST /v1/lookup`) for candidate data files for each predicate,
  validates the response against the exact current snapshot and Iceberg file list, then runs
  `read_parquet([...])` with the full original WHERE clause. This is **file-level** pruning only:
  LakeIndex row ranges are reported but not enforced, and DuckDB may still skip row groups itself
  from Parquet statistics. Incomplete coverage, stale snapshots, delete files or protocol errors
  fall back to the baseline scan.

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

All five result digests match the baseline. This natural layout is an honest negative result for
latency: only the time-window queries prune files (4 of 12, the same files DuckDB's baseline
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

Table data, Iceberg metadata and the derived sidecars live in the RustFS `warehouse` bucket
under `nyc/taxi/data/`, `nyc/taxi/metadata/` and `_lakeindex/indices/`. Sidecars are derived,
rebuildable LakeIndex metadata, not Iceberg table state.

## Clean up

Stop the services and delete the quickstart volumes (table, catalog and registry state):

```bash
docker compose --env-file versions.env --env-file .env -f quickstart/compose.yaml down -v
rm -rf quickstart/.cache quickstart/.venv
docker image rm lakeindex:quickstart
```

## More details

- [quickstart/README.md](quickstart/README.md): memory contract, troubleshooting, teardown and
  caveats.
- [PLAN-quickstart.md](PLAN-quickstart.md): plan, Phase 0 audit findings, measurements and
  decision log.
- [ARCHITECTURE.md](ARCHITECTURE.md): LakeIndex architecture, invariants and protocol boundaries.
