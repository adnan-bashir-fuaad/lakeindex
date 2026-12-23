# Getting started with LakeIndex

LakeIndex is an Iceberg-native data-skipping layer for lakehouse queries, without rewriting
data or replacing the query engine.

This tutorial shows how to build LakeIndex from source with Docker Compose, load NYC TLC taxi
data, create the paper's sorted layout, build sidecar indexes, and use the Python API, DuckDB
and the reference adapter to measure reduced scan volume and its latency tradeoff. The demo is
for local evaluation only: it uses deliberately unsafe credentials, with no TLS, HA, backup,
multi-tenancy or production support. For the memory contract, troubleshooting and teardown
details, see [quickstart/README.md](quickstart/README.md).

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
quickstart/.venv/bin/pip install --upgrade pip
quickstart/.venv/bin/pip install -r quickstart/requirements.txt
```

| Package | Description |
|---|---|
| `duckdb` | DuckDB Python API and the pinned `iceberg`/`httpfs` extensions |
| `pyiceberg` | Iceberg REST catalog access to Apache Polaris |
| `pyarrow` | Parquet reads/writes and Arrow result batches |
| `boto3` | S3 access to RustFS in helper and verification paths |
| `requests` | HTTP client for the LakeIndex protocol v1 |

## Connecting to a catalog

Iceberg tables live in a catalog. This quickstart uses Apache Polaris as the Iceberg REST
catalog, RustFS as the S3-compatible object store, and PostgreSQL for LakeIndex's registry.
Copy the local environment template and build/start the stack. Compose builds the
`lakeindex:quickstart` image locally from this checkout; a one-shot `bootstrap` job creates the
bucket, catalog and grants, and the `lakeindex` service runs `index serve` on port 8080:

```bash
cp .env.example .env
docker compose --env-file versions.env --env-file .env -f quickstart/compose.yaml up -d --build --wait
```

The image includes the `lakeindex` CLI and the bundled `lakeindex-adapter` reference adapter,
so no host JDK or build tool is required. If port 8080 is already in use (for example, by a
local model server), set `QUICKSTART_LAKEINDEX_HTTP_PORT=18080` in `.env` and use that port in
the examples below.

Confirm that the LakeIndex service is up:

```bash
curl -sS http://localhost:8080/v1/status
```

```json
{"protocolVersion":1,"tables":[],"ingest":[]}
```

Open a Python REPL from the repository root with the quickstart package on `PYTHONPATH`:

```bash
PYTHONPATH=quickstart quickstart/.venv/bin/python
```

```python
from lakeindex import connect

session = connect()
session.catalog.list_namespaces()
session.client.status()
```

```text
[]
{'protocolVersion': 1, 'tables': [], 'ingest': []}
```

The catalog starts empty. After the next two steps it contains the `nyc` namespace and the
tables `nyc.taxi` and `nyc.taxi_sorted`.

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

Inspect the table with PyIceberg through the quickstart API:

```python
session = connect()
session.catalog.list_namespaces()
table = session.table
snapshot = table.current_snapshot()
snapshot.snapshot_id, len(list(table.scan().plan_files())), snapshot.summary["total-records"]
```

```text
[('nyc',)]
(3550866403801187512, 12, 6000000)
```

### Explore Iceberg data and metadata files

Table data, Iceberg metadata and the derived sidecars live in the RustFS `warehouse` bucket,
under `nyc/taxi/data/`, `nyc/taxi/metadata/` and `_lakeindex/indices/`. Sidecars are derived,
rebuildable LakeIndex metadata, not Iceberg table state.

## Create the paper's sorted layout

Create the separate table `nyc.taxi_sorted` — globally ordered by `tpep_pickup_datetime` and
leaving `nyc.taxi` untouched; pass `--replace` to rebuild an existing `nyc.taxi_sorted`:

```bash
quickstart/.venv/bin/python quickstart/create_sorted_layout.py
```

The sorted layout gives file-level locality to time predicates, matching the paper's
sorted-layout experiments. The writer peaked at 1779.6 MiB host RSS — above the default 1.5 GB
host budget, but within the 6 GB quickstart ceiling.

## Build LakeIndex sidecar indexes

Index the query columns for both the natural and sorted tables. Field IDs are resolved from the
Iceberg schema at runtime, and the bloom tier is built only for the equality column
`PULocationID`:

```bash
quickstart/.venv/bin/python quickstart/build_indexes.py
quickstart/.venv/bin/python quickstart/build_indexes.py --table nyc.taxi_sorted \
  --manifest quickstart/.cache/sorted-index-build-manifest.json
```

Each script run executes `lakeindex sync` and a one-shot `lakeindex index build` through Docker
Compose, then checks index status and protocol v1 lookup coverage for all 12 files. Re-running
is incremental:

```text
build: considered=12 indexed=12 skipped=0 failed=0 artifacts=372 bytes_read=6282907 elapsed_s=2.939
incremental rerun: considered=12 indexed=0 skipped=12 failed=0 artifacts=0 bytes_read=0
one-shot build peak memory: 511.5 MiB scope=fresh_or_partial_build (cap 1280 MiB, within cap=True)
index status checks ok=True; lookup coverage ok=True (10 predicate checks)
```

## Query the sorted layout with DuckDB

Run the five query cases in both modes against `nyc.taxi_sorted`:

```bash
quickstart/.venv/bin/python quickstart/run_queries.py --mode both --table nyc.taxi_sorted \
  --out quickstart/sorted-results.json
```

- **Baseline** attaches DuckDB's Iceberg extension and scans `lakeindex."nyc"."taxi_sorted"`
  directly.
- **Assisted** requests candidate data files from LakeIndex (`POST /v1/lookup`) for each
  predicate, validates the response against the current Iceberg snapshot and file list, and then
  runs `read_parquet([...])` with the full original WHERE clause. Pruning is **file-level only**:
  LakeIndex row ranges are reported but not enforced, and DuckDB may still skip row groups using
  Parquet statistics. Incomplete coverage, stale snapshots, delete files or protocol errors fall
  back to a baseline scan.

| query | candidates | baseline ms | plan ms | execute ms | total ms | speedup | digest match | peak MiB | base data scan volume | LakeIndex data scan volume | data scan volume reduction |
|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| q1_pu_location_eq | 12/12 | 159.72 | 13.84 | 159.81 | 173.69 | 0.920 | yes | 235.4 | 62.2 MB | 62.2 MB | 0.0% |
| q2_trip_distance_range | 12/12 | 194.01 | 18.54 | 188.01 | 207.96 | 0.933 | yes | 207.4 | 78.5 MB | 77.0 MB | 1.9% |
| q3_pickup_hour_window | 1/12 | 17.53 | 19.70 | 8.75 | 28.45 | 0.616 | yes | 158.6 | 591.6 kB | 589.9 kB | 0.3% |
| q4_pickup_hour_distance_conjunction | 1/12 | 18.52 | 30.71 | 9.66 | 41.94 | 0.442 | yes | 156.6 | 591.6 kB | 589.9 kB | 0.3% |
| q5_control_trip_distance_nonnegative | 12/12 | 74.38 | 13.41 | 73.48 | 87.87 | 0.847 | yes | 398.4 | 20.4 MB | 20.3 MB | 0.5% |

The data scan volume columns are DuckDB's `EXPLAIN ANALYZE` reported `Data Read` for the
baseline and LakeIndex-assisted plans; reduction is
`(base data scan volume - LakeIndex data scan volume) / base data scan volume`, rounded to one
decimal place. Host peak memory was 398.4 MiB; container peaks were object-store 140.9 MiB,
catalog 370.1 MiB, registry 45.3 MiB and lakeindex 355.5 MiB (`memory_gate_passed=True`). All
gate checks passed; results are written to `quickstart/sorted-results.json` and
`quickstart/sorted-results.md`.

All five result digests match the baseline. On the sorted layout LakeIndex narrows q3 and q4 to
1 of 12 candidate files; DuckDB's assisted execution is faster (8.75/9.66 ms vs 17.53/18.52 ms
baseline, about 2×), but planning adds 19.70/30.71 ms, so total latency is slower (speedup
0.44–0.93× across queries). DuckDB's own baseline already prunes row groups on this layout, so
the DuckDB-reported data scan volumes differ only slightly; the larger LakeIndex-specific byte
reduction is measured by the enforced-range adapter below. The control queries q1, q2 and q5
prune nothing and pay only lookup overhead.

Use the Python API and DuckDB directly on the sorted table:

```python
from lakeindex import connect

session = connect("nyc.taxi_sorted")
plan = session.plan("q3_pickup_hour_window")
len(plan.candidate_files), plan.total_files, plan.fallback

result = session.compare("q3_pickup_hour_window")
result["baseline_ms"], result["plan_ms"], result["execute_ms"], result["total_ms"], result["speedup"]
result["baseline_data_read"], result["assisted_data_read"]
result["digest_match"]
```

With the populated table above, `plan` selects 1 of 12 candidate files and does not fall back
(`(1, 12, False)`); `compare` runs warm-up plus measured DuckDB runs and returns the same
latency tradeoff shown in the table. Timings and DuckDB's reported data read vary slightly
between runs; on the sorted layout DuckDB's own baseline already reads 1 file and 1 of 5 row
groups, so the LakeIndex-specific byte reduction is measured by the enforced-range adapter in
the next section. `session.duckdb()` returns a DuckDB connection configured and attached to the
same Iceberg catalog if you want to run your own SQL (`plan.sql` uses `read_parquet([...])` for
the candidate files).

`run_queries.py` writes `quickstart/sorted-results.json` and `quickstart/sorted-results.md`,
including per-query `baseline_ms`, `plan_ms`, `execute_ms`, `total_ms`, `candidate_files`,
`digest_match`, `peak_rss_mb` and per-container `docker_mem_peak_mb`. The LakeIndex service also
reports its registered tables and artifacts at `/v1/status`:

```python
import requests

status = requests.get("http://localhost:8080/v1/status").json()
print([(t["indexType"], t["artifacts"]) for t in status["tables"]])
```

```text
[('bloom-blocks', 12), ('range-blocks', 120), ('synopsis', 120), ('xray', 120)]
```

## Measure enforced range pruning with the reference adapter

DuckDB's assisted path applies file-level hints and plans at query time. The paper's byte and
row reductions come from enforcing LakeIndex candidate row ranges in the reader. The
`lakeindex-adapter` bundled in the `lakeindex:quickstart` image does this: it sends protocol v1
lookup requests, reads only candidate files and row ranges through Iceberg FileIO, and compares
against its own full-scan baseline.

Run it on the natural and sorted tables:

```bash
quickstart/.venv/bin/python quickstart/run_adapter.py
quickstart/.venv/bin/python quickstart/run_adapter.py --table nyc.taxi_sorted \
  --out quickstart/sorted-adapter-results.json --report quickstart/sorted-adapter-results.md
quickstart/.venv/bin/python quickstart/summarize_aligned.py
```

Verified numbers (1 warm-up + 3 measured runs; all result digests match their baselines):

| query | layout | candidates | bytes (full → candidate) | rows reduced | baseline ms | lookup ms | scan ms | total ms | speedup | equivalent |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| q1_pu_location_eq | natural | 12/12 | 65.25 → 65.25 MB | 0.0% | 1583.0 | 40.00 | 1933.0 | 1973.0 | 0.80× | yes |
| q1_pu_location_eq | sorted | 12/12 | 61.99 → 61.99 MB | 0.0% | 1601.0 | 33.00 | 1887.0 | 1920.0 | 0.83× | yes |
| q2_trip_distance_range | natural | 12/12 | 79.80 → 79.80 MB | 0.0% | 1715.0 | 34.00 | 1977.0 | 2011.0 | 0.85× | yes |
| q2_trip_distance_range | sorted | 12/12 | 76.82 → 76.82 MB | 0.0% | 1692.0 | 42.00 | 2055.0 | 2097.0 | 0.81× | yes |
| q3_pickup_hour_window | natural | 4/12 | 126.58 → 13.98 MB | 89.7% | 2977.0 | 36.00 | 763.0 | 799.0 | 3.73× | yes |
| q3_pickup_hour_window | sorted | 1/12 | 121.60 → 2.10 MB | 98.3% | 2963.0 | 31.00 | 259.0 | 290.0 | 10.22× | yes |
| q4_pickup_hour_distance_conjunction | natural | 4/12 | 126.58 → 13.98 MB | 89.7% | 3037.0 | 38.00 | 670.0 | 708.0 | 4.29× | yes |
| q4_pickup_hour_distance_conjunction | sorted | 1/12 | 121.60 → 2.10 MB | 98.3% | 2986.0 | 34.00 | 258.0 | 292.0 | 10.23× | yes |
| q5_control_trip_distance_nonnegative | natural | 12/12 | 19.97 → 19.97 MB | 0.0% | 788.0 | 42.00 | 1152.0 | 1194.0 | 0.66× | yes |
| q5_control_trip_distance_nonnegative | sorted | 12/12 | 20.19 → 20.19 MB | 0.0% | 661.0 | 44.00 | 1019.0 | 1063.0 | 0.62× | yes |

Adapter time columns: `total ms = lookup ms + scan ms` and `speedup = baseline ms / total ms`;
no speedup gate is applied. Bytes and rows are counted by the adapter input stream. Against the
same adapter's full scan, q3 and q4 run 3.73×/4.29× faster in total time (`lookup + scan`) on
the natural layout and 10.22×/10.23× faster on the sorted layout. Queries q1, q2 and q5 prune
nothing and pay only lookup overhead. Sorting benefits any reader, including DuckDB's baseline;
the adapter's enforced ranges are the LakeIndex-specific reduction. The adapter container peaked
at 451.7 MiB (natural) and 451.2 MiB (sorted) against its 1280 MiB cap. Full per-query detail is
in `quickstart/aligned-results.md` (gitignored).

## Clean up

Stop the services and delete the quickstart volumes (table, catalog and registry state):

```bash
docker compose --env-file versions.env --env-file .env -f quickstart/compose.yaml down -v
rm -rf quickstart/.cache quickstart/.venv
docker image rm lakeindex:quickstart
```

## More details

- [quickstart/README.md](quickstart/README.md) — memory contract, troubleshooting, teardown and
  caveats, including the standalone file-level DuckDB run on the natural layout.
- [PLAN-quickstart.md](PLAN-quickstart.md) — plan, Phase 0 audit findings, measurements and
  decision log.
- [ARCHITECTURE.md](ARCHITECTURE.md) — LakeIndex architecture, invariants and protocol boundaries.
