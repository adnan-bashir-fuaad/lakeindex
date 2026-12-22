# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Run the quickstart query cases and capture baseline measurements.

Phase 4 implements ``--mode baseline``: each query runs through DuckDB's
Iceberg REST catalog attachment against the fully qualified table
``lakeindex.nyc.taxi``. For each query it captures one warm-up plus five
measured runs, a canonical result digest, EXPLAIN ANALYZE engine metrics and
the process peak RSS. ``lakeindex`` and ``both`` modes are added in Phase 5/6.

Implementation detail: each query runs in its own child process so its peak
RSS is isolated per query and earlier queries cannot inflate later ones. Every
DuckDB connection applies the mandatory memory settings before any query.
"""

from __future__ import annotations

import argparse
import gc
import hashlib
import json
import math
import os
import platform
import re
import statistics
import subprocess
import sys
import time
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config as qsconfig  # noqa: E402
import queries  # noqa: E402

PINNED_DUCKDB_VERSION = "2.0.1"
PINNED_ICEBERG_EXTENSION_VERSION = "f979b5b28a"
WARMUP_RUNS = 1
MEASURED_RUNS = 5
RESULT_BATCH_SIZE = 100_000
ATTACH_ALIAS = "lakeindex"
TABLE_REF = 'lakeindex."nyc"."taxi"'
TABLE_IDENTIFIER = "nyc.taxi"
BASELINE_PEAK_RSS_LIMIT_BYTES = 1_500_000_000  # 1.5 GB (decimal)
STABILITY_LIMIT_PCT = 10.0


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def peak_rss_bytes() -> int:
    import resource

    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports bytes; Linux reports KiB.
    return int(usage) if sys.platform == "darwin" else int(usage) * 1024


def configure_duckdb(connection: duckdb.DuckDBPyConnection) -> dict[str, str]:
    """Apply the four mandatory settings plus the shared query cache protocol."""
    for statement in qsconfig.DUCKDB_STARTUP_SETTINGS:
        connection.execute(statement)
    for statement in qsconfig.DUCKDB_QUERY_CACHE_SETTINGS:
        connection.execute(statement)
    row = connection.execute(
        "SELECT current_setting('memory_limit'), current_setting('threads'), "
        "current_setting('preserve_insertion_order'), current_setting('temp_directory'), "
        "current_setting('enable_external_file_cache')"
    ).fetchall()[0]
    return {
        "memory_limit": str(row[0]),
        "threads": str(row[1]),
        "preserve_insertion_order": str(row[2]),
        "temp_directory": str(row[3]),
        "enable_external_file_cache": str(row[4]),
        "query_cache_settings": list(qsconfig.DUCKDB_QUERY_CACHE_SETTINGS),
    }


def configure_duckdb_extensions(connection: duckdb.DuckDBPyConnection) -> dict[str, str]:
    """Install and load the pinned DuckDB extensions explicitly."""
    connection.execute("INSTALL iceberg")
    connection.execute("LOAD iceberg")
    connection.execute("INSTALL httpfs")
    connection.execute("LOAD httpfs")
    rows = connection.execute(
        "SELECT extension_name, extension_version FROM duckdb_extensions() "
        "WHERE extension_name IN ('iceberg', 'httpfs')"
    ).fetchall()
    versions = {str(name): str(version) for name, version in rows}
    actual_iceberg = versions.get("iceberg")
    if actual_iceberg != PINNED_ICEBERG_EXTENSION_VERSION:
        raise RuntimeError(
            "iceberg extension version mismatch: "
            f"installed {actual_iceberg!r}, pinned {PINNED_ICEBERG_EXTENSION_VERSION!r}; "
            "review and update PINNED_ICEBERG_EXTENSION_VERSION before benchmarking"
        )
    return versions


def configure_credentials_and_attach(
    connection: duckdb.DuckDBPyConnection, cfg: qsconfig.QuickstartConfig
) -> None:
    connection.execute(
        "CREATE OR REPLACE SECRET quickstart_s3 ("
        "TYPE s3, "
        f"KEY_ID {sql_literal(cfg.credentials.s3_access_key)}, "
        f"SECRET {sql_literal(cfg.credentials.s3_secret_key)}, "
        f"REGION {sql_literal(cfg.s3_region)}, "
        f"ENDPOINT {sql_literal(cfg.s3_host_port)}, "
        "URL_STYLE 'path', "
        f"USE_SSL {'true' if cfg.s3_use_ssl else 'false'})"
    )
    oauth_server_uri = f"{cfg.host.catalog_uri.rstrip('/')}/v1/oauth/tokens"
    connection.execute(
        "CREATE OR REPLACE SECRET quickstart_polaris ("
        "TYPE iceberg, "
        f"CLIENT_ID {sql_literal(cfg.credentials.polaris_client_id)}, "
        f"CLIENT_SECRET {sql_literal(cfg.credentials.polaris_client_secret)}, "
        f"OAUTH2_SERVER_URI {sql_literal(oauth_server_uri)}, "
        f"OAUTH2_SCOPE {sql_literal(cfg.polaris_scope)}, "
        f"EXTRA_HTTP_HEADERS MAP {{'Polaris-Realm': {sql_literal(cfg.polaris_realm)}}})"
    )
    connection.execute(
        f"ATTACH {sql_literal(cfg.polaris_catalog)} AS {ATTACH_ALIAS} "
        f"(TYPE iceberg, URI {sql_literal(cfg.host.catalog_uri)}, "
        "AUTHORIZATION_TYPE 'oauth2', SECRET quickstart_polaris, "
        # Polaris-vended credentials fail against RustFS inside DuckDB with
        # HTTP 403 InvalidAccessKeyId; use the static host S3 secret instead.
        "ACCESS_DELEGATION_MODE 'none')"
    )


def current_snapshot_id(connection: duckdb.DuckDBPyConnection) -> int:
    rows = connection.execute(
        f"SELECT snapshot_id FROM iceberg_snapshots({sql_literal(TABLE_REF)}) "
        "ORDER BY sequence_number DESC LIMIT 1"
    ).fetchall()
    row = rows[0] if rows else None
    if row is None:
        raise RuntimeError(f"no Iceberg snapshot found for {TABLE_REF}")
    return int(row[0])


def execute_query(connection: duckdb.DuckDBPyConnection, sql: str) -> tuple[float, int]:
    """Execute a query and consume its Arrow result batches; return (ms, rows)."""
    started = time.perf_counter()
    reader = connection.sql(sql).to_arrow_reader(RESULT_BATCH_SIZE)
    rows = 0
    for batch in reader:
        rows += batch.num_rows
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    return elapsed_ms, rows


def _canonical_value(value: Any) -> str:
    if value is None:
        return "N"
    if isinstance(value, bool):
        return "B1" if value else "B0"
    if isinstance(value, int):
        return "I" + str(value)
    if isinstance(value, float):
        if math.isnan(value):
            return "Fnan"
        if math.isinf(value):
            return "Finf" if value > 0 else "F-inf"
        return "F" + value.hex()
    if isinstance(value, datetime):
        return "T" + value.isoformat()
    if isinstance(value, date):
        return "D" + value.isoformat()
    if isinstance(value, Decimal):
        return "M" + str(value)
    if isinstance(value, bytes):
        return "X" + value.hex()
    return "S" + str(value)


def canonical_query_sql(case: queries.QueryCase, rendered_sql: str) -> str:
    columns = ", ".join(f'"{column}"' for column in case.projected_columns)
    return f"SELECT {columns} FROM ({rendered_sql}) AS result ORDER BY {columns}"


def compute_canonical_digest(
    connection: duckdb.DuckDBPyConnection, canonical_sql: str
) -> tuple[int, str]:
    reader = connection.sql(canonical_sql).to_arrow_reader(RESULT_BATCH_SIZE)
    digest = hashlib.sha256()
    rows = 0
    for batch in reader:
        columns = [
            batch.column(index).to_pylist() for index in range(batch.num_columns)
        ]
        for values in zip(*columns):
            line = "\x1f".join(_canonical_value(value) for value in values)
            digest.update(line.encode("utf-8"))
            digest.update(b"\n")
            rows += 1
    return rows, "sha256:" + digest.hexdigest()


def _duration_ms(value: str, unit: str) -> float:
    scale = {"s": 1000.0, "ms": 1.0, "us": 0.001, "µs": 0.001}
    return float(value) * scale[unit]


def parse_explain_analyze(plan_text: str) -> dict[str, Any]:
    engine: dict[str, Any] = {"raw_plan": plan_text}
    total_time = re.search(r"Total Time:\s+([0-9.]+)\s*(µs|us|ms|s)", plan_text)
    if total_time:
        engine["total_time_text"] = total_time.group(0).split(":", 1)[1].strip()
        engine["total_time_ms"] = round(
            _duration_ms(total_time.group(1), total_time.group(2)), 4
        )
    data_read = re.search(r"Data Read:\s+([0-9.]+)\s*([A-Za-z]+)", plan_text)
    if data_read:
        engine["data_read_text"] = f"{data_read.group(1)} {data_read.group(2)}"
        engine["data_read_value"] = float(data_read.group(1))
        engine["data_read_unit"] = data_read.group(2)
    files_read = re.search(r"Total Files Read:\s+(\d+)", plan_text)
    if files_read:
        engine["files_read"] = int(files_read.group(1))
    row_groups = re.search(r"Row Groups Scanned:\s+(\d+)\s*/\s*(\d+)", plan_text)
    if row_groups:
        engine["row_groups_scanned"] = int(row_groups.group(1))
        engine["row_groups_total"] = int(row_groups.group(2))
    files_section = ""
    if "Filename(s):" in plan_text:
        files_section = plan_text.split("Filename(s):", 1)[1].split("Row Groups", 1)[0]
    engine["files_listed_in_plan"] = sorted(
        set(re.findall(r"s3://[A-Za-z0-9._/-]+\.parquet", files_section))
    )
    engine["files_list_truncated_by_duckdb"] = "..." in files_section
    return engine


def run_query_worker(query_id: str, cfg: qsconfig.QuickstartConfig) -> dict[str, Any]:
    case = queries.get_query_case(query_id)
    connection = duckdb.connect()
    try:
        settings = configure_duckdb(connection)
        extension_versions = configure_duckdb_extensions(connection)
        configure_credentials_and_attach(connection, cfg)
        snapshot_id = current_snapshot_id(connection)
        rendered_sql = case.render_sql(TABLE_REF)

        gc_was_enabled = gc.isenabled()
        gc.disable()
        try:
            warmup_ms, warmup_rows = execute_query(connection, rendered_sql)

            measured_ms: list[float] = []
            measured_rows: list[int] = []
            for _ in range(MEASURED_RUNS):
                elapsed_ms, row_count = execute_query(connection, rendered_sql)
                measured_ms.append(elapsed_ms)
                measured_rows.append(row_count)
        finally:
            if gc_was_enabled:
                gc.enable()
        if len(set(measured_rows)) != 1 or measured_rows[0] != warmup_rows:
            raise RuntimeError(
                f"{query_id}: row count changed across runs: warmup={warmup_rows} "
                f"measured={measured_rows}"
            )
        row_count = measured_rows[0]

        canonical_sql = canonical_query_sql(case, rendered_sql)
        digest_rows_a, digest_a = compute_canonical_digest(connection, canonical_sql)
        digest_rows_b, digest_b = compute_canonical_digest(connection, canonical_sql)
        if digest_rows_a != row_count or digest_rows_b != row_count:
            raise RuntimeError(
                f"{query_id}: digest row count mismatch: run={row_count} "
                f"digest={digest_rows_a}/{digest_rows_b}"
            )
        if digest_a != digest_b:
            raise RuntimeError(
                f"{query_id}: digest is not reproducible: {digest_a} != {digest_b}"
            )

        explain_rows = connection.execute("EXPLAIN ANALYZE " + rendered_sql).fetchall()
        plan_text = ""
        for key, value in explain_rows:
            if str(key) == "analyzed_plan":
                plan_text = str(value)
                break
        if not plan_text:
            plan_text = "\n".join(str(value) for _, value in explain_rows)
        explain = parse_explain_analyze(plan_text)

        median_ms = statistics.median(measured_ms)
        min_ms = min(measured_ms)
        max_ms = max(measured_ms)
        sorted_ms = sorted(measured_ms)

        def _percentile(values: list[float], fraction: float) -> float:
            rank = (len(values) - 1) * fraction
            low = math.floor(rank)
            high = math.ceil(rank)
            if low == high:
                return values[low]
            return values[low] + (values[high] - values[low]) * (rank - low)

        q1_ms = _percentile(sorted_ms, 0.25)
        q3_ms = _percentile(sorted_ms, 0.75)
        iqr_ms = q3_ms - q1_ms
        mad_ms = statistics.median(abs(value - median_ms) for value in measured_ms)
        spread_pct = ((max_ms - min_ms) / median_ms * 100.0) if median_ms > 0 else 0.0
        iqr_pct = (iqr_ms / median_ms * 100.0) if median_ms > 0 else 0.0
        mad_pct = (mad_ms / median_ms * 100.0) if median_ms > 0 else 0.0
        max_deviation_pct = (
            max(abs(value - median_ms) for value in measured_ms) / median_ms * 100.0
            if median_ms > 0
            else 0.0
        )
        peak_bytes = peak_rss_bytes()
        return {
            "query_id": query_id,
            "definition": case.to_definition(),
            "rendered_sql": rendered_sql,
            "snapshot_id": snapshot_id,
            "table": TABLE_IDENTIFIER,
            "row_count": row_count,
            "canonical_digest": digest_a,
            "digest_reproducible": digest_a == digest_b,
            "warmup_ms": round(warmup_ms, 3),
            "warmup_rows": warmup_rows,
            "measured_ms": [round(value, 3) for value in measured_ms],
            "median_ms": round(median_ms, 3),
            "q1_ms": round(q1_ms, 3),
            "q3_ms": round(q3_ms, 3),
            "min_ms": round(min_ms, 3),
            "max_ms": round(max_ms, 3),
            "iqr_ms": round(iqr_ms, 3),
            "mad_ms": round(mad_ms, 3),
            "spread_pct": round(spread_pct, 2),
            "iqr_pct": round(iqr_pct, 2),
            "mad_pct": round(mad_pct, 2),
            "max_deviation_pct": round(max_deviation_pct, 2),
            # Stability gate uses median absolute deviation / median (robust
            # to occasional OS/VM scheduling outliers); IQR, min/max range and
            # max deviation are recorded for transparency.
            "stable_within_10pct": mad_pct <= STABILITY_LIMIT_PCT,
            "peak_rss_bytes": peak_bytes,
            "peak_rss_mib": round(peak_bytes / (1024 * 1024), 1),
            "duckdb_version": duckdb.__version__,
            "extension_versions": extension_versions,
            "duckdb_settings": settings,
            "explain_analyze": explain,
            "engine_reported": {
                key: value
                for key, value in explain.items()
                if key != "raw_plan"
            },
        }
    finally:
        connection.close()


def write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def run_baseline(cfg: qsconfig.QuickstartConfig, out_path: Path) -> int:
    results: list[dict[str, Any]] = []
    script = Path(__file__).resolve()
    for case in queries.QUERY_CASES:
        proc = subprocess.run(
            [
                sys.executable,
                str(script),
                "--mode",
                "baseline",
                "--worker-query-id",
                case.query_id,
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
        if proc.returncode != 0:
            sys.stderr.write(proc.stderr)
            sys.stderr.write(proc.stdout)
            raise SystemExit(
                f"baseline worker failed for {case.query_id} (exit {proc.returncode})"
            )
        results.append(json.loads(proc.stdout))

    first = results[0]
    overall_peak_bytes = max(result["peak_rss_bytes"] for result in results)
    gate_checks = {
        "all_digests_reproducible": all(
            result["digest_reproducible"] for result in results
        ),
        "all_queries_stable_within_10pct": all(
            result["stable_within_10pct"] for result in results
        ),
        "same_snapshot_for_all_queries": len(
            {result["snapshot_id"] for result in results}
        )
        == 1,
        "baseline_peak_rss_within_1_5_gb": (
            overall_peak_bytes <= BASELINE_PEAK_RSS_LIMIT_BYTES
        ),
    }
    payload: dict[str, Any] = {
        "mode": "baseline",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "table": TABLE_IDENTIFIER,
        "table_ref": TABLE_REF,
        "snapshot_id": first["snapshot_id"],
        "duckdb_version": first["duckdb_version"],
        "pinned_duckdb_version": PINNED_DUCKDB_VERSION,
        "iceberg_extension_version": first["extension_versions"].get("iceberg"),
        "pinned_iceberg_extension_version": PINNED_ICEBERG_EXTENSION_VERSION,
        "httpfs_extension_version": first["extension_versions"].get("httpfs"),
        "duckdb_settings": first["duckdb_settings"],
        "warmup_runs": WARMUP_RUNS,
        "measured_runs": MEASURED_RUNS,
        "query_order": [case.query_id for case in queries.QUERY_CASES],
        "cache_protocol": (
            "one warm-up run per query on a fresh DuckDB connection per query; "
            "measured runs follow on the same connection; OS page cache warm; "
            "DuckDB external file cache disabled (enable_external_file_cache=false); "
            "parquet_metadata_cache off (default); Python GC disabled during timing"
        ),
        "query_definitions": [case.to_definition() for case in queries.QUERY_CASES],
        "baseline_peak_rss_bytes": overall_peak_bytes,
        "baseline_peak_rss_mib": round(overall_peak_bytes / (1024 * 1024), 1),
        "baseline_peak_rss_limit_bytes": BASELINE_PEAK_RSS_LIMIT_BYTES,
        "stability_limit_pct": STABILITY_LIMIT_PCT,
        "stability_metric": (
            "median absolute deviation / median <= 10%; IQR/median, min/max "
            "range and max deviation are also recorded per query"
        ),
        "lakeindex_candidate_estimates": (
            "not collected in Phase 4 (baseline only); added with the Phase 5 adapter"
        ),
        "gate_checks": gate_checks,
        "queries": results,
        "python_version": platform.python_version(),
        "platform": platform.platform(),
        "machine": platform.machine(),
    }
    write_json_atomic(out_path, payload)

    print(
        f"{'query':<40} {'rows':>8} {'median ms':>10} {'iqr %':>7} {'range %':>8} "
        f"{'files':>6} {'rgs':>7} {'data read':>10} {'peak MiB':>9} {'digest':<19}"
    )
    for result in results:
        engine = result["engine_reported"]
        rgs = (
            f"{engine.get('row_groups_scanned', '?')}/{engine.get('row_groups_total', '?')}"
        )
        print(
            f"{result['query_id']:<40} {result['row_count']:>8} "
            f"{result['median_ms']:>10.2f} {result['iqr_pct']:>7.2f} "
            f"{result['spread_pct']:>8.2f} "
            f"{str(engine.get('files_read', '?')):>6} {rgs:>7} "
            f"{str(engine.get('data_read_text', '?')):>10} "
            f"{result['peak_rss_mib']:>9.1f} "
            f"{result['canonical_digest'][:18]:<19}"
        )
    print(
        f"baseline peak RSS: {payload['baseline_peak_rss_mib']} MiB "
        f"(limit {BASELINE_PEAK_RSS_LIMIT_BYTES} B); gate checks: {gate_checks}"
    )
    print(f"results: {out_path}")
    return 0 if all(gate_checks.values()) else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Run the quickstart query cases. Phase 4 supports --mode baseline; "
            "lakeindex/both modes arrive with the Phase 5 adapter."
        )
    )
    parser.add_argument(
        "--mode",
        choices=("baseline", "lakeindex", "both"),
        required=True,
    )
    parser.add_argument(
        "--out",
        default=None,
        help="Results JSON path (default: quickstart/.cache/baseline-results.json for baseline).",
    )
    parser.add_argument(
        "--worker-query-id",
        default=None,
        help=argparse.SUPPRESS,
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    cfg = qsconfig.from_env()
    if args.worker_query_id is not None:
        if args.mode != "baseline":
            parser.error("--worker-query-id is only supported with --mode baseline")
        result = run_query_worker(args.worker_query_id, cfg)
        print(json.dumps(result, ensure_ascii=False))
        return 0
    if args.mode != "baseline":
        parser.error(
            "--mode lakeindex and --mode both are not implemented until Phase 5/6; "
            "use --mode baseline"
        )
    out_path = (
        Path(args.out).resolve()
        if args.out is not None
        else cfg.cache_dir / "baseline-results.json"
    )
    return run_baseline(cfg, out_path)


if __name__ == "__main__":
    raise SystemExit(main())
