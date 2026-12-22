# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Run the quickstart query cases: baseline, LakeIndex-assisted, or paired both.

``--mode baseline`` runs each query through DuckDB's Iceberg REST catalog
attachment against the fully qualified table ``lakeindex.nyc.taxi``.
``--mode lakeindex`` runs the LakeIndex-assisted path: protocol v1 lookups
against the exact current Iceberg snapshot, candidate validation against the
authoritative Iceberg file list, and DuckDB ``read_parquet([...])`` with the
full original WHERE clause. ``--mode both`` runs both paths against the same
snapshot and DuckDB configuration, writes ``results.json`` and ``results.md``,
and captures host peak RSS and a ``docker stats --no-stream`` snapshot per
query for the hard memory gate.

Each query and mode runs in its own child process so peak RSS is isolated.
Every DuckDB connection applies the four mandatory settings plus the shared
query cache protocol before any query.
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
import assisted  # noqa: E402
import config as qsconfig  # noqa: E402
import docker_memory  # noqa: E402
import iceberg_state  # noqa: E402
import lakeindex_client  # noqa: E402
import queries  # noqa: E402

PINNED_DUCKDB_VERSION = "2.0.1"
PINNED_ICEBERG_EXTENSION_VERSION = "f979b5b28a"
WARMUP_RUNS = 1
MEASURED_RUNS = 5
RESULT_BATCH_SIZE = 100_000
ATTACH_ALIAS = "lakeindex"
TABLE_REF = 'lakeindex."nyc"."taxi"'
TABLE_IDENTIFIER = "nyc.taxi"
BASELINE_PEAK_RSS_LIMIT_BYTES = 1_500_000_000  # 1.5 GB plan contract
HOST_PEAK_RSS_HARD_LIMIT_BYTES = int(1.9 * 1024 * 1024 * 1024)  # 1.9 GiB hard gate
DOCKER_VM_MEMORY_LIMIT_BYTES = docker_memory.DOCKER_VM_MEMORY_LIMIT_BYTES
STABILITY_LIMIT_PCT = 10.0


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def peak_rss_bytes() -> int:
    import resource

    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports bytes; Linux reports KiB.
    return int(usage) if sys.platform == "darwin" else int(usage) * 1024


def configure_duckdb(connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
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
        "startup_settings": list(qsconfig.DUCKDB_STARTUP_SETTINGS),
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


def canonical_query_sql(case: Any, rendered_sql: str) -> str:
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


def timing_stats(measured_ms: list[float]) -> dict[str, Any]:
    if not measured_ms:
        raise ValueError("at least one timing sample is required")
    median_ms = statistics.median(measured_ms)
    min_ms = min(measured_ms)
    max_ms = max(measured_ms)
    sorted_ms = sorted(measured_ms)

    def percentile(fraction: float) -> float:
        rank = (len(sorted_ms) - 1) * fraction
        low = math.floor(rank)
        high = math.ceil(rank)
        if low == high:
            return sorted_ms[low]
        return sorted_ms[low] + (sorted_ms[high] - sorted_ms[low]) * (rank - low)

    q1_ms = percentile(0.25)
    q3_ms = percentile(0.75)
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
    return {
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
        # Stability gate uses median absolute deviation / median (robust to
        # occasional OS/VM scheduling outliers); IQR, min/max range and max
        # deviation are recorded for transparency.
        "stable_within_10pct": mad_pct <= STABILITY_LIMIT_PCT,
    }


def _explain_analyze(connection: duckdb.DuckDBPyConnection, sql: str) -> dict[str, Any]:
    explain_rows = connection.execute("EXPLAIN ANALYZE " + sql).fetchall()
    plan_text = ""
    for key, value in explain_rows:
        if str(key) == "analyzed_plan":
            plan_text = str(value)
            break
    if not plan_text:
        plan_text = "\n".join(str(value) for _, value in explain_rows)
    return parse_explain_analyze(plan_text)


def _load_state_for_worker(
    cfg: qsconfig.QuickstartConfig, expected_snapshot_id: int | None, query_id: str
) -> tuple[iceberg_state.IcebergTableReader, iceberg_state.SnapshotState]:
    reader = iceberg_state.IcebergTableReader(cfg, TABLE_IDENTIFIER)
    state = reader.load_state()
    if expected_snapshot_id is not None and state.snapshot_id != expected_snapshot_id:
        raise RuntimeError(
            f"{query_id}: table snapshot changed before query worker started: "
            f"expected {expected_snapshot_id}, found {state.snapshot_id}"
        )
    return reader, state


def run_baseline_worker(
    query_id: str,
    cfg: qsconfig.QuickstartConfig,
    expected_snapshot_id: int | None = None,
) -> dict[str, Any]:
    _reader, state = _load_state_for_worker(cfg, expected_snapshot_id, query_id)
    case = queries.get_query_case(query_id).bind(state.schema_field_ids)
    connection = duckdb.connect()
    try:
        settings = configure_duckdb(connection)
        extension_versions = configure_duckdb_extensions(connection)
        configure_credentials_and_attach(connection, cfg)
        snapshot_id = current_snapshot_id(connection)
        if snapshot_id != state.snapshot_id:
            raise RuntimeError(
                f"{query_id}: DuckDB sees snapshot {snapshot_id}, "
                f"expected {state.snapshot_id}"
            )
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

        explain = _explain_analyze(connection, rendered_sql)
        stats = timing_stats(measured_ms)
        peak_bytes = peak_rss_bytes()
        return {
            "mode": "baseline",
            "query_id": query_id,
            "definition": case.to_definition(),
            "rendered_sql": rendered_sql,
            "snapshot_id": state.snapshot_id,
            "table": TABLE_IDENTIFIER,
            "table_uuid": state.table_uuid,
            "row_count": row_count,
            "canonical_digest": digest_a,
            "digest_reproducible": digest_a == digest_b,
            "warmup_ms": round(warmup_ms, 3),
            "warmup_rows": warmup_rows,
            "measured_ms": [round(value, 3) for value in measured_ms],
            **stats,
            "peak_rss_bytes": peak_bytes,
            "peak_rss_mb": round(peak_bytes / (1024 * 1024), 1),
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


def run_lakeindex_worker(
    query_id: str,
    cfg: qsconfig.QuickstartConfig,
    expected_snapshot_id: int | None = None,
) -> dict[str, Any]:
    reader, state = _load_state_for_worker(cfg, expected_snapshot_id, query_id)
    case = queries.get_query_case(query_id).bind(state.schema_field_ids)
    client = lakeindex_client.LakeIndexClient(
        cfg.host.lakeindex_url,
        auth_token=cfg.credentials.lakeindex_lookup_token,
    )
    connection = duckdb.connect()
    try:
        settings = configure_duckdb(connection)
        extension_versions = configure_duckdb_extensions(connection)
        configure_credentials_and_attach(connection, cfg)
        duckdb_snapshot = current_snapshot_id(connection)
        if duckdb_snapshot != state.snapshot_id:
            raise RuntimeError(
                f"{query_id}: DuckDB sees snapshot {duckdb_snapshot}, "
                f"expected {state.snapshot_id}"
            )

        def plan_call() -> tuple[float, assisted.AssistedPlan]:
            started = time.perf_counter()
            plan = assisted.plan_query(
                case,
                state,
                client,
                project_fields=case.projected_field_ids,
                table_identifier=TABLE_IDENTIFIER,
                table_ref=TABLE_REF,
                snapshot_check=reader.current_snapshot_id,
                reload_state=reader.load_state,
            )
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            if plan.snapshot_id != state.snapshot_id:
                raise RuntimeError(
                    f"{query_id}: table snapshot changed during assisted planning: "
                    f"expected {state.snapshot_id}, planned {plan.snapshot_id}"
                )
            return elapsed_ms, plan

        gc_was_enabled = gc.isenabled()
        gc.disable()
        try:
            plan_samples: list[float] = []
            execute_samples: list[float] = []
            total_samples: list[float] = []
            measured_rows: list[int] = []
            warmup_plan_ms, warmup_plan = plan_call()
            warmup_execute_ms, warmup_rows = execute_query(connection, warmup_plan.sql)
            for _ in range(MEASURED_RUNS):
                plan_ms, plan = plan_call()
                if plan.fallback != warmup_plan.fallback or (
                    plan.candidate_files != warmup_plan.candidate_files
                ):
                    raise RuntimeError(
                        f"{query_id}: assisted plan changed during measured runs "
                        f"(fallback={plan.fallback}, reason={plan.fallback_reason})"
                    )
                execute_ms, row_count = execute_query(connection, plan.sql)
                plan_samples.append(plan_ms)
                execute_samples.append(execute_ms)
                total_samples.append(plan_ms + execute_ms)
                measured_rows.append(row_count)
        finally:
            if gc_was_enabled:
                gc.enable()
        if len(set(measured_rows)) != 1 or measured_rows[0] != warmup_rows:
            raise RuntimeError(
                f"{query_id}: assisted row count changed across runs: "
                f"warmup={warmup_rows} measured={measured_rows}"
            )
        row_count = measured_rows[0]

        _, digest_plan = plan_call()
        if digest_plan.fallback != warmup_plan.fallback or (
            digest_plan.candidate_files != warmup_plan.candidate_files
        ):
            raise RuntimeError(
                f"{query_id}: assisted plan changed before digest computation"
            )
        canonical_sql = canonical_query_sql(case, digest_plan.sql)
        digest_rows_a, digest_a = compute_canonical_digest(connection, canonical_sql)
        digest_rows_b, digest_b = compute_canonical_digest(connection, canonical_sql)
        if digest_rows_a != row_count or digest_rows_b != row_count:
            raise RuntimeError(
                f"{query_id}: assisted digest row count mismatch: run={row_count} "
                f"digest={digest_rows_a}/{digest_rows_b}"
            )
        if digest_a != digest_b:
            raise RuntimeError(
                f"{query_id}: assisted digest is not reproducible: "
                f"{digest_a} != {digest_b}"
            )

        explain = _explain_analyze(connection, digest_plan.sql)
        plan_stats = timing_stats(plan_samples)
        execute_stats = timing_stats(execute_samples)
        total_stats = timing_stats(total_samples)
        peak_bytes = peak_rss_bytes()
        return {
            "mode": "lakeindex",
            "query_id": query_id,
            "definition": case.to_definition(),
            "rendered_sql": case.render_sql(TABLE_REF),
            "assisted_sql": digest_plan.sql,
            "snapshot_id": state.snapshot_id,
            "table": TABLE_IDENTIFIER,
            "table_uuid": state.table_uuid,
            "row_count": row_count,
            "canonical_digest": digest_a,
            "digest_reproducible": digest_a == digest_b,
            "warmup": {
                "plan_ms": round(warmup_plan_ms, 3),
                "execute_ms": round(warmup_execute_ms, 3),
                "total_ms": round(warmup_plan_ms + warmup_execute_ms, 3),
                "rows": warmup_rows,
                "fallback": warmup_plan.fallback,
                "candidate_file_count": len(warmup_plan.candidate_files),
            },
            "measured": [
                {
                    "plan_ms": round(plan_ms, 3),
                    "execute_ms": round(execute_ms, 3),
                    "total_ms": round(total_ms, 3),
                }
                for plan_ms, execute_ms, total_ms in zip(
                    plan_samples, execute_samples, total_samples
                )
            ],
            "plan_ms": plan_stats["median_ms"],
            "execute_ms": execute_stats["median_ms"],
            "total_ms": total_stats["median_ms"],
            "plan_stats": plan_stats,
            "execute_stats": execute_stats,
            "total_stats": total_stats,
            "fallback": digest_plan.fallback,
            "fallback_reason": digest_plan.fallback_reason,
            "execution_kind": digest_plan.execution_kind,
            "replanned": digest_plan.replanned,
            "total_files": state.total_files,
            "candidate_file_count": len(digest_plan.candidate_files),
            "candidate_files_ratio": (
                f"{len(digest_plan.candidate_files)}/{state.total_files}"
            ),
            "candidate_files": list(digest_plan.candidate_files),
            "lookup_candidate_files": list(digest_plan.lookup_candidate_files),
            "lookup_candidate_file_count": len(digest_plan.lookup_candidate_files),
            "candidate_estimated_rows": digest_plan.candidate_estimated_rows,
            "predicate_results": [
                result.to_dict() for result in digest_plan.predicate_results
            ],
            "peak_rss_bytes": peak_bytes,
            "peak_rss_mb": round(peak_bytes / (1024 * 1024), 1),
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


def write_text_atomic(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(content, encoding="utf-8")
    os.replace(tmp, path)


def _expected_state(
    cfg: qsconfig.QuickstartConfig,
) -> tuple[iceberg_state.SnapshotState, dict[str, queries.BoundQueryCase]]:
    state = iceberg_state.IcebergTableReader(cfg, TABLE_IDENTIFIER).load_state()
    bound_cases = queries.bind_query_cases(state.schema_field_ids)
    return state, bound_cases


def _run_worker(
    mode: str, query_id: str, expected_snapshot_id: int
) -> dict[str, Any]:
    script = Path(__file__).resolve()
    command = [
        sys.executable,
        str(script),
        "--mode",
        mode,
        "--table",
        TABLE_IDENTIFIER,
        "--worker-query-id",
        query_id,
        "--expected-snapshot-id",
        str(expected_snapshot_id),
    ]
    proc = subprocess.run(
        command,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    if proc.returncode != 0:
        sys.stderr.write(proc.stderr)
        sys.stderr.write(proc.stdout)
        raise SystemExit(
            f"{mode} worker failed for {query_id} (exit {proc.returncode})"
        )
    try:
        return json.loads(proc.stdout)
    except ValueError as exc:
        sys.stderr.write(proc.stdout)
        sys.stderr.write(proc.stderr)
        raise SystemExit(f"{mode} worker for {query_id} produced invalid JSON") from exc


def run_baseline(cfg: qsconfig.QuickstartConfig, out_path: Path) -> int:
    state, bound_cases = _expected_state(cfg)
    results: list[dict[str, Any]] = []
    for case in queries.QUERY_CASES:
        results.append(_run_worker("baseline", case.query_id, state.snapshot_id))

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
        == 1
        and results[0]["snapshot_id"] == state.snapshot_id,
        "baseline_peak_rss_within_1_5_gb": (
            overall_peak_bytes <= BASELINE_PEAK_RSS_LIMIT_BYTES
        ),
    }
    payload: dict[str, Any] = {
        "mode": "baseline",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "table": TABLE_IDENTIFIER,
        "table_ref": TABLE_REF,
        "table_uuid": state.table_uuid,
        "snapshot_id": state.snapshot_id,
        "duckdb_version": results[0]["duckdb_version"],
        "pinned_duckdb_version": PINNED_DUCKDB_VERSION,
        "iceberg_extension_version": results[0]["extension_versions"].get("iceberg"),
        "pinned_iceberg_extension_version": PINNED_ICEBERG_EXTENSION_VERSION,
        "httpfs_extension_version": results[0]["extension_versions"].get("httpfs"),
        "duckdb_settings": results[0]["duckdb_settings"],
        "warmup_runs": WARMUP_RUNS,
        "measured_runs": MEASURED_RUNS,
        "query_order": [case.query_id for case in queries.QUERY_CASES],
        "cache_protocol": (
            "one warm-up run per query on a fresh DuckDB connection per query; "
            "measured runs follow on the same connection; OS page cache warm; "
            "DuckDB external file cache disabled (enable_external_file_cache=false); "
            "Python GC disabled during timing"
        ),
        "query_definitions": [
            bound_cases[case.query_id].to_definition() for case in queries.QUERY_CASES
        ],
        "baseline_peak_rss_bytes": overall_peak_bytes,
        "baseline_peak_rss_mib": round(overall_peak_bytes / (1024 * 1024), 1),
        "peak_rss_mb": round(overall_peak_bytes / (1024 * 1024), 1),
        "baseline_peak_rss_limit_bytes": BASELINE_PEAK_RSS_LIMIT_BYTES,
        "stability_limit_pct": STABILITY_LIMIT_PCT,
        "stability_metric": (
            "median absolute deviation / median <= 10%; IQR/median, min/max "
            "range and max deviation are also recorded per query"
        ),
        "lakeindex_candidate_estimates": (
            "not collected in baseline mode; see --mode lakeindex/both"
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
            f"{result['peak_rss_mb']:>9.1f} "
            f"{result['canonical_digest'][:18]:<19}"
        )
    print(
        f"baseline peak RSS: {payload['baseline_peak_rss_mib']} MiB "
        f"(limit {BASELINE_PEAK_RSS_LIMIT_BYTES} B); gate checks: {gate_checks}"
    )
    print(f"results: {out_path}")
    return 0 if all(gate_checks.values()) else 1


def run_lakeindex(cfg: qsconfig.QuickstartConfig, out_path: Path) -> int:
    state, bound_cases = _expected_state(cfg)
    results: list[dict[str, Any]] = []
    for case in queries.QUERY_CASES:
        results.append(_run_worker("lakeindex", case.query_id, state.snapshot_id))
    overall_peak_bytes = max(result["peak_rss_bytes"] for result in results)
    gate_checks = {
        "all_digests_reproducible": all(
            result["digest_reproducible"] for result in results
        ),
        "all_queries_stable_within_10pct": all(
            result["total_stats"]["stable_within_10pct"] for result in results
        ),
        "same_snapshot_for_all_queries": len(
            {result["snapshot_id"] for result in results}
        )
        == 1
        and results[0]["snapshot_id"] == state.snapshot_id,
        "no_fallbacks": all(not result["fallback"] for result in results),
        "assisted_peak_rss_within_1_5_gb": (
            overall_peak_bytes <= BASELINE_PEAK_RSS_LIMIT_BYTES
        ),
    }
    payload: dict[str, Any] = {
        "mode": "lakeindex",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "table": TABLE_IDENTIFIER,
        "table_ref": TABLE_REF,
        "table_uuid": state.table_uuid,
        "snapshot_id": state.snapshot_id,
        "duckdb_version": results[0]["duckdb_version"],
        "pinned_duckdb_version": PINNED_DUCKDB_VERSION,
        "iceberg_extension_version": results[0]["extension_versions"].get("iceberg"),
        "pinned_iceberg_extension_version": PINNED_ICEBERG_EXTENSION_VERSION,
        "httpfs_extension_version": results[0]["extension_versions"].get("httpfs"),
        "duckdb_settings": results[0]["duckdb_settings"],
        "warmup_runs": WARMUP_RUNS,
        "measured_runs": MEASURED_RUNS,
        "query_order": [case.query_id for case in queries.QUERY_CASES],
        "cache_protocol": (
            "one warm-up run per query on a fresh DuckDB connection per query; "
            "measured runs follow on the same connection; OS page cache warm; "
            "DuckDB external file cache disabled (enable_external_file_cache=false); "
            "Python GC disabled during timing"
        ),
        "query_definitions": [
            bound_cases[case.query_id].to_definition() for case in queries.QUERY_CASES
        ],
        "peak_rss_bytes": overall_peak_bytes,
        "peak_rss_mb": round(overall_peak_bytes / (1024 * 1024), 1),
        "gate_checks": gate_checks,
        "queries": results,
        "python_version": platform.python_version(),
        "platform": platform.platform(),
        "machine": platform.machine(),
    }
    write_json_atomic(out_path, payload)
    print(
        f"{'query':<40} {'rows':>8} {'cand':>6} {'plan ms':>9} {'exec ms':>9} "
        f"{'total ms':>9} {'fallback':>8} {'peak MiB':>9} {'digest':<19}"
    )
    for result in results:
        print(
            f"{result['query_id']:<40} {result['row_count']:>8} "
            f"{result['candidate_files_ratio']:>6} {result['plan_ms']:>9.2f} "
            f"{result['execute_ms']:>9.2f} {result['total_ms']:>9.2f} "
            f"{str(result['fallback']):>8} {result['peak_rss_mb']:>9.1f} "
            f"{result['canonical_digest'][:18]:<19}"
        )
    print(
        f"assisted peak RSS: {payload['peak_rss_mb']} MiB; gate checks: {gate_checks}"
    )
    print(f"results: {out_path}")
    return 0 if all(gate_checks.values()) else 1


def _service_memory_from_sample(
    sample: dict[str, Any],
    container_names: dict[str, str | None],
) -> dict[str, float | None]:
    result: dict[str, float | None] = {}
    containers = sample.get("containers", {})
    for service in docker_memory.EXPECTED_SERVICES:
        name = container_names.get(service)
        info = containers.get(name) if name else None
        result[service] = info.get("mem_usage_mb") if info else None
    return result


def _max_observed_memory(
    queries_payload: list[dict[str, Any]],
) -> dict[str, float | None]:
    peak: dict[str, float | None] = {}
    for service in docker_memory.EXPECTED_SERVICES:
        values = [
            query["docker_mem_peak_mb"].get(service)
            for query in queries_payload
            if query.get("docker_mem_peak_mb", {}).get(service) is not None
        ]
        peak[service] = max(values) if values else None
    return peak


def render_results_markdown(payload: dict[str, Any]) -> str:
    lines: list[str] = []
    add = lines.append
    add("# LakeIndex quickstart paired query results")
    add("")
    add(f"- Generated (UTC): {payload['generated_at_utc']}")
    add(f"- Table: `{payload['table']}` (UUID `{payload['table_uuid']}`)")
    add(f"- Snapshot: `{payload['snapshot_id']}`")
    add(
        f"- DuckDB {payload['duckdb_version']} (pinned {payload['pinned_duckdb_version']}); "
        f"iceberg extension `{payload['iceberg_extension_version']}` "
        f"(pinned `{payload['pinned_iceberg_extension_version']}`); "
        f"httpfs `{payload['httpfs_extension_version']}`"
    )
    add(
        f"- Repetitions: {payload['warmup_runs']} warm-up + "
        f"{payload['measured_runs']} measured runs per query and mode; fresh child "
        "process per query/mode."
    )
    add(f"- Cache protocol: {payload['cache_protocol']}")
    add(
        "- Mode order is deterministic and alternates by query to reduce cache "
        "bias; see `mode_order` in results.json:"
    )
    add("")
    add("```text")
    for item in payload["mode_order"]:
        add(f"{item['query_id']}: {' -> '.join(item['order'])}")
    add("```")
    add("")
    add(
        "Baseline queries run through DuckDB's Iceberg REST catalog attachment. "
        "Assisted queries use LakeIndex protocol v1 candidate files from "
        "`read_parquet([...])` with the full original WHERE clause; candidate "
        "pruning is file-level only, and LakeIndex row ranges are reported in "
        "results.json but are not enforced by DuckDB."
    )
    add("")
    add("## Per-query results")
    add("")
    add(
        "| query | candidate files | candidate rows (est.) | baseline_ms | plan_ms | "
        "execute_ms | total_ms | speedup (total) | speedup (execute) | digest match | "
        "peak_rss_mb | docker_mem_peak_mb (max container) |"
    )
    add("|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|")
    for query in payload["queries"]:
        docker_values = [
            value
            for value in query["docker_mem_peak_mb"].values()
            if value is not None
        ]
        docker_max = max(docker_values) if docker_values else None
        speedup_text = (
            f"{query['speedup']:.3f}" if query["speedup"] is not None else "n/a"
        )
        execute_speedup_text = (
            f"{query['execute_speedup']:.3f}"
            if query["execute_speedup"] is not None
            else "n/a"
        )
        docker_max_text = f"{docker_max:.1f}" if docker_max is not None else "n/a"
        add(
            f"| `{query['query_id']}` | {query['candidate_files']}/{query['total_files']} | "
            f"{query['candidate_rows'] if query['candidate_rows'] is not None else 'n/a'} | "
            f"{query['baseline_ms']:.2f} | {query['plan_ms']:.2f} | "
            f"{query['execute_ms']:.2f} | {query['total_ms']:.2f} | "
            f"{speedup_text} | {execute_speedup_text} | "
            f"{'yes' if query['digest_match'] else 'NO'} | "
            f"{query['peak_rss_mb']:.1f} | {docker_max_text} |"
        )
    add("")
    add(
        "Candidate files are the final file-level intersection of the per-predicate "
        "LakeIndex lookup candidates. A speedup below 1.0 means the LakeIndex path "
        "(planning + execution) was slower. The non-selective control is included "
        "to show lookup overhead and any non-pruning."
    )
    add("")
    add("## DuckDB engine-reported metrics (EXPLAIN ANALYZE)")
    add("")
    add(
        "| query | baseline files | baseline row groups | baseline data read | "
        "assisted files | assisted row groups | assisted data read |"
    )
    add("|---|---:|---:|---:|---:|---:|---:|")
    for query in payload["queries"]:
        base = query["baseline"]["engine_reported"]
        assisted_engine = query["lakeindex"]["engine_reported"]
        add(
            f"| `{query['query_id']}` | {base.get('files_read', 'n/a')} | "
            f"{base.get('row_groups_scanned', 'n/a')}/{base.get('row_groups_total', 'n/a')} | "
            f"{base.get('data_read_text', 'n/a')} | "
            f"{assisted_engine.get('files_read', 'n/a')} | "
            f"{assisted_engine.get('row_groups_scanned', 'n/a')}/"
            f"{assisted_engine.get('row_groups_total', 'n/a')} | "
            f"{assisted_engine.get('data_read_text', 'n/a')} |"
        )
    add("")
    memory = payload["memory_gate"]
    add("## Memory gate")
    add("")
    add(f"- `peak_rss_mb`: **{payload['peak_rss_mb']} MiB** "
        f"({memory['host_peak_rss_bytes']} bytes host peak RSS across query/mode workers)")
    add(
        f"- Host hard limit: 1.9 GiB ({memory['host_hard_limit_bytes']} bytes) -> "
        f"{'PASS' if memory['gate_checks']['host_peak_rss_within_1_9_gib'] else 'FAIL'}"
    )
    add(
        f"- Plan host limit: 1.5 GB ({memory['plan_host_limit_bytes']} bytes) -> "
        f"{'PASS' if memory['gate_checks']['host_peak_rss_within_plan_1_5_gb'] else 'FAIL'}"
    )
    add(
        f"- Docker VM memory (`docker info --format '{{{{.MemTotal}}}}'`): "
        f"{memory['docker_vm_mem_total_bytes']} bytes "
        f"({memory['docker_vm_mem_total_mib']} MiB); 4 GiB limit -> "
        f"{'PASS' if memory['gate_checks']['docker_vm_memory_within_4_gib'] else 'FAIL'}"
    )
    add(
        "- Docker stats snapshots were captured with `docker stats --no-stream` "
        "per query (mid-run) and parsed; raw output is in results.json."
    )
    add("")
    add("`docker_mem_peak_mb` (peak observed per container across query snapshots):")
    add("")
    add("| service | container | peak MiB | cap MiB | within cap |")
    add("|---|---|---:|---:|---|")
    for service in docker_memory.EXPECTED_SERVICES:
        peak_mb = payload["docker_mem_peak_mb"].get(service)
        cap_mb = docker_memory.SERVICE_CAPS_MIB[service]
        container_name = memory.get("container_names", {}).get(service) or "n/a"
        within = (
            peak_mb is not None and peak_mb <= cap_mb
        )
        add(
            f"| {service} | `{container_name}` | "
            f"{peak_mb if peak_mb is not None else 'n/a'} | {cap_mb} | "
            f"{'yes' if within else 'no'} |"
        )
    add("")
    add("Per-query `docker stats --no-stream` mid-run memory usage (MiB):")
    add("")
    add("| query | started (UTC) | object-store | catalog | registry | lakeindex |")
    add("|---|---|---:|---:|---:|---:|")
    for query in payload["queries"]:
        sample = query["docker_stats_mid_run"]
        add(
            f"| `{query['query_id']}` | {sample['started_at_utc']} | "
            f"{sample['service_mem_usage_mb'].get('object-store')} | "
            f"{sample['service_mem_usage_mb'].get('catalog')} | "
            f"{sample['service_mem_usage_mb'].get('registry')} | "
            f"{sample['service_mem_usage_mb'].get('lakeindex')} |"
        )
    add("")
    add("Memory gate checks:")
    add("")
    add("| check | result |")
    add("|---|---|")
    for name, value in memory["gate_checks"].items():
        add(f"| `{name}` | {'PASS' if value else 'FAIL'} |")
    add("")
    add(f"**Memory gate passed: {'YES' if memory['passed'] else 'NO'}**")
    add("")
    add(
        "Container cap verification: expected caps "
        f"{memory['docker_container_caps_mib']} MiB (sum "
        f"{memory['docker_container_cap_sum_mib']} MiB <= 3072 MiB); "
        f"inspected limits matched: "
        f"{'yes' if memory['gate_checks']['container_limits_match_caps'] else 'no'}; "
        f"OOM-killed detected: "
        f"{'yes' if memory['gate_checks']['no_container_oom_killed'] is False else 'no'}."
    )
    add("")
    add("## Gate checks")
    add("")
    add("| check | result |")
    add("|---|---|")
    for name, value in payload["gate_checks"].items():
        add(f"| `{name}` | {'PASS' if value else 'FAIL'} |")
    add("")
    add(
        f"**All gates passed: {'YES' if payload['all_gates_passed'] else 'NO'}**"
    )
    add("")
    add(
        "Correctness stress and fallback checks are recorded separately by "
        "`quickstart/verify_assisted.py`."
    )
    add("")
    return "\n".join(lines)


def run_both(cfg: qsconfig.QuickstartConfig, out_json: Path, out_md: Path) -> int:
    state, bound_cases = _expected_state(cfg)
    vm_bytes = docker_memory.docker_info_memtotal_bytes()
    containers = docker_memory.list_quickstart_containers()
    container_names = {
        service: (containers.get(service) or {}).get("name")
        for service in docker_memory.EXPECTED_SERVICES
    }
    before_inspections = docker_memory.record_container_inspections()
    run_start = datetime.now(timezone.utc)
    run_start_iso = run_start.strftime("%Y-%m-%dT%H:%M:%SZ")

    query_payloads: list[dict[str, Any]] = []
    mode_orders: list[dict[str, Any]] = []
    for index, case in enumerate(queries.QUERY_CASES):
        bound = bound_cases[case.query_id]
        order = (
            ["baseline", "lakeindex"]
            if index % 2 == 0
            else ["lakeindex", "baseline"]
        )
        mode_orders.append({"query_id": case.query_id, "order": order})
        stats_started = datetime.now(timezone.utc)
        stats_proc = docker_memory.start_docker_stats()
        try:
            worker_results: dict[str, dict[str, Any]] = {}
            for mode in order:
                worker_results[mode] = _run_worker(mode, case.query_id, state.snapshot_id)
        finally:
            stats_result = docker_memory.finish_docker_stats(stats_proc)
        stats_finished = datetime.now(timezone.utc)
        baseline = worker_results["baseline"]
        lakeindex = worker_results["lakeindex"]
        if baseline["snapshot_id"] != state.snapshot_id or (
            lakeindex["snapshot_id"] != state.snapshot_id
        ):
            raise SystemExit(
                f"{case.query_id}: worker snapshot mismatch "
                f"(baseline={baseline['snapshot_id']}, lakeindex={lakeindex['snapshot_id']}, "
                f"expected={state.snapshot_id})"
            )
        digest_match = (
            baseline["canonical_digest"] == lakeindex["canonical_digest"]
            and baseline["row_count"] == lakeindex["row_count"]
        )
        memory_sample = _service_memory_from_sample(stats_result, container_names)
        candidate_count = lakeindex["candidate_file_count"]
        baseline_ms = baseline["median_ms"]
        plan_ms = lakeindex["plan_ms"]
        execute_ms = lakeindex["execute_ms"]
        total_ms = lakeindex["total_ms"]
        peak_rss_mb = round(
            max(baseline["peak_rss_bytes"], lakeindex["peak_rss_bytes"])
            / (1024 * 1024),
            1,
        )
        query_payloads.append(
            {
                "query_id": case.query_id,
                "definition": bound.to_definition(),
                "is_control": case.is_control,
                "candidate_files": candidate_count,
                "total_files": state.total_files,
                "candidate_files_ratio": f"{candidate_count}/{state.total_files}",
                "candidate_rows": lakeindex["candidate_estimated_rows"],
                "baseline_ms": baseline_ms,
                "plan_ms": plan_ms,
                "execute_ms": execute_ms,
                "total_ms": total_ms,
                "speedup": round(baseline_ms / total_ms, 4) if total_ms > 0 else None,
                "execute_speedup": (
                    round(baseline_ms / execute_ms, 4) if execute_ms > 0 else None
                ),
                "digest_match": digest_match,
                "peak_rss_mb": peak_rss_mb,
                "baseline_peak_rss_mb": baseline["peak_rss_mb"],
                "lakeindex_peak_rss_mb": lakeindex["peak_rss_mb"],
                "docker_mem_peak_mb": memory_sample,
                "docker_stats_mid_run": {
                    "started_at_utc": stats_started.isoformat(),
                    "finished_at_utc": stats_finished.isoformat(),
                    "returncode": stats_result["returncode"],
                    "raw": stats_result["raw"],
                    "containers": stats_result["containers"],
                    "service_mem_usage_mb": memory_sample,
                },
                "mode_order": order,
                "baseline": baseline,
                "lakeindex": lakeindex,
            }
        )

    run_end = datetime.now(timezone.utc)
    run_end_iso = run_end.strftime("%Y-%m-%dT%H:%M:%SZ")
    after_inspections = docker_memory.record_container_inspections()
    oom_events = docker_memory.docker_oom_events(run_start_iso, run_end_iso)

    docker_mem_peak_mb = _max_observed_memory(query_payloads)
    host_peak_bytes = max(
        max(query["baseline"]["peak_rss_bytes"], query["lakeindex"]["peak_rss_bytes"])
        for query in query_payloads
    )
    host_peak_mb = round(host_peak_bytes / (1024 * 1024), 1)

    oom_killed = False
    restart_increased = False
    for service in docker_memory.EXPECTED_SERVICES:
        before = before_inspections.get(service, {})
        after = after_inspections.get(service, {})
        if before.get("oom_killed") or after.get("oom_killed"):
            oom_killed = True
        if int(after.get("restart_count", 0)) > int(before.get("restart_count", 0)):
            restart_increased = True
    if oom_events.get("events"):
        oom_killed = True

    containers_running = all(
        after_inspections.get(service, {}).get("status") == "running"
        for service in docker_memory.EXPECTED_SERVICES
    )
    containers_present = all(
        after_inspections.get(service, {}).get("status") is not None
        for service in docker_memory.EXPECTED_SERVICES
    )
    limits_match_expected = True
    for service in docker_memory.EXPECTED_SERVICES:
        info = after_inspections.get(service, {})
        expected = docker_memory.SERVICE_CAPS_MIB[service] * 1024 * 1024
        if info.get("memory_limit_bytes") != expected or (
            info.get("memory_swap_limit_bytes") != expected
        ):
            limits_match_expected = False
    total_cap_bytes = sum(
        int(after_inspections.get(service, {}).get("memory_limit_bytes", 0))
        for service in docker_memory.EXPECTED_SERVICES
    )
    container_cap_sum_within_3_gib = (
        0 < total_cap_bytes <= 3 * 1024 * 1024 * 1024
        and docker_memory.SERVICE_CAP_SUM_MIB <= 3072
    )
    observed_values = [
        query["docker_mem_peak_mb"].get(service)
        for query in query_payloads
        for service in docker_memory.EXPECTED_SERVICES
    ]
    all_observed = all(value is not None for value in observed_values)
    containers_within_caps = all_observed and all(
        (
            query["docker_mem_peak_mb"].get(service) is not None
            and query["docker_mem_peak_mb"][service]
            <= docker_memory.SERVICE_CAPS_MIB[service]
        )
        for query in query_payloads
        for service in docker_memory.EXPECTED_SERVICES
    )
    vm_within_4_gib = (
        vm_bytes is not None
        and 0 < vm_bytes <= DOCKER_VM_MEMORY_LIMIT_BYTES
    )
    host_within_hard = host_peak_bytes <= HOST_PEAK_RSS_HARD_LIMIT_BYTES
    host_within_plan = host_peak_bytes <= BASELINE_PEAK_RSS_LIMIT_BYTES

    memory_gate_checks = {
        "host_peak_rss_within_1_9_gib": host_within_hard,
        "host_peak_rss_within_plan_1_5_gb": host_within_plan,
        "docker_vm_memory_within_4_gib": vm_within_4_gib,
        "container_limits_match_caps": limits_match_expected,
        "container_cap_sum_within_3_gib": container_cap_sum_within_3_gib,
        "container_memory_observed_for_all_services": all_observed,
        "container_memory_within_caps": containers_within_caps,
        "no_container_oom_killed": not oom_killed and not restart_increased,
    }
    memory_gate_passed = all(memory_gate_checks.values())

    baseline_peak = [query["baseline"] for query in query_payloads]
    lakeindex_peak = [query["lakeindex"] for query in query_payloads]
    gate_checks = {
        "all_digests_reproducible": all(
            result["digest_reproducible"]
            for result in baseline_peak + lakeindex_peak
        ),
        "all_digests_match_baseline": all(
            query["digest_match"] for query in query_payloads
        ),
        "no_fallbacks": all(
            not query["lakeindex"]["fallback"] for query in query_payloads
        ),
        "baseline_stable_within_10pct": all(
            query["baseline"]["stable_within_10pct"] for query in query_payloads
        ),
        "same_snapshot_for_all_queries": all(
            result["snapshot_id"] == state.snapshot_id
            for result in baseline_peak + lakeindex_peak
        ),
        "containers_running": containers_running and containers_present,
        **memory_gate_checks,
        "memory_gate_passed": memory_gate_passed,
    }
    payload: dict[str, Any] = {
        "mode": "both",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "table": TABLE_IDENTIFIER,
        "table_ref": TABLE_REF,
        "table_uuid": state.table_uuid,
        "snapshot_id": state.snapshot_id,
        "duckdb_version": baseline_peak[0]["duckdb_version"],
        "pinned_duckdb_version": PINNED_DUCKDB_VERSION,
        "iceberg_extension_version": baseline_peak[0]["extension_versions"].get("iceberg"),
        "pinned_iceberg_extension_version": PINNED_ICEBERG_EXTENSION_VERSION,
        "httpfs_extension_version": baseline_peak[0]["extension_versions"].get("httpfs"),
        "duckdb_settings": baseline_peak[0]["duckdb_settings"],
        "warmup_runs": WARMUP_RUNS,
        "measured_runs": MEASURED_RUNS,
        "query_order": [case.query_id for case in queries.QUERY_CASES],
        "mode_order": mode_orders,
        "cache_protocol": (
            "fresh child process per query and mode; one warm-up run followed by "
            "five measured runs on the same DuckDB connection; OS page cache warm; "
            "DuckDB external file cache disabled (enable_external_file_cache=false) "
            "for baseline and assisted; Python GC disabled during timing; the same "
            "four mandatory DuckDB settings on every connection"
        ),
        "query_definitions": [
            bound_cases[case.query_id].to_definition() for case in queries.QUERY_CASES
        ],
        "peak_rss_mb": host_peak_mb,
        "docker_mem_peak_mb": docker_mem_peak_mb,
        "docker_mem_peak_mb_max": (
            max(
                (value for value in docker_mem_peak_mb.values() if value is not None),
                default=None,
            )
        ),
        "memory_gate": {
            "host_peak_rss_bytes": host_peak_bytes,
            "host_peak_rss_mb": host_peak_mb,
            "host_hard_limit_bytes": HOST_PEAK_RSS_HARD_LIMIT_BYTES,
            "host_hard_limit_gib": 1.9,
            "plan_host_limit_bytes": BASELINE_PEAK_RSS_LIMIT_BYTES,
            "docker_vm_mem_total_bytes": vm_bytes,
            "docker_vm_mem_total_mib": docker_memory.bytes_to_mib(vm_bytes),
            "docker_vm_limit_bytes": DOCKER_VM_MEMORY_LIMIT_BYTES,
            "docker_container_caps_mib": docker_memory.SERVICE_CAPS_MIB,
            "docker_container_cap_sum_mib": docker_memory.SERVICE_CAP_SUM_MIB,
            "docker_container_cap_sum_bytes_inspected": total_cap_bytes,
            "container_names": container_names,
            "container_inspections_before": before_inspections,
            "container_inspections_after": after_inspections,
            "oom_events": oom_events,
            "oom_killed_detected": oom_killed or restart_increased,
            "docker_mem_peak_mb": docker_mem_peak_mb,
            "gate_checks": memory_gate_checks,
            "passed": memory_gate_passed,
        },
        "gate_checks": gate_checks,
        "all_gates_passed": all(gate_checks.values()),
        "queries": query_payloads,
        "python_version": platform.python_version(),
        "platform": platform.platform(),
        "machine": platform.machine(),
    }
    write_json_atomic(out_json, payload)
    write_text_atomic(out_md, render_results_markdown(payload))

    print(
        f"{'query':<40} {'cand':>6} {'base ms':>9} {'plan ms':>9} "
        f"{'exec ms':>9} {'total ms':>9} {'speedup':>8} {'match':>6} "
        f"{'peak MiB':>9}"
    )
    for query in query_payloads:
        speedup_text = (
            f"{query['speedup']:.3f}" if query["speedup"] is not None else "n/a"
        )
        print(
            f"{query['query_id']:<40} "
            f"{query['candidate_files']}/{query['total_files']:<4} "
            f"{query['baseline_ms']:>9.2f} {query['plan_ms']:>9.2f} "
            f"{query['execute_ms']:>9.2f} {query['total_ms']:>9.2f} "
            f"{speedup_text:>8} "
            f"{'yes' if query['digest_match'] else 'NO':>6} "
            f"{query['peak_rss_mb']:>9.1f}"
        )
    failed = [name for name, value in gate_checks.items() if not value]
    print(
        f"peak_rss_mb={host_peak_mb} docker_mem_peak_mb={docker_mem_peak_mb} "
        f"memory_gate_passed={memory_gate_passed}"
    )
    if failed:
        print("FAILED gate checks: " + ", ".join(failed))
    else:
        print("all gate checks passed")
    print(f"results: {out_json}")
    print(f"report: {out_md}")
    return 0 if all(gate_checks.values()) else 1


def _configure_table(table_identifier: str) -> None:
    global TABLE_IDENTIFIER, TABLE_REF
    namespace, dot, name = table_identifier.partition(".")
    if not dot or not namespace.strip() or not name.strip() or "." in name:
        raise SystemExit("--table must be namespace.name")

    def quoted(value: str) -> str:
        return '"' + value.replace('"', '""') + '"'

    TABLE_IDENTIFIER = f"{namespace}.{name}"
    TABLE_REF = f"lakeindex.{quoted(namespace)}.{quoted(name)}"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Run the quickstart query cases in baseline, LakeIndex-assisted, or "
            "paired both mode."
        )
    )
    parser.add_argument(
        "--table",
        default="nyc.taxi",
        help="Iceberg table namespace.name (default: nyc.taxi).",
    )
    parser.add_argument(
        "--mode",
        choices=("baseline", "lakeindex", "both"),
        required=True,
    )
    parser.add_argument(
        "--out",
        default=None,
        help=(
            "Results JSON path (baseline default: quickstart/.cache/baseline-results.json; "
            "lakeindex default: quickstart/.cache/lakeindex-results.json; "
            "both default: quickstart/results.json with results.md beside it)."
        ),
    )
    parser.add_argument("--worker-query-id", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--expected-snapshot-id", type=int, default=None, help=argparse.SUPPRESS)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _configure_table(args.table)
    cfg = qsconfig.from_env()
    if args.worker_query_id is not None:
        if args.mode == "baseline":
            result = run_baseline_worker(
                args.worker_query_id, cfg, args.expected_snapshot_id
            )
        elif args.mode == "lakeindex":
            result = run_lakeindex_worker(
                args.worker_query_id, cfg, args.expected_snapshot_id
            )
        else:
            parser.error("--worker-query-id only supports --mode baseline or --mode lakeindex")
            return 2
        print(json.dumps(result, ensure_ascii=False))
        return 0
    if args.mode == "baseline":
        out_path = (
            Path(args.out).resolve()
            if args.out is not None
            else cfg.cache_dir / "baseline-results.json"
        )
        return run_baseline(cfg, out_path)
    if args.mode == "lakeindex":
        out_path = (
            Path(args.out).resolve()
            if args.out is not None
            else cfg.cache_dir / "lakeindex-results.json"
        )
        return run_lakeindex(cfg, out_path)
    out_path = (
        Path(args.out).resolve()
        if args.out is not None
        else cfg.quickstart_dir / "results.json"
    )
    return run_both(cfg, out_path, out_path.with_suffix(".md"))


if __name__ == "__main__":
    raise SystemExit(main())
