# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Live correctness stress and fallback verification for the assisted path.

1. For every selective quickstart query, run DuckDB over all 12 Parquet files
   with ``filename=true`` and assert every matching file is present in the
   LakeIndex candidate set (no false negatives).
2. Add 10 deterministic pseudo-random predicates within the observed column
   ranges and assert the same no-false-negative property for each.
3. Fallback test: create a temporary unindexed Iceberg table (metadata-only
   registration of copied Parquet files), plan a query against it, and assert
   the adapter fails closed to the baseline scan and returns the same canonical
   digest as the indexed ``nyc.taxi`` table. The scratch table is always
   removed afterwards.
"""

from __future__ import annotations

import json
import random
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import assisted  # noqa: E402
import config as qsconfig  # noqa: E402
import docker_memory  # noqa: E402
import iceberg_state  # noqa: E402
import lakeindex_client  # noqa: E402
import queries  # noqa: E402
import run_queries  # noqa: E402

STRESS_SEED = 20261222
SYNTHETIC_PREDICATE_COUNT = 10
SCRATCH_NAMESPACE = "qs_verify"
SCRATCH_TABLE = f"{SCRATCH_NAMESPACE}.taxi_unindexed"
SCRATCH_PREFIX = f"{SCRATCH_NAMESPACE}/"
SCRATCH_LOCATION = f"s3://warehouse/{SCRATCH_NAMESPACE}/taxi_unindexed"
SQL_OPS = {"lt": "<", "le": "<=", "gt": ">", "ge": ">=", "eq": "="}


def _s3_client(cfg: qsconfig.QuickstartConfig):
    import boto3
    from botocore.config import Config as BotoConfig

    return boto3.client(
        "s3",
        endpoint_url=cfg.host.s3,
        aws_access_key_id=cfg.credentials.s3_access_key,
        aws_secret_access_key=cfg.credentials.s3_secret_key,
        region_name=cfg.s3_region,
        config=BotoConfig(s3={"addressing_style": "path"}),
    )


def _delete_prefix(s3, bucket: str, prefix: str) -> int:
    deleted = 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        keys = [{"Key": item["Key"]} for item in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": keys})
            deleted += len(keys)
    return deleted


def _psql(cfg: qsconfig.QuickstartConfig, sql: str) -> subprocess.CompletedProcess[str]:
    command = docker_memory.compose_base_command(cfg.repo_root) + [
        "exec",
        "-T",
        "registry",
        "sh",
        "-c",
        'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Atc ' + json.dumps(sql),
    ]
    return subprocess.run(command, capture_output=True, text=True)


def _table_function(paths: list[str], *, filename: bool = False) -> str:
    rendered = ", ".join("'" + path.replace("'", "''") + "'" for path in paths)
    if filename:
        return f"read_parquet([{rendered}], filename=true)"
    return f"read_parquet([{rendered}])"


def _matching_files_sql(case: queries.BoundQueryCase, all_files: list[str]) -> str:
    rendered = case.render_sql(_table_function(all_files, filename=True))
    marker = " FROM "
    if rendered.count(marker) != 1:
        raise RuntimeError(
            f"{case.query_id}: expected a single FROM clause for stress matching SQL"
        )
    suffix = rendered[rendered.index(marker) + 1 :]
    return (
        "SELECT filename, count(*) AS rows "
        + suffix
        + " GROUP BY filename ORDER BY filename"
    )


def _matching_files(
    connection, case: queries.BoundQueryCase, all_files: list[str]
) -> tuple[dict[str, int], int]:
    sql = _matching_files_sql(case, all_files)
    rows = connection.execute(sql).fetchall()
    matching = {str(path): int(count) for path, count in rows}
    return matching, sum(matching.values())


def _sql_literal(literal: queries.TypedLiteral) -> str:
    if literal.type in ("int", "long"):
        return str(int(literal.value))
    if literal.type == "double":
        return repr(float(literal.value))
    if literal.type == "timestamp":
        parsed = datetime.fromisoformat(str(literal.value))
        return "TIMESTAMP '" + parsed.strftime("%Y-%m-%d %H:%M:%S") + "'"
    if literal.type == "date":
        return "DATE '" + str(literal.value) + "'"
    if literal.type == "string":
        return "'" + str(literal.value).replace("'", "''") + "'"
    raise ValueError(f"unsupported literal type {literal.type!r}")


def _synthetic_case(
    query_id: str,
    state: iceberg_state.SnapshotState,
    predicates: list[tuple[str, str, queries.TypedLiteral]],
) -> queries.BoundQueryCase:
    bound_predicates = tuple(
        queries.BoundPredicate(
            field_id=state.schema_field_ids[field_name],
            field_name=field_name,
            op=op,
            literal=literal,
        )
        for field_name, op, literal in predicates
    )
    condition = " AND ".join(
        f"{predicate.field_name} {SQL_OPS[predicate.op]} {_sql_literal(predicate.literal)}"
        for predicate in bound_predicates
    )
    vendor_id = state.schema_field_ids["VendorID"]
    return queries.BoundQueryCase(
        query_id=query_id,
        sql="SELECT VendorID FROM {table} WHERE " + condition,
        projected_columns=("VendorID",),
        projected_field_ids=(vendor_id,),
        predicates=bound_predicates,
        expected_selectivity="deterministic pseudo-random stress predicate",
        is_control=False,
        description="deterministic stress predicate within observed column ranges",
    )


def _observed_ranges(connection, all_files: list[str]) -> dict[str, dict[str, Any]]:
    table_fn = _table_function(all_files)
    row = connection.execute(
        f"SELECT min(PULocationID), max(PULocationID), min(DOLocationID), max(DOLocationID), "
        f"min(VendorID), max(VendorID), min(passenger_count), max(passenger_count), "
        f"min(payment_type), max(payment_type), min(trip_distance), max(trip_distance), "
        f"min(fare_amount), max(fare_amount), min(total_amount), max(total_amount), "
        f"min(tpep_pickup_datetime), max(tpep_pickup_datetime), "
        f"min(tpep_dropoff_datetime), max(tpep_dropoff_datetime) "
        f"FROM {table_fn}"
    ).fetchone()
    names = [
        ("PULocationID", 0, "int"),
        ("DOLocationID", 2, "int"),
        ("VendorID", 4, "int"),
        ("passenger_count", 6, "long"),
        ("payment_type", 8, "long"),
        ("trip_distance", 10, "double"),
        ("fare_amount", 12, "double"),
        ("total_amount", 14, "double"),
        ("tpep_pickup_datetime", 16, "timestamp"),
        ("tpep_dropoff_datetime", 18, "timestamp"),
    ]
    ranges: dict[str, dict[str, Any]] = {}
    for name, index, kind in names:
        ranges[name] = {"min": row[index], "max": row[index + 1], "type": kind}
    return ranges


def _random_predicates(
    ranges: dict[str, dict[str, Any]],
) -> list[tuple[str, list[tuple[str, str, queries.TypedLiteral]]]]:
    rng = random.Random(STRESS_SEED)

    def random_int(name: str) -> int:
        low = int(ranges[name]["min"])
        high = int(ranges[name]["max"])
        return rng.randint(min(low, high), max(low, high))

    def random_double(name: str) -> float:
        low = float(ranges[name]["min"])
        high = float(ranges[name]["max"])
        if low > high:
            low, high = high, low
        if low == high:
            return low
        return round(rng.uniform(low, high), 4)

    def random_timestamp(name: str) -> str:
        low = ranges[name]["min"]
        high = ranges[name]["max"]
        if isinstance(low, str):
            low = datetime.fromisoformat(low)
        if isinstance(high, str):
            high = datetime.fromisoformat(high)
        if low > high:
            low, high = high, low
        span_seconds = int((high - low).total_seconds())
        if span_seconds <= 1:
            return low.replace(microsecond=0).isoformat()
        chosen = low + timedelta(seconds=rng.randint(0, span_seconds))
        return chosen.replace(microsecond=0).isoformat()

    def double_range(name: str) -> list[tuple[str, str, queries.TypedLiteral]]:
        first = random_double(name)
        second = random_double(name)
        low, high = (first, second) if first <= second else (second, first)
        if low == high:
            return [("ge", queries.TypedLiteral("double", low))]
        return [
            ("ge", queries.TypedLiteral("double", low)),
            ("lt", queries.TypedLiteral("double", high)),
        ]

    def timestamp_range(name: str) -> list[tuple[str, str, queries.TypedLiteral]]:
        first = random_timestamp(name)
        second = random_timestamp(name)
        low, high = (first, second) if first <= second else (second, first)
        if low == high:
            return [("ge", queries.TypedLiteral("timestamp", low))]
        return [
            ("ge", queries.TypedLiteral("timestamp", low)),
            ("lt", queries.TypedLiteral("timestamp", high)),
        ]

    def int_range(name: str) -> list[tuple[str, str, queries.TypedLiteral]]:
        first = random_int(name)
        second = random_int(name)
        low, high = (first, second) if first <= second else (second, first)
        if low == high:
            return [("ge", queries.TypedLiteral(ranges[name]["type"], low))]
        return [
            ("ge", queries.TypedLiteral(ranges[name]["type"], low)),
            ("lt", queries.TypedLiteral(ranges[name]["type"], high)),
        ]

    return [
        (
            "stress_01_pu_location_eq",
            [("PULocationID", "eq", queries.TypedLiteral("int", random_int("PULocationID")))],
        ),
        (
            "stress_02_do_location_eq",
            [("DOLocationID", "eq", queries.TypedLiteral("int", random_int("DOLocationID")))],
        ),
        (
            "stress_03_vendor_eq",
            [("VendorID", "eq", queries.TypedLiteral("int", random_int("VendorID")))],
        ),
        (
            "stress_04_trip_distance_range",
            [("trip_distance", op, literal) for op, literal in double_range("trip_distance")],
        ),
        (
            "stress_05_fare_amount_range",
            [("fare_amount", op, literal) for op, literal in double_range("fare_amount")],
        ),
        (
            "stress_06_total_amount_range",
            [("total_amount", op, literal) for op, literal in double_range("total_amount")],
        ),
        (
            "stress_07_pickup_time_range",
            [
                ("tpep_pickup_datetime", op, literal)
                for op, literal in timestamp_range("tpep_pickup_datetime")
            ],
        ),
        (
            "stress_08_dropoff_time_range",
            [
                ("tpep_dropoff_datetime", op, literal)
                for op, literal in timestamp_range("tpep_dropoff_datetime")
            ],
        ),
        (
            "stress_09_passenger_count_range",
            [
                ("passenger_count", op, literal)
                for op, literal in int_range("passenger_count")
            ],
        ),
        (
            "stress_10_payment_type_eq",
            [("payment_type", "eq", queries.TypedLiteral("long", random_int("payment_type")))],
        ),
    ][:SYNTHETIC_PREDICATE_COUNT]


def _raw_candidate_intersection(
    plan: assisted.AssistedPlan,
) -> set[str] | None:
    if not plan.predicate_results:
        return None
    if any(result.status != "ok" for result in plan.predicate_results):
        return None
    sets = [set(result.candidate_files) for result in plan.predicate_results]
    return set.intersection(*sets) if sets else None


def _evaluate_case(
    case: queries.BoundQueryCase,
    state: iceberg_state.SnapshotState,
    client: lakeindex_client.LakeIndexClient,
    connection,
    all_files: list[str],
) -> dict[str, Any]:
    plan = assisted.plan_query(
        case,
        state,
        client,
        project_fields=case.projected_field_ids,
        table_identifier="nyc.taxi",
        table_ref=run_queries.TABLE_REF,
        snapshot_check=None,
    )
    raw_candidates = _raw_candidate_intersection(plan)
    matching, matching_rows = _matching_files(connection, case, all_files)
    matching_paths = set(matching)
    if raw_candidates is not None:
        missing_raw = sorted(matching_paths - raw_candidates)
    else:
        missing_raw = []
    missing_executed = sorted(matching_paths - set(plan.candidate_files))
    lookup_complete = raw_candidates is not None
    no_false_negative = not missing_raw and not missing_executed
    return {
        "query_id": case.query_id,
        "lookup_complete": lookup_complete,
        "fallback": plan.fallback,
        "fallback_reason": plan.fallback_reason,
        "predicate_count": len(case.predicates),
        "predicate_fields": [predicate.field_name for predicate in case.predicates],
        "predicate_ops": [predicate.op for predicate in case.predicates],
        "predicate_literal_types": [
            predicate.literal.type for predicate in case.predicates
        ],
        "candidate_files": (
            sorted(raw_candidates) if raw_candidates is not None else None
        ),
        "executed_candidate_files": sorted(plan.candidate_files),
        "candidate_file_count": len(raw_candidates) if raw_candidates is not None else None,
        "matching_files": sorted(matching_paths),
        "matching_file_count": len(matching_paths),
        "matching_rows": matching_rows,
        "missing_from_candidates": missing_raw + missing_executed,
        "no_false_negative": no_false_negative,
        "row_ranges_reported_not_enforced": True,
    }


def _create_unindexed_scratch_table(
    cfg: qsconfig.QuickstartConfig,
    catalog,
    source_state: iceberg_state.SnapshotState,
) -> str:
    from pyiceberg.partitioning import PartitionSpec

    source_schema = catalog.load_table("nyc.taxi").schema()
    if catalog.table_exists(SCRATCH_TABLE):
        raise RuntimeError(f"scratch table {SCRATCH_TABLE} already exists")
    if not catalog.namespace_exists(SCRATCH_NAMESPACE):
        catalog.create_namespace(SCRATCH_NAMESPACE)
    s3 = _s3_client(cfg)
    scratch_paths: list[str] = []
    for data_file in source_state.data_files:
        prefix = f"s3://{cfg.warehouse_bucket}/"
        if not data_file.path.startswith(prefix):
            raise RuntimeError("unexpected source data path")
        key = data_file.path[len(prefix) :]
        destination = f"{SCRATCH_NAMESPACE}/taxi_unindexed/data/{key.rsplit('/', 1)[-1]}"
        s3.copy_object(
            Bucket=cfg.warehouse_bucket,
            CopySource={"Bucket": cfg.warehouse_bucket, "Key": key},
            Key=destination,
        )
        scratch_paths.append(f"s3://{cfg.warehouse_bucket}/{destination}")
    table = catalog.create_table(
        identifier=SCRATCH_TABLE,
        schema=source_schema,
        location=SCRATCH_LOCATION,
        partition_spec=PartitionSpec(),
    )
    table.add_files(sorted(scratch_paths))
    table.refresh()
    return str(table.metadata.table_uuid)


def _cleanup_scratch(cfg: qsconfig.QuickstartConfig, catalog, scratch_uuid: str | None) -> dict[str, Any]:
    cleanup: dict[str, Any] = {}
    try:
        if catalog.table_exists(SCRATCH_TABLE):
            catalog.drop_table(SCRATCH_TABLE)
            cleanup["dropped_table"] = True
        if catalog.namespace_exists(SCRATCH_NAMESPACE):
            catalog.drop_namespace(SCRATCH_NAMESPACE)
            cleanup["dropped_namespace"] = True
    except Exception as exc:
        cleanup["drop_error"] = f"{type(exc).__name__}: {exc}"
    try:
        s3 = _s3_client(cfg)
        cleanup["deleted_scratch_objects"] = _delete_prefix(
            s3, cfg.warehouse_bucket, SCRATCH_PREFIX
        )
        if scratch_uuid:
            cleanup["deleted_sidecar_objects"] = _delete_prefix(
                s3, cfg.warehouse_bucket, f"_lakeindex/indices/{scratch_uuid}/"
            )
            _psql(
                cfg,
                "delete from lookup_probe_events where table_uuid = '" + scratch_uuid + "'",
            )
            _psql(
                cfg,
                "delete from index_artifacts where table_uuid = '" + scratch_uuid + "'",
            )
            _psql(
                cfg,
                "delete from index_ingest_state where table_uuid = '" + scratch_uuid + "'",
            )
            cleanup["registry_rows_remaining"] = _psql(
                cfg,
                "select (select count(*) from index_artifacts where table_uuid = '"
                + scratch_uuid
                + "') + (select count(*) from index_ingest_state where table_uuid = '"
                + scratch_uuid
                + "') + (select count(*) from lookup_probe_events where table_uuid = '"
                + scratch_uuid
                + "')",
            ).stdout.strip()
    except Exception as exc:
        cleanup["delete_error"] = f"{type(exc).__name__}: {exc}"
    return cleanup


def run_verification(cfg: qsconfig.QuickstartConfig, out_path: Path) -> int:
    import duckdb

    reader = iceberg_state.IcebergTableReader(cfg)
    state = reader.load_state()
    bound_cases = queries.bind_query_cases(state.schema_field_ids)
    client = lakeindex_client.LakeIndexClient(
        cfg.host.lakeindex_url,
        auth_token=cfg.credentials.lakeindex_lookup_token,
    )
    all_files = [data_file.path for data_file in state.data_files]
    connection = duckdb.connect()
    fallback_catalog = None
    scratch_uuid: str | None = None
    cleanup: dict[str, Any] = {}
    try:
        run_queries.configure_duckdb(connection)
        run_queries.configure_duckdb_extensions(connection)
        run_queries.configure_credentials_and_attach(connection, cfg)

        selective_checks = []
        for case in queries.QUERY_CASES:
            if case.is_control:
                continue
            selective_checks.append(
                _evaluate_case(
                    bound_cases[case.query_id],
                    state,
                    client,
                    connection,
                    all_files,
                )
            )

        ranges = _observed_ranges(connection, all_files)
        synthetic_checks = []
        for query_id, predicate_specs in _random_predicates(ranges):
            synthetic = _synthetic_case(query_id, state, predicate_specs)
            result = _evaluate_case(synthetic, state, client, connection, all_files)
            result["observed_ranges_used"] = {
                field_name: {
                    "type": ranges[field_name]["type"],
                    "min": str(ranges[field_name]["min"]),
                    "max": str(ranges[field_name]["max"]),
                }
                for field_name, _, _ in predicate_specs
            }
            synthetic_checks.append(result)

        # Fallback test against a temporary unindexed table holding copied files.
        fallback_result: dict[str, Any] = {"status": "not_run"}
        try:
            from pyiceberg.catalog.rest import RestCatalog

            fallback_catalog = RestCatalog(cfg.polaris_catalog, **cfg.pyiceberg_properties())
            scratch_uuid = _create_unindexed_scratch_table(cfg, fallback_catalog, state)
            scratch_reader = iceberg_state.IcebergTableReader(cfg, SCRATCH_TABLE)
            scratch_state = scratch_reader.load_state()
            scratch_bound = queries.QUERY_CASES_BY_ID["q3_pickup_hour_window"].bind(
                scratch_state.schema_field_ids
            )
            scratch_ref = 'lakeindex."qs_verify"."taxi_unindexed"'
            plan = assisted.plan_query(
                scratch_bound,
                scratch_state,
                client,
                project_fields=scratch_bound.projected_field_ids,
                table_identifier=SCRATCH_TABLE,
                table_ref=scratch_ref,
                snapshot_check=None,
            )
            fallback_expected = (
                plan.fallback
                and plan.fallback_reason == "incomplete_coverage"
                and len(plan.candidate_files) == scratch_state.total_files
                and plan.execution_kind == "iceberg_baseline_fallback"
            )
            source_bound = bound_cases["q3_pickup_hour_window"]
            reference_sql = source_bound.render_sql(run_queries.TABLE_REF)
            reference_canonical = run_queries.canonical_query_sql(
                source_bound, reference_sql
            )
            reference_rows, reference_digest = run_queries.compute_canonical_digest(
                connection, reference_canonical
            )
            fallback_canonical = run_queries.canonical_query_sql(
                scratch_bound, plan.sql
            )
            fallback_rows, fallback_digest = run_queries.compute_canonical_digest(
                connection, fallback_canonical
            )
            predicate_summary = [
                {
                    "field_name": result.field_name,
                    "op": result.op,
                    "status": result.status,
                    "fallback_reason": result.fallback_reason,
                    "coverage": result.coverage,
                }
                for result in plan.predicate_results
            ]
            fallback_result = {
                "status": "passed" if (
                    fallback_expected
                    and fallback_rows == reference_rows
                    and fallback_digest == reference_digest
                ) else "failed",
                "scratch_table": SCRATCH_TABLE,
                "scratch_table_uuid": scratch_uuid,
                "scratch_total_files": scratch_state.total_files,
                "plan_fallback": plan.fallback,
                "fallback_reason": plan.fallback_reason,
                "execution_kind": plan.execution_kind,
                "candidate_file_count": len(plan.candidate_files),
                "candidate_files_all": len(plan.candidate_files)
                == scratch_state.total_files,
                "predicate_results": predicate_summary,
                "reference_rows": reference_rows,
                "fallback_rows": fallback_rows,
                "reference_digest": reference_digest,
                "fallback_digest": fallback_digest,
                "digest_matches_reference": fallback_digest == reference_digest,
                "rows_match_reference": fallback_rows == reference_rows,
                "expected_fallback": fallback_expected,
            }
        except Exception as exc:
            fallback_result = {
                "status": "failed",
                "error": f"{type(exc).__name__}: {exc}",
                "scratch_table_uuid": scratch_uuid,
            }
    finally:
        connection.close()
        if fallback_catalog is not None:
            cleanup = _cleanup_scratch(cfg, fallback_catalog, scratch_uuid)

    all_selective_safe = all(item["no_false_negative"] for item in selective_checks)
    all_synthetic_safe = all(item["no_false_negative"] for item in synthetic_checks)
    all_lookups_complete = all(
        item["lookup_complete"] for item in selective_checks + synthetic_checks
    )
    fallback_passed = fallback_result.get("status") == "passed"
    cleanup_ok = (
        not cleanup.get("drop_error")
        and not cleanup.get("delete_error")
        and cleanup.get("registry_rows_remaining") in (None, "0")
        and cleanup.get("deleted_scratch_objects", 0) >= 0
    )
    gate_checks = {
        "selective_queries_no_false_negatives": all_selective_safe,
        "synthetic_predicates_no_false_negatives": all_synthetic_safe,
        "all_predicate_lookups_complete": all_lookups_complete,
        "fallback_test_passed": fallback_passed,
        "scratch_cleanup_ok": cleanup_ok,
    }
    payload = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "table": "nyc.taxi",
        "table_uuid": state.table_uuid,
        "snapshot_id": state.snapshot_id,
        "total_files": state.total_files,
        "stress_seed": STRESS_SEED,
        "synthetic_predicate_count": len(synthetic_checks),
        "method": (
            "DuckDB read_parquet(all_files, filename=true) with each query/predicate "
            "WHERE clause; every matching file must be in the validated LakeIndex "
            "candidate set. Row ranges are reported but not enforced."
        ),
        "selective_queries": selective_checks,
        "synthetic_predicates": synthetic_checks,
        "fallback_test": fallback_result,
        "scratch_cleanup": cleanup,
        "gate_checks": gate_checks,
        "all_checks_passed": all(gate_checks.values()),
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_name(out_path.name + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    tmp.replace(out_path)

    print(f"{'query':<42} {'cand':>6} {'matching':>8} {'rows':>9} {'ok':>4}")
    for item in selective_checks:
        print(
            f"{item['query_id']:<42} {item['candidate_file_count']:>6} "
            f"{item['matching_file_count']:>8} {item['matching_rows']:>9} "
            f"{'yes' if item['no_false_negative'] else 'NO':>4}"
        )
    for item in synthetic_checks:
        print(
            f"{item['query_id']:<42} {item['candidate_file_count']:>6} "
            f"{item['matching_file_count']:>8} {item['matching_rows']:>9} "
            f"{'yes' if item['no_false_negative'] else 'NO':>4}"
        )
    print(f"fallback test: {fallback_result.get('status')}")
    print(f"cleanup: {cleanup}")
    print(f"gate checks: {gate_checks}")
    print(f"verification results: {out_path}")
    return 0 if all(gate_checks.values()) else 1


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        description="Run live correctness stress and fallback verification."
    )
    parser.add_argument(
        "--out",
        default=None,
        help="Verification JSON path (default: quickstart/.cache/adapter-verification.json).",
    )
    args = parser.parse_args(argv)
    cfg = qsconfig.from_env()
    out_path = (
        Path(args.out).resolve()
        if args.out is not None
        else cfg.cache_dir / "adapter-verification.json"
    )
    return run_verification(cfg, out_path)


if __name__ == "__main__":
    raise SystemExit(main())
