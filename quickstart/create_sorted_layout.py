# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Create the optional sorted-by-pickup-time quickstart layout.

Reads the natural ``nyc.taxi`` table, globally sorts all rows by
``tpep_pickup_datetime`` (with all columns as a deterministic tie-breaker),
writes 12 new 500,000-row Parquet files with page indexes and Iceberg field
IDs into ``s3://warehouse/nyc/taxi_sorted/data/``, and registers them as the
separate unpartitioned Iceberg table ``nyc.taxi_sorted``. The natural
``nyc.taxi`` table is never modified.

The script uses the mandatory quickstart DuckDB memory settings
(``memory_limit='1.5GB'``, ``threads=2``, spill to
``/tmp/duckdb-quickstart``) and records its own peak RSS in
``quickstart/.cache/sorted-layout-manifest.json``.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import resource
import shutil
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config as qsconfig  # noqa: E402
import load_data  # noqa: E402

LOG = logging.getLogger("quickstart.create_sorted_layout")

SOURCE_IDENTIFIER = load_data.NAMESPACE + "." + load_data.TABLE_NAME
TARGET_TABLE_NAME = "taxi_sorted"
TARGET_IDENTIFIER = load_data.NAMESPACE + "." + TARGET_TABLE_NAME
TABLE_PREFIX = "nyc/taxi_sorted/"
DATA_RELATIVE_PREFIX = "nyc/taxi_sorted/data"
TABLE_LOCATION = "s3://warehouse/nyc/taxi_sorted"
SORT_COLUMNS: tuple[str, ...] = (
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "fare_amount",
    "total_amount",
    "VendorID",
    "passenger_count",
    "PULocationID",
    "DOLocationID",
    "payment_type",
)
SORT_ORDER_SQL = ", ".join(SORT_COLUMNS)
EXPECTED_ROWS = 6_000_000


def peak_rss_bytes() -> int:
    raw = int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    return raw if sys.platform == "darwin" else raw * 1024


def attach_iceberg(connection, cfg: qsconfig.QuickstartConfig) -> None:
    connection.execute(
        f"ATTACH {load_data.sql_literal(cfg.polaris_catalog)} AS lakeindex "
        f"(TYPE iceberg, URI {load_data.sql_literal(cfg.host.catalog_uri)}, "
        "AUTHORIZATION_TYPE 'oauth2', SECRET quickstart_polaris, "
        "ACCESS_DELEGATION_MODE 'none')"
    )


def verify_source_row_count(connection, expected_rows: int) -> None:
    row = connection.execute(
        f'SELECT count(*) FROM lakeindex."{load_data.NAMESPACE}"."{load_data.TABLE_NAME}"'
    ).fetchone()
    if int(row[0]) != expected_rows:
        raise RuntimeError(
            f"source {SOURCE_IDENTIFIER} has {row[0]} rows, expected {expected_rows}"
        )


def create_sorted_staging(
    connection, staging_db: Path, expected_rows: int
) -> float:
    started = time.perf_counter()
    connection.execute(
        f"""
        CREATE TABLE sorted_taxi AS
        SELECT row_number() OVER (ORDER BY {SORT_ORDER_SQL}) - 1 AS _ord,
               {load_data.COLUMNS_SQL}
        FROM lakeindex."{load_data.NAMESPACE}"."{load_data.TABLE_NAME}"
        """
    )
    row = connection.execute(
        "SELECT count(*), min(_ord), max(_ord) FROM sorted_taxi"
    ).fetchone()
    if int(row[0]) != expected_rows or int(row[1]) != 0 or int(row[2]) != expected_rows - 1:
        raise RuntimeError(f"sorted staging table failed validation: {row}")
    LOG.info("sorted staging table %s with %d rows", staging_db, expected_rows)
    return time.perf_counter() - started


def copy_sorted_chunks_to_s3(
    connection,
    bucket: str,
    rows_per_file: int,
    total_rows: int,
) -> list[dict[str, Any]]:
    number_of_files = math.ceil(total_rows / rows_per_file)
    field_ids_sql = "{" + ", ".join(
        f"{column.name}: {column.field_id}" for column in load_data.COLUMNS
    ) + "}"
    chunks: list[dict[str, Any]] = []
    for index in range(number_of_files):
        start = index * rows_per_file
        end = min(start + rows_per_file, total_rows)
        expected_rows = end - start
        key = f"{DATA_RELATIVE_PREFIX}/part-{index:02d}.parquet"
        s3_uri = f"s3://{bucket}/{key}"
        sql = f"""
            COPY (
                SELECT {load_data.COLUMNS_SQL}
                FROM sorted_taxi
                WHERE _ord >= {start} AND _ord < {end}
                ORDER BY _ord
            ) TO {load_data.sql_literal(s3_uri)}
            (FORMAT parquet,
             FIELD_IDS {field_ids_sql},
             WRITE_PAGE_INDEX {'true' if load_data.DUCKDB_COPY_PAGE_INDEX else 'false'},
             ROW_GROUP_SIZE {load_data.DUCKDB_COPY_ROW_GROUP_SIZE},
             DICTIONARY_SIZE_LIMIT {load_data.DUCKDB_COPY_DICTIONARY_SIZE_LIMIT})
        """
        connection.execute(sql)
        LOG.info("COPY %s (%d rows, sorted)", s3_uri, expected_rows)
        chunks.append(
            {"index": index, "key": key, "path": s3_uri, "rows": expected_rows}
        )
    return chunks


def per_file_pickup_ranges(
    cfg: qsconfig.QuickstartConfig, paths: list[str]
) -> list[dict[str, Any]]:
    import duckdb

    connection = duckdb.connect()
    try:
        settings = load_data.configure_duckdb(connection)
        load_data.configure_duckdb_s3(connection, cfg)
        quoted_paths = ", ".join(load_data.sql_literal(path) for path in paths)
        rows = connection.execute(
            f"""
            SELECT filename, count(*) AS rows,
                   min(tpep_pickup_datetime) AS min_pickup,
                   max(tpep_pickup_datetime) AS max_pickup
            FROM read_parquet([{quoted_paths}], filename=true)
            GROUP BY filename
            ORDER BY filename
            """
        ).fetchall()
    finally:
        connection.close()
    ranges: list[dict[str, Any]] = []
    by_basename = {path.rsplit("/", 1)[-1]: path for path in paths}
    for filename, rows, min_pickup, max_pickup in rows:
        basename = str(filename).rsplit("/", 1)[-1]
        ranges.append(
            {
                "path": by_basename.get(basename, str(filename)),
                "rows": int(rows),
                "min_pickup": min_pickup.isoformat() if min_pickup else None,
                "max_pickup": max_pickup.isoformat() if max_pickup else None,
            }
        )
    if len(ranges) != len(paths):
        raise RuntimeError(
            f"expected {len(paths)} per-file ranges, got {len(ranges)}"
        )
    for index in range(1, len(ranges)):
        previous = ranges[index - 1]
        current = ranges[index]
        if previous["max_pickup"] is None or current["min_pickup"] is None:
            continue
        if str(previous["max_pickup"]) > str(current["min_pickup"]):
            raise RuntimeError(
                "sorted files overlap: "
                f"{previous['path']} max {previous['max_pickup']} > "
                f"{current['path']} min {current['min_pickup']}"
            )
    return ranges


def aggregate_signature(
    cfg: qsconfig.QuickstartConfig, table_identifier: str
) -> dict[str, Any]:
    import duckdb

    connection = duckdb.connect()
    try:
        load_data.configure_duckdb(connection)
        load_data.configure_duckdb_s3(connection, cfg)
        load_data.configure_duckdb_iceberg_oauth(connection, cfg)
        connection.execute(
            f"ATTACH {load_data.sql_literal(cfg.polaris_catalog)} AS qs "
            f"(TYPE iceberg, URI {load_data.sql_literal(cfg.host.catalog_uri)}, "
            "AUTHORIZATION_TYPE 'oauth2', SECRET quickstart_polaris, "
            "ACCESS_DELEGATION_MODE 'none')"
        )
        namespace, _, name = table_identifier.partition(".")
        row = connection.execute(
            f"""
            SELECT count(*),
                   coalesce(sum(VendorID), 0), coalesce(sum(passenger_count), 0),
                   coalesce(sum(payment_type), 0),
                   coalesce(sum(PULocationID), 0), coalesce(sum(DOLocationID), 0),
                   coalesce(sum(trip_distance), 0), coalesce(sum(fare_amount), 0),
                   coalesce(sum(total_amount), 0),
                   min(tpep_pickup_datetime), max(tpep_pickup_datetime)
            FROM qs."{namespace}"."{name}"
            """
        ).fetchone()
    finally:
        connection.close()
    return {
        "rows": int(row[0]),
        "sum_VendorID": int(row[1]),
        "sum_passenger_count": float(row[2]),
        "sum_payment_type": int(row[3]),
        "sum_PULocationID": int(row[4]),
        "sum_DOLocationID": int(row[5]),
        "sum_trip_distance": round(float(row[6]), 6),
        "sum_fare_amount": round(float(row[7]), 6),
        "sum_total_amount": round(float(row[8]), 6),
        "min_pickup": row[9].isoformat() if row[9] else None,
        "max_pickup": row[10].isoformat() if row[10] else None,
    }


def signatures_match(left: dict[str, Any], right: dict[str, Any]) -> bool:
    if set(left) != set(right):
        return False
    for key, left_value in left.items():
        right_value = right[key]
        if isinstance(left_value, float) or isinstance(right_value, float):
            # Floating-point sums depend on row order; compare within a tight tolerance.
            if left_value is None or right_value is None:
                if left_value != right_value:
                    return False
            elif abs(float(left_value) - float(right_value)) > 1e-3:
                return False
        elif left_value != right_value:
            return False
    return True


def write_manifest(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def create_sorted_layout(
    cfg: qsconfig.QuickstartConfig,
    *,
    replace: bool,
    rows_per_file: int,
    manifest_path: Path,
) -> int:
    import duckdb
    from pyiceberg.partitioning import PartitionSpec

    started_at = time.perf_counter()
    os.makedirs(cfg.duckdb_temp_dir, exist_ok=True)
    s3 = load_data.s3_client(cfg)
    catalog = load_data.create_catalog(cfg)
    if catalog.table_exists(TARGET_IDENTIFIER):
        if not replace:
            raise SystemExit(
                f"Iceberg table {TARGET_IDENTIFIER} already exists; re-run with --replace "
                "or use a fresh quickstart state"
            )
        catalog.drop_table(TARGET_IDENTIFIER)
        LOG.info("dropped existing table %s", TARGET_IDENTIFIER)
    if replace:
        # Fixed safe prefix only; never an arbitrary caller-supplied prefix.
        if TABLE_PREFIX != "nyc/taxi_sorted/":
            raise RuntimeError(f"refusing to delete unexpected prefix: {TABLE_PREFIX}")
        load_data.delete_prefix(s3, cfg.warehouse_bucket, TABLE_PREFIX)

    staging_db = cfg.duckdb_temp_dir / f"sorted-staging-{os.getpid()}.duckdb"
    for suffix in ("", "-wal"):
        try:
            Path(str(staging_db) + suffix).unlink()
        except FileNotFoundError:
            pass
    work_dir = Path(tempfile.mkdtemp(prefix=f"sorted-{os.getpid()}-", dir=cfg.duckdb_temp_dir))
    connection = None
    try:
        connection = duckdb.connect(str(staging_db))
        duckdb_settings = load_data.configure_duckdb(connection)
        load_data.configure_duckdb_s3(connection, cfg)
        load_data.configure_duckdb_iceberg_oauth(connection, cfg)
        attach_iceberg(connection, cfg)
        verify_source_row_count(connection, EXPECTED_ROWS)
        sort_seconds = create_sorted_staging(connection, staging_db, EXPECTED_ROWS)
        chunks = copy_sorted_chunks_to_s3(
            connection, cfg.warehouse_bucket, rows_per_file, EXPECTED_ROWS
        )
        connection.close()
        connection = None
        for suffix in ("", "-wal"):
            try:
                Path(str(staging_db) + suffix).unlink()
            except FileNotFoundError:
                pass

        files, deviations = load_data.finalize_files(chunks, s3, work_dir)
        paths = [chunk["path"] for chunk in chunks]
        ranges = per_file_pickup_ranges(cfg, paths)

        if not catalog.namespace_exists(load_data.NAMESPACE):
            catalog.create_namespace(load_data.NAMESPACE)
        table = catalog.create_table(
            identifier=TARGET_IDENTIFIER,
            schema=load_data.iceberg_schema(),
            location=TABLE_LOCATION,
            partition_spec=PartitionSpec(),
        )
        table.add_files(paths)
        snapshot_info, _ = load_data.verify_iceberg_table(
            table, {chunk["path"]: chunk["rows"] for chunk in chunks}
        )
        duckdb_count, _ = load_data.duckdb_iceberg_count(
            cfg, load_data.NAMESPACE, TARGET_TABLE_NAME
        )
        if duckdb_count != EXPECTED_ROWS:
            raise RuntimeError(
                f"DuckDB-Iceberg count(*) on {TARGET_IDENTIFIER} = {duckdb_count}, "
                f"expected {EXPECTED_ROWS}"
            )
        natural_signature = aggregate_signature(cfg, SOURCE_IDENTIFIER)
        sorted_signature = aggregate_signature(cfg, TARGET_IDENTIFIER)
        if not signatures_match(natural_signature, sorted_signature):
            raise RuntimeError(
                f"aggregate signature mismatch between {SOURCE_IDENTIFIER} and "
                f"{TARGET_IDENTIFIER}: {natural_signature} != {sorted_signature}"
            )
        elapsed = round(time.perf_counter() - started_at, 2)
        peak_bytes = peak_rss_bytes()
        manifest = {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "source_table": SOURCE_IDENTIFIER,
            "table": TARGET_IDENTIFIER,
            "table_location": TABLE_LOCATION,
            "table_uuid": str(table.metadata.table_uuid),
            "snapshot_id": snapshot_info["snapshot_id"],
            "snapshot_operation": snapshot_info["operation"],
            "sort_columns": list(SORT_COLUMNS),
            "row_count": EXPECTED_ROWS,
            "rows_per_file": rows_per_file,
            "file_count": len(files),
            "files": files,
            "per_file_pickup_ranges": ranges,
            "aggregate_signature": sorted_signature,
            "aggregate_signature_matches_source": True,
            "delete_file_count": snapshot_info["delete_file_count"],
            "duckdb_settings": duckdb_settings,
            "deviations": deviations,
            "sort_seconds": round(sort_seconds, 3),
            "elapsed_seconds": elapsed,
            "peak_rss_bytes": peak_bytes,
            "peak_rss_mib": round(peak_bytes / (1024 * 1024), 1),
        }
        write_manifest(manifest_path, manifest)
        LOG.info(
            "OK: %s snapshot %s, %d files x %d rows, peak RSS %.1f MiB, %.1f s; manifest %s",
            TARGET_IDENTIFIER,
            snapshot_info["snapshot_id"],
            len(files),
            rows_per_file,
            peak_bytes / (1024 * 1024),
            elapsed,
            manifest_path,
        )
        return 0
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass
        for suffix in ("", "-wal"):
            try:
                Path(str(staging_db) + suffix).unlink()
            except FileNotFoundError:
                pass
        shutil.rmtree(work_dir, ignore_errors=True)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Create the optional nyc.taxi_sorted Iceberg table sorted by pickup time "
            "(natural nyc.taxi is left untouched)."
        )
    )
    parser.add_argument(
        "--replace",
        action="store_true",
        help="Replace an existing nyc.taxi_sorted table and its data prefix.",
    )
    parser.add_argument("--rows-per-file", type=int, default=500_000)
    parser.add_argument(
        "--manifest",
        default=None,
        help="Manifest path (default: quickstart/.cache/sorted-layout-manifest.json).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        stream=sys.stderr,
    )
    args = build_parser().parse_args(argv)
    if args.rows_per_file <= 0:
        raise SystemExit("--rows-per-file must be positive")
    cfg = qsconfig.from_env()
    manifest_path = (
        Path(args.manifest).resolve()
        if args.manifest
        else cfg.cache_dir / "sorted-layout-manifest.json"
    )
    return create_sorted_layout(
        cfg,
        replace=args.replace,
        rows_per_file=args.rows_per_file,
        manifest_path=manifest_path,
    )


if __name__ == "__main__":
    raise SystemExit(main())
