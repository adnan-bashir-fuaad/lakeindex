# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Load NYC TLC Yellow Taxi into the quickstart Iceberg table.

Contract (PLAN-quickstart Phase 3): 12 Parquet objects x 500,000 rows =
6,000,000 rows registered in Iceberg with no delete files. The host-side
DuckDB limits are fixed: memory_limit=1.5GB, threads=2,
preserve_insertion_order=false, temp_directory=/tmp/duckdb-quickstart.

Each output file is written by exactly one DuckDB COPY with FIELD_IDS,
WRITE_PAGE_INDEX true, ROW_GROUP_SIZE 100000 and DICTIONARY_SIZE_LIMIT 10000.
DuckDB 2.0.1 only emits a Parquet page index for column chunks spanning more
than one page, so a COPY at ROW_GROUP_SIZE 100000 on this 10-column dataset
has no page index (Phase 0 audit). When that is observed, the file is
re-written from the COPY output with PyArrow streaming batches
(write_page_index=True, PARQUET:field_id, row_group_size=100000) and the
deviation is logged and recorded in the manifest.

``--verify-only`` runs the complete write/register/verify cycle into a
disposable scratch table (``nyc.taxi_verify`` under ``s3://.../nyc/_verify/``)
and removes it afterwards, leaving ``nyc.taxi`` untouched. It is the smoke
test used to measure peak RSS before the full 6M-row load.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import math
import os
import re
import resource
import shutil
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import boto3
import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests
from botocore.config import Config as BotoConfig
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.manifest import DataFileContent, ManifestContent
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.types import DoubleType, IntegerType, LongType, NestedField, TimestampType

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config as qsconfig  # noqa: E402

LOG = logging.getLogger("quickstart.load_data")

LOADER_VERSION = "quickstart-load-data/1.0"
NAMESPACE = "nyc"
TABLE_NAME = "taxi"
VERIFY_TABLE_NAME = "taxi_verify"
VERIFY_PREFIX = "nyc/_verify/"
DATA_RELATIVE_PREFIX = "nyc/taxi/data"
VERIFY_DATA_RELATIVE_PREFIX = "nyc/_verify/taxi/data"

# Only these two prefixes may ever be deleted by --reset.
RESET_PREFIXES = ("nyc/", "_lakeindex/")

DUCKDB_STARTUP_SETTINGS = (
    "SET memory_limit='1.5GB'",
    "SET threads=2",
    "SET preserve_insertion_order=false",
    "SET temp_directory='/tmp/duckdb-quickstart'",
)
DUCKDB_COPY_ROW_GROUP_SIZE = 100000
DUCKDB_COPY_DICTIONARY_SIZE_LIMIT = 10000
DUCKDB_COPY_PAGE_INDEX = True
PYARROW_STREAM_BATCH_SIZE = 100000


@dataclass(frozen=True)
class ColumnSpec:
    field_id: int
    name: str
    duckdb_type: str
    arrow_type: pa.DataType
    iceberg_kind: str


# Stable field IDs 1..10 for the explicit 10-column TLC subset.
COLUMNS: tuple[ColumnSpec, ...] = (
    ColumnSpec(1, "VendorID", "INTEGER", pa.int32(), "int"),
    ColumnSpec(2, "tpep_pickup_datetime", "TIMESTAMP", pa.timestamp("us"), "timestamp"),
    ColumnSpec(3, "tpep_dropoff_datetime", "TIMESTAMP", pa.timestamp("us"), "timestamp"),
    ColumnSpec(4, "passenger_count", "BIGINT", pa.int64(), "long"),
    ColumnSpec(5, "trip_distance", "DOUBLE", pa.float64(), "double"),
    ColumnSpec(6, "PULocationID", "INTEGER", pa.int32(), "int"),
    ColumnSpec(7, "DOLocationID", "INTEGER", pa.int32(), "int"),
    ColumnSpec(8, "payment_type", "BIGINT", pa.int64(), "long"),
    ColumnSpec(9, "fare_amount", "DOUBLE", pa.float64(), "double"),
    ColumnSpec(10, "total_amount", "DOUBLE", pa.float64(), "double"),
)
FIELD_IDS: dict[str, int] = {column.name: column.field_id for column in COLUMNS}
COLUMNS_SQL = ", ".join(f'"{column.name}"' for column in COLUMNS)
CREATE_COLUMNS_SQL = ", ".join(
    f'"{column.name}" {column.duckdb_type}' for column in COLUMNS
)

TS_MIN = "TIMESTAMP '2000-01-01 00:00:00'"
TS_MAX = "TIMESTAMP '2100-01-01 00:00:00'"
NULL_TIMESTAMP_CONDITION = (
    "(tpep_pickup_datetime IS NULL OR tpep_dropoff_datetime IS NULL)"
)
INVALID_TIMESTAMP_CONDITION = (
    "(tpep_pickup_datetime IS NOT NULL AND tpep_dropoff_datetime IS NOT NULL AND ("
    f"tpep_pickup_datetime < {TS_MIN} OR tpep_pickup_datetime >= {TS_MAX} OR "
    f"tpep_dropoff_datetime < {TS_MIN} OR tpep_dropoff_datetime >= {TS_MAX}))"
)
DROPOFF_BEFORE_PICKUP_CONDITION = (
    "(tpep_pickup_datetime IS NOT NULL AND tpep_dropoff_datetime IS NOT NULL AND "
    f"tpep_pickup_datetime >= {TS_MIN} AND tpep_pickup_datetime < {TS_MAX} AND "
    f"tpep_dropoff_datetime >= {TS_MIN} AND tpep_dropoff_datetime < {TS_MAX} AND "
    "tpep_dropoff_datetime < tpep_pickup_datetime)"
)
CLEAN_CONDITION = (
    "(tpep_pickup_datetime IS NOT NULL AND tpep_dropoff_datetime IS NOT NULL AND "
    f"tpep_pickup_datetime >= {TS_MIN} AND tpep_pickup_datetime < {TS_MAX} AND "
    f"tpep_dropoff_datetime >= {TS_MIN} AND tpep_dropoff_datetime < {TS_MAX} AND "
    "tpep_dropoff_datetime >= tpep_pickup_datetime)"
)


@dataclass(frozen=True)
class SourceFile:
    month: str
    url: str
    path: Path
    size_bytes: int
    rows: int
    sha256: str


@dataclass(frozen=True)
class SourceCounts:
    raw_rows: int
    clean_rows: int
    dropped_rows: int
    null_timestamps: int
    invalid_timestamps: int
    dropoff_before_pickup: int


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def configure_duckdb(connection: duckdb.DuckDBPyConnection) -> dict[str, str]:
    """Apply the mandatory memory settings first, before any query."""
    for statement in DUCKDB_STARTUP_SETTINGS:
        connection.execute(statement)
    row = connection.execute(
        "SELECT current_setting('memory_limit'), current_setting('threads'), "
        "current_setting('preserve_insertion_order'), current_setting('temp_directory')"
    ).fetchone()
    return {
        "memory_limit": str(row[0]),
        "threads": str(row[1]),
        "preserve_insertion_order": str(row[2]),
        "temp_directory": str(row[3]),
    }


def configure_duckdb_s3(
    connection: duckdb.DuckDBPyConnection, cfg: qsconfig.QuickstartConfig
) -> None:
    connection.execute("LOAD httpfs")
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


def configure_duckdb_iceberg_oauth(
    connection: duckdb.DuckDBPyConnection, cfg: qsconfig.QuickstartConfig
) -> None:
    oauth_server_uri = f"{cfg.host.catalog_uri.rstrip('/')}/v1/oauth/tokens"
    connection.execute("LOAD iceberg")
    connection.execute(
        "CREATE OR REPLACE SECRET quickstart_polaris ("
        "TYPE iceberg, "
        f"CLIENT_ID {sql_literal(cfg.credentials.polaris_client_id)}, "
        f"CLIENT_SECRET {sql_literal(cfg.credentials.polaris_client_secret)}, "
        f"OAUTH2_SERVER_URI {sql_literal(oauth_server_uri)}, "
        f"OAUTH2_SCOPE {sql_literal(cfg.polaris_scope)}, "
        f"EXTRA_HTTP_HEADERS MAP {{'Polaris-Realm': {sql_literal(cfg.polaris_realm)}}})"
    )


def arrow_schema_with_field_ids() -> pa.Schema:
    return pa.schema(
        [
            pa.field(
                column.name,
                column.arrow_type,
                nullable=True,
                metadata={b"PARQUET:field_id": str(column.field_id).encode()},
            )
            for column in COLUMNS
        ]
    )


def iceberg_schema() -> Schema:
    type_map = {
        "int": IntegerType,
        "long": LongType,
        "double": DoubleType,
        "timestamp": TimestampType,
    }
    return Schema(
        *[
            NestedField(
                field_id=column.field_id,
                name=column.name,
                field_type=type_map[column.iceberg_kind](),
                required=False,
            )
            for column in COLUMNS
        ]
    )


def schema_manifest() -> list[dict[str, Any]]:
    return [
        {
            "field_id": column.field_id,
            "name": column.name,
            "iceberg_type": column.iceberg_kind,
            "nullable": True,
        }
        for column in COLUMNS
    ]


def peak_rss_bytes() -> int:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports bytes; Linux reports KiB.
    return int(usage) if sys.platform == "darwin" else int(usage) * 1024


def validate_parquet_source(path: Path) -> int:
    parquet_file = pq.ParquetFile(path)
    schema = parquet_file.schema_arrow
    for column in COLUMNS:
        if column.name not in schema.names:
            raise RuntimeError(
                f"TLC source {path.name} is missing expected column {column.name}"
            )
        actual = schema.field(column.name).type
        if actual != column.arrow_type:
            raise RuntimeError(
                f"TLC source {path.name} column {column.name} has type {actual}, "
                f"expected {column.arrow_type}"
            )
    rows = parquet_file.metadata.num_rows
    if rows <= 0:
        raise RuntimeError(f"TLC source {path.name} has no rows")
    return rows


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def download_month(
    month: str,
    cache_dir: Path,
    session: requests.Session,
    max_attempts: int = 4,
) -> SourceFile:
    url = qsconfig.TLC_URL_TEMPLATE.format(month=month)
    path = cache_dir / f"yellow_tripdata_{month}.parquet"
    if path.exists():
        try:
            rows = validate_parquet_source(path)
            return SourceFile(
                month=month,
                url=url,
                path=path,
                size_bytes=path.stat().st_size,
                rows=rows,
                sha256=sha256_file(path),
            )
        except Exception as exc:  # corrupt/incomplete cache entry: re-download
            LOG.warning("ignoring unreadable cached %s (%s); re-downloading", path.name, exc)

    cache_dir.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(path.name + ".part")
    last_error: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            LOG.info("downloading %s (attempt %d/%d)", url, attempt, max_attempts)
            with session.get(url, stream=True, timeout=(10, 120)) as response:
                response.raise_for_status()
                expected = int(response.headers.get("Content-Length") or 0)
                digest = hashlib.sha256()
                written = 0
                with tmp_path.open("wb") as handle:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        if not chunk:
                            continue
                        handle.write(chunk)
                        digest.update(chunk)
                        written += len(chunk)
            if written == 0:
                raise RuntimeError("empty response")
            if expected and written != expected:
                raise RuntimeError(f"expected {expected} bytes, got {written}")
            rows = validate_parquet_source(tmp_path)
            os.replace(tmp_path, path)
            LOG.info("cached %s (%d rows, %d bytes)", path.name, rows, written)
            return SourceFile(
                month=month,
                url=url,
                path=path,
                size_bytes=written,
                rows=rows,
                sha256=digest.hexdigest(),
            )
        except Exception as exc:  # retry network, HTTP and validation failures
            last_error = exc
            LOG.warning("download %s attempt %d/%d failed: %s", month, attempt, max_attempts, exc)
            try:
                tmp_path.unlink()
            except FileNotFoundError:
                pass
            if attempt < max_attempts:
                time.sleep(min(2 ** (attempt - 1), 8))
    raise RuntimeError(
        f"failed to download TLC month {month} after {max_attempts} attempts: {last_error}"
    )


def source_counts(
    connection: duckdb.DuckDBPyConnection, sources: list[SourceFile]
) -> dict[str, SourceCounts]:
    files_sql = "[" + ", ".join(sql_literal(str(s.path.resolve())) for s in sources) + "]"
    query = f"""
        SELECT filename,
               count(*) AS raw_rows,
               count(*) FILTER (WHERE {CLEAN_CONDITION}) AS clean_rows,
               count(*) FILTER (WHERE {NULL_TIMESTAMP_CONDITION}) AS null_timestamps,
               count(*) FILTER (WHERE {INVALID_TIMESTAMP_CONDITION}) AS invalid_timestamps,
               count(*) FILTER (WHERE {DROPOFF_BEFORE_PICKUP_CONDITION}) AS dropoff_before_pickup
        FROM read_parquet({files_sql}, filename=true)
        GROUP BY filename
    """
    by_month: dict[str, SourceCounts] = {}
    for row in connection.execute(query).fetchall():
        basename = Path(str(row[0])).name
        match = re.fullmatch(r"yellow_tripdata_(\d{4}-\d{2})\.parquet", basename)
        if not match:
            raise RuntimeError(f"unexpected source filename from DuckDB: {basename}")
        raw_rows = int(row[1])
        clean_rows = int(row[2])
        by_month[match.group(1)] = SourceCounts(
            raw_rows=raw_rows,
            clean_rows=clean_rows,
            dropped_rows=raw_rows - clean_rows,
            null_timestamps=int(row[3]),
            invalid_timestamps=int(row[4]),
            dropoff_before_pickup=int(row[5]),
        )
    missing = [s.month for s in sources if s.month not in by_month]
    if missing:
        raise RuntimeError(f"DuckDB returned no counts for TLC months: {missing}")
    return by_month


def stage_clean_rows(
    connection: duckdb.DuckDBPyConnection,
    sources: list[SourceFile],
    counts: dict[str, SourceCounts],
    rows_to_load: int,
) -> int:
    connection.execute(
        f"CREATE OR REPLACE TABLE clean ({CREATE_COLUMNS_SQL}, __seq BIGINT)"
    )
    offset = 0
    for source in sources:
        if offset >= rows_to_load:
            break
        available = counts[source.month].clean_rows
        take = min(available, rows_to_load - offset)
        if take <= 0:
            continue
        # Process one source file at a time and assign a deterministic local
        # position from file_row_number. Global source order is (month order,
        # file row number); each month is scanned in its source file order.
        connection.execute(
            f"""
            INSERT INTO clean
            SELECT {COLUMNS_SQL}, ? + __local_seq
            FROM (
                SELECT {COLUMNS_SQL},
                       row_number() OVER (ORDER BY file_row_number) - 1 AS __local_seq
                FROM read_parquet({sql_literal(str(source.path.resolve()))}, file_row_number=true)
                WHERE {CLEAN_CONDITION}
            )
            WHERE __local_seq < ?
            """,
            [offset, take],
        )
        offset += take
        LOG.info("staged %s: %d clean rows (source clean=%d)", source.month, take, available)
    if offset < rows_to_load:
        raise RuntimeError(
            f"only {offset} clean rows are available across the selected months; "
            f"{rows_to_load} rows were requested"
        )
    row = connection.execute(
        "SELECT count(*), min(__seq), max(__seq) FROM clean"
    ).fetchone()
    if int(row[0]) != rows_to_load or int(row[1]) != 0 or int(row[2]) != rows_to_load - 1:
        raise RuntimeError(
            f"staged sequence is not contiguous: count={row[0]} min={row[1]} max={row[2]}"
        )
    return offset


def expected_aggregates(connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    row = connection.execute(
        f"""
        SELECT count(*),
               sum(VendorID), sum(passenger_count), sum(payment_type),
               sum(PULocationID), sum(DOLocationID),
               min(tpep_pickup_datetime), max(tpep_pickup_datetime),
               min(tpep_dropoff_datetime), max(tpep_dropoff_datetime),
               min(trip_distance), max(trip_distance),
               min(fare_amount), max(fare_amount),
               min(total_amount), max(total_amount)
        FROM clean
        """
    ).fetchone()
    return {
        "count": int(row[0]),
        "sum_VendorID": int(row[1] or 0),
        "sum_passenger_count": int(row[2] or 0),
        "sum_payment_type": int(row[3] or 0),
        "sum_PULocationID": int(row[4] or 0),
        "sum_DOLocationID": int(row[5] or 0),
        "min_tpep_pickup_datetime": row[6].isoformat() if row[6] else None,
        "max_tpep_pickup_datetime": row[7].isoformat() if row[7] else None,
        "min_tpep_dropoff_datetime": row[8].isoformat() if row[8] else None,
        "max_tpep_dropoff_datetime": row[9].isoformat() if row[9] else None,
        "min_trip_distance": float(row[10]) if row[10] is not None else None,
        "max_trip_distance": float(row[11]) if row[11] is not None else None,
        "min_fare_amount": float(row[12]) if row[12] is not None else None,
        "max_fare_amount": float(row[13]) if row[13] is not None else None,
        "min_total_amount": float(row[14]) if row[14] is not None else None,
        "max_total_amount": float(row[15]) if row[15] is not None else None,
    }


def copy_chunks_to_s3(
    connection: duckdb.DuckDBPyConnection,
    bucket: str,
    data_prefix: str,
    rows_per_file: int,
    total_rows: int,
) -> list[dict[str, Any]]:
    number_of_files = math.ceil(total_rows / rows_per_file)
    field_ids_sql = "{" + ", ".join(
        f"{column.name}: {column.field_id}" for column in COLUMNS
    ) + "}"
    chunks: list[dict[str, Any]] = []
    for index in range(number_of_files):
        start = index * rows_per_file
        end = min(start + rows_per_file, total_rows)
        expected_rows = end - start
        key = f"{data_prefix}part-{index:02d}.parquet"
        s3_uri = f"s3://{bucket}/{key}"
        sql = f"""
            COPY (
                SELECT {COLUMNS_SQL}
                FROM clean
                WHERE __seq >= {start} AND __seq < {end}
                ORDER BY __seq
            ) TO {sql_literal(s3_uri)}
            (FORMAT parquet,
             FIELD_IDS {field_ids_sql},
             WRITE_PAGE_INDEX {'true' if DUCKDB_COPY_PAGE_INDEX else 'false'},
             ROW_GROUP_SIZE {DUCKDB_COPY_ROW_GROUP_SIZE},
             DICTIONARY_SIZE_LIMIT {DUCKDB_COPY_DICTIONARY_SIZE_LIMIT})
        """
        connection.execute(sql)
        LOG.info("COPY %s (%d rows)", s3_uri, expected_rows)
        chunks.append(
            {
                "index": index,
                "key": key,
                "path": s3_uri,
                "rows": expected_rows,
            }
        )
    return chunks


def parse_s3_uri(uri: str) -> tuple[str, str]:
    parsed = urlparse(uri)
    if parsed.scheme != "s3" or not parsed.netloc:
        raise ValueError(f"not an s3:// URI: {uri}")
    return parsed.netloc, parsed.path.lstrip("/")


def s3_client(cfg: qsconfig.QuickstartConfig):
    return boto3.client(
        "s3",
        endpoint_url=cfg.host.s3,
        aws_access_key_id=cfg.credentials.s3_access_key,
        aws_secret_access_key=cfg.credentials.s3_secret_key,
        region_name=cfg.s3_region,
        config=BotoConfig(
            s3={"addressing_style": "path"},
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


def delete_prefix(s3, bucket: str, prefix: str) -> int:
    deleted = 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        contents = page.get("Contents", [])
        if not contents:
            continue
        s3.delete_objects(
            Bucket=bucket,
            Delete={
                "Objects": [{"Key": item["Key"]} for item in contents],
                "Quiet": True,
            },
        )
        deleted += len(contents)
    return deleted


def inspect_parquet(local_path: Path) -> dict[str, Any]:
    parquet_file = pq.ParquetFile(local_path)
    metadata = parquet_file.metadata
    schema = parquet_file.schema_arrow
    field_ids: dict[str, int | None] = {}
    for field in schema:
        raw = field.metadata.get(b"PARQUET:field_id") if field.metadata else None
        try:
            field_ids[field.name] = int(raw) if raw is not None else None
        except (TypeError, ValueError):
            field_ids[field.name] = None
    columns_with_index: list[str] = []
    column_index_chunks = 0
    offset_index_chunks = 0
    page_index_chunks = 0
    names = schema.names
    for column_index in range(metadata.num_columns):
        for row_group_index in range(metadata.num_row_groups):
            column_chunk = metadata.row_group(row_group_index).column(column_index)
            has_column = bool(column_chunk.has_column_index)
            has_offset = bool(column_chunk.has_offset_index)
            if has_column:
                column_index_chunks += 1
            if has_offset:
                offset_index_chunks += 1
            if has_column and has_offset:
                page_index_chunks += 1
                if names[column_index] not in columns_with_index:
                    columns_with_index.append(names[column_index])
    return {
        "rows": int(metadata.num_rows),
        "row_groups": int(metadata.num_row_groups),
        "bytes": int(local_path.stat().st_size),
        "field_ids": field_ids,
        "page_index": {
            "present": page_index_chunks > 0,
            "page_index_chunks": page_index_chunks,
            "column_index_chunks": column_index_chunks,
            "offset_index_chunks": offset_index_chunks,
            "columns_with_index": columns_with_index,
        },
    }


def rewrite_with_pyarrow(
    input_path: Path, output_path: Path, expected_rows: int
) -> None:
    """Stream the DuckDB output through PyArrow to add page indexes."""
    writer_schema = arrow_schema_with_field_ids()
    with pq.ParquetFile(input_path) as parquet_file:
        with pq.ParquetWriter(
            output_path,
            writer_schema,
            write_page_index=True,
            dictionary_pagesize_limit=DUCKDB_COPY_DICTIONARY_SIZE_LIMIT,
            compression="snappy",
            version="1.0",
        ) as writer:
            for batch in parquet_file.iter_batches(batch_size=PYARROW_STREAM_BATCH_SIZE):
                if batch.schema != writer_schema:
                    # DuckDB may mark non-null source columns as required; the
                    # Iceberg schema fields are optional, so align nullability.
                    batch = batch.cast(writer_schema)
                writer.write_batch(batch, row_group_size=DUCKDB_COPY_ROW_GROUP_SIZE)
    info = inspect_parquet(output_path)
    if info["rows"] != expected_rows:
        raise RuntimeError(
            f"PyArrow rewrite row count mismatch: {info['rows']} != {expected_rows}"
        )


def finalize_files(
    chunks: list[dict[str, Any]],
    s3,
    work_dir: Path,
) -> tuple[list[dict[str, Any]], list[str]]:
    deviations: list[str] = []
    files: list[dict[str, Any]] = []
    fallback_count = 0
    for chunk in chunks:
        bucket, key = parse_s3_uri(chunk["path"])
        local_copy = work_dir / f"copy-{chunk['index']:02d}.parquet"
        local_rewrite = work_dir / f"rewrite-{chunk['index']:02d}.parquet"
        try:
            s3.download_file(bucket, key, str(local_copy))
            after_copy = inspect_parquet(local_copy)
            if after_copy["rows"] != chunk["rows"]:
                raise RuntimeError(
                    f"{chunk['path']} row count {after_copy['rows']} != {chunk['rows']}"
                )
            writer_label = "duckdb-copy"
            duckdb_copy_page_index = after_copy["page_index"]["present"]
            final_local = local_copy
            final_info = after_copy
            if not duckdb_copy_page_index:
                LOG.warning(
                    "page index missing after DuckDB COPY for %s; "
                    "rewriting with PyArrow streaming (write_page_index=True)",
                    chunk["path"],
                )
                rewrite_with_pyarrow(local_copy, local_rewrite, chunk["rows"])
                final_info = inspect_parquet(local_rewrite)
                if not final_info["page_index"]["present"]:
                    raise RuntimeError(
                        f"PyArrow rewrite still has no page index: {chunk['path']}"
                    )
                if final_info["field_ids"] != after_copy["field_ids"]:
                    raise RuntimeError(
                        f"PyArrow rewrite changed field IDs: {chunk['path']}"
                    )
                s3.upload_file(str(local_rewrite), bucket, key)
                uploaded = s3.head_object(Bucket=bucket, Key=key)
                if int(uploaded["ContentLength"]) != final_info["bytes"]:
                    raise RuntimeError(
                        f"uploaded size mismatch for {chunk['path']}: "
                        f"{uploaded['ContentLength']} != {final_info['bytes']}"
                    )
                writer_label = "duckdb-copy+pyarrow-stream-rewrite"
                fallback_count += 1
                final_local = local_rewrite
            if final_info["rows"] != chunk["rows"]:
                raise RuntimeError(
                    f"final row count mismatch for {chunk['path']}: "
                    f"{final_info['rows']} != {chunk['rows']}"
                )
            if final_info["field_ids"] != FIELD_IDS:
                raise RuntimeError(
                    f"field IDs mismatch for {chunk['path']}: {final_info['field_ids']}"
                )
            if not final_info["page_index"]["present"]:
                raise RuntimeError(f"page index still missing: {chunk['path']}")
            files.append(
                {
                    "path": chunk["path"],
                    "rows": final_info["rows"],
                    "bytes": final_info["bytes"],
                    "row_groups": final_info["row_groups"],
                    "field_ids": final_info["field_ids"],
                    "page_index": final_info["page_index"],
                    "writer": writer_label,
                    "duckdb_copy_page_index": duckdb_copy_page_index,
                }
            )
        finally:
            for local_path in (local_copy, local_rewrite):
                try:
                    local_path.unlink()
                except FileNotFoundError:
                    pass
    if fallback_count:
        deviations.append(
            "DuckDB 2.0.1 COPY at ROW_GROUP_SIZE 100000 produced no Parquet page index "
            f"for {fallback_count}/{len(chunks)} files (Phase 0 audit); each file was "
            "rewritten from its DuckDB COPY output with PyArrow streaming "
            "(write_page_index=True, PARQUET:field_id, row_group_size=100000)."
        )
    return files, deviations


def create_catalog(cfg: qsconfig.QuickstartConfig) -> RestCatalog:
    return RestCatalog(cfg.polaris_catalog, **cfg.pyiceberg_properties())


def reset_state(catalog: RestCatalog, s3, cfg: qsconfig.QuickstartConfig) -> None:
    for identifier in (f"{NAMESPACE}.{TABLE_NAME}", f"{NAMESPACE}.{VERIFY_TABLE_NAME}"):
        if catalog.table_exists(identifier):
            catalog.drop_table(identifier)
            LOG.info("dropped Iceberg table %s", identifier)
    for prefix in RESET_PREFIXES:
        # RESET_PREFIXES is a closed constant: only nyc/ and _lakeindex/.
        if prefix not in ("nyc/", "_lakeindex/"):
            raise RuntimeError(f"refusing to delete unexpected prefix: {prefix}")
        deleted = delete_prefix(s3, cfg.warehouse_bucket, prefix)
        LOG.info(
            "deleted %d objects under s3://%s/%s",
            deleted,
            cfg.warehouse_bucket,
            prefix,
        )


def verify_iceberg_table(
    table,
    expected_rows_by_path: dict[str, int],
) -> tuple[dict[str, Any], list[Any]]:
    expected_rows = sum(expected_rows_by_path.values())
    table.refresh()
    snapshot = table.current_snapshot()
    if snapshot is None:
        raise RuntimeError("table has no current snapshot after add_files")
    data_files: list[Any] = []
    delete_files: list[Any] = []
    manifests = snapshot.manifests(table.io)
    for manifest in manifests:
        if manifest.content == ManifestContent.DATA:
            for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=True):
                data_file = entry.data_file
                if data_file.content == DataFileContent.DATA:
                    data_files.append(data_file)
                else:
                    delete_files.append(data_file)
        elif manifest.content == ManifestContent.DELETES:
            for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=True):
                delete_files.append(entry.data_file)
    paths = [data_file.file_path for data_file in data_files]
    if len(paths) != len(set(paths)):
        raise RuntimeError("duplicate data-file paths in the current snapshot")
    if set(paths) != set(expected_rows_by_path):
        missing = sorted(set(expected_rows_by_path) - set(paths))
        extra = sorted(set(paths) - set(expected_rows_by_path))
        raise RuntimeError(
            f"snapshot data files do not match written files: missing={missing} extra={extra}"
        )
    if len(paths) != len(expected_rows_by_path):
        raise RuntimeError(
            f"expected {len(expected_rows_by_path)} data files, found {len(paths)}"
        )
    per_file_rows = {
        data_file.file_path: int(data_file.record_count) for data_file in data_files
    }
    for path, expected_file_rows in expected_rows_by_path.items():
        if per_file_rows[path] != expected_file_rows:
            raise RuntimeError(
                f"snapshot row count for {path} is {per_file_rows[path]}, "
                f"expected {expected_file_rows}"
            )
    total_rows = sum(per_file_rows.values())
    if total_rows != expected_rows:
        raise RuntimeError(f"snapshot row count {total_rows} != {expected_rows}")
    if delete_files:
        raise RuntimeError(
            f"current snapshot contains {len(delete_files)} delete file(s); expected 0"
        )
    summary_props = getattr(snapshot.summary, "additional_properties", {}) or {}
    if summary_props.get("total-delete-files") not in (None, "0"):
        raise RuntimeError(
            f"snapshot summary reports delete files: {summary_props.get('total-delete-files')}"
        )
    operation = getattr(snapshot.summary, "operation", None)
    if operation is not None:
        operation = getattr(operation, "value", str(operation))
    return {
        "snapshot_id": int(snapshot.snapshot_id),
        "operation": operation,
        "manifest_count": len(manifests),
        "data_file_count": len(data_files),
        "delete_file_count": len(delete_files),
        "total_rows": total_rows,
        "summary": summary_props,
    }, data_files


def compare_arrow_aggregates(arrow_table: pa.Table, expected: dict[str, Any]) -> None:
    checks: list[tuple[str, Any, Any]] = [
        ("count", expected["count"], arrow_table.num_rows),
        ("sum_VendorID", expected["sum_VendorID"], pc.sum(arrow_table["VendorID"]).as_py() or 0),
        (
            "sum_passenger_count",
            expected["sum_passenger_count"],
            pc.sum(arrow_table["passenger_count"]).as_py() or 0,
        ),
        (
            "sum_payment_type",
            expected["sum_payment_type"],
            pc.sum(arrow_table["payment_type"]).as_py() or 0,
        ),
        (
            "sum_PULocationID",
            expected["sum_PULocationID"],
            pc.sum(arrow_table["PULocationID"]).as_py() or 0,
        ),
        (
            "sum_DOLocationID",
            expected["sum_DOLocationID"],
            pc.sum(arrow_table["DOLocationID"]).as_py() or 0,
        ),
    ]
    for name, expected_value, actual_value in checks:
        if int(actual_value) != int(expected_value):
            raise RuntimeError(
                f"PyIceberg scan aggregate mismatch for {name}: "
                f"{actual_value} != {expected_value}"
            )
    range_columns = (
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "trip_distance",
        "fare_amount",
        "total_amount",
    )
    for column in range_columns:
        mm = pc.min_max(arrow_table[column]).as_py()
        expected_min = expected[f"min_{column}"]
        expected_max = expected[f"max_{column}"]
        actual_min = mm["min"]
        actual_max = mm["max"]
        if isinstance(actual_min, datetime):
            actual_min = actual_min.isoformat()
        if isinstance(actual_max, datetime):
            actual_max = actual_max.isoformat()
        if actual_min != expected_min or actual_max != expected_max:
            raise RuntimeError(
                f"PyIceberg scan range mismatch for {column}: "
                f"({actual_min}, {actual_max}) != ({expected_min}, {expected_max})"
            )


def duckdb_iceberg_count(
    cfg: qsconfig.QuickstartConfig, namespace: str, table_name: str
) -> tuple[int, dict[str, str]]:
    connection = duckdb.connect()
    try:
        settings = configure_duckdb(connection)
        configure_duckdb_s3(connection, cfg)
        configure_duckdb_iceberg_oauth(connection, cfg)
        connection.execute(
            f"ATTACH {sql_literal(cfg.polaris_catalog)} AS qs "
            f"(TYPE iceberg, URI {sql_literal(cfg.host.catalog_uri)}, "
            "AUTHORIZATION_TYPE 'oauth2', SECRET quickstart_polaris, "
            "ACCESS_DELEGATION_MODE 'none')"
        )
        row = connection.execute(
            f'SELECT count(*) FROM qs."{namespace}"."{table_name}"'
        ).fetchone()
        return int(row[0]), settings
    finally:
        connection.close()


def write_manifest(path: Path, manifest: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(manifest, indent=2, sort_keys=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def parse_months(raw: str) -> list[str]:
    months: list[str] = []
    for part in raw.split(","):
        month = part.strip()
        if not month:
            continue
        if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", month):
            raise ValueError(f"invalid month {month!r}; expected YYYY-MM")
        if month not in months:
            months.append(month)
    if not months:
        raise ValueError("--months must contain at least one YYYY-MM month")
    return sorted(months)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Load NYC TLC Yellow Taxi into the quickstart Iceberg table (12 x 500k rows)."
        )
    )
    parser.add_argument(
        "--reset",
        action="store_true",
        help=(
            "Drop the quickstart table and delete only s3://<bucket>/nyc/ and "
            "s3://<bucket>/_lakeindex/ before loading."
        ),
    )
    parser.add_argument("--rows", type=int, default=6_000_000)
    parser.add_argument("--rows-per-file", type=int, default=500_000)
    parser.add_argument(
        "--months",
        default=",".join(qsconfig.DEFAULT_MONTHS),
        help="Comma-separated TLC months YYYY-MM (default: 2024-01,2024-02,2024-03).",
    )
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help=(
            "Run the full write/register/verify cycle in a disposable scratch table "
            "(nyc.taxi_verify) and delete it afterwards; leaves nyc.taxi untouched."
        ),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        stream=sys.stderr,
    )
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.rows <= 0:
        parser.error("--rows must be positive")
    if args.rows_per_file <= 0:
        parser.error("--rows-per-file must be positive")
    try:
        months = parse_months(args.months)
    except ValueError as exc:
        parser.error(str(exc))
    cfg = qsconfig.from_env()
    os.makedirs(cfg.duckdb_temp_dir, exist_ok=True)
    os.makedirs(cfg.tlc_cache_dir, exist_ok=True)

    table_name = VERIFY_TABLE_NAME if args.verify_only else TABLE_NAME
    identifier = f"{NAMESPACE}.{table_name}"
    data_relative_prefix = (
        VERIFY_DATA_RELATIVE_PREFIX if args.verify_only else DATA_RELATIVE_PREFIX
    )
    table_location = (
        f"s3://{cfg.warehouse_bucket}/{data_relative_prefix.rsplit('/data', 1)[0]}"
    )
    manifest_path = cfg.cache_dir / (
        "verify-manifest.json" if args.verify_only else "loader-manifest.json"
    )

    staging_db = cfg.duckdb_temp_dir / f"loader-staging-{os.getpid()}.duckdb"
    work_dir = Path(tempfile.mkdtemp(prefix=f"loader-{os.getpid()}-", dir=cfg.duckdb_temp_dir))
    connection: duckdb.DuckDBPyConnection | None = None
    catalog: RestCatalog | None = None
    started_at = time.time()
    try:
        if staging_db.exists():
            staging_db.unlink()
        connection = duckdb.connect(str(staging_db))
        duckdb_settings = configure_duckdb(connection)
        LOG.info(
            "DuckDB settings: memory_limit=%s threads=%s preserve_insertion_order=%s temp_directory=%s",
            duckdb_settings["memory_limit"],
            duckdb_settings["threads"],
            duckdb_settings["preserve_insertion_order"],
            duckdb_settings["temp_directory"],
        )
        configure_duckdb_s3(connection, cfg)

        session = requests.Session()
        session.headers.update({"User-Agent": f"lakeindex-{LOADER_VERSION}"})
        sources = [download_month(month, cfg.tlc_cache_dir, session) for month in months]
        counts = source_counts(connection, sources)
        raw_rows = sum(c.raw_rows for c in counts.values())
        clean_rows = sum(c.clean_rows for c in counts.values())
        dropped_rows = raw_rows - clean_rows
        LOG.info(
            "sources raw=%d clean=%d dropped=%d (null=%d invalid=%d dropoff<pickup=%d)",
            raw_rows,
            clean_rows,
            dropped_rows,
            sum(c.null_timestamps for c in counts.values()),
            sum(c.invalid_timestamps for c in counts.values()),
            sum(c.dropoff_before_pickup for c in counts.values()),
        )
        final_rows = args.rows
        if clean_rows < final_rows:
            raise RuntimeError(
                f"only {clean_rows} clean rows are available across months {months}; "
                f"{final_rows} rows are required"
            )

        staged_rows = stage_clean_rows(connection, sources, counts, final_rows)
        expected = expected_aggregates(connection)
        LOG.info("staged %d clean rows in source order", staged_rows)

        s3 = s3_client(cfg)
        catalog = create_catalog(cfg)
        if args.reset:
            reset_state(catalog, s3, cfg)

        if args.verify_only:
            # Start each smoke run from a clean scratch prefix.
            delete_prefix(s3, cfg.warehouse_bucket, VERIFY_PREFIX)

        chunks = copy_chunks_to_s3(
            connection,
            cfg.warehouse_bucket,
            data_relative_prefix + "/",
            args.rows_per_file,
            final_rows,
        )
        # Release DuckDB's memory before the PyArrow streaming rewrite and
        # PyIceberg verification phases.
        connection.close()
        connection = None
        for suffix in ("", "-wal"):
            try:
                Path(str(staging_db) + suffix).unlink()
            except FileNotFoundError:
                pass

        files, deviations = finalize_files(chunks, s3, work_dir)
        expected_paths = [chunk["path"] for chunk in chunks]

        if not catalog.namespace_exists(NAMESPACE):
            catalog.create_namespace(NAMESPACE)
        if catalog.table_exists(identifier):
            raise RuntimeError(
                f"Iceberg table {identifier} already exists; re-run with --reset "
                "or use --verify-only"
            )
        table = catalog.create_table(
            identifier=identifier,
            schema=iceberg_schema(),
            location=table_location,
            partition_spec=PartitionSpec(),
        )
        table.add_files(expected_paths)
        snapshot_info, _ = verify_iceberg_table(
            table, {chunk["path"]: chunk["rows"] for chunk in chunks}
        )

        LOG.info("reading %d rows with PyIceberg scan().to_arrow()", final_rows)
        arrow_table = table.scan().to_arrow()
        if arrow_table.num_rows != final_rows:
            raise RuntimeError(
                f"PyIceberg scan returned {arrow_table.num_rows} rows, expected {final_rows}"
            )
        if set(arrow_table.column_names) != set(FIELD_IDS):
            raise RuntimeError(
                f"PyIceberg scan columns {arrow_table.column_names} != {list(FIELD_IDS)}"
            )
        compare_arrow_aggregates(arrow_table, expected)
        del arrow_table

        duckdb_count, duckdb_verify_settings = duckdb_iceberg_count(
            cfg, NAMESPACE, table_name
        )
        if duckdb_count != final_rows:
            raise RuntimeError(
                f"DuckDB-Iceberg count(*) returned {duckdb_count}, expected {final_rows}"
            )
        LOG.info("DuckDB-Iceberg count(*) = %d", duckdb_count)

        table.refresh()
        snapshot_after = table.current_snapshot()
        if snapshot_after is None or int(snapshot_after.snapshot_id) != snapshot_info["snapshot_id"]:
            raise RuntimeError("table snapshot changed during verification")

        scratch_cleaned = False
        if args.verify_only:
            if catalog.table_exists(identifier):
                catalog.drop_table(identifier)
            delete_prefix(s3, cfg.warehouse_bucket, VERIFY_PREFIX)
            scratch_cleaned = True
            LOG.info("removed disposable scratch table %s and %s prefix", identifier, VERIFY_PREFIX)

        elapsed = time.time() - started_at
        peak_bytes = peak_rss_bytes()
        manifest: dict[str, Any] = {
            "loader_version": LOADER_VERSION,
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "mode": "verify-only" if args.verify_only else "load",
            "table": identifier,
            "table_location": table_location,
            "table_uuid": str(table.metadata.table_uuid),
            "snapshot_id": snapshot_info["snapshot_id"],
            "snapshot_operation": snapshot_info["operation"],
            "months": months,
            "sources": [
                {
                    "month": source.month,
                    "url": source.url,
                    "cache_path": str(
                        source.path.relative_to(cfg.repo_root)
                        if source.path.is_relative_to(cfg.repo_root)
                        else source.path
                    ),
                    "bytes": source.size_bytes,
                    "rows": source.rows,
                    "sha256": source.sha256,
                    "raw_rows": counts[source.month].raw_rows,
                    "clean_rows": counts[source.month].clean_rows,
                    "dropped_rows": counts[source.month].dropped_rows,
                    "null_timestamps": counts[source.month].null_timestamps,
                    "invalid_timestamps": counts[source.month].invalid_timestamps,
                    "dropoff_before_pickup": counts[source.month].dropoff_before_pickup,
                }
                for source in sources
            ],
            "source_bytes": sum(source.size_bytes for source in sources),
            "raw_rows": raw_rows,
            "dropped_rows": dropped_rows,
            "cleaning": {
                "null_timestamps": sum(c.null_timestamps for c in counts.values()),
                "invalid_timestamps": sum(c.invalid_timestamps for c in counts.values()),
                "dropoff_before_pickup": sum(
                    c.dropoff_before_pickup for c in counts.values()
                ),
                "clean_rows": clean_rows,
                "rule": (
                    "drop null pickup/dropoff timestamps, timestamps outside "
                    "[2000-01-01, 2100-01-01), and dropoff < pickup; keep source "
                    "order (month order, Parquet file row order)"
                ),
            },
            "final_rows": final_rows,
            "rows_requested": args.rows,
            "rows_per_file": args.rows_per_file,
            "file_count": len(files),
            "schema": schema_manifest(),
            "field_ids": FIELD_IDS,
            "files": files,
            "page_index_present": all(f["page_index"]["present"] for f in files),
            "delete_files": snapshot_info["delete_file_count"],
            "snapshot": snapshot_info,
            "verification": {
                "pyiceberg_scan_rows": final_rows,
                "pyiceberg_scan_aggregates": "matched staging aggregates",
                "duckdb_iceberg_count": duckdb_count,
                "duckdb_iceberg_settings": duckdb_verify_settings,
            },
            "duckdb": {
                "version": duckdb.__version__,
                "startup_settings": list(DUCKDB_STARTUP_SETTINGS),
                "effective_settings": duckdb_settings,
                "copy_options": {
                    "FORMAT": "parquet",
                    "FIELD_IDS": FIELD_IDS,
                    "WRITE_PAGE_INDEX": DUCKDB_COPY_PAGE_INDEX,
                    "ROW_GROUP_SIZE": DUCKDB_COPY_ROW_GROUP_SIZE,
                    "DICTIONARY_SIZE_LIMIT": DUCKDB_COPY_DICTIONARY_SIZE_LIMIT,
                },
            },
            "deviations": deviations,
            "loader_peak_rss_bytes": peak_bytes,
            "loader_peak_rss_mib": round(peak_bytes / (1024 * 1024), 1),
            "elapsed_seconds": round(elapsed, 2),
            "scratch_cleaned": scratch_cleaned,
        }
        write_manifest(manifest_path, manifest)
        LOG.info(
            "OK: %d files, %d rows, snapshot %s, peak RSS %.1f MiB, %.1f s; manifest %s",
            len(files),
            final_rows,
            snapshot_info["snapshot_id"],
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
        if args.verify_only and catalog is not None:
            try:
                if catalog.table_exists(identifier):
                    catalog.drop_table(identifier)
                delete_prefix(s3_client(cfg), cfg.warehouse_bucket, VERIFY_PREFIX)
            except Exception as exc:
                LOG.warning("scratch cleanup failed: %s", exc)


if __name__ == "__main__":
    raise SystemExit(main())
