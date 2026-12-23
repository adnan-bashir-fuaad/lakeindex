# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""User-facing quickstart API for LakeIndex, PyIceberg and DuckDB.

Open a Python REPL with the quickstart directory on ``PYTHONPATH``::

    PYTHONPATH=quickstart quickstart/.venv/bin/python
    >>> from lakeindex import connect
    >>> session = connect()
    >>> session.catalog.list_namespaces()
    [('nyc',)]
    >>> session.compare("q3_pickup_hour_window")["baseline_engine"]["data_read_text"]

``connect()`` reuses the quickstart's existing modules: configuration from
``.env``, PyIceberg against Apache Polaris for the catalog and Iceberg table
state, the protocol v1 LakeIndex client, and the DuckDB baseline/assisted
runners. The table and snapshot state are loaded lazily on first use.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import duckdb

_QUICKSTART_DIR = Path(__file__).resolve().parent.parent
if str(_QUICKSTART_DIR) not in sys.path:
    sys.path.insert(0, str(_QUICKSTART_DIR))

import assisted  # noqa: E402
import config as qsconfig  # noqa: E402
import iceberg_state  # noqa: E402
import lakeindex_client  # noqa: E402
import queries  # noqa: E402
import run_queries  # noqa: E402

__all__ = ["LakeIndexSession", "connect", "summarize_compare"]


def _table_ref(table_identifier: str) -> str:
    namespace, dot, name = table_identifier.partition(".")
    if not dot or not namespace.strip() or not name.strip() or "." in name:
        raise ValueError("table must be namespace.name")

    def quoted(value: str) -> str:
        return '"' + value.replace('"', '""') + '"'

    return f"lakeindex.{quoted(namespace)}.{quoted(name)}"


class LakeIndexSession:
    """A connected quickstart session for one Iceberg table."""

    def __init__(
        self,
        cfg: qsconfig.QuickstartConfig,
        table_identifier: str,
        catalog: Any,
        client: lakeindex_client.LakeIndexClient,
    ) -> None:
        self.cfg = cfg
        self.table_identifier = table_identifier
        self.catalog = catalog
        self.client = client
        self._table: Any | None = None
        self._reader: iceberg_state.IcebergTableReader | None = None
        self._state: iceberg_state.SnapshotState | None = None

    @property
    def table_ref(self) -> str:
        return _table_ref(self.table_identifier)

    @property
    def table(self) -> Any:
        """The PyIceberg table, loaded on first access."""
        if self._table is None:
            self._table = self.catalog.load_table(self.table_identifier)
        return self._table

    @property
    def reader(self) -> iceberg_state.IcebergTableReader:
        if self._reader is None:
            self._reader = iceberg_state.IcebergTableReader(
                self.cfg, self.table_identifier
            )
        return self._reader

    @property
    def state(self) -> iceberg_state.SnapshotState:
        """The authoritative Iceberg snapshot state, loaded on first access."""
        if self._state is None:
            self._state = self.reader.load_state()
        return self._state

    def status(self) -> dict[str, Any]:
        """Return the LakeIndex service status payload."""
        return self.client.status()

    def query_ids(self) -> tuple[str, ...]:
        """Return the five quickstart query IDs."""
        return tuple(case.query_id for case in queries.QUERY_CASES)

    def _bound(self, query_id: str) -> queries.BoundQueryCase:
        try:
            case = queries.get_query_case(query_id)
        except KeyError as exc:
            raise ValueError(f"unknown query_id {query_id!r}") from exc
        return case.bind(self.state.schema_field_ids)

    def plan(self, query_id: str) -> assisted.AssistedPlan:
        """Plan one query with LakeIndex lookups and snapshot re-validation."""
        bound = self._bound(query_id)
        return assisted.plan_query(
            bound,
            self.state,
            self.client,
            project_fields=bound.projected_field_ids,
            table_identifier=self.table_identifier,
            table_ref=self.table_ref,
            snapshot_check=self.reader.current_snapshot_id,
            reload_state=self.reader.load_state,
        )

    def baseline_sql(self, query_id: str) -> str:
        """Return the baseline SQL against the Iceberg table."""
        return self._bound(query_id).render_sql(self.table_ref)

    def duckdb(self):
        """Return a DuckDB connection configured and attached to Iceberg."""
        run_queries.configure_table(self.table_identifier)
        connection = duckdb.connect()
        run_queries.configure_duckdb(connection)
        run_queries.configure_duckdb_extensions(connection)
        run_queries.configure_credentials_and_attach(connection, self.cfg)
        return connection

    def compare(self, query_id: str) -> dict[str, Any]:
        """Run baseline and LakeIndex-assisted DuckDB queries; return a compact comparison."""
        self._bound(query_id)
        run_queries.configure_table(self.table_identifier)
        baseline = run_queries.run_baseline_worker(
            query_id, self.cfg, self.state.snapshot_id
        )
        lakeindex = run_queries.run_lakeindex_worker(
            query_id, self.cfg, self.state.snapshot_id
        )
        return summarize_compare(query_id, baseline, lakeindex)


def summarize_compare(
    query_id: str, baseline: dict[str, Any], lakeindex: dict[str, Any]
) -> dict[str, Any]:
    """Shape the two worker payloads into the compact API comparison dict."""
    baseline_ms = float(baseline["median_ms"])
    plan_ms = float(lakeindex["plan_ms"])
    execute_ms = float(lakeindex["execute_ms"])
    total_ms = float(lakeindex["total_ms"])
    digest_match = (
        baseline.get("canonical_digest") == lakeindex.get("canonical_digest")
        and baseline.get("row_count") == lakeindex.get("row_count")
    )
    baseline_engine = _engine_reported(baseline)
    assisted_engine = _engine_reported(lakeindex)
    return {
        "query_id": query_id,
        "rows": baseline.get("row_count"),
        "candidate_files": lakeindex.get("candidate_file_count"),
        "total_files": lakeindex.get("total_files"),
        "digest_match": digest_match,
        "fallback": lakeindex.get("fallback"),
        "baseline_ms": round(baseline_ms, 3),
        "plan_ms": round(plan_ms, 3),
        "execute_ms": round(execute_ms, 3),
        "total_ms": round(total_ms, 3),
        "speedup": round(baseline_ms / total_ms, 4) if total_ms > 0 else None,
        "execute_speedup": round(baseline_ms / execute_ms, 4) if execute_ms > 0 else None,
        "baseline_data_read": baseline_engine.get("data_read_text"),
        "assisted_data_read": assisted_engine.get("data_read_text"),
        "baseline_engine": baseline_engine,
        "assisted_engine": assisted_engine,
    }


def _engine_reported(worker: dict[str, Any]) -> dict[str, Any]:
    """Return the DuckDB EXPLAIN ANALYZE engine-reported metrics for a worker."""
    engine = worker.get("engine_reported")
    return dict(engine) if isinstance(engine, dict) else {}


def connect(
    table: str = "nyc.taxi", repo_root: Path | None = None
) -> LakeIndexSession:
    """Connect the quickstart API to the running local LakeIndex stack."""
    cfg = qsconfig.from_env(repo_root)
    from pyiceberg.catalog import load_catalog

    catalog = load_catalog("quickstart", **cfg.pyiceberg_properties())
    client = lakeindex_client.LakeIndexClient(
        cfg.host.lakeindex_url,
        auth_token=cfg.credentials.lakeindex_lookup_token,
    )
    return LakeIndexSession(
        cfg=cfg,
        table_identifier=table,
        catalog=catalog,
        client=client,
    )
