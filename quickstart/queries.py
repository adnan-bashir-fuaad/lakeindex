# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Typed query definitions for the quickstart baseline and LakeIndex adapter.

Each case authors its SQL and its LakeIndex predicate together so the two
representations cannot drift. SQL uses ``{table}`` for the table reference;
the baseline runner renders it with the fully qualified Iceberg table name and
the assisted path renders the same SQL with ``read_parquet([...])``. No SQL
parser is used.

Predicates reference columns by name only. Field IDs are resolved at runtime
from the Iceberg table schema (never hardcoded) by ``QueryCase.bind``.

Constants were chosen after inspecting the 12 Parquet files' statistics
(2026-12-22):
- ``PULocationID = 132`` matches 273,353 rows (4.56%); every file spans 1..265,
  so file-level min/max cannot prune any file (bloom/metadata tiers may help).
- ``trip_distance >= 10 AND trip_distance < 11`` matches 70,150 rows (1.17%);
  every file spans 0..huge, so file min/max cannot prune (page indexes may).
- One-hour pickup window 2024-01-22 12:00-13:00 matches 4,809 rows (0.08%).
  File-level min/max prune 8 of 12 files (only part-03 and part-05 contain
  matches); DuckDB's EXPLAIN ANALYZE scans the conservative 4-file candidate
  set part-03/05/06/07 because files 06/07 carry outlier old timestamps.
- ``pickup window AND trip_distance in [5, 10)`` matches 354 rows (0.0059%).
- ``trip_distance >= 0`` matches all 6,000,000 rows (non-selective control).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

ALL_COLUMNS: tuple[str, ...] = (
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "total_amount",
)
ALL_COLUMNS_SQL = ", ".join(ALL_COLUMNS)


class QueryDefinitionError(ValueError):
    """Raised when a query case cannot be bound to the Iceberg schema."""


@dataclass(frozen=True)
class TypedLiteral:
    """A LakeIndex protocol literal type/value authored alongside SQL.

    ``timestamp`` values are ISO-8601 strings here and are converted to epoch
    microseconds when serialized into a protocol request (see
    ``lakeindex_client``); dates, decimals and other types are converted there
    as well.
    """

    type: str
    value: int | float | str

    def to_json(self) -> dict[str, Any]:
        return {"type": self.type, "value": self.value}


@dataclass(frozen=True)
class Predicate:
    """One comparison leaf referencing its Iceberg column by name."""

    field_name: str
    op: str  # lt, le, gt, ge, eq
    literal: TypedLiteral

    def bind(self, field_ids_by_name: Mapping[str, int]) -> "BoundPredicate":
        if self.field_name not in field_ids_by_name:
            raise QueryDefinitionError(
                f"column {self.field_name!r} is not present in the Iceberg schema"
            )
        return BoundPredicate(
            field_id=int(field_ids_by_name[self.field_name]),
            field_name=self.field_name,
            op=self.op,
            literal=self.literal,
        )

    def to_definition(self, field_ids_by_name: Mapping[str, int]) -> dict[str, Any]:
        return self.bind(field_ids_by_name).to_definition()


@dataclass(frozen=True)
class BoundPredicate:
    """A predicate with its field ID resolved from the Iceberg schema."""

    field_id: int
    field_name: str
    op: str
    literal: TypedLiteral

    def to_json(self) -> dict[str, Any]:
        return {
            "fieldId": self.field_id,
            "op": self.op,
            "literal": self.literal.to_json(),
        }

    def to_definition(self) -> dict[str, Any]:
        return {
            "field_id": self.field_id,
            "field_name": self.field_name,
            "op": self.op,
            "literal": self.literal.to_json(),
        }


@dataclass(frozen=True)
class BoundQueryCase:
    """A query case bound to the current Iceberg schema's field IDs."""

    query_id: str
    sql: str
    projected_columns: tuple[str, ...]
    projected_field_ids: tuple[int, ...]
    predicates: tuple[BoundPredicate, ...]
    expected_selectivity: str
    is_control: bool = False
    description: str = ""

    @property
    def predicate_field_ids(self) -> tuple[int, ...]:
        return tuple(predicate.field_id for predicate in self.predicates)

    @property
    def operators(self) -> tuple[str, ...]:
        return tuple(predicate.op for predicate in self.predicates)

    @property
    def literals(self) -> tuple[TypedLiteral, ...]:
        return tuple(predicate.literal for predicate in self.predicates)

    @property
    def is_conjunction(self) -> bool:
        return len(self.predicates) > 1

    def render_sql(self, table_ref: str) -> str:
        return self.sql.format(table=table_ref)

    def to_definition(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "sql": self.sql,
            "projected_columns": list(self.projected_columns),
            "projected_field_ids": list(self.projected_field_ids),
            "predicate_field_ids": list(self.predicate_field_ids),
            "operators": list(self.operators),
            "literals": [literal.to_json() for literal in self.literals],
            "predicates": [predicate.to_definition() for predicate in self.predicates],
            "expected_selectivity": self.expected_selectivity,
            "is_control": self.is_control,
            "is_conjunction": self.is_conjunction,
            "description": self.description,
        }


@dataclass(frozen=True)
class QueryCase:
    """A query definition shared by the baseline runner and the LakeIndex adapter."""

    query_id: str
    sql: str  # template with {table} for the FROM target
    projected_columns: tuple[str, ...]
    predicates: tuple[Predicate, ...]
    expected_selectivity: str
    is_control: bool = False
    description: str = ""

    @property
    def predicate_field_names(self) -> tuple[str, ...]:
        return tuple(predicate.field_name for predicate in self.predicates)

    @property
    def operators(self) -> tuple[str, ...]:
        return tuple(predicate.op for predicate in self.predicates)

    @property
    def literals(self) -> tuple[TypedLiteral, ...]:
        return tuple(predicate.literal for predicate in self.predicates)

    @property
    def is_conjunction(self) -> bool:
        return len(self.predicates) > 1

    def bind(self, field_ids_by_name: Mapping[str, int]) -> BoundQueryCase:
        """Resolve every predicate and projected column against the Iceberg schema."""
        required = set(self.projected_columns) | {
            predicate.field_name for predicate in self.predicates
        }
        missing = sorted(required - set(field_ids_by_name))
        if missing:
            raise QueryDefinitionError(
                "query columns are not present in the Iceberg schema: " + ", ".join(missing)
            )
        return BoundQueryCase(
            query_id=self.query_id,
            sql=self.sql,
            projected_columns=self.projected_columns,
            projected_field_ids=tuple(
                int(field_ids_by_name[column]) for column in self.projected_columns
            ),
            predicates=tuple(
                predicate.bind(field_ids_by_name) for predicate in self.predicates
            ),
            expected_selectivity=self.expected_selectivity,
            is_control=self.is_control,
            description=self.description,
        )

    def to_definition(self, field_ids_by_name: Mapping[str, int]) -> dict[str, Any]:
        return self.bind(field_ids_by_name).to_definition()

    def render_sql(self, table_ref: str) -> str:
        return self.sql.format(table=table_ref)


QUERY_CASES: tuple[QueryCase, ...] = (
    QueryCase(
        query_id="q1_pu_location_eq",
        sql=(
            "SELECT VendorID, tpep_pickup_datetime, PULocationID, fare_amount, trip_distance "
            "FROM {table} "
            "WHERE PULocationID = 132"
        ),
        projected_columns=(
            "VendorID",
            "tpep_pickup_datetime",
            "PULocationID",
            "fare_amount",
            "trip_distance",
        ),
        predicates=(
            Predicate(
                field_name="PULocationID",
                op="eq",
                literal=TypedLiteral("int", 132),
            ),
        ),
        expected_selectivity=(
            "PULocationID = 132 (JFK) matches 273,353/6,000,000 rows (4.56%); "
            "all 12 files span 1..265, so file-level min/max cannot prune a file."
        ),
        is_control=False,
        description="Equality on a location column.",
    ),
    QueryCase(
        query_id="q2_trip_distance_range",
        sql=(
            "SELECT VendorID, tpep_pickup_datetime, trip_distance, fare_amount, total_amount "
            "FROM {table} "
            "WHERE trip_distance >= 10 AND trip_distance < 11"
        ),
        projected_columns=(
            "VendorID",
            "tpep_pickup_datetime",
            "trip_distance",
            "fare_amount",
            "total_amount",
        ),
        predicates=(
            Predicate(
                field_name="trip_distance",
                op="ge",
                literal=TypedLiteral("double", 10.0),
            ),
            Predicate(
                field_name="trip_distance",
                op="lt",
                literal=TypedLiteral("double", 11.0),
            ),
        ),
        expected_selectivity=(
            "trip_distance in [10, 11) matches 70,150/6,000,000 rows (1.17%); "
            "all files span 0..large, so file-level min/max cannot prune a file."
        ),
        is_control=False,
        description="Numeric range on trip_distance.",
    ),
    QueryCase(
        query_id="q3_pickup_hour_window",
        sql=(
            f"SELECT {ALL_COLUMNS_SQL} "
            "FROM {table} "
            "WHERE tpep_pickup_datetime >= TIMESTAMP '2024-01-22 12:00:00' "
            "AND tpep_pickup_datetime < TIMESTAMP '2024-01-22 13:00:00'"
        ),
        projected_columns=ALL_COLUMNS,
        predicates=(
            Predicate(
                field_name="tpep_pickup_datetime",
                op="ge",
                literal=TypedLiteral("timestamp", "2024-01-22T12:00:00"),
            ),
            Predicate(
                field_name="tpep_pickup_datetime",
                op="lt",
                literal=TypedLiteral("timestamp", "2024-01-22T13:00:00"),
            ),
        ),
        expected_selectivity=(
            "One-hour pickup window 2024-01-22 12:00-13:00 matches 4,809/6,000,000 "
            "rows (0.08%); file-level min/max prune 8 of 12 files (only part-03 and "
            "part-05 contain matches; the conservative footer-stat candidate set is "
            "part-03/05/06/07 because files 06/07 contain outlier old timestamps)."
        ),
        is_control=False,
        description="One-hour pickup-time window; confirmed file-pruning case.",
    ),
    QueryCase(
        query_id="q4_pickup_hour_distance_conjunction",
        sql=(
            f"SELECT {ALL_COLUMNS_SQL} "
            "FROM {table} "
            "WHERE tpep_pickup_datetime >= TIMESTAMP '2024-01-22 12:00:00' "
            "AND tpep_pickup_datetime < TIMESTAMP '2024-01-22 13:00:00' "
            "AND trip_distance >= 5 AND trip_distance < 10"
        ),
        projected_columns=ALL_COLUMNS,
        predicates=(
            Predicate(
                field_name="tpep_pickup_datetime",
                op="ge",
                literal=TypedLiteral("timestamp", "2024-01-22T12:00:00"),
            ),
            Predicate(
                field_name="tpep_pickup_datetime",
                op="lt",
                literal=TypedLiteral("timestamp", "2024-01-22T13:00:00"),
            ),
            Predicate(
                field_name="trip_distance",
                op="ge",
                literal=TypedLiteral("double", 5.0),
            ),
            Predicate(
                field_name="trip_distance",
                op="lt",
                literal=TypedLiteral("double", 10.0),
            ),
        ),
        expected_selectivity=(
            "Conjunction of the one-hour pickup window and trip_distance in [5, 10) "
            "matches 354/6,000,000 rows (0.0059%); combines a time range with a "
            "numeric range on another column."
        ),
        is_control=False,
        description="Multi-predicate conjunction (pickup window AND distance range).",
    ),
    QueryCase(
        query_id="q5_control_trip_distance_nonnegative",
        sql=(
            "SELECT VendorID, trip_distance "
            "FROM {table} "
            "WHERE trip_distance >= 0"
        ),
        projected_columns=("VendorID", "trip_distance"),
        predicates=(
            Predicate(
                field_name="trip_distance",
                op="ge",
                literal=TypedLiteral("double", 0.0),
            ),
        ),
        expected_selectivity=(
            "Non-selective control: trip_distance >= 0 matches all 6,000,000 rows; "
            "LakeIndex must not prune any file."
        ),
        is_control=True,
        description="Non-selective control; no pruning expected.",
    ),
)

QUERY_CASES_BY_ID: dict[str, QueryCase] = {
    case.query_id: case for case in QUERY_CASES
}


def get_query_case(query_id: str) -> QueryCase:
    try:
        return QUERY_CASES_BY_ID[query_id]
    except KeyError as exc:
        raise KeyError(
            f"unknown query id {query_id!r}; expected one of {sorted(QUERY_CASES_BY_ID)}"
        ) from exc


def bind_query_cases(field_ids_by_name: Mapping[str, int]) -> dict[str, BoundQueryCase]:
    """Bind every query case to the given Iceberg schema field-ID map."""
    return {
        case.query_id: case.bind(field_ids_by_name) for case in QUERY_CASES
    }
