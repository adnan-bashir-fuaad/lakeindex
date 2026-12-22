# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the quickstart LakeIndex client, validator and assisted planner."""

from __future__ import annotations

import sys
import unittest
from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import assisted  # noqa: E402
import lakeindex_client as client_mod  # noqa: E402
import queries  # noqa: E402
from iceberg_state import DataFileInfo, SnapshotState  # noqa: E402

TABLE_UUID = "00000000-0000-0000-0000-0000000000a1"


def _schema_ids() -> dict[str, int]:
    return {name: index + 1 for index, name in enumerate(queries.ALL_COLUMNS)}


def _state(
    *,
    paths: tuple[str, ...] = (
        "s3://bucket/a.parquet",
        "s3://bucket/b.parquet",
        "s3://bucket/c.parquet",
    ),
    snapshot_id: int = 111,
    delete_file_count: int = 0,
) -> SnapshotState:
    ids = _schema_ids()
    return SnapshotState(
        table_identifier="nyc.taxi",
        table_uuid=TABLE_UUID,
        snapshot_id=snapshot_id,
        schema_field_ids=ids,
        schema_types={name: "int" for name in ids},
        data_files=tuple(
            DataFileInfo(path=path, size_bytes=1000 + index, record_count=100)
            for index, path in enumerate(paths)
        ),
        delete_file_count=delete_file_count,
        snapshot_summary={"total-delete-files": str(delete_file_count)},
        location="s3://warehouse/nyc/taxi",
    )


def _response_payload(
    *,
    snapshot_id: int = 111,
    table_uuid: str = TABLE_UUID,
    candidate_paths: tuple[str, ...] = (
        "s3://bucket/a.parquet",
        "s3://bucket/b.parquet",
    ),
    total_files: int = 3,
    indexed_files: int | None = None,
    pruned_files: int | None = None,
    fallback_files: int = 0,
    complete: bool | None = None,
    truncated: bool = False,
    candidate_sizes: dict[str, int] | None = None,
    candidate_fallbacks: set[str] | None = None,
    protocol_version: int = 1,
) -> dict:
    if indexed_files is None:
        indexed_files = total_files - fallback_files
    if pruned_files is None:
        pruned_files = indexed_files - len(candidate_paths) + fallback_files
    if complete is None:
        complete = fallback_files == 0
    sizes = {
        "s3://bucket/a.parquet": 1000,
        "s3://bucket/b.parquet": 1001,
        "s3://bucket/c.parquet": 1002,
    }
    if candidate_sizes:
        sizes.update(candidate_sizes)
    fallbacks = candidate_fallbacks or set()
    candidates = [
        {
            "file": path,
            "fileSizeBytes": sizes.get(path, 1000),
            "fallback": path in fallbacks,
            "rowRanges": [{"startRow": 0, "rowCount": 50}],
            "byteRanges": [{"offset": 0, "length": 100}],
            "estimatedRows": 10,
        }
        for path in candidate_paths
    ]
    return {
        "protocolVersion": protocol_version,
        "tableUuid": table_uuid,
        "snapshotId": snapshot_id,
        "coverage": {
            "totalFiles": total_files,
            "indexedFiles": indexed_files,
            "fallbackFiles": fallback_files,
            "prunedFiles": pruned_files,
            "complete": complete,
        },
        "candidates": candidates,
        "truncated": truncated,
    }


class LiteralAndRequestTests(unittest.TestCase):
    def test_timestamp_and_date_conversions(self) -> None:
        self.assertEqual(
            client_mod.timestamp_to_epoch_micros("2024-01-22T12:00:00"),
            1_705_924_800_000_000,
        )
        self.assertEqual(
            client_mod.timestamp_to_epoch_micros(datetime(2024, 1, 22, 12, 0, 0)),
            1_705_924_800_000_000,
        )
        self.assertEqual(
            client_mod.timestamp_to_epoch_micros("2024-01-22T13:00:00+01:00"),
            1_705_924_800_000_000,
        )
        self.assertEqual(client_mod.date_to_epoch_days("1970-01-02"), 1)
        self.assertEqual(client_mod.date_to_epoch_days(date(2024, 1, 22)), 19744)

    def test_decimal_and_numeric_literals(self) -> None:
        self.assertEqual(
            client_mod.normalize_literal("double", Decimal("10.5")),
            {"type": "double", "value": 10.5},
        )
        self.assertEqual(
            client_mod.normalize_literal("int", Decimal("132")),
            {"type": "int", "value": 132},
        )
        with self.assertRaises(client_mod.ProtocolError):
            client_mod.normalize_literal("int", Decimal("1.5"))
        with self.assertRaises(client_mod.ProtocolError):
            client_mod.normalize_literal("double", float("nan"))
        with self.assertRaises(client_mod.ProtocolError):
            client_mod.normalize_literal("int", 2**31)
        with self.assertRaises(client_mod.ProtocolError):
            client_mod.normalize_literal("decimal", "1.0")

    def test_predicate_and_request_serialization(self) -> None:
        predicate = client_mod.build_predicate(2, "ge", "timestamp", "2024-01-22T12:00:00")
        request = client_mod.build_lookup_request(
            table="nyc.taxi",
            snapshot_id=111,
            predicate=predicate,
            fields=(1, 2),
            table_uuid=TABLE_UUID.upper(),
        )
        self.assertEqual(request["table"], "nyc.taxi")
        self.assertEqual(request["tableUuid"], TABLE_UUID)
        self.assertEqual(request["snapshotId"], 111)
        self.assertEqual(request["predicate"]["fieldId"], 2)
        self.assertEqual(request["predicate"]["op"], "ge")
        self.assertEqual(request["predicate"]["literal"]["type"], "timestamp")
        self.assertEqual(request["predicate"]["literal"]["value"], 1_705_924_800_000_000)
        self.assertEqual(request["fields"], [1, 2])
        serialized = client_mod.serialize_request(request)
        self.assertIn('"snapshotId":111', serialized)
        with self.assertRaises(client_mod.ProtocolError):
            client_mod.build_predicate(2, "nope", "int", 1)
        with self.assertRaises(client_mod.ProtocolError):
            client_mod.build_predicate(0, "eq", "int", 1)
        with self.assertRaises(client_mod.ProtocolError):
            client_mod.build_lookup_request(table="missing_dot", snapshot_id=1)


class ResponseValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.state = _state()
        self.authoritative = self.state.authoritative_files

    def _validate(self, payload: dict):
        response = client_mod.parse_lookup_response(payload)
        return client_mod.validate_lookup_response(
            response,
            expected_table_uuid=self.state.table_uuid,
            expected_snapshot_id=self.state.snapshot_id,
            authoritative_files=self.authoritative,
        )

    def test_valid_response_passes(self) -> None:
        validation = self._validate(_response_payload())
        self.assertTrue(validation.ok)
        self.assertIsNone(validation.fallback_reason)
        self.assertEqual(
            validation.candidate_files,
            ("s3://bucket/a.parquet", "s3://bucket/b.parquet"),
        )
        self.assertEqual(validation.estimated_rows_by_file["s3://bucket/a.parquet"], 10)

    def test_table_identity_snapshot_and_coverage_fail_closed(self) -> None:
        validation = self._validate(
            _response_payload(table_uuid="00000000-0000-0000-0000-0000000000b2")
        )
        self.assertEqual(validation.fallback_reason, "table_uuid_mismatch")
        validation = self._validate(_response_payload(snapshot_id=222))
        self.assertEqual(validation.fallback_reason, "stale_snapshot")
        validation = self._validate(
            _response_payload(
                candidate_paths=("s3://bucket/a.parquet",),
                fallback_files=1,
                candidate_fallbacks={"s3://bucket/a.parquet"},
            )
        )
        self.assertEqual(validation.fallback_reason, "incomplete_coverage")
        validation = self._validate(_response_payload(truncated=True))
        self.assertEqual(validation.fallback_reason, "truncated")

    def test_path_allowlisting_and_size_checks(self) -> None:
        validation = self._validate(
            _response_payload(
                candidate_paths=("s3://bucket/unknown.parquet",),
                pruned_files=2,
            )
        )
        self.assertEqual(validation.fallback_reason, "unknown_file")
        validation = self._validate(
            _response_payload(
                candidate_paths=("s3://bucket/a.parquet",),
                pruned_files=2,
                candidate_sizes={"s3://bucket/a.parquet": 999},
            )
        )
        self.assertEqual(validation.fallback_reason, "file_size_mismatch")
        validation = self._validate(
            _response_payload(
                candidate_paths=("http://bucket/a.parquet",),
                pruned_files=2,
            )
        )
        self.assertEqual(validation.fallback_reason, "unsupported_candidate_path")
        validation = self._validate(
            _response_payload(
                candidate_paths=("s3://bucket/a.parquet",),
                pruned_files=2,
                candidate_fallbacks={"s3://bucket/a.parquet"},
            )
        )
        self.assertEqual(validation.fallback_reason, "fallback_candidate")

    def test_malformed_responses_are_rejected(self) -> None:
        with self.assertRaises(client_mod.ProtocolError):
            client_mod.parse_lookup_response(_response_payload(protocol_version=2))
        with self.assertRaises(client_mod.ProtocolError):
            bad = _response_payload()
            bad["coverage"]["complete"] = False
            client_mod.parse_lookup_response(bad)
        with self.assertRaises(client_mod.ProtocolError):
            bad = _response_payload()
            bad["coverage"]["indexedFiles"] = 99
            client_mod.parse_lookup_response(bad)
        with self.assertRaises(client_mod.ProtocolError):
            bad = _response_payload()
            bad["candidates"][0]["fileSizeBytes"] = "x"
            client_mod.parse_lookup_response(bad)

    def test_empty_candidate_set_is_valid_then_falls_back_in_planner(self) -> None:
        validation = self._validate(
            _response_payload(candidate_paths=(), pruned_files=3)
        )
        self.assertTrue(validation.ok)
        self.assertEqual(validation.candidate_files, ())


class AssistedPlanningTests(unittest.TestCase):
    def setUp(self) -> None:
        self.state = _state()
        self.bound = queries.QUERY_CASES_BY_ID["q2_trip_distance_range"].bind(
            self.state.schema_field_ids
        )

    def _response(self, candidate_paths: tuple[str, ...], **kwargs):
        return client_mod.parse_lookup_response(
            _response_payload(candidate_paths=candidate_paths, **kwargs)
        )

    def test_multi_predicate_intersects_file_sets_and_keeps_sql(self) -> None:
        client = _FakeClient(
            [
                self._response(("s3://bucket/a.parquet", "s3://bucket/b.parquet")),
                self._response(("s3://bucket/b.parquet", "s3://bucket/c.parquet")),
            ]
        )
        plan = assisted.plan_query(
            self.bound,
            self.state,
            client,
            project_fields=self.bound.projected_field_ids,
            table_identifier="nyc.taxi",
            table_ref='lakeindex."nyc"."taxi"',
        )
        self.assertFalse(plan.fallback)
        self.assertEqual(plan.candidate_files, ("s3://bucket/b.parquet",))
        self.assertEqual(plan.execution_kind, "read_parquet")
        self.assertIn("read_parquet(['s3://bucket/b.parquet'])", plan.sql)
        self.assertIn("WHERE trip_distance >= 10 AND trip_distance < 11", plan.sql)
        self.assertEqual(len(client.requests), 2)
        self.assertEqual(
            client.requests[0]["predicate"]["literal"], {"type": "double", "value": 10.0}
        )
        self.assertEqual(client.requests[0]["fields"], list(self.bound.projected_field_ids))

    def test_timestamp_predicate_serializes_as_epoch_micros(self) -> None:
        state = _state()
        bound = queries.QUERY_CASES_BY_ID["q3_pickup_hour_window"].bind(
            state.schema_field_ids
        )
        client = _FakeClient(
            [
                self._response(("s3://bucket/a.parquet", "s3://bucket/b.parquet")),
                self._response(("s3://bucket/b.parquet", "s3://bucket/c.parquet")),
            ]
        )
        plan = assisted.plan_query(
            bound,
            state,
            client,
            project_fields=bound.projected_field_ids,
            table_identifier="nyc.taxi",
            table_ref='lakeindex."nyc"."taxi"',
        )
        self.assertFalse(plan.fallback)
        self.assertEqual(plan.candidate_files, ("s3://bucket/b.parquet",))
        self.assertEqual(
            client.requests[0]["predicate"]["literal"],
            {"type": "timestamp", "value": 1_705_924_800_000_000},
        )
        self.assertEqual(
            client.requests[1]["predicate"]["literal"],
            {"type": "timestamp", "value": 1_705_928_400_000_000},
        )

    def test_incomplete_coverage_and_errors_fail_closed(self) -> None:
        incomplete = client_mod.parse_lookup_response(
            _response_payload(
                candidate_paths=("s3://bucket/a.parquet", "s3://bucket/c.parquet"),
                pruned_files=1,
                fallback_files=1,
                candidate_fallbacks={"s3://bucket/a.parquet"},
            )
        )
        client = _FakeClient([incomplete])
        plan = assisted.plan_query(
            self.bound,
            self.state,
            client,
            project_fields=self.bound.projected_field_ids,
            table_identifier="nyc.taxi",
            table_ref='lakeindex."nyc"."taxi"',
        )
        self.assertTrue(plan.fallback)
        self.assertEqual(plan.fallback_reason, "incomplete_coverage")
        self.assertEqual(
            plan.candidate_files,
            (
                "s3://bucket/a.parquet",
                "s3://bucket/b.parquet",
                "s3://bucket/c.parquet",
            ),
        )
        self.assertEqual(plan.sql, self.bound.render_sql('lakeindex."nyc"."taxi"'))
        self.assertEqual(plan.execution_kind, "iceberg_baseline_fallback")

        transport_client = _FakeClient(
            [client_mod.LookupTransportError("down"), self._response(("s3://bucket/a.parquet", "s3://bucket/b.parquet"))]
        )
        plan = assisted.plan_query(
            self.bound,
            self.state,
            transport_client,
            project_fields=self.bound.projected_field_ids,
            table_identifier="nyc.taxi",
            table_ref='lakeindex."nyc"."taxi"',
        )
        self.assertTrue(plan.fallback)
        self.assertEqual(plan.fallback_reason, "lookup_transport_error")

    def test_delete_files_unsupported_predicate_and_empty_set_fall_back(self) -> None:
        delete_state = _state(delete_file_count=1)
        bound = queries.QUERY_CASES_BY_ID["q2_trip_distance_range"].bind(
            delete_state.schema_field_ids
        )
        plan = assisted.plan_query(
            bound,
            delete_state,
            _FakeClient([]),
            project_fields=bound.projected_field_ids,
            table_identifier="nyc.taxi",
            table_ref='lakeindex."nyc"."taxi"',
        )
        self.assertEqual(plan.fallback_reason, "delete_files_present")

        unsupported = replace(
            self.bound,
            predicates=(replace(self.bound.predicates[0], op="in"),),
        )
        plan = assisted.plan_query(
            unsupported,
            self.state,
            _FakeClient([]),
            project_fields=unsupported.projected_field_ids,
            table_identifier="nyc.taxi",
            table_ref='lakeindex."nyc"."taxi"',
        )
        self.assertEqual(plan.fallback_reason, "unsupported_predicate")

        empty_client = _FakeClient(
            [
                self._response((), pruned_files=3),
                self._response((), pruned_files=3),
            ]
        )
        plan = assisted.plan_query(
            self.bound,
            self.state,
            empty_client,
            project_fields=self.bound.projected_field_ids,
            table_identifier="nyc.taxi",
            table_ref='lakeindex."nyc"."taxi"',
        )
        self.assertTrue(plan.fallback)
        self.assertEqual(plan.fallback_reason, "empty_candidate_set")
        self.assertEqual(plan.lookup_candidate_files, ())
        self.assertEqual(len(plan.candidate_files), 3)

    def test_snapshot_recheck_replans_once_or_falls_back(self) -> None:
        responses = [
            self._response(("s3://bucket/a.parquet", "s3://bucket/b.parquet")),
            self._response(("s3://bucket/b.parquet", "s3://bucket/c.parquet")),
        ]
        client = _FakeClient(responses)
        plan = assisted.plan_query(
            self.bound,
            self.state,
            client,
            project_fields=self.bound.projected_field_ids,
            table_identifier="nyc.taxi",
            table_ref='lakeindex."nyc"."taxi"',
            snapshot_check=lambda: 222,
            reload_state=None,
        )
        self.assertTrue(plan.fallback)
        self.assertEqual(plan.fallback_reason, "snapshot_changed")

        new_state = _state(snapshot_id=222)
        first = self._response(("s3://bucket/a.parquet", "s3://bucket/b.parquet"))
        second = self._response(
            ("s3://bucket/a.parquet", "s3://bucket/b.parquet"), snapshot_id=222
        )
        replan_client = _FakeClient([first, first, second, second])
        plan = assisted.plan_query(
            self.bound,
            self.state,
            replan_client,
            project_fields=self.bound.projected_field_ids,
            table_identifier="nyc.taxi",
            table_ref='lakeindex."nyc"."taxi"',
            snapshot_check=lambda: 222,
            reload_state=lambda: new_state,
        )
        self.assertTrue(plan.replanned)
        self.assertFalse(plan.fallback)
        self.assertEqual(plan.snapshot_id, 222)
        self.assertEqual(len(replan_client.requests), 4)

    def test_read_parquet_rejects_non_s3_paths(self) -> None:
        self.assertEqual(
            assisted.read_parquet_call(["s3://bucket/a.parquet"]),
            "read_parquet(['s3://bucket/a.parquet'])",
        )
        with self.assertRaises(ValueError):
            assisted.read_parquet_call(["http://object-store:9000/a.parquet"])
        with self.assertRaises(ValueError):
            assisted.read_parquet_call([])


class QueryBindingTests(unittest.TestCase):
    def test_binding_resolves_field_ids_from_schema(self) -> None:
        ids = _schema_ids()
        bound = queries.QUERY_CASES_BY_ID["q1_pu_location_eq"].bind(ids)
        self.assertEqual(bound.predicates[0].field_id, ids["PULocationID"])
        self.assertEqual(bound.projected_field_ids, tuple(ids[c] for c in bound.projected_columns))
        self.assertEqual(bound.to_definition()["predicate_field_ids"], [ids["PULocationID"]])

    def test_binding_rejects_missing_schema_columns(self) -> None:
        ids = _schema_ids()
        del ids["PULocationID"]
        with self.assertRaises(queries.QueryDefinitionError):
            queries.QUERY_CASES_BY_ID["q1_pu_location_eq"].bind(ids)


class _FakeClient:
    def __init__(self, responses: list[object]) -> None:
        self._responses = list(responses)
        self.requests: list[dict] = []

    def lookup(self, request: dict):
        self.requests.append(request)
        if not self._responses:
            raise AssertionError("unexpected lookup request")
        item = self._responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


if __name__ == "__main__":
    unittest.main()
