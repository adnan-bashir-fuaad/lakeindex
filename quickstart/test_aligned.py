# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the optional paper-aligned quickstart helpers."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import create_sorted_layout  # noqa: E402
import queries  # noqa: E402
import run_adapter  # noqa: E402


class AdapterRequestTests(unittest.TestCase):
    def setUp(self) -> None:
        self.field_ids = {
            "VendorID": 1,
            "tpep_pickup_datetime": 2,
            "tpep_dropoff_datetime": 3,
            "passenger_count": 4,
            "trip_distance": 5,
            "PULocationID": 6,
            "DOLocationID": 7,
            "payment_type": 8,
            "fare_amount": 9,
            "total_amount": 10,
        }

    def test_parse_table_identifier(self) -> None:
        self.assertEqual(run_adapter.parse_table_identifier("nyc.taxi"), ("nyc", "taxi"))
        for bad in ("taxi", "nyc.", ".taxi", "a.b.c", " "):
            with self.assertRaises(run_adapter.AdapterRunError):
                run_adapter.parse_table_identifier(bad)

    def test_single_predicate_is_a_leaf(self) -> None:
        case = queries.get_query_case("q5_control_trip_distance_nonnegative").bind(
            self.field_ids
        )
        predicate = run_adapter.combined_predicate(case)
        self.assertEqual(predicate["fieldId"], 5)
        self.assertNotIn("and", predicate)

    def test_conjunction_is_an_and(self) -> None:
        case = queries.get_query_case("q3_pickup_hour_window").bind(self.field_ids)
        predicate = run_adapter.combined_predicate(case)
        self.assertEqual(len(predicate["and"]), 2)
        self.assertEqual(predicate["and"][0]["fieldId"], 2)

    def test_build_request_carries_snapshot_and_fields(self) -> None:
        case = queries.get_query_case("q1_pu_location_eq").bind(self.field_ids)
        state = type(
            "State",
            (),
            {
                "table_identifier": "nyc.taxi",
                "snapshot_id": 123,
                "table_uuid": "8d856fa5-6ab7-4c61-93cd-44f85b8334a9",
            },
        )()
        request = run_adapter.build_request(case, state)
        self.assertEqual(request["table"], "nyc.taxi")
        self.assertEqual(request["snapshotId"], 123)
        self.assertEqual(request["tableUuid"], state.table_uuid)
        self.assertEqual(request["fields"], list(case.projected_field_ids))


class SortedSignatureTests(unittest.TestCase):
    def test_float_sums_tolerate_row_order_rounding(self) -> None:
        left = {"rows": 6, "sum_total_amount": 160262947.769808, "min_pickup": "a"}
        right = {"rows": 6, "sum_total_amount": 160262947.769813, "min_pickup": "a"}
        self.assertTrue(create_sorted_layout.signatures_match(left, right))

    def test_mismatched_rows_or_timestamps_do_not_match(self) -> None:
        left = {"rows": 6, "min_pickup": "a"}
        self.assertFalse(create_sorted_layout.signatures_match(left, {"rows": 5, "min_pickup": "a"}))
        self.assertFalse(create_sorted_layout.signatures_match(left, {"rows": 6, "min_pickup": "b"}))


if __name__ == "__main__":
    unittest.main()
