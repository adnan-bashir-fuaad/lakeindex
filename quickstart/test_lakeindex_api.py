# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the quickstart Python API facade and adapter container helpers."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import docker_memory  # noqa: E402
import lakeindex  # noqa: E402
import run_adapter  # noqa: E402


def _worker(**overrides):
    payload = {
        "canonical_digest": "sha256:abc",
        "row_count": 4809,
        "median_ms": 35.51,
        "plan_ms": 27.96,
        "execute_ms": 30.90,
        "total_ms": 59.21,
        "candidate_file_count": 4,
        "total_files": 12,
        "fallback": False,
        "engine_reported": {
            "data_read_text": "4.9 MB",
            "files_read": 4,
            "row_groups_scanned": 7,
            "row_groups_total": 20,
        },
    }
    payload.update(overrides)
    return payload


class SummarizeCompareTests(unittest.TestCase):
    def test_shapes_scan_volume_and_latency(self) -> None:
        summary = lakeindex.summarize_compare("q3", _worker(), _worker())
        self.assertEqual(summary["candidate_files"], 4)
        self.assertEqual(summary["total_files"], 12)
        self.assertTrue(summary["digest_match"])
        self.assertEqual(summary["baseline_data_read"], "4.9 MB")
        self.assertEqual(summary["assisted_data_read"], "4.9 MB")
        self.assertEqual(summary["baseline_ms"], 35.51)
        self.assertEqual(summary["total_ms"], 59.21)
        self.assertEqual(summary["speedup"], 0.5997)

    def test_digest_mismatch_is_reported(self) -> None:
        summary = lakeindex.summarize_compare(
            "q3", _worker(), _worker(canonical_digest="sha256:other")
        )
        self.assertFalse(summary["digest_match"])

    def test_row_count_mismatch_is_not_a_digest_match(self) -> None:
        summary = lakeindex.summarize_compare("q3", _worker(), _worker(row_count=1))
        self.assertFalse(summary["digest_match"])


class AdapterContainerTests(unittest.TestCase):
    def test_container_request_path_is_relative_to_cache_dir(self) -> None:
        cache = Path("/tmp/quickstart-cache")
        request = cache / "adapter-requests" / "nyc_taxi_q3.json"
        self.assertEqual(
            run_adapter.container_request_path(cache, request),
            "/work/adapter-requests/nyc_taxi_q3.json",
        )

    def test_container_request_path_rejects_outside_paths(self) -> None:
        with self.assertRaises(ValueError):
            run_adapter.container_request_path(
                Path("/tmp/quickstart-cache"), Path("/tmp/other/request.json")
            )

    def test_parse_adapter_report_skips_cgroup_markers(self) -> None:
        stdout = (
            '{"adapter":"lakeindex-reference-scan-adapter","equivalent":true}\n'
            "__CGROUP_MEMORY_PEAK_BYTES__ 123\n"
        )
        report = run_adapter.parse_adapter_report(stdout)
        self.assertEqual(report["adapter"], "lakeindex-reference-scan-adapter")
        self.assertTrue(report["equivalent"])

    def test_parse_adapter_report_errors_without_json(self) -> None:
        with self.assertRaises(run_adapter.AdapterRunError):
            run_adapter.parse_adapter_report("not a report\n")


class CgroupHelperTests(unittest.TestCase):
    def test_shell_script_quotes_command_and_prints_markers(self) -> None:
        script = docker_memory.cgroup_shell_script(
            ["/opt/lakeindex/lakeindex-adapter", "query", "--request", "/work/a b.json"]
        )
        self.assertIn("/opt/lakeindex/lakeindex-adapter query --request '/work/a b.json'", script)
        self.assertIn("__CGROUP_MEMORY_PEAK_BYTES__", script)
        self.assertIn("__CGROUP_MEMORY_MAX_BYTES__", script)

    def test_parse_cgroup_lines(self) -> None:
        peak, maximum, text = docker_memory.parse_cgroup_lines(
            "junk\n__CGROUP_MEMORY_PEAK_BYTES__ 524288000\n"
            "__CGROUP_MEMORY_MAX_BYTES__ 1342177280\n"
        )
        self.assertEqual(peak, 524288000)
        self.assertEqual(maximum, 1342177280)
        self.assertEqual(text, "1342177280")


if __name__ == "__main__":
    unittest.main()
