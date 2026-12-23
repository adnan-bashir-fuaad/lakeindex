# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Run the quickstart queries through the LakeIndex reference scan adapter.

This is the paper-aligned, pruning-enforced path: the ``lakeindex-adapter``
bundled in the quickstart Docker image consumes protocol v1, reads only
candidate files/row ranges through the Iceberg FileIO, and reports bytes
fetched, rows decoded, row groups read and latency, alongside its own full-scan
baseline over the same snapshot. The same reader on both sides makes the
byte/row accounting comparable; the DuckDB baseline in ``results.md`` is a
different engine and is reported separately.

The adapter runs inside the Compose-managed ``lakeindex`` service image; no
host build tools are required.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config as qsconfig  # noqa: E402
import docker_memory  # noqa: E402
import iceberg_state  # noqa: E402
import lakeindex_client  # noqa: E402
import queries  # noqa: E402

DEFAULT_TABLE = "nyc.taxi"
WARMUP_RUNS = 1
MEASURED_RUNS = 3
ADAPTER_BINARY = "/opt/lakeindex/lakeindex-adapter"
CONTAINER_WORKDIR = "/work"
STACK_HINT = (
    "build and start the quickstart stack first: docker compose --env-file "
    "versions.env --env-file .env -f quickstart/compose.yaml up -d --build --wait"
)
METRIC_KEYS = (
    "filesOpened",
    "rowGroupsTotal",
    "rowGroupsRead",
    "rowGroupsSkipped",
    "rowsDecoded",
    "rowsMatched",
    "bytesFetched",
    "streamReadCalls",
    "elapsedMs",
)


class AdapterRunError(RuntimeError):
    """Raised when the adapter cannot be run or reports an invalid result."""


def parse_table_identifier(text: str) -> tuple[str, str]:
    namespace, dot, name = text.partition(".")
    if not dot or not namespace.strip() or not name.strip() or "." in name:
        raise AdapterRunError("--table must be namespace.name")
    return namespace.strip(), name.strip()


def table_ref(namespace: str, name: str) -> str:
    def quoted(value: str) -> str:
        return '"' + value.replace('"', '""') + '"'

    return f"lakeindex.{quoted(namespace)}.{quoted(name)}"


def combined_predicate(case: queries.BoundQueryCase) -> dict[str, Any]:
    leaves = [
        lakeindex_client.build_predicate(
            predicate.field_id,
            predicate.op,
            predicate.literal.type,
            predicate.literal.value,
        )
        for predicate in case.predicates
    ]
    if not leaves:
        raise AdapterRunError(f"{case.query_id} has no predicates")
    return leaves[0] if len(leaves) == 1 else {"and": leaves}


def build_request(case: queries.BoundQueryCase, state: iceberg_state.SnapshotState) -> dict[str, Any]:
    return lakeindex_client.build_lookup_request(
        table=state.table_identifier,
        snapshot_id=state.snapshot_id,
        predicate=combined_predicate(case),
        fields=case.projected_field_ids,
        table_uuid=state.table_uuid,
    )


def container_request_path(cache_dir: Path, request_path: Path) -> str:
    """Map a host cache path to the read-only ``/work`` mount inside the container."""
    relative = request_path.resolve().relative_to(cache_dir.resolve())
    return f"{CONTAINER_WORKDIR}/{relative.as_posix()}"


def parse_adapter_report(stdout: str) -> dict[str, Any]:
    """Extract the adapter's JSON report from container stdout."""
    for line in stdout.splitlines():
        stripped = line.strip()
        if not stripped.startswith("{"):
            continue
        try:
            parsed = json.loads(stripped)
        except ValueError:
            continue
        if isinstance(parsed, dict) and "adapter" in parsed:
            return parsed
    raise AdapterRunError("adapter produced no JSON report on stdout")


def candidate_summary(
    cfg: qsconfig.QuickstartConfig,
    state: iceberg_state.SnapshotState,
    request: dict[str, Any],
) -> dict[str, Any]:
    client = lakeindex_client.LakeIndexClient(
        cfg.host.lakeindex_url,
        auth_token=cfg.credentials.lakeindex_lookup_token,
    )
    total_bytes = sum(state.authoritative_files.values())
    try:
        response = client.lookup(request)
    except lakeindex_client.LakeIndexClientError as exc:
        return {
            "ok": False,
            "error": lakeindex_client.client_error_reason(exc),
            "total_files": state.total_files,
            "total_bytes": total_bytes,
        }
    validation = lakeindex_client.validate_lookup_response(
        response,
        expected_table_uuid=state.table_uuid,
        expected_snapshot_id=state.snapshot_id,
        authoritative_files=state.authoritative_files,
    )
    candidate_files = list(validation.candidate_files)
    candidate_bytes = sum(state.authoritative_files.get(path, 0) for path in candidate_files)
    return {
        "ok": validation.ok,
        "fallback_reason": validation.fallback_reason,
        "truncated": response.truncated,
        "coverage": {
            "total_files": response.coverage.total_files,
            "indexed_files": response.coverage.indexed_files,
            "fallback_files": response.coverage.fallback_files,
            "pruned_files": response.coverage.pruned_files,
            "complete": response.coverage.complete,
        },
        "candidate_files": candidate_files,
        "candidate_file_count": len(candidate_files),
        "candidate_bytes": candidate_bytes,
        "total_files": state.total_files,
        "total_bytes": total_bytes,
        "candidate_bytes_ratio": (
            round(candidate_bytes / total_bytes, 6) if total_bytes else None
        ),
    }


def run_adapter_once(
    cfg: qsconfig.QuickstartConfig,
    request_path: Path,
    timeout_seconds: int,
) -> tuple[dict[str, Any], float, int, int | None, str | None]:
    script = docker_memory.cgroup_shell_script(
        [
            ADAPTER_BINARY,
            "query",
            "--lookup-url",
            cfg.container.lakeindex_url,
            "--request",
            container_request_path(cfg.cache_dir, request_path),
            "--timeout-seconds",
            str(timeout_seconds),
        ]
    )
    command = docker_memory.compose_base_command(cfg.repo_root) + [
        "run",
        "--rm",
        "--no-deps",
        "-v",
        f"{cfg.cache_dir.resolve()}:{CONTAINER_WORKDIR}:ro",
        "--entrypoint",
        "/bin/bash",
        "lakeindex",
        "-c",
        script,
    ]
    started = time.perf_counter()
    try:
        proc = subprocess.run(
            command,
            cwd=str(cfg.repo_root),
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=timeout_seconds + 120,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise AdapterRunError(f"could not run the adapter container: {exc}") from exc
    wall_ms = round((time.perf_counter() - started) * 1000.0, 2)
    if proc.returncode != 0:
        detail = proc.stderr.strip()[-1000:] or proc.stdout.strip()[-1000:]
        raise AdapterRunError(
            f"adapter container failed (exit {proc.returncode}) for {request_path.name}: "
            f"{detail}. {STACK_HINT}"
        )
    report = parse_adapter_report(proc.stdout)
    peak_bytes, max_bytes, max_text = docker_memory.parse_cgroup_lines(proc.stdout)
    if peak_bytes is None:
        raise AdapterRunError(
            f"adapter container reported no cgroup memory.peak for {request_path.name}"
        )
    return report, wall_ms, peak_bytes, max_bytes, max_text


def adapter_metrics(report: dict[str, Any], side: str) -> dict[str, Any]:
    block = report.get(side)
    if not isinstance(block, dict):
        raise AdapterRunError(f"adapter report is missing the {side!r} block")
    return {key: block.get(key) for key in METRIC_KEYS}


def median(values: list[float]) -> float:
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2.0


def run_experiment(
    cfg: qsconfig.QuickstartConfig,
    *,
    table_identifier: str,
    measured_runs: int,
    timeout_seconds: int,
) -> dict[str, Any]:
    namespace, table_name = parse_table_identifier(table_identifier)
    reader = iceberg_state.IcebergTableReader(cfg, table_identifier)
    state = reader.load_state()
    if state.delete_file_count:
        raise AdapterRunError(
            f"{table_identifier} snapshot {state.snapshot_id} has delete files; "
            "the reference adapter does not support them"
        )
    bound = queries.bind_query_cases(state.schema_field_ids)
    request_dir = cfg.cache_dir / "adapter-requests"
    request_dir.mkdir(parents=True, exist_ok=True)
    safe_table = table_identifier.replace(".", "_")

    results: list[dict[str, Any]] = []
    all_equivalent = True
    all_lookup_used = True
    all_candidates_valid = True
    for case in queries.QUERY_CASES:
        bound_case = bound[case.query_id]
        request = build_request(bound_case, state)
        request_path = request_dir / f"{safe_table}_{case.query_id}.json"
        request_path.write_text(
            lakeindex_client.serialize_request(request) + "\n", encoding="utf-8"
        )
        candidates = candidate_summary(cfg, state, request)
        if not candidates.get("ok"):
            all_candidates_valid = False

        runs: list[dict[str, Any]] = []
        for run_index in range(WARMUP_RUNS + measured_runs):
            report, wall_ms, peak_bytes, max_bytes, max_text = run_adapter_once(
                cfg, request_path, timeout_seconds
            )
            runs.append(
                {
                    "run": "warmup" if run_index < WARMUP_RUNS else "measured",
                    "report": report,
                    "wall_ms": wall_ms,
                    "container_peak_bytes": peak_bytes,
                    "container_max_bytes": max_bytes,
                    "container_max_text": max_text,
                }
            )
            if report.get("lookupUsed") is not True:
                all_lookup_used = False
            if report.get("truncated") is True:
                all_lookup_used = False
            if report.get("equivalent") is not True:
                all_equivalent = False

        measured = [entry for entry in runs if entry["run"] == "measured"]
        if not measured:
            raise AdapterRunError("no measured adapter runs were recorded")
        for entry in measured:
            report = entry["report"]
            if report.get("lookupUsed") is not True or report.get("truncated") is True:
                raise AdapterRunError(f"{case.query_id}: lookup was not used cleanly")
            if report.get("equivalent") is not True:
                raise AdapterRunError(f"{case.query_id}: adapter result is not equivalent")
            if "baseline" not in report:
                raise AdapterRunError(f"{case.query_id}: adapter report lacks baseline")

        baseline_metrics = [
            adapter_metrics(entry["report"], "baseline") for entry in measured
        ]
        accelerated_metrics = [
            adapter_metrics(entry["report"], "accelerated") for entry in measured
        ]
        # Counts and bytes must be deterministic across repetitions; only timing varies.
        deterministic_keys = [
            key for key in METRIC_KEYS if key not in ("elapsedMs", "streamReadCalls")
        ]
        for metrics_list in (baseline_metrics, accelerated_metrics):
            for key in deterministic_keys:
                values = {metrics[key] for metrics in metrics_list}
                if len(values) != 1:
                    raise AdapterRunError(
                        f"{case.query_id}: non-deterministic adapter metric {key}: {sorted(values)}"
                    )
        baseline_median = dict(baseline_metrics[0])
        baseline_median["elapsedMs"] = round(
            median([float(metrics["elapsedMs"]) for metrics in baseline_metrics]), 3
        )
        baseline_median["streamReadCalls"] = int(
            round(median([float(metrics["streamReadCalls"]) for metrics in baseline_metrics]))
        )
        accelerated_median = dict(accelerated_metrics[0])
        accelerated_median["elapsedMs"] = round(
            median([float(metrics["elapsedMs"]) for metrics in accelerated_metrics]), 3
        )
        accelerated_median["streamReadCalls"] = int(
            round(median([float(metrics["streamReadCalls"]) for metrics in accelerated_metrics]))
        )
        lookup_median = round(
            median([float(entry["report"].get("lookupLatencyMs", 0)) for entry in measured]),
            3,
        )
        wall_median = round(median([float(entry["wall_ms"]) for entry in measured]), 2)
        total_median = round(lookup_median + float(accelerated_median["elapsedMs"]), 3)
        base_bytes = float(baseline_median["bytesFetched"] or 0)
        acc_bytes = float(accelerated_median["bytesFetched"] or 0)
        base_rows = float(baseline_median["rowsDecoded"] or 0)
        acc_rows = float(accelerated_median["rowsDecoded"] or 0)
        base_ms = float(baseline_median["elapsedMs"] or 0)
        bytes_reduction = 1.0 - (acc_bytes / base_bytes) if base_bytes else None
        rows_reduction = 1.0 - (acc_rows / base_rows) if base_rows else None
        speedup = base_ms / total_median if total_median else None
        results.append(
            {
                "query_id": case.query_id,
                "definition": bound_case.to_definition(),
                "candidate_files": candidates.get("candidate_file_count"),
                "total_files": candidates.get("total_files"),
                "candidate_bytes": candidates.get("candidate_bytes"),
                "total_bytes": candidates.get("total_bytes"),
                "candidate_bytes_ratio": candidates.get("candidate_bytes_ratio"),
                "candidate_validation": {
                    key: value
                    for key, value in candidates.items()
                    if key not in ("candidate_files",)
                },
                "coverage": candidates.get("coverage"),
                "equivalent": all(entry["report"].get("equivalent") is True for entry in measured),
                "lookup_used": all(
                    entry["report"].get("lookupUsed") is True for entry in measured
                ),
                "truncated": any(entry["report"].get("truncated") is True for entry in measured),
                "bytes_ratio": (
                    round(acc_bytes / base_bytes, 6) if base_bytes else None
                ),
                "bytes_reduction_fraction": (
                    round(bytes_reduction, 6) if bytes_reduction is not None else None
                ),
                "rows_reduction_fraction": (
                    round(rows_reduction, 6) if rows_reduction is not None else None
                ),
                "baseline": baseline_median,
                "accelerated": accelerated_median,
                "lookup_latency_ms": lookup_median,
                "accelerated_total_ms": total_median,
                "speedup_vs_adapter_baseline": (
                    round(speedup, 4) if speedup is not None else None
                ),
                "adapter_wall_ms": wall_median,
                "measured_runs": measured_runs,
                "runs": [
                    {
                        "run": entry["run"],
                        "report": entry["report"],
                        "wall_ms": entry["wall_ms"],
                        "container_peak_bytes": entry["container_peak_bytes"],
                        "container_max_bytes": entry["container_max_bytes"],
                        "container_max_text": entry["container_max_text"],
                    }
                    for entry in runs
                ],
            }
        )

    run_peaks = [
        (
            entry["container_peak_bytes"],
            entry["container_max_bytes"],
            entry["container_max_text"],
        )
        for result in results
        for entry in result.get("runs", [])
    ]
    peak_bytes = max((peak for peak, _, _ in run_peaks if peak is not None), default=None)
    numeric_maxes = [limit for _, limit, _ in run_peaks if limit is not None]
    max_bytes = max(numeric_maxes) if numeric_maxes else None
    max_texts = [text for _, _, text in run_peaks if text is not None]
    max_text = max_texts[-1] if max_texts else None
    cap_bytes = docker_memory.SERVICE_CAPS_MIB["lakeindex"] * 1024 * 1024
    peak_within_cap = (
        peak_bytes is not None
        and peak_bytes <= cap_bytes
        and (max_bytes is None or max_bytes <= cap_bytes)
    )
    gate_checks = {
        "all_equivalent": all_equivalent,
        "all_lookups_used": all_lookup_used,
        "all_candidates_valid": all_candidates_valid,
        "all_candidate_coverage_complete": all(
            isinstance(result.get("coverage"), dict)
            and result["coverage"].get("complete") is True
            and result["coverage"].get("fallback_files") == 0
            for result in results
        ),
        "no_truncated": all(not result["truncated"] for result in results),
        "adapter_container_peak_within_cap": peak_within_cap,
    }
    return {
        "mode": "adapter",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "table": table_identifier,
        "table_ref": table_ref(namespace, table_name),
        "table_uuid": state.table_uuid,
        "snapshot_id": state.snapshot_id,
        "adapter": "lakeindex-reference-scan-adapter",
        "adapter_runtime": "lakeindex quickstart Docker image (docker compose run)",
        "warmup_runs": WARMUP_RUNS,
        "measured_runs": measured_runs,
        "lookup_url": cfg.host.lakeindex_url,
        "gate_checks": gate_checks,
        "all_gates_passed": all(gate_checks.values()),
        "adapter_container_peak_bytes": peak_bytes,
        "adapter_container_peak_mb": docker_memory.bytes_to_mib(peak_bytes),
        "adapter_container_max_bytes": max_bytes,
        "adapter_container_max_text": max_text,
        "adapter_container_cap_bytes": cap_bytes,
        "adapter_container_cap_mb": docker_memory.SERVICE_CAPS_MIB["lakeindex"],
        "python_version": platform.python_version(),
        "platform": platform.platform(),
        "machine": platform.machine(),
        "queries": results,
    }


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


def render_markdown(payload: dict[str, Any]) -> str:
    lines = [
        "# LakeIndex reference-adapter results",
        "",
        f"- Generated (UTC): {payload['generated_at_utc']}",
        f"- Table: `{payload['table']}` (UUID `{payload['table_uuid']}`), "
        f"snapshot `{payload['snapshot_id']}`",
        f"- Repetitions: {payload['warmup_runs']} warm-up + {payload['measured_runs']} measured "
        "runs per query; counts and bytes are deterministic across runs, timings are medians.",
        "- Both sides use the same reader (`lakeindex-adapter`): the **baseline** is a full scan "
        "of every data file in the snapshot; the **accelerated** side reads only LakeIndex "
        "candidate files/row ranges. Bytes and rows are counted by the adapter's input stream.",
        "- The DuckDB baseline in `results.md` is a different engine path and is not directly "
        "comparable to these numbers.",
        "",
        "## Per-query results",
        "",
        "| query | candidate files | candidate bytes | baseline bytes | accelerated bytes | bytes ratio | bytes reduced | rows decoded (base -> accel) | rows reduced | lookup ms | scan ms | total ms | baseline ms | speedup (total) | equivalent |",
        "|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---|",
    ]
    for query in payload["queries"]:
        base = query["baseline"]
        acc = query["accelerated"]
        row = (
            f"| `{query['query_id']}` | {query['candidate_files']}/{query['total_files']} | "
            f"{format_bytes(query.get('candidate_bytes'))} | "
            f"{format_bytes(base.get('bytesFetched'))} | "
            f"{format_bytes(acc.get('bytesFetched'))} | "
            f"{format_ratio(query.get('bytes_ratio'))} | "
            f"{format_pct(query.get('bytes_reduction_fraction'))} | "
            f"{base.get('rowsDecoded')} -> {acc.get('rowsDecoded')} | "
            f"{format_pct(query.get('rows_reduction_fraction'))} | "
            f"{query['lookup_latency_ms']:.2f} | "
            f"{float(acc.get('elapsedMs') or 0):.1f} | "
            f"{query['accelerated_total_ms']:.1f} | "
            f"{float(base.get('elapsedMs') or 0):.1f} | "
            f"{format_speedup(query.get('speedup_vs_adapter_baseline'))} | "
            f"{'yes' if query['equivalent'] else 'NO'} |"
        )
        lines.append(row)
    failed = [name for name, ok in payload["gate_checks"].items() if not ok]
    lines.extend(
        [
            "",
            "## Gate checks",
            "",
            f"- Adapter container peak memory: **{payload['adapter_container_peak_mb']} MiB** "
            f"({payload['adapter_container_peak_bytes']} bytes; cap "
            f"{payload['adapter_container_cap_mb']} MiB).",
            "",
            "| check | result |",
            "|---|---|",
        ]
    )
    for name, ok in payload["gate_checks"].items():
        lines.append(f"| `{name}` | {'PASS' if ok else 'FAIL'} |")
    lines.append("")
    lines.append(f"**All gates passed: {'YES' if payload['all_gates_passed'] else 'NO'}**")
    if failed:
        lines.append("")
        lines.append("Failed gates: " + ", ".join(failed))
    lines.extend(
        [
            "",
            "Candidate bytes are the compressed data-file sizes selected by LakeIndex; baseline "
            "bytes are the adapter's counted full-scan bytes (data, footers and page indexes as "
            "read). `total ms = lookup ms + accelerated scan ms`; `speedup` compares it with the "
            "same adapter's full-scan baseline. No speedup gate is applied — bytes, rows and "
            "latency are reported separately.",
            "",
        ]
    )
    return "\n".join(lines)


def format_bytes(value: Any) -> str:
    if value is None:
        return "n/a"
    number = float(value)
    if abs(number) >= 1_000_000:
        return f"{number / 1_000_000:.2f} MB"
    if abs(number) >= 1_000:
        return f"{number / 1_000:.1f} kB"
    return f"{number:.0f} B"


def format_ratio(value: Any) -> str:
    return "n/a" if value is None else f"{float(value):.3f}"


def format_pct(value: Any) -> str:
    return "n/a" if value is None else f"{float(value) * 100:.1f}%"


def format_speedup(value: Any) -> str:
    return "n/a" if value is None else f"{float(value):.2f}x"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Run the five quickstart queries through lakeindex-adapter and compare with its "
            "same-reader full-scan baseline."
        )
    )
    parser.add_argument(
        "--table",
        default=DEFAULT_TABLE,
        help="Iceberg table namespace.name (default: nyc.taxi).",
    )
    parser.add_argument(
        "--out",
        default=None,
        help="Results JSON path (default: quickstart/adapter-results.json).",
    )
    parser.add_argument(
        "--report",
        default=None,
        help="Markdown report path (default: quickstart/adapter-results.md).",
    )
    parser.add_argument("--measured-runs", type=int, default=MEASURED_RUNS)
    parser.add_argument("--timeout-seconds", type=int, default=120)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.measured_runs <= 0:
        raise SystemExit("--measured-runs must be positive")
    cfg = qsconfig.from_env()
    out_path = (
        Path(args.out).resolve()
        if args.out
        else cfg.quickstart_dir / "adapter-results.json"
    )
    report_path = (
        Path(args.report).resolve()
        if args.report
        else out_path.with_suffix(".md")
    )
    payload = run_experiment(
        cfg,
        table_identifier=args.table,
        measured_runs=args.measured_runs,
        timeout_seconds=args.timeout_seconds,
    )
    write_json_atomic(out_path, payload)
    write_text_atomic(report_path, render_markdown(payload))

    print(
        f"{'query':<40} {'cand':>7} {'base MB':>9} {'acc MB':>9} {'bytes':>8} "
        f"{'rows':>8} {'lookup':>8} {'total':>8} {'base ms':>9} {'speedup':>8} {'eq':>4}"
    )
    for query in payload["queries"]:
        base = query["baseline"]
        acc = query["accelerated"]
        print(
            f"{query['query_id']:<40} "
            f"{query['candidate_files']}/{query['total_files']:<4} "
            f"{format_bytes(base.get('bytesFetched')):>9} "
            f"{format_bytes(acc.get('bytesFetched')):>9} "
            f"{format_ratio(query.get('bytes_ratio')):>8} "
            f"{format_pct(query.get('rows_reduction_fraction')):>8} "
            f"{query['lookup_latency_ms']:>8.2f} "
            f"{query['accelerated_total_ms']:>8.1f} "
            f"{float(base.get('elapsedMs') or 0):>9.1f} "
            f"{format_speedup(query.get('speedup_vs_adapter_baseline')):>8} "
            f"{'yes' if query['equivalent'] else 'NO':>4}"
        )
    failed = [name for name, ok in payload["gate_checks"].items() if not ok]
    if failed:
        print("FAILED gate checks: " + ", ".join(failed))
    else:
        print("all gate checks passed")
    print(f"results: {out_path}")
    print(f"report: {report_path}")
    return 0 if payload["all_gates_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
