# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Build LakeIndex sidecar indexes for the quickstart NYC TLC table.

Field IDs are resolved at runtime from the Iceberg table schema (never
hardcoded). The script runs ``lakeindex sync`` (read-only inventory) and the
one-shot ``lakeindex index build`` through Docker Compose, verifies coverage is
complete for all 12 files (registry ``index status`` plus protocol v1 lookup
coverage), measures the one-shot container's peak memory from its cgroup and
records everything in ``quickstart/.cache/index-build-manifest.json``.
"""

from __future__ import annotations

import argparse
import json
import re
import shlex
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

BUILD_LINE = re.compile(
    r"index build: (?P<table>\S+) uuid=(?P<uuid>[0-9a-fA-F-]+) "
    r"snapshot=(?P<snapshot>\d+) considered=(?P<considered>\d+) "
    r"indexed=(?P<indexed>\d+) skipped=(?P<skipped>\d+) "
    r"failed=(?P<failed>\d+) artifacts=(?P<artifacts>\d+) "
    r"bytes_read=(?P<bytes_read>\d+)"
)
PEAK_LINE = re.compile(r"^__CGROUP_MEMORY_PEAK_BYTES__\s+(\d+)\s*$")
MAX_LINE = re.compile(r"^__CGROUP_MEMORY_MAX_BYTES__\s+(\S+)\s*$")


def resolve_fields(state: iceberg_state.SnapshotState) -> dict[str, Any]:
    """Resolve query field IDs and equality/bloom fields from the Iceberg schema."""
    used_names: list[str] = []
    for case in queries.QUERY_CASES:
        for column in case.projected_columns:
            if column not in used_names:
                used_names.append(column)
        for predicate in case.predicates:
            if predicate.field_name not in used_names:
                used_names.append(predicate.field_name)
    missing = sorted(name for name in used_names if name not in state.schema_field_ids)
    if missing:
        raise SystemExit(
            "query columns are missing from the Iceberg schema: " + ", ".join(missing)
        )
    equality_names: list[str] = []
    for case in queries.QUERY_CASES:
        for predicate in case.predicates:
            if predicate.op == "eq" and predicate.field_name not in equality_names:
                equality_names.append(predicate.field_name)
    fields = sorted(
        ((state.schema_field_ids[name], name) for name in used_names),
        key=lambda item: item[0],
    )
    bloom_fields = sorted(
        ((state.schema_field_ids[name], name) for name in equality_names),
        key=lambda item: item[0],
    )
    return {
        "field_ids": [field_id for field_id, _ in fields],
        "fields": [
            {
                "field_id": field_id,
                "name": name,
                "iceberg_type": state.schema_types.get(name, ""),
            }
            for field_id, name in fields
        ],
        "bloom_field_ids": [field_id for field_id, _ in bloom_fields],
        "bloom_fields": [
            {
                "field_id": field_id,
                "name": name,
                "iceberg_type": state.schema_types.get(name, ""),
            }
            for field_id, name in bloom_fields
        ],
    }


def parse_build_output(stdout: str) -> dict[str, Any] | None:
    matches = list(BUILD_LINE.finditer(stdout))
    if not matches:
        return None
    match = matches[-1]
    return {
        "table": match.group("table"),
        "table_uuid": match.group("uuid"),
        "snapshot_id": int(match.group("snapshot")),
        "files_considered": int(match.group("considered")),
        "files_indexed": int(match.group("indexed")),
        "files_skipped": int(match.group("skipped")),
        "files_failed": int(match.group("failed")),
        "artifacts_written": int(match.group("artifacts")),
        "bytes_read": int(match.group("bytes_read")),
    }


def parse_cgroup_lines(stdout: str) -> tuple[int | None, int | None, str | None]:
    peak: int | None = None
    maximum: int | None = None
    maximum_text: str | None = None
    for line in stdout.splitlines():
        peak_match = PEAK_LINE.match(line.strip())
        if peak_match:
            peak = int(peak_match.group(1))
        max_match = MAX_LINE.match(line.strip())
        if max_match:
            maximum_text = max_match.group(1)
            if maximum_text.isdigit():
                maximum = int(maximum_text)
    return peak, maximum, maximum_text


def run_compose(cfg: qsconfig.QuickstartConfig, extra: list[str]) -> subprocess.CompletedProcess[str]:
    command = docker_memory.compose_base_command(cfg.repo_root) + extra
    proc = subprocess.run(
        command,
        cwd=str(cfg.repo_root),
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout)
        sys.stderr.write(proc.stderr)
        raise SystemExit(f"command failed (exit {proc.returncode}): {' '.join(command)}")
    return proc


def build_shell_script(
    build_args: list[str],
) -> str:
    quoted = " ".join(shlex.quote(argument) for argument in build_args)
    return "\n".join(
        [
            "set -o pipefail",
            f"/opt/lakeindex/lakeindex {quoted}",
            "rc=$?",
            "if [ -r /sys/fs/cgroup/memory.peak ]; then",
            "  printf '__CGROUP_MEMORY_PEAK_BYTES__ %s\\n' \"$(cat /sys/fs/cgroup/memory.peak)\"",
            "fi",
            "if [ -r /sys/fs/cgroup/memory.max ]; then",
            "  printf '__CGROUP_MEMORY_MAX_BYTES__ %s\\n' \"$(cat /sys/fs/cgroup/memory.max)\"",
            "fi",
            "exit $rc",
        ]
    )


def verify_status(
    status: dict[str, Any],
    state: iceberg_state.SnapshotState,
    resolved: dict[str, Any],
    namespace: str,
    table_name: str,
) -> dict[str, Any]:
    tables = [
        entry
        for entry in status.get("tables", [])
        if entry.get("namespace") == namespace and entry.get("tableName") == table_name
    ]
    by_type = {entry.get("indexType"): entry for entry in tables}
    expected_counts = {
        "range-blocks": state.total_files * len(resolved["field_ids"]),
        "xray": state.total_files * len(resolved["field_ids"]),
        "synopsis": state.total_files * len(resolved["field_ids"]),
        "bloom-blocks": state.total_files * len(resolved["bloom_field_ids"]),
    }
    checks: dict[str, Any] = {"expected_artifact_counts": expected_counts, "by_index_type": {}}
    ok = True
    for index_type, expected in expected_counts.items():
        entry = by_type.get(index_type)
        artifacts = int(entry.get("artifacts", 0)) if entry else 0
        checks["by_index_type"][index_type] = {
            "present": entry is not None,
            "artifacts": artifacts,
            "artifact_bytes": int(entry.get("artifactBytes", 0)) if entry else 0,
            "expected_artifacts": expected,
            "matches": artifacts == expected,
        }
        if entry is None or artifacts != expected:
            ok = False
    ingest_entries = [
        entry
        for entry in status.get("ingest", [])
        if entry.get("namespace") == namespace and entry.get("tableName") == table_name
    ]
    ingest = ingest_entries[-1] if ingest_entries else None
    checks["ingest"] = ingest
    if ingest is None:
        ok = False
    else:
        last_snapshot = ingest.get("lastSnapshotId")
        if last_snapshot is not None and int(last_snapshot) != state.snapshot_id:
            ok = False
        if int(ingest.get("filesConsidered", 0)) != state.total_files:
            ok = False
        if int(ingest.get("filesFailed", 0)) != 0:
            ok = False
    checks["ok"] = ok
    return checks


def verify_lookup_coverage(
    cfg: qsconfig.QuickstartConfig,
    state: iceberg_state.SnapshotState,
    namespace: str,
    table_name: str,
) -> dict[str, Any]:
    bound_cases = queries.bind_query_cases(state.schema_field_ids)
    client = lakeindex_client.LakeIndexClient(
        cfg.host.lakeindex_url,
        auth_token=cfg.credentials.lakeindex_lookup_token,
    )
    checks: list[dict[str, Any]] = []
    all_ok = True
    for case in queries.QUERY_CASES:
        bound = bound_cases[case.query_id]
        for predicate in bound.predicates:
            predicate_body = lakeindex_client.build_predicate(
                predicate.field_id,
                predicate.op,
                predicate.literal.type,
                predicate.literal.value,
            )
            request = lakeindex_client.build_lookup_request(
                table=f"{namespace}.{table_name}",
                snapshot_id=state.snapshot_id,
                predicate=predicate_body,
                fields=bound.projected_field_ids,
                table_uuid=state.table_uuid,
            )
            try:
                response = client.lookup(request)
                validation = lakeindex_client.validate_lookup_response(
                    response,
                    expected_table_uuid=state.table_uuid,
                    expected_snapshot_id=state.snapshot_id,
                    authoritative_files=state.authoritative_files,
                )
                ok = validation.ok and response.coverage.complete and not response.truncated
                record = {
                    "query_id": case.query_id,
                    "field_id": predicate.field_id,
                    "field_name": predicate.field_name,
                    "op": predicate.op,
                    "literal_type": predicate.literal.type,
                    "ok": ok,
                    "fallback_reason": validation.fallback_reason,
                    "coverage": {
                        "total_files": response.coverage.total_files,
                        "indexed_files": response.coverage.indexed_files,
                        "fallback_files": response.coverage.fallback_files,
                        "pruned_files": response.coverage.pruned_files,
                        "complete": response.coverage.complete,
                    },
                    "truncated": response.truncated,
                    "candidate_file_count": len(validation.candidate_files),
                }
            except lakeindex_client.LakeIndexClientError as exc:
                ok = False
                record = {
                    "query_id": case.query_id,
                    "field_id": predicate.field_id,
                    "field_name": predicate.field_name,
                    "op": predicate.op,
                    "literal_type": predicate.literal.type,
                    "ok": False,
                    "error": lakeindex_client.client_error_reason(exc),
                }
            checks.append(record)
            if not ok:
                all_ok = False
    return {"ok": all_ok, "predicate_checks": checks}


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    tmp.replace(path)


def build_indexes(
    cfg: qsconfig.QuickstartConfig,
    manifest_path: Path,
    table_identifier: str = "nyc.taxi",
) -> int:
    namespace, dot, table_name = table_identifier.partition(".")
    if not dot or not namespace or not table_name or "." in table_name:
        raise SystemExit("--table must be namespace.name")
    reader = iceberg_state.IcebergTableReader(cfg, table_identifier)
    state = reader.load_state()
    resolved = resolve_fields(state)
    fields_arg = ",".join(str(field_id) for field_id in resolved["field_ids"])
    bloom_arg = ",".join(str(field_id) for field_id in resolved["bloom_field_ids"])
    build_args = [
        "index",
        "build",
        "--catalog",
        "polaris",
        "--table",
        table_identifier,
        "--fields",
        fields_arg,
    ]
    if bloom_arg:
        build_args.extend(["--bloom-fields", bloom_arg])

    print(
        "resolved fields from Iceberg schema: "
        + ", ".join(f"{item['name']}={item['field_id']}" for item in resolved["fields"])
    )
    if resolved["bloom_fields"]:
        print(
            "bloom fields (equality predicates): "
            + ", ".join(
                f"{item['name']}={item['field_id']}" for item in resolved["bloom_fields"]
            )
        )

    sync_proc = run_compose(
        cfg,
        [
            "run",
            "--rm",
            "--no-deps",
            "lakeindex",
            "sync",
            "--catalog",
            "polaris",
            "--namespace",
            namespace,
        ],
    )

    wrapper = build_shell_script(build_args)
    started = time.perf_counter()
    build_proc = run_compose(
        cfg,
        [
            "run",
            "--rm",
            "--no-deps",
            "--entrypoint",
            "/bin/bash",
            "lakeindex",
            "-c",
            wrapper,
        ],
    )
    build_elapsed_seconds = round(time.perf_counter() - started, 3)
    build_parsed = parse_build_output(build_proc.stdout)
    if build_parsed is None:
        sys.stderr.write(build_proc.stdout)
        sys.stderr.write(build_proc.stderr)
        raise SystemExit("could not parse index build output")
    peak_bytes, max_bytes, max_text = parse_cgroup_lines(build_proc.stdout)
    if build_parsed["files_failed"] != 0:
        raise SystemExit(f"index build reported failed files: {build_parsed}")

    incremental_proc = run_compose(
        cfg,
        ["run", "--rm", "--no-deps", "lakeindex", *build_args],
    )
    incremental_parsed = parse_build_output(incremental_proc.stdout)
    if incremental_parsed is None:
        sys.stderr.write(incremental_proc.stdout)
        sys.stderr.write(incremental_proc.stderr)
        raise SystemExit("could not parse incremental index build output")
    if incremental_parsed["files_failed"] != 0:
        raise SystemExit(f"incremental index build reported failed files: {incremental_parsed}")

    bound_state = reader.load_state()
    if bound_state.snapshot_id != state.snapshot_id:
        raise SystemExit("table snapshot changed while building sidecar indexes")

    status = lakeindex_client.LakeIndexClient(
        cfg.host.lakeindex_url,
        auth_token=cfg.credentials.lakeindex_lookup_token,
    ).status()
    status_checks = verify_status(status, bound_state, resolved, namespace, table_name)
    coverage_checks = verify_lookup_coverage(
        cfg, bound_state, namespace, table_name
    )

    cap_bytes = docker_memory.SERVICE_CAPS_MIB["lakeindex"] * 1024 * 1024
    peak_within_cap = peak_bytes is not None and peak_bytes <= cap_bytes
    if max_bytes is not None and max_bytes > cap_bytes:
        peak_within_cap = False

    coverage_already_existed = (
        build_parsed["files_indexed"] == 0
        and build_parsed["files_skipped"] == state.total_files
    )
    peak_scope = "incremental_no_work" if coverage_already_existed else "fresh_or_partial_build"
    manifest: dict[str, Any] = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "table": table_identifier,
        "table_uuid": bound_state.table_uuid,
        "snapshot_id": bound_state.snapshot_id,
        "total_files": bound_state.total_files,
        "resolved_fields": resolved["fields"],
        "resolved_bloom_fields": resolved["bloom_fields"],
        "sync": {
            "command": f"index sync --catalog polaris --namespace {namespace}",
            "stdout": sync_proc.stdout.strip(),
        },
        "build_command": "index build --catalog polaris --table "
        + table_identifier
        + f" --fields {fields_arg}"
        + (f" --bloom-fields {bloom_arg}" if bloom_arg else ""),
        "coverage_already_existed": coverage_already_existed,
        "build_runs": [
            {
                "kind": "first_run",
                "parsed": build_parsed,
                "elapsed_seconds": build_elapsed_seconds,
                "cgroup_memory_peak_bytes": peak_bytes,
                "cgroup_memory_peak_mb": docker_memory.bytes_to_mib(peak_bytes),
                "cgroup_memory_max_bytes": max_bytes,
                "cgroup_memory_max_text": max_text,
                "one_shot_cap_bytes": cap_bytes,
                "within_one_shot_cap": peak_within_cap,
            },
            {
                "kind": "second_run_incremental_rerun",
                "parsed": incremental_parsed,
            },
        ],
        "one_shot_build_peak_rss_mb": docker_memory.bytes_to_mib(peak_bytes),
        "one_shot_build_peak_rss_bytes": peak_bytes,
        "one_shot_build_peak_scope": peak_scope,
        "one_shot_build_within_cap": peak_within_cap,
        "one_shot_cap_mib": docker_memory.SERVICE_CAPS_MIB["lakeindex"],
        "index_status": status,
        "index_status_checks": status_checks,
        "lookup_coverage_checks": coverage_checks,
    }
    write_json(manifest_path, manifest)

    print(
        "build: "
        f"considered={build_parsed['files_considered']} "
        f"indexed={build_parsed['files_indexed']} "
        f"skipped={build_parsed['files_skipped']} "
        f"failed={build_parsed['files_failed']} "
        f"artifacts={build_parsed['artifacts_written']} "
        f"bytes_read={build_parsed['bytes_read']} "
        f"elapsed_s={build_elapsed_seconds}"
    )
    print(
        "incremental rerun: "
        f"considered={incremental_parsed['files_considered']} "
        f"indexed={incremental_parsed['files_indexed']} "
        f"skipped={incremental_parsed['files_skipped']} "
        f"failed={incremental_parsed['files_failed']} "
        f"artifacts={incremental_parsed['artifacts_written']} "
        f"bytes_read={incremental_parsed['bytes_read']}"
    )
    print(
        f"one-shot build peak memory: {docker_memory.bytes_to_mib(peak_bytes)} MiB "
        f"scope={peak_scope} "
        f"(cap {docker_memory.SERVICE_CAPS_MIB['lakeindex']} MiB, within cap={peak_within_cap})"
    )
    print(
        f"index status checks ok={status_checks['ok']}; "
        f"lookup coverage ok={coverage_checks['ok']} "
        f"({len(coverage_checks['predicate_checks'])} predicate checks)"
    )
    print(f"manifest: {manifest_path}")

    ok = status_checks["ok"] and coverage_checks["ok"] and peak_within_cap
    return 0 if ok else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Build and verify LakeIndex sidecar indexes for a quickstart table."
    )
    parser.add_argument(
        "--table",
        default="nyc.taxi",
        help="Iceberg table namespace.name (default: nyc.taxi).",
    )
    parser.add_argument(
        "--manifest",
        default=None,
        help="Manifest path (default: quickstart/.cache/index-build-manifest.json).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    cfg = qsconfig.from_env()
    manifest_path = (
        Path(args.manifest).resolve()
        if args.manifest is not None
        else cfg.cache_dir / "index-build-manifest.json"
    )
    return build_indexes(cfg, manifest_path, args.table)


if __name__ == "__main__":
    raise SystemExit(main())
