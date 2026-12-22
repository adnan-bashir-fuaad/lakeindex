# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""LakeIndex-assisted planning for the quickstart queries.

Planning calls the LakeIndex lookup service once per predicate against the
exact current Iceberg snapshot, validates every response against the
authoritative Iceberg file list, and intersects the predicate candidate file
sets at file level (row ranges are reported but never intersected or enforced).
Any doubt - incomplete coverage, fallback candidates, truncation, stale
snapshot, delete files, unknown paths, protocol or transport errors,
unsupported predicates - fails closed to the Iceberg baseline scan.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Callable, Sequence

import lakeindex_client as client_mod
from iceberg_state import SnapshotState
from queries import BoundQueryCase


@dataclass(frozen=True)
class PredicateLookupResult:
    field_id: int
    field_name: str
    op: str
    literal_type: str
    status: str  # "ok" | "fallback"
    fallback_reason: str | None
    coverage: dict[str, Any] | None
    truncated: bool | None
    candidate_files: tuple[str, ...]
    estimated_rows_by_file: dict[str, int]
    estimated_rows_total: int | None
    response_candidate_count: int | None
    row_range_count: int | None
    byte_range_count: int | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "field_id": self.field_id,
            "field_name": self.field_name,
            "op": self.op,
            "literal_type": self.literal_type,
            "status": self.status,
            "fallback_reason": self.fallback_reason,
            "coverage": self.coverage,
            "truncated": self.truncated,
            "candidate_files": list(self.candidate_files),
            "candidate_file_count": len(self.candidate_files),
            "estimated_rows_by_file": dict(self.estimated_rows_by_file),
            "estimated_rows_total": self.estimated_rows_total,
            "response_candidate_count": self.response_candidate_count,
            "row_range_count": self.row_range_count,
            "byte_range_count": self.byte_range_count,
        }


@dataclass(frozen=True)
class AssistedPlan:
    query_id: str
    fallback: bool
    fallback_reason: str | None
    execution_kind: str
    snapshot_id: int
    table_uuid: str
    total_files: int
    candidate_files: tuple[str, ...]
    lookup_candidate_files: tuple[str, ...]
    candidate_estimated_rows: int | None
    predicate_results: tuple[PredicateLookupResult, ...]
    sql: str
    replanned: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "fallback": self.fallback,
            "fallback_reason": self.fallback_reason,
            "execution_kind": self.execution_kind,
            "snapshot_id": self.snapshot_id,
            "table_uuid": self.table_uuid,
            "total_files": self.total_files,
            "candidate_files": list(self.candidate_files),
            "candidate_file_count": len(self.candidate_files),
            "lookup_candidate_files": list(self.lookup_candidate_files),
            "lookup_candidate_file_count": len(self.lookup_candidate_files),
            "candidate_estimated_rows": self.candidate_estimated_rows,
            "predicate_results": [result.to_dict() for result in self.predicate_results],
            "sql": self.sql,
            "replanned": self.replanned,
        }


def sql_string_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def read_parquet_call(paths: Sequence[str]) -> str:
    """Render a DuckDB ``read_parquet([...])`` call for host-accessible S3 URLs."""
    if not paths:
        raise ValueError("read_parquet requires at least one candidate file")
    rendered: list[str] = []
    for path in paths:
        if not isinstance(path, str) or not path.startswith("s3://") or len(path) <= 5:
            raise ValueError("candidate path is not an s3:// URL")
        if any(ord(character) < 32 for character in path):
            raise ValueError("candidate path contains control characters")
        rendered.append(sql_string_literal(path))
    return "read_parquet([" + ", ".join(rendered) + "])"


def _authoritative_files(state: SnapshotState) -> dict[str, int]:
    return state.authoritative_files


def _all_files(state: SnapshotState) -> tuple[str, ...]:
    return tuple(sorted(state.authoritative_files))


def _fallback_plan(
    case: BoundQueryCase,
    state: SnapshotState,
    table_ref: str,
    reason: str,
    *,
    predicate_results: Sequence[PredicateLookupResult] = (),
    lookup_candidate_files: Sequence[str] = (),
    replanned: bool = False,
) -> AssistedPlan:
    return AssistedPlan(
        query_id=case.query_id,
        fallback=True,
        fallback_reason=reason,
        execution_kind="iceberg_baseline_fallback",
        snapshot_id=state.snapshot_id,
        table_uuid=state.table_uuid,
        total_files=state.total_files,
        candidate_files=_all_files(state),
        lookup_candidate_files=tuple(sorted(lookup_candidate_files)),
        candidate_estimated_rows=None,
        predicate_results=tuple(predicate_results),
        sql=case.render_sql(table_ref),
        replanned=replanned,
    )


def _failed_predicate_result(
    field_id: int,
    field_name: str,
    op: str,
    literal_type: str,
    reason: str,
    coverage: dict[str, Any] | None = None,
    truncated: bool | None = None,
) -> PredicateLookupResult:
    return PredicateLookupResult(
        field_id=field_id,
        field_name=field_name,
        op=op,
        literal_type=literal_type,
        status="fallback",
        fallback_reason=reason,
        coverage=coverage,
        truncated=truncated,
        candidate_files=(),
        estimated_rows_by_file={},
        estimated_rows_total=None,
        response_candidate_count=None,
        row_range_count=None,
        byte_range_count=None,
    )


def _plan_once(
    case: BoundQueryCase,
    state: SnapshotState,
    client: client_mod.LakeIndexClient,
    *,
    project_fields: Sequence[int],
    table_identifier: str,
    table_ref: str,
) -> AssistedPlan:
    if state.delete_file_count != 0:
        return _fallback_plan(case, state, table_ref, "delete_files_present")
    authoritative = _authoritative_files(state)
    if state.total_files == 0:
        return _fallback_plan(case, state, table_ref, "no_data_files")
    predicate_results: list[PredicateLookupResult] = []
    candidate_sets: list[set[str]] = []
    estimates: list[dict[str, int]] = []
    for predicate in case.predicates:
        literal_type = predicate.literal.type
        if not client_mod.is_supported_operator(predicate.op) or not (
            client_mod.is_supported_literal_type(literal_type)
        ):
            failed = _failed_predicate_result(
                predicate.field_id,
                predicate.field_name,
                predicate.op,
                literal_type,
                "unsupported_predicate",
            )
            predicate_results.append(failed)
            return _fallback_plan(
                case,
                state,
                table_ref,
                "unsupported_predicate",
                predicate_results=predicate_results,
            )
        try:
            predicate_body = client_mod.build_predicate(
                predicate.field_id,
                predicate.op,
                literal_type,
                predicate.literal.value,
            )
            request = client_mod.build_lookup_request(
                table=table_identifier,
                snapshot_id=state.snapshot_id,
                predicate=predicate_body,
                fields=project_fields,
                table_uuid=state.table_uuid,
            )
        except client_mod.ProtocolError:
            failed = _failed_predicate_result(
                predicate.field_id,
                predicate.field_name,
                predicate.op,
                literal_type,
                "unsupported_predicate",
            )
            predicate_results.append(failed)
            return _fallback_plan(
                case,
                state,
                table_ref,
                "unsupported_predicate",
                predicate_results=predicate_results,
            )
        try:
            response = client.lookup(request)
        except client_mod.LakeIndexClientError as exc:
            reason = client_mod.client_error_reason(exc)
            failed = _failed_predicate_result(
                predicate.field_id,
                predicate.field_name,
                predicate.op,
                literal_type,
                reason,
            )
            predicate_results.append(failed)
            return _fallback_plan(
                case,
                state,
                table_ref,
                reason,
                predicate_results=predicate_results,
            )
        validation = client_mod.validate_lookup_response(
            response,
            expected_table_uuid=state.table_uuid,
            expected_snapshot_id=state.snapshot_id,
            authoritative_files=authoritative,
        )
        coverage_dict = {
            "total_files": response.coverage.total_files,
            "indexed_files": response.coverage.indexed_files,
            "fallback_files": response.coverage.fallback_files,
            "pruned_files": response.coverage.pruned_files,
            "complete": response.coverage.complete,
        }
        if not validation.ok:
            reason = validation.fallback_reason or "invalid_response"
            failed = _failed_predicate_result(
                predicate.field_id,
                predicate.field_name,
                predicate.op,
                literal_type,
                reason,
                coverage=coverage_dict,
                truncated=response.truncated,
            )
            predicate_results.append(failed)
            return _fallback_plan(
                case,
                state,
                table_ref,
                reason,
                predicate_results=predicate_results,
            )
        estimated_total = sum(validation.estimated_rows_by_file.values())
        row_range_count = sum(len(candidate.row_ranges) for candidate in response.candidates)
        byte_range_count = sum(len(candidate.byte_ranges) for candidate in response.candidates)
        predicate_results.append(
            PredicateLookupResult(
                field_id=predicate.field_id,
                field_name=predicate.field_name,
                op=predicate.op,
                literal_type=literal_type,
                status="ok",
                fallback_reason=None,
                coverage=coverage_dict,
                truncated=response.truncated,
                candidate_files=validation.candidate_files,
                estimated_rows_by_file=dict(validation.estimated_rows_by_file),
                estimated_rows_total=estimated_total,
                response_candidate_count=len(response.candidates),
                row_range_count=row_range_count,
                byte_range_count=byte_range_count,
            )
        )
        candidate_sets.append(set(validation.candidate_files))
        estimates.append(validation.estimated_rows_by_file)

    selected = sorted(set.intersection(*candidate_sets)) if candidate_sets else []
    if not selected:
        return _fallback_plan(
            case,
            state,
            table_ref,
            "empty_candidate_set",
            predicate_results=predicate_results,
            lookup_candidate_files=selected,
        )
    try:
        table_function = read_parquet_call(selected)
    except ValueError:
        return _fallback_plan(
            case,
            state,
            table_ref,
            "unsupported_candidate_path",
            predicate_results=predicate_results,
            lookup_candidate_files=selected,
        )
    conservative_estimate: int | None = None
    if estimates and all(all(path in estimate for path in selected) for estimate in estimates):
        conservative_estimate = sum(
            min(estimate[path] for estimate in estimates) for path in selected
        )
    return AssistedPlan(
        query_id=case.query_id,
        fallback=False,
        fallback_reason=None,
        execution_kind="read_parquet",
        snapshot_id=state.snapshot_id,
        table_uuid=state.table_uuid,
        total_files=state.total_files,
        candidate_files=tuple(selected),
        lookup_candidate_files=tuple(selected),
        candidate_estimated_rows=conservative_estimate,
        predicate_results=tuple(predicate_results),
        sql=case.render_sql(table_function),
        replanned=False,
    )


def plan_query(
    case: BoundQueryCase,
    state: SnapshotState,
    client: client_mod.LakeIndexClient,
    *,
    project_fields: Sequence[int],
    table_identifier: str,
    table_ref: str,
    snapshot_check: Callable[[], int] | None = None,
    reload_state: Callable[[], SnapshotState] | None = None,
) -> AssistedPlan:
    """Plan one query and re-check the current snapshot immediately before execution."""
    current_state = state
    replanned = False
    while True:
        plan = _plan_once(
            case,
            current_state,
            client,
            project_fields=project_fields,
            table_identifier=table_identifier,
            table_ref=table_ref,
        )
        if plan.fallback or snapshot_check is None:
            return replace(plan, replanned=replanned)
        try:
            current_snapshot = snapshot_check()
        except Exception:
            return _fallback_plan(
                case,
                current_state,
                table_ref,
                "snapshot_check_failed",
                predicate_results=plan.predicate_results,
                lookup_candidate_files=plan.lookup_candidate_files,
                replanned=replanned,
            )
        if current_snapshot == current_state.snapshot_id:
            return replace(plan, replanned=replanned)
        if not replanned and reload_state is not None:
            try:
                current_state = reload_state()
            except Exception:
                return _fallback_plan(
                    case,
                    current_state,
                    table_ref,
                    "snapshot_reload_failed",
                    predicate_results=plan.predicate_results,
                    lookup_candidate_files=plan.lookup_candidate_files,
                    replanned=True,
                )
            replanned = True
            continue
        return _fallback_plan(
            case,
            current_state,
            table_ref,
            "snapshot_changed",
            predicate_results=plan.predicate_results,
            lookup_candidate_files=plan.lookup_candidate_files,
            replanned=replanned,
        )
