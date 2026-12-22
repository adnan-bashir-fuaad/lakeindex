# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Minimal Python client and validator for the LakeIndex protocol v1.

This module uses only the standard library and ``requests``. It builds
``POST /v1/lookup`` requests from typed predicates, converts query literals
into the wire representation (timestamps as epoch microseconds, dates as epoch
days, decimals to finite numbers), parses responses strictly and validates
them against the authoritative Iceberg snapshot file list before a caller
trusts a candidate set.

The client never logs or includes the optional bearer token or request
literals in error messages.
"""

from __future__ import annotations

import json
import math
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Mapping, Sequence

import requests

PROTOCOL_VERSION = 1
SUPPORTED_OPS = frozenset({"lt", "le", "gt", "ge", "eq"})
SUPPORTED_LITERAL_TYPES = frozenset({"int", "long", "double", "date", "timestamp", "string"})
DEFAULT_TIMEOUT_SECONDS = 30.0

_EPOCH_DATE = date(1970, 1, 1)
_EPOCH_DATETIME = datetime(1970, 1, 1, tzinfo=timezone.utc)
_INT32_MIN, _INT32_MAX = -(2**31), 2**31 - 1
_INT64_MIN, _INT64_MAX = -(2**63), 2**63 - 1


class LakeIndexClientError(RuntimeError):
    """Base class for client-side failures."""


class ProtocolError(LakeIndexClientError):
    """The request literal/type is unsupported or a response is malformed."""


class LookupTransportError(LakeIndexClientError):
    """The lookup HTTP request could not be completed."""


class LookupHTTPError(LakeIndexClientError):
    """The lookup service returned a non-200 response."""

    def __init__(self, status_code: int, code: str | None = None) -> None:
        self.status_code = int(status_code)
        self.code = code
        detail = f"lookup service returned HTTP {self.status_code}"
        if code:
            detail += f" ({code})"
        super().__init__(detail)


def is_supported_operator(op: str) -> bool:
    return op in SUPPORTED_OPS


def is_supported_literal_type(literal_type: str) -> bool:
    return literal_type.lower() in SUPPORTED_LITERAL_TYPES


def _require_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ProtocolError(f"{name} must be an integer")
    return value


def date_to_epoch_days(value: Any) -> int:
    """Convert a date, datetime, ISO date string or epoch-day integer to epoch days."""
    if isinstance(value, bool):
        raise ProtocolError("date literal value must be a date or yyyy-MM-dd")
    if isinstance(value, int):
        return value
    if isinstance(value, datetime):
        return (value.date() - _EPOCH_DATE).days
    if isinstance(value, date):
        return (value - _EPOCH_DATE).days
    if isinstance(value, str):
        try:
            parsed = date.fromisoformat(value)
        except ValueError as exc:
            raise ProtocolError("date literal value must be a date or yyyy-MM-dd") from exc
        return (parsed - _EPOCH_DATE).days
    raise ProtocolError("date literal value must be a date or yyyy-MM-dd")


def timestamp_to_epoch_micros(value: Any) -> int:
    """Convert a datetime, ISO timestamp string or epoch-micro integer to epoch micros.

    Naive timestamps are interpreted as UTC, matching Parquet ``timestamp[us]``
    values compared as raw integer microseconds since the Unix epoch.
    """
    if isinstance(value, bool):
        raise ProtocolError("timestamp literal value must be an ISO timestamp or epoch microseconds")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError as exc:
            raise ProtocolError(
                "timestamp literal value must be an ISO timestamp or epoch microseconds"
            ) from exc
    elif isinstance(value, datetime):
        parsed = value
    else:
        raise ProtocolError(
            "timestamp literal value must be an ISO timestamp or epoch microseconds"
        )
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    else:
        parsed = parsed.astimezone(timezone.utc)
    delta = parsed - _EPOCH_DATETIME
    return (
        (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
    )


def _integral_number(value: Any, name: str, minimum: int, maximum: int) -> int:
    if isinstance(value, bool):
        raise ProtocolError(f"{name} literal value must be an integer")
    if isinstance(value, int):
        number = value
    elif isinstance(value, Decimal):
        if value != value.to_integral_value():
            raise ProtocolError(f"{name} literal value must be an integer")
        number = int(value)
    else:
        raise ProtocolError(f"{name} literal value must be an integer")
    if number < minimum or number > maximum:
        raise ProtocolError(f"{name} literal value is out of range")
    return number


def _double_number(value: Any) -> float:
    if isinstance(value, bool):
        raise ProtocolError("double literal value must be a finite number")
    if isinstance(value, (int, float, Decimal)):
        number = float(value)
    else:
        raise ProtocolError("double literal value must be a finite number")
    if math.isnan(number) or math.isinf(number):
        raise ProtocolError("double literal value must be a finite number")
    return number


def normalize_literal(literal_type: str, value: Any) -> dict[str, Any]:
    """Return the wire literal object for a typed query literal."""
    if not isinstance(literal_type, str):
        raise ProtocolError("literal type must be a string")
    kind = literal_type.strip().lower()
    if kind == "int":
        return {"type": "int", "value": _integral_number(value, "int", _INT32_MIN, _INT32_MAX)}
    if kind == "long":
        return {"type": "long", "value": _integral_number(value, "long", _INT64_MIN, _INT64_MAX)}
    if kind == "double":
        return {"type": "double", "value": _double_number(value)}
    if kind == "date":
        return {"type": "date", "value": date_to_epoch_days(value)}
    if kind == "timestamp":
        return {"type": "timestamp", "value": timestamp_to_epoch_micros(value)}
    if kind == "string":
        if not isinstance(value, str):
            raise ProtocolError("string literal value must be a string")
        return {"type": "string", "value": value}
    raise ProtocolError(f"unsupported literal type: {literal_type!r}")


def build_predicate(
    field_id: int,
    op: str,
    literal_type: str,
    literal_value: Any,
) -> dict[str, Any]:
    """Build one protocol comparison predicate."""
    field_id = _require_int(field_id, "fieldId")
    if field_id <= 0:
        raise ProtocolError("fieldId must be a positive integer")
    if not isinstance(op, str) or op not in SUPPORTED_OPS:
        raise ProtocolError(f"unsupported predicate operator: {op!r}")
    return {
        "fieldId": field_id,
        "op": op,
        "literal": normalize_literal(literal_type, literal_value),
    }


def build_lookup_request(
    *,
    table: str,
    snapshot_id: int,
    predicate: dict[str, Any] | None = None,
    fields: Sequence[int] = (),
    table_uuid: str | None = None,
) -> dict[str, Any]:
    """Build a ``POST /v1/lookup`` request body."""
    if not isinstance(table, str) or "." not in table:
        raise ProtocolError("table must be namespace.name")
    namespace, _, name = table.rpartition(".")
    if not namespace.strip() or not name.strip():
        raise ProtocolError("table must be namespace.name")
    snapshot_id = _require_int(snapshot_id, "snapshotId")
    request: dict[str, Any] = {"table": table}
    if table_uuid is not None:
        try:
            request["tableUuid"] = str(uuid.UUID(str(table_uuid)))
        except (ValueError, AttributeError) as exc:
            raise ProtocolError("tableUuid must be a UUID string") from exc
    request["snapshotId"] = snapshot_id
    if predicate is not None:
        if not isinstance(predicate, dict):
            raise ProtocolError("predicate must be an object")
        request["predicate"] = predicate
    cleaned_fields: list[int] = []
    for field_id in fields:
        field_id = _require_int(field_id, "fields")
        if field_id <= 0:
            raise ProtocolError("fields must be positive integers")
        cleaned_fields.append(field_id)
    if cleaned_fields:
        request["fields"] = cleaned_fields
    return request


def serialize_request(request: Mapping[str, Any]) -> str:
    """Serialize a request deterministically for the wire."""
    return json.dumps(request, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


@dataclass(frozen=True)
class RowRange:
    start_row: int
    row_count: int


@dataclass(frozen=True)
class ByteRange:
    offset: int
    length: int


@dataclass(frozen=True)
class Candidate:
    file: str
    file_size_bytes: int
    fallback: bool
    row_ranges: tuple[RowRange, ...]
    byte_ranges: tuple[ByteRange, ...]
    estimated_rows: int


@dataclass(frozen=True)
class Coverage:
    total_files: int
    indexed_files: int
    fallback_files: int
    pruned_files: int
    complete: bool


@dataclass(frozen=True)
class LookupResponse:
    protocol_version: int
    table_uuid: str
    snapshot_id: int
    coverage: Coverage
    candidates: tuple[Candidate, ...]
    truncated: bool

    @property
    def candidate_files(self) -> tuple[str, ...]:
        return tuple(candidate.file for candidate in self.candidates)


def _require_mapping(value: Any, name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ProtocolError(f"{name} must be an object")
    return value


def _require_list(value: Any, name: str) -> list[Any]:
    if not isinstance(value, list):
        raise ProtocolError(f"{name} must be an array")
    return value


def _require_bool(value: Any, name: str) -> bool:
    if not isinstance(value, bool):
        raise ProtocolError(f"{name} must be a boolean")
    return value


def _require_str(value: Any, name: str) -> str:
    if not isinstance(value, str):
        raise ProtocolError(f"{name} must be a string")
    return value


def _non_negative_int(value: Any, name: str) -> int:
    number = _require_int(value, name)
    if number < 0:
        raise ProtocolError(f"{name} must be non-negative")
    return number


def _parse_row_ranges(value: Any, name: str) -> tuple[RowRange, ...]:
    items = _require_list(value, name)
    parsed: list[RowRange] = []
    for index, item in enumerate(items):
        node = _require_mapping(item, f"{name}[{index}]")
        parsed.append(
            RowRange(
                start_row=_non_negative_int(node.get("startRow"), f"{name}[{index}].startRow"),
                row_count=_non_negative_int(node.get("rowCount"), f"{name}[{index}].rowCount"),
            )
        )
    return tuple(parsed)


def _parse_byte_ranges(value: Any, name: str) -> tuple[ByteRange, ...]:
    items = _require_list(value, name)
    parsed: list[ByteRange] = []
    for index, item in enumerate(items):
        node = _require_mapping(item, f"{name}[{index}]")
        parsed.append(
            ByteRange(
                offset=_non_negative_int(node.get("offset"), f"{name}[{index}].offset"),
                length=_non_negative_int(node.get("length"), f"{name}[{index}].length"),
            )
        )
    return tuple(parsed)


def parse_lookup_response(payload: Any) -> LookupResponse:
    """Strictly parse a protocol v1 lookup response."""
    root = _require_mapping(payload, "response")
    protocol_version = _require_int(root.get("protocolVersion"), "protocolVersion")
    if protocol_version != PROTOCOL_VERSION:
        raise ProtocolError(f"unsupported protocolVersion: {protocol_version}")
    raw_uuid = _require_str(root.get("tableUuid"), "tableUuid")
    try:
        table_uuid = str(uuid.UUID(raw_uuid))
    except ValueError as exc:
        raise ProtocolError("tableUuid must be a UUID string") from exc
    snapshot_id = _require_int(root.get("snapshotId"), "snapshotId")
    coverage_node = _require_mapping(root.get("coverage"), "coverage")
    total_files = _non_negative_int(coverage_node.get("totalFiles"), "coverage.totalFiles")
    indexed_files = _non_negative_int(
        coverage_node.get("indexedFiles"), "coverage.indexedFiles"
    )
    fallback_files = _non_negative_int(
        coverage_node.get("fallbackFiles"), "coverage.fallbackFiles"
    )
    pruned_files = _non_negative_int(
        coverage_node.get("prunedFiles"), "coverage.prunedFiles"
    )
    complete = _require_bool(coverage_node.get("complete"), "coverage.complete")
    if complete != (fallback_files == 0):
        raise ProtocolError("coverage.complete does not match coverage.fallbackFiles")
    if indexed_files + fallback_files != total_files:
        raise ProtocolError("coverage indexedFiles + fallbackFiles must equal totalFiles")
    if pruned_files > indexed_files:
        raise ProtocolError("coverage.prunedFiles must not exceed indexedFiles")
    coverage = Coverage(
        total_files=total_files,
        indexed_files=indexed_files,
        fallback_files=fallback_files,
        pruned_files=pruned_files,
        complete=complete,
    )

    candidates_node = _require_list(root.get("candidates"), "candidates")
    candidates: list[Candidate] = []
    seen_paths: set[str] = set()
    for index, item in enumerate(candidates_node):
        name = f"candidates[{index}]"
        node = _require_mapping(item, name)
        file_path = _require_str(node.get("file"), f"{name}.file")
        if not file_path:
            raise ProtocolError(f"{name}.file must be non-empty")
        if file_path in seen_paths:
            raise ProtocolError("candidates contain a duplicate file")
        seen_paths.add(file_path)
        candidates.append(
            Candidate(
                file=file_path,
                file_size_bytes=_non_negative_int(
                    node.get("fileSizeBytes"), f"{name}.fileSizeBytes"
                ),
                fallback=_require_bool(node.get("fallback"), f"{name}.fallback"),
                row_ranges=_parse_row_ranges(node.get("rowRanges"), f"{name}.rowRanges"),
                byte_ranges=_parse_byte_ranges(node.get("byteRanges"), f"{name}.byteRanges"),
                estimated_rows=_non_negative_int(
                    node.get("estimatedRows"), f"{name}.estimatedRows"
                ),
            )
        )
    truncated = _require_bool(root.get("truncated"), "truncated")
    if not truncated:
        expected_candidates = (indexed_files - pruned_files) + fallback_files
        if len(candidates) != expected_candidates:
            raise ProtocolError(
                "candidate count does not match coverage indexed/pruned/fallback counts"
            )
    return LookupResponse(
        protocol_version=protocol_version,
        table_uuid=table_uuid,
        snapshot_id=snapshot_id,
        coverage=coverage,
        candidates=tuple(candidates),
        truncated=truncated,
    )


@dataclass(frozen=True)
class ResponseValidation:
    ok: bool
    fallback_reason: str | None
    candidate_files: tuple[str, ...]
    estimated_rows_by_file: dict[str, int]
    details: dict[str, Any]


def validate_lookup_response(
    response: LookupResponse,
    *,
    expected_table_uuid: str,
    expected_snapshot_id: int,
    authoritative_files: Mapping[str, int],
) -> ResponseValidation:
    """Validate a parsed response against authoritative Iceberg snapshot state.

    Returns ``ok=False`` with a literal-free ``fallback_reason`` whenever the
    candidate set cannot be trusted. Callers must then fail closed to the
    baseline scan.
    """

    def failed(reason: str, **details: Any) -> ResponseValidation:
        payload: dict[str, Any] = {"reason": reason}
        payload.update(details)
        return ResponseValidation(
            ok=False,
            fallback_reason=reason,
            candidate_files=(),
            estimated_rows_by_file={},
            details=payload,
        )

    try:
        expected_uuid = str(uuid.UUID(str(expected_table_uuid)))
    except ValueError:
        return failed("invalid_expected_table_uuid")
    if response.table_uuid != expected_uuid:
        return failed(
            "table_uuid_mismatch",
            expected_table_uuid=expected_uuid,
            response_table_uuid=response.table_uuid,
        )
    if response.snapshot_id != expected_snapshot_id:
        return failed(
            "stale_snapshot",
            expected_snapshot_id=expected_snapshot_id,
            response_snapshot_id=response.snapshot_id,
        )
    coverage = response.coverage
    if not coverage.complete or coverage.fallback_files != 0:
        return failed(
            "incomplete_coverage",
            fallback_files=coverage.fallback_files,
            indexed_files=coverage.indexed_files,
            total_files=coverage.total_files,
        )
    if response.truncated:
        return failed("truncated")
    if coverage.total_files != len(authoritative_files):
        return failed(
            "authoritative_file_count_mismatch",
            coverage_total_files=coverage.total_files,
            authoritative_files=len(authoritative_files),
        )
    if coverage.indexed_files != len(authoritative_files):
        return failed(
            "indexed_file_count_mismatch",
            indexed_files=coverage.indexed_files,
            authoritative_files=len(authoritative_files),
        )
    candidate_paths: list[str] = []
    estimated_rows: dict[str, int] = {}
    for candidate in response.candidates:
        if candidate.fallback:
            return failed("fallback_candidate")
        if not candidate.file.startswith("s3://"):
            return failed("unsupported_candidate_path")
        if candidate.file not in authoritative_files:
            return failed("unknown_file")
        if candidate.file_size_bytes != authoritative_files[candidate.file]:
            return failed("file_size_mismatch")
        candidate_paths.append(candidate.file)
        estimated_rows[candidate.file] = candidate.estimated_rows
    expected_candidates = (
        coverage.indexed_files - coverage.pruned_files + coverage.fallback_files
    )
    if len(response.candidates) != expected_candidates:
        return failed(
            "candidate_count_mismatch",
            candidates=len(response.candidates),
            expected=expected_candidates,
        )
    return ResponseValidation(
        ok=True,
        fallback_reason=None,
        candidate_files=tuple(sorted(candidate_paths)),
        estimated_rows_by_file=estimated_rows,
        details={
            "coverage": {
                "total_files": coverage.total_files,
                "indexed_files": coverage.indexed_files,
                "fallback_files": coverage.fallback_files,
                "pruned_files": coverage.pruned_files,
                "complete": coverage.complete,
            },
            "truncated": response.truncated,
        },
    )


def client_error_reason(exc: LakeIndexClientError) -> str:
    """Return a literal-free, token-free reason string for a client failure."""
    if isinstance(exc, LookupHTTPError):
        if exc.code:
            return f"lookup_http_{exc.status_code}:{exc.code}"
        return f"lookup_http_{exc.status_code}"
    if isinstance(exc, LookupTransportError):
        return "lookup_transport_error"
    if isinstance(exc, ProtocolError):
        return "lookup_protocol_error"
    return "lookup_error"


class LakeIndexClient:
    """HTTP client for the LakeIndex protocol v1 lookup service."""

    def __init__(
        self,
        base_url: str,
        auth_token: str | None = None,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        session: requests.Session | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._auth_token = auth_token or ""
        self._timeout = timeout
        self._session = session if session is not None else requests.Session()

    def _headers(self) -> dict[str, str]:
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        if self._auth_token:
            headers["Authorization"] = "Bearer " + self._auth_token
        return headers

    def lookup(self, request: Mapping[str, Any]) -> LookupResponse:
        url = self._base_url + "/v1/lookup"
        try:
            response = self._session.post(
                url,
                data=serialize_request(request),
                headers=self._headers(),
                timeout=self._timeout,
            )
        except requests.RequestException as exc:
            raise LookupTransportError("lookup request failed") from exc
        if response.status_code != 200:
            code: str | None = None
            try:
                body = response.json()
                error = body.get("error") if isinstance(body, dict) else None
                if isinstance(error, dict) and isinstance(error.get("code"), str):
                    code = error["code"]
            except ValueError:
                pass
            raise LookupHTTPError(response.status_code, code)
        try:
            payload = response.json()
        except ValueError as exc:
            raise ProtocolError("lookup response is not valid JSON") from exc
        return parse_lookup_response(payload)

    def status(self) -> dict[str, Any]:
        url = self._base_url + "/v1/status"
        try:
            response = self._session.get(url, headers=self._headers(), timeout=self._timeout)
        except requests.RequestException as exc:
            raise LookupTransportError("status request failed") from exc
        if response.status_code != 200:
            raise LookupHTTPError(response.status_code)
        try:
            payload = response.json()
        except ValueError as exc:
            raise ProtocolError("status response is not valid JSON") from exc
        if not isinstance(payload, dict):
            raise ProtocolError("status response must be an object")
        return payload
