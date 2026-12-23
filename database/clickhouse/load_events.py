"""Idempotent HTTP loading for Day 11 validated CogniStream events.

The loader accepts only the normalized columns produced by the quality boundary.
It first checks stored event IDs, submits only missing rows, and gives each
deterministic batch an insert-deduplication token so an Airflow retry can safely
repeat the same request. No runtime insert is claimed until the local ClickHouse
service is available.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import re
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set
from urllib.error import URLError
from urllib.request import Request, urlopen

import polars as pl

from database.clickhouse.verify_connection import ClickHouseSettings
from processing.normalization import NORMALIZED_COLUMNS


DEVELOPER_EVENTS_TABLE = "developer_events"
DEFAULT_INSERT_BATCH_SIZE = 500
_SAFE_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SAFE_EVENT_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,199}$")


class ClickHouseLoadError(RuntimeError):
    """Raised when validated events cannot be safely loaded into ClickHouse."""


@dataclass(frozen=True)
class ClickHouseLoadResult:
    """Acknowledged outcomes for one client-side idempotent loading attempt."""

    input_count: int
    existing_count: int
    submitted_count: int
    batch_count: int


RequestOpener = Callable[..., object]


def load_validated_events(
    events: pl.DataFrame,
    settings: ClickHouseSettings,
    request_opener: Optional[RequestOpener] = None,
    batch_size: int = DEFAULT_INSERT_BATCH_SIZE,
) -> ClickHouseLoadResult:
    """Insert validated events while avoiding duplicate IDs already in storage.

    The caller must pass only ``DataQualityResult.valid_events``. For each batch,
    this function queries existing event IDs, inserts missing records as
    ``JSONEachRow``, and uses a content-derived ``insert_deduplication_token``.
    It can therefore be rerun after a successful or uncertain prior attempt
    without intentionally creating a second row for the same event ID.

    The loader does not create the database/table, mutate raw files, retain
    rejected records, or run analytical queries.
    """
    _validate_batch_size(batch_size)
    _validate_frame_columns(events)
    rows = [_serialize_event(record) for record in events.to_dicts()]
    _ensure_unique_event_ids(rows)

    if not rows:
        return ClickHouseLoadResult(0, 0, 0, 0)

    table_name = _qualified_table_name(settings)
    opener = urlopen if request_opener is None else request_opener
    existing_count = 0
    submitted_count = 0
    batch_count = 0

    for batch in _batched(rows, batch_size):
        existing_ids = _fetch_existing_event_ids(
            settings, table_name, [row["event_id"] for row in batch], opener
        )
        missing_rows = [row for row in batch if row["event_id"] not in existing_ids]
        existing_count += len(batch) - len(missing_rows)
        if not missing_rows:
            continue

        _insert_batch(settings, table_name, missing_rows, opener)
        submitted_count += len(missing_rows)
        batch_count += 1

    return ClickHouseLoadResult(
        input_count=len(rows),
        existing_count=existing_count,
        submitted_count=submitted_count,
        batch_count=batch_count,
    )


def _validate_frame_columns(events: pl.DataFrame) -> None:
    if not isinstance(events, pl.DataFrame):
        raise ClickHouseLoadError("Validated events must be a Polars DataFrame.")
    if tuple(events.columns) != NORMALIZED_COLUMNS:
        raise ClickHouseLoadError(
            "Validated events must contain exactly the normalized event columns "
            "in their documented order."
        )


def _validate_batch_size(batch_size: int) -> None:
    if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size < 1:
        raise ClickHouseLoadError("batch_size must be a positive integer.")


def _serialize_event(record: Dict[str, Any]) -> Dict[str, Any]:
    event_id = record.get("event_id")
    if not isinstance(event_id, str) or not _SAFE_EVENT_ID_PATTERN.fullmatch(event_id):
        raise ClickHouseLoadError("event_id must be a safe validated identifier.")

    serialized: Dict[str, Any] = {}
    for field_name in (
        "event_id",
        "developer_id",
        "team_id",
        "source",
        "event_type",
        "metadata",
    ):
        value = record.get(field_name)
        if not isinstance(value, str) or not value:
            raise ClickHouseLoadError(f"{field_name} must be a non-empty string.")
        serialized[field_name] = value

    for field_name in ("project_id", "interruption_category"):
        value = record.get(field_name)
        if value is not None and not isinstance(value, str):
            raise ClickHouseLoadError(f"{field_name} must be a string or null.")
        serialized[field_name] = value

    serialized["event_timestamp"] = _format_utc_milliseconds(
        record.get("event_timestamp")
    )
    serialized["duration_seconds"] = _serialize_duration(record.get("duration_seconds"))
    return {column: serialized[column] for column in NORMALIZED_COLUMNS}


def _format_utc_milliseconds(value: Any) -> str:
    if not isinstance(value, datetime):
        raise ClickHouseLoadError("event_timestamp must be an aware datetime.")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ClickHouseLoadError("event_timestamp must include UTC timezone information.")
    timestamp = value.astimezone(timezone.utc)
    if timestamp.microsecond % 1_000 != 0:
        raise ClickHouseLoadError(
            "event_timestamp must use millisecond precision before loading."
        )
    return timestamp.strftime("%Y-%m-%d %H:%M:%S.") + f"{timestamp.microsecond // 1_000:03d}"


def _serialize_duration(value: Any) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, bool):
        raise ClickHouseLoadError("duration_seconds must be numeric or null.")
    try:
        duration = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ClickHouseLoadError("duration_seconds must be numeric or null.") from exc
    if not duration.is_finite() or duration < 0:
        raise ClickHouseLoadError("duration_seconds must be finite and non-negative.")
    if max(0, -duration.as_tuple().exponent) > 3:
        raise ClickHouseLoadError("duration_seconds must use millisecond precision.")
    return float(duration)


def _ensure_unique_event_ids(rows: Sequence[Dict[str, Any]]) -> None:
    event_ids = [row["event_id"] for row in rows]
    if len(event_ids) != len(set(event_ids)):
        raise ClickHouseLoadError(
            "Validated events must not contain duplicate event_id values."
        )


def _qualified_table_name(settings: ClickHouseSettings) -> str:
    if not _SAFE_IDENTIFIER_PATTERN.fullmatch(settings.database):
        raise ClickHouseLoadError("CLICKHOUSE_DATABASE must be a safe identifier.")
    return f"{settings.database}.{DEVELOPER_EVENTS_TABLE}"


def _fetch_existing_event_ids(
    settings: ClickHouseSettings,
    table_name: str,
    event_ids: Sequence[str],
    opener: RequestOpener,
) -> Set[str]:
    identifier_list = ", ".join(_sql_string_literal(event_id) for event_id in event_ids)
    query = (
        f"SELECT event_id FROM {table_name} "
        f"WHERE event_id IN ({identifier_list}) FORMAT TabSeparated"
    )
    payload = _post_query(settings, query, opener)
    return {line for line in payload.splitlines() if line}


def _insert_batch(
    settings: ClickHouseSettings,
    table_name: str,
    rows: Sequence[Dict[str, Any]],
    opener: RequestOpener,
) -> None:
    token = _deduplication_token(rows)
    column_names = ", ".join(NORMALIZED_COLUMNS)
    query = (
        f"INSERT INTO {table_name} ({column_names}) "
        f"SETTINGS insert_deduplication_token = '{token}' FORMAT JSONEachRow"
    )
    payload = "\n".join(
        json.dumps(row, allow_nan=False, separators=(",", ":"), sort_keys=True)
        for row in rows
    )
    _post_query(settings, query + "\n" + payload, opener)


def _post_query(
    settings: ClickHouseSettings, query: str, opener: RequestOpener
) -> str:
    request = Request(
        settings.http_url,
        data=query.encode("utf-8"),
        headers={
            "Content-Type": "text/plain; charset=utf-8",
            "X-ClickHouse-User": settings.user,
            "X-ClickHouse-Key": settings.password,
        },
        method="POST",
    )
    try:
        with opener(request, timeout=settings.timeout_seconds) as response:
            status_code = getattr(response, "status", 200)
            payload = response.read().decode("utf-8")
    except (OSError, URLError) as error:
        raise ClickHouseLoadError(
            "Could not communicate with ClickHouse while loading validated events."
        ) from error

    if status_code != 200:
        raise ClickHouseLoadError(
            f"ClickHouse returned unexpected HTTP status {status_code} while loading."
        )
    return payload


def _deduplication_token(rows: Iterable[Dict[str, Any]]) -> str:
    canonical_rows = "\n".join(
        json.dumps(row, allow_nan=False, separators=(",", ":"), sort_keys=True)
        for row in rows
    )
    digest = hashlib.sha256(canonical_rows.encode("utf-8")).hexdigest()
    return f"cognistream_{digest}"


def _sql_string_literal(value: str) -> str:
    if not _SAFE_EVENT_ID_PATTERN.fullmatch(value):
        raise ClickHouseLoadError("event_id must be a safe validated identifier.")
    return f"'{value}'"


def _batched(
    values: Sequence[Dict[str, Any]], batch_size: int
) -> Iterable[Sequence[Dict[str, Any]]]:
    for start in range(0, len(values), batch_size):
        yield values[start : start + batch_size]
