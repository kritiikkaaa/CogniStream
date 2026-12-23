"""Day 11 quality validation and privacy-safe rejected-record manifests.

The validator receives the Day 10 normalized Polars DataFrame. It separates
valid rows from invalid rows without mutating raw source files. Rejection
manifests deliberately retain only a row index, an allowlisted source, and
reason codes; potentially sensitive rejected payload values stay out of the
rejection store.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
import math
import os
from pathlib import Path
import re
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import polars as pl

from processing.event_contract import ALLOWED_SOURCES
from processing.normalization import NORMALIZED_COLUMNS


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REJECTED_OUTPUT_ROOT = PROJECT_ROOT / "data" / "rejected"
REJECTION_FORMAT_VERSION = "1.0"
MAX_METADATA_BYTES = 16_384
_EVENT_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,199}$")
_SAFE_RUN_ID_PATTERN = re.compile(r"[^A-Za-z0-9_-]+")
_PROHIBITED_METADATA_FIELDS = frozenset(
    {
        "body",
        "content",
        "diff",
        "email",
        "file_path",
        "keystrokes",
        "message",
        "source_code",
        "text",
        "token",
        "window_title",
    }
)


class DataQualityError(ValueError):
    """Raised when the normalized frame cannot be evaluated safely."""


@dataclass(frozen=True)
class RejectedRecord:
    """A redacted reference to one invalid normalized row.

    ``record_index`` refers to the input normalized DataFrame order. The raw
    envelope remains the source of record detail; this manifest intentionally
    does not duplicate a potentially unsafe rejected payload.
    """

    record_index: int
    source: Optional[str]
    reason_codes: Tuple[str, ...]

    def as_manifest_entry(self) -> Dict[str, Any]:
        """Return a JSON-safe, payload-free rejection record."""
        return {
            "record_index": self.record_index,
            "source": self.source,
            "reason_codes": list(self.reason_codes),
        }


@dataclass(frozen=True)
class DataQualityResult:
    """The valid rows and redacted quality failures for one normalized batch."""

    valid_events: pl.DataFrame
    rejections: Tuple[RejectedRecord, ...]
    input_count: int

    @property
    def valid_count(self) -> int:
        """Return the number of rows permitted to continue to the loader."""
        return self.valid_events.height

    @property
    def rejected_count(self) -> int:
        """Return the number of rows withheld from ClickHouse loading."""
        return len(self.rejections)


def validate_normalized_events(events: pl.DataFrame) -> DataQualityResult:
    """Validate Day 10 normalized rows and separate valid data from rejections.

    Rules cover required contract fields, anonymized identifiers, UTC-aware
    timestamps, non-negative millisecond-precision durations, canonical JSON
    metadata, duplicate IDs, and prohibited metadata names. Invalid rows are
    withheld from the returned DataFrame; no files are written by this function.
    """
    _validate_frame_columns(events)

    accepted_mask: List[bool] = []
    rejections: List[RejectedRecord] = []
    seen_event_ids: set[str] = set()

    for record_index, record in enumerate(events.to_dicts()):
        reason_codes = _record_reason_codes(record, seen_event_ids)
        accepted_mask.append(not reason_codes)
        if reason_codes:
            rejections.append(
                RejectedRecord(
                    record_index=record_index,
                    source=_safe_source(record.get("source")),
                    reason_codes=tuple(reason_codes),
                )
            )

    valid_events = events.filter(
        pl.Series("quality_valid", accepted_mask, dtype=pl.Boolean)
    )
    return DataQualityResult(
        valid_events=valid_events,
        rejections=tuple(rejections),
        input_count=events.height,
    )


def write_rejection_manifest(
    quality_result: DataQualityResult,
    run_id: str,
    output_root: Optional[Path] = None,
    rejected_at: Optional[datetime] = None,
) -> Optional[Path]:
    """Atomically write redacted rejection evidence for an invalid batch.

    A manifest is only created when the quality result contains rejections. It
    contains no raw event, metadata value, event ID, developer ID, or project
    ID. The scheduler run and record index let an authorized local operator
    inspect the already-separated synthetic raw batch if needed.
    """
    if quality_result.rejected_count == 0:
        return None

    safe_run_id = _sanitize_run_id(run_id)
    timestamp = _normalize_utc_timestamp(rejected_at)
    root = _resolve_rejected_output_root(output_root)
    output_path = root / safe_run_id / "quality_rejections.json"
    output_path.parent.mkdir(parents=True, exist_ok=True)

    manifest = {
        "format_version": REJECTION_FORMAT_VERSION,
        "synthetic": True,
        "run_id": safe_run_id,
        "rejected_at": timestamp,
        "input_count": quality_result.input_count,
        "valid_count": quality_result.valid_count,
        "rejected_count": quality_result.rejected_count,
        "rejections": [
            rejection.as_manifest_entry() for rejection in quality_result.rejections
        ],
    }
    serialized = json.dumps(manifest, indent=2, sort_keys=True, allow_nan=False)
    temporary_path = output_path.with_suffix(".json.tmp")
    temporary_path.write_text(serialized + "\n", encoding="utf-8")
    temporary_path.replace(output_path)
    return output_path


def _validate_frame_columns(events: pl.DataFrame) -> None:
    if not isinstance(events, pl.DataFrame):
        raise DataQualityError("Normalized events must be a Polars DataFrame.")
    if tuple(events.columns) != NORMALIZED_COLUMNS:
        raise DataQualityError(
            "Normalized events must use exactly the documented normalized columns "
            "in their documented order."
        )


def _record_reason_codes(
    record: Mapping[str, Any], seen_event_ids: set[str]
) -> List[str]:
    reasons: List[str] = []

    event_id = record.get("event_id")
    if not _is_nonempty_string(event_id):
        reasons.append("event_id_missing")
    elif not _EVENT_ID_PATTERN.fullmatch(event_id):
        reasons.append("event_id_invalid_format")
    elif event_id in seen_event_ids:
        reasons.append("duplicate_event_id")
    else:
        seen_event_ids.add(event_id)

    _require_anonymized_identifier(record, "developer_id", "dev_", reasons)
    _require_anonymized_identifier(record, "team_id", "team_", reasons)
    _require_nonempty(record, "event_type", reasons)
    _validate_source(record.get("source"), reasons)
    _validate_timestamp(record.get("event_timestamp"), reasons)
    _validate_duration(record.get("duration_seconds"), reasons)
    _validate_optional_anonymized_identifier(record.get("project_id"), reasons)
    _validate_optional_text(record.get("interruption_category"), "interruption_category", reasons)
    _validate_metadata(record.get("metadata"), reasons)
    return reasons


def _require_anonymized_identifier(
    record: Mapping[str, Any], field_name: str, prefix: str, reasons: List[str]
) -> None:
    value = record.get(field_name)
    if not _is_nonempty_string(value):
        reasons.append(f"{field_name}_missing")
    elif not value.startswith(prefix):
        reasons.append(f"{field_name}_not_anonymized")


def _require_nonempty(
    record: Mapping[str, Any], field_name: str, reasons: List[str]
) -> None:
    if not _is_nonempty_string(record.get(field_name)):
        reasons.append(f"{field_name}_missing")


def _validate_source(value: Any, reasons: List[str]) -> None:
    if not _is_nonempty_string(value):
        reasons.append("source_missing")
    elif value not in ALLOWED_SOURCES:
        reasons.append("source_unsupported")


def _validate_timestamp(value: Any, reasons: List[str]) -> None:
    if not isinstance(value, datetime):
        reasons.append("event_timestamp_not_datetime")
        return
    if value.tzinfo is None or value.utcoffset() is None:
        reasons.append("event_timestamp_naive")
    elif value.utcoffset().total_seconds() != 0:
        reasons.append("event_timestamp_not_utc")
    if value.microsecond % 1_000 != 0:
        reasons.append("event_timestamp_not_millisecond_precision")


def _validate_duration(value: Any, reasons: List[str]) -> None:
    if value is None:
        return
    if isinstance(value, bool):
        reasons.append("duration_seconds_not_numeric")
        return
    try:
        duration = Decimal(str(value))
    except (InvalidOperation, ValueError):
        reasons.append("duration_seconds_not_numeric")
        return
    if not duration.is_finite() or not math.isfinite(float(duration)):
        reasons.append("duration_seconds_not_finite")
    elif duration < 0:
        reasons.append("duration_seconds_negative")
    elif max(0, -duration.as_tuple().exponent) > 3:
        reasons.append("duration_seconds_exceeds_millisecond_precision")


def _validate_optional_anonymized_identifier(value: Any, reasons: List[str]) -> None:
    if value is None:
        return
    if not _is_nonempty_string(value):
        reasons.append("project_id_invalid")
    elif not value.startswith("proj_"):
        reasons.append("project_id_not_anonymized")


def _validate_optional_text(value: Any, field_name: str, reasons: List[str]) -> None:
    if value is not None and not _is_nonempty_string(value):
        reasons.append(f"{field_name}_invalid")


def _validate_metadata(value: Any, reasons: List[str]) -> None:
    if not isinstance(value, str):
        reasons.append("metadata_not_json")
        return
    if len(value.encode("utf-8")) > MAX_METADATA_BYTES:
        reasons.append("metadata_too_large")
        return
    try:
        metadata = json.loads(value)
    except (TypeError, ValueError):
        reasons.append("metadata_not_json")
        return
    if not isinstance(metadata, Mapping):
        reasons.append("metadata_not_object")
    elif _contains_prohibited_metadata_field(metadata):
        reasons.append("metadata_contains_prohibited_field")
    else:
        try:
            canonical_metadata = json.dumps(
                metadata,
                allow_nan=False,
                separators=(",", ":"),
                sort_keys=True,
            )
        except (TypeError, ValueError):
            reasons.append("metadata_not_json")
            return
        if value != canonical_metadata:
            reasons.append("metadata_not_canonical")


def _contains_prohibited_metadata_field(value: Any) -> bool:
    if isinstance(value, Mapping):
        for key, nested_value in value.items():
            if isinstance(key, str) and key.lower() in _PROHIBITED_METADATA_FIELDS:
                return True
            if _contains_prohibited_metadata_field(nested_value):
                return True
    elif isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        return any(_contains_prohibited_metadata_field(item) for item in value)
    return False


def _safe_source(value: Any) -> Optional[str]:
    return value if isinstance(value, str) and value in ALLOWED_SOURCES else None


def _is_nonempty_string(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _sanitize_run_id(run_id: str) -> str:
    if not isinstance(run_id, str) or not run_id.strip():
        raise DataQualityError("run_id must be a non-empty string.")
    safe_run_id = _SAFE_RUN_ID_PATTERN.sub("_", run_id).strip("_")
    if not safe_run_id:
        raise DataQualityError("run_id must contain at least one safe character.")
    return safe_run_id[:128]


def _normalize_utc_timestamp(value: Optional[datetime]) -> str:
    timestamp = value or datetime.now(timezone.utc)
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise DataQualityError("rejected_at must include a timezone.")
    return timestamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _resolve_rejected_output_root(output_root: Optional[Path]) -> Path:
    if output_root is not None:
        return Path(output_root)
    configured_root = os.getenv("COGNISTREAM_REJECTED_DATA_DIR")
    return Path(configured_root) if configured_root else DEFAULT_REJECTED_OUTPUT_ROOT
