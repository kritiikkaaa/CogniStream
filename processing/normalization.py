"""Polars normalization for CogniStream synthetic raw-event envelopes.

This Day 10 module converts privacy-safe, source-shaped raw batches into a
single DataFrame ready for the Day 11 validation/loading boundary. It does not
write rejected records, persist processed data, load ClickHouse, or calculate
analytics.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, Sequence

import polars as pl

from processing.event_contract import EventValidationError, validate_event


NORMALIZED_COLUMNS = (
    "event_id",
    "developer_id",
    "team_id",
    "source",
    "event_type",
    "event_timestamp",
    "duration_seconds",
    "project_id",
    "interruption_category",
    "metadata",
)
"""Physical-ready normalized event columns, in ClickHouse insertion order."""

SUPPORTED_RAW_FORMAT_VERSION = "1.0"


class NormalizationError(ValueError):
    """Raised when a raw envelope cannot be safely normalized."""


def normalize_raw_envelopes(
    raw_envelopes: Iterable[Mapping[str, Any]],
) -> pl.DataFrame:
    """Normalize synthetic raw envelopes into one deduplicated Polars DataFrame.

    Input envelopes are the immutable Day 6 raw-storage shape. Source mappers
    explicitly select privacy-safe fields; full raw payloads are never copied
    into the output. Duplicate ``event_id`` values retain their first supplied
    event deterministically before the output is timeline-sorted.

    The resulting frame has ``Datetime('ms', 'UTC')`` event times and canonical
    JSON strings in ``metadata``. Its nullable optional fields mirror the Day 9
    ClickHouse DDL, but this function does not perform a database load.
    """
    if isinstance(raw_envelopes, (str, bytes)):
        raise NormalizationError("raw_envelopes must contain envelope objects.")

    candidates: List[Dict[str, Any]] = []
    for envelope_index, envelope in enumerate(raw_envelopes):
        candidates.extend(_normalize_envelope(envelope, envelope_index))

    if not candidates:
        raise NormalizationError("At least one raw event is required for normalization.")

    return _clean_and_deduplicate(candidates)


def normalize_raw_files(raw_paths: Iterable[Path]) -> pl.DataFrame:
    """Read Day 6 raw JSON files and normalize their envelopes in memory.

    Files are read only. Processed-data persistence and rejected-record output
    are scheduled for Day 11, so this helper intentionally returns a DataFrame
    instead of writing any project data.
    """
    if isinstance(raw_paths, (str, bytes, Path)):
        paths: Sequence[Path] = (Path(raw_paths),)
    else:
        paths = tuple(Path(raw_path) for raw_path in raw_paths)

    if not paths:
        raise NormalizationError("At least one raw JSON path is required.")

    envelopes: List[Mapping[str, Any]] = []
    for raw_path in paths:
        try:
            payload = json.loads(raw_path.read_text(encoding="utf-8"))
        except OSError as exc:
            raise NormalizationError(f"Unable to read raw JSON file: {raw_path}") from exc
        except json.JSONDecodeError as exc:
            raise NormalizationError(f"Raw JSON file is invalid: {raw_path}") from exc
        if not isinstance(payload, Mapping):
            raise NormalizationError(f"Raw JSON file must contain an object: {raw_path}")
        envelopes.append(payload)

    return normalize_raw_envelopes(envelopes)


def _normalize_envelope(
    envelope: Mapping[str, Any], envelope_index: int
) -> List[Dict[str, Any]]:
    if not isinstance(envelope, Mapping):
        raise NormalizationError(f"Raw envelope {envelope_index} must be an object.")

    source = envelope.get("source")
    mapper = _SOURCE_MAPPERS.get(source)
    if mapper is None:
        supported = ", ".join(sorted(_SOURCE_MAPPERS))
        raise NormalizationError(
            f"Raw envelope {envelope_index} has unsupported source '{source}'. "
            f"Expected: {supported}."
        )
    if envelope.get("format_version") != SUPPORTED_RAW_FORMAT_VERSION:
        raise NormalizationError(
            f"Raw envelope {envelope_index} must use format version "
            f"{SUPPORTED_RAW_FORMAT_VERSION}."
        )
    if envelope.get("synthetic") is not True:
        raise NormalizationError(
            f"Raw envelope {envelope_index} must be explicitly marked synthetic."
        )

    events = envelope.get("events")
    if not isinstance(events, list) or not events:
        raise NormalizationError(
            f"Raw envelope {envelope_index} must contain a non-empty events list."
        )
    if envelope.get("event_count") != len(events):
        raise NormalizationError(
            f"Raw envelope {envelope_index} event_count does not match its events list."
        )

    candidates: List[Dict[str, Any]] = []
    for event_index, raw_event in enumerate(events):
        if not isinstance(raw_event, Mapping):
            raise NormalizationError(
                f"Raw {source} event {event_index} in envelope {envelope_index} "
                "must be an object."
            )
        candidates.append(
            _validate_candidate(mapper(raw_event, source), source, event_index)
        )
    return candidates


def _validate_candidate(
    candidate: Dict[str, Any], source: str, event_index: int
) -> Dict[str, Any]:
    try:
        validated = validate_event(candidate)
    except EventValidationError as exc:
        raise NormalizationError(
            f"Unable to normalize {source} event {event_index}: {exc}"
        ) from exc

    for optional_field in (
        "duration_seconds",
        "project_id",
        "interruption_category",
    ):
        validated.setdefault(optional_field, None)
    try:
        validated["metadata"] = json.dumps(
            validated["metadata"],
            allow_nan=False,
            separators=(",", ":"),
            sort_keys=True,
        )
    except (TypeError, ValueError) as exc:
        raise NormalizationError(
            f"Unable to serialize safe metadata for {source} event {event_index}."
        ) from exc
    return validated


def _clean_and_deduplicate(candidates: Sequence[Mapping[str, Any]]) -> pl.DataFrame:
    """Use Polars to clean contract records, normalize time, and deduplicate."""
    try:
        frame = pl.DataFrame(candidates).with_row_index("_input_order")
        cleaned = frame.with_columns(
            [
                pl.col(column_name).cast(pl.String).str.strip_chars().alias(column_name)
                for column_name in (
                    "event_id",
                    "developer_id",
                    "team_id",
                    "source",
                    "event_type",
                    "project_id",
                    "interruption_category",
                    "metadata",
                )
            ]
            + [
                pl.col("event_timestamp")
                .str.to_datetime(strict=True, time_zone="UTC")
                .dt.truncate("1ms")
                .cast(pl.Datetime("ms", time_zone="UTC"))
                .alias("event_timestamp"),
                pl.col("duration_seconds")
                .cast(pl.Decimal(precision=18, scale=3))
                .alias("duration_seconds"),
            ]
        )
        return (
            cleaned.unique(subset=["event_id"], keep="first", maintain_order=True)
            .select(NORMALIZED_COLUMNS)
            .sort(["team_id", "developer_id", "event_timestamp", "event_id"])
        )
    except pl.exceptions.PolarsError as exc:
        raise NormalizationError("Polars could not clean normalized event records.") from exc


def _github_candidate(event: Mapping[str, Any], source: str) -> Dict[str, Any]:
    payload = _required_mapping(event, "payload")
    event_type = _map_event_type(
        event,
        {
            "PushEvent": "commit_created",
            "PullRequestEvent": "pull_request_opened",
            "RepositoryActivityEvent": "repository_activity",
        },
    )
    metadata: Dict[str, Any] = {
        "repository_alias": _nested_string(event, "repository", "name"),
    }
    if event_type == "commit_created":
        metadata.update(
            {
                "branch_ref": _optional_value(payload, "ref"),
                "commit_count": _optional_value(payload, "distinct_size"),
            }
        )
    elif event_type == "pull_request_opened":
        metadata.update(
            {
                "action": _optional_value(payload, "action"),
                "is_draft": _optional_value(payload, "draft"),
            }
        )
    else:
        metadata["action"] = _optional_value(payload, "action")

    return _base_candidate(
        event=event,
        developer_id=_nested_string(event, "actor", "login"),
        team_id=_nested_string(event, "organization", "id"),
        project_id=_nested_string(event, "repository", "id"),
        source=source,
        event_type=event_type,
        metadata=metadata,
    )


def _slack_candidate(event: Mapping[str, Any], source: str) -> Dict[str, Any]:
    payload = _required_mapping(event, "payload")
    source_type = _required_string(event, "type")
    mappings = {
        "NotificationEvent": ("notification_received", "notification"),
        "MessageEvent": ("message_received", "message"),
        "MentionEvent": ("mention_received", "mention"),
        "CICDAlertEvent": ("ci_cd_alert_received", "automated_ci_cd_alert"),
    }
    try:
        event_type, interruption_category = mappings[source_type]
    except KeyError as exc:
        raise NormalizationError(f"Unsupported Slack event type '{source_type}'.") from exc

    safe_payload_fields = {
        "NotificationEvent": ("notification_class", "priority", "message_reference"),
        "MessageEvent": ("message_kind", "delivery", "message_reference"),
        "MentionEvent": ("mention_scope", "recipient_role", "message_reference"),
        "CICDAlertEvent": ("alert_source", "pipeline_id", "status", "alert_severity"),
    }
    metadata = {
        "channel_classification": _nested_string(event, "channel", "classification"),
    }
    metadata.update(
        {
            field_name: _optional_value(payload, field_name)
            for field_name in safe_payload_fields[source_type]
        }
    )
    return _base_candidate(
        event=event,
        developer_id=_nested_string(event, "recipient", "id"),
        team_id=_nested_string(event, "workspace", "id"),
        project_id=_nested_string(event, "project", "id"),
        source=source,
        event_type=event_type,
        interruption_category=interruption_category,
        metadata=metadata,
    )


def _activitywatch_candidate(event: Mapping[str, Any], source: str) -> Dict[str, Any]:
    payload = _required_mapping(event, "payload")
    source_type = _required_string(event, "type")
    mappings = {
        "CodingSessionEvent": ("coding_session", None),
        "IdleEvent": ("idle_started", None),
        "ApplicationSwitchEvent": ("application_switched", "application_switch"),
    }
    try:
        event_type, interruption_category = mappings[source_type]
    except KeyError as exc:
        raise NormalizationError(
            f"Unsupported VSCode Activity Watch event type '{source_type}'."
        ) from exc

    safe_payload_fields = {
        "CodingSessionEvent": ("activity_category", "application_category", "editor"),
        "IdleEvent": ("activity_category", "idle_signal"),
        "ApplicationSwitchEvent": (
            "from_application_category",
            "to_application_category",
            "switch_reason",
        ),
    }
    metadata = {
        field_name: _optional_value(payload, field_name)
        for field_name in safe_payload_fields[source_type]
    }
    return _base_candidate(
        event=event,
        developer_id=_nested_string(event, "developer", "id"),
        team_id=_nested_string(event, "team", "id"),
        project_id=_nested_string(event, "project", "id"),
        source=source,
        event_type=event_type,
        duration_seconds=_optional_value(event, "duration_seconds"),
        interruption_category=interruption_category,
        metadata=metadata,
    )


def _jira_candidate(event: Mapping[str, Any], source: str) -> Dict[str, Any]:
    payload = _required_mapping(event, "payload")
    event_type = _map_event_type(
        event,
        {
            "TicketStartedEvent": "ticket_started",
            "TicketTransitionEvent": "ticket_transitioned",
            "TicketCompletedEvent": "ticket_completed",
        },
    )
    metadata = {
        "ticket_type": _nested_string(event, "ticket", "issue_type"),
        "transition_type": _optional_value(payload, "transition_type"),
        "from_status": _optional_value(payload, "from_status"),
        "to_status": _optional_value(payload, "to_status"),
    }
    return _base_candidate(
        event=event,
        developer_id=_nested_string(event, "actor", "id"),
        team_id=_nested_string(event, "team", "id"),
        project_id=_nested_string(event, "project", "id"),
        source=source,
        event_type=event_type,
        metadata=metadata,
    )


def _base_candidate(
    *,
    event: Mapping[str, Any],
    developer_id: str,
    team_id: str,
    project_id: str,
    source: str,
    event_type: str,
    metadata: Mapping[str, Any],
    duration_seconds: Any = None,
    interruption_category: str | None = None,
) -> Dict[str, Any]:
    return {
        "event_id": _required_string(event, "id"),
        "developer_id": developer_id,
        "team_id": team_id,
        "source": source,
        "event_type": event_type,
        "event_timestamp": _required_string(event, "created_at"),
        "duration_seconds": duration_seconds,
        "project_id": project_id,
        "interruption_category": interruption_category,
        "metadata": {key: value for key, value in metadata.items() if value is not None},
    }


def _map_event_type(event: Mapping[str, Any], mappings: Mapping[str, str]) -> str:
    source_type = _required_string(event, "type")
    try:
        return mappings[source_type]
    except KeyError as exc:
        raise NormalizationError(f"Unsupported raw event type '{source_type}'.") from exc


def _required_mapping(event: Mapping[str, Any], field_name: str) -> Mapping[str, Any]:
    value = event.get(field_name)
    if not isinstance(value, Mapping):
        raise NormalizationError(f"Raw event field '{field_name}' must be an object.")
    return value


def _nested_string(event: Mapping[str, Any], container: str, field_name: str) -> str:
    return _required_string(_required_mapping(event, container), field_name)


def _required_string(event: Mapping[str, Any], field_name: str) -> str:
    value = event.get(field_name)
    if not isinstance(value, str) or not value.strip():
        raise NormalizationError(
            f"Raw event field '{field_name}' must be a non-empty string."
        )
    return value


def _optional_value(event: Mapping[str, Any], field_name: str) -> Any:
    return event.get(field_name)


_SOURCE_MAPPERS: Mapping[
    str, Callable[[Mapping[str, Any], str], Dict[str, Any]]
] = {
    "github": _github_candidate,
    "slack": _slack_candidate,
    "vscode_activitywatch": _activitywatch_candidate,
    "jira": _jira_candidate,
}
