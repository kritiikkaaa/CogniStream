"""Day 12 baseline supporting metrics from validated synthetic events.

These metrics provide operational context only. They do not measure developer
productivity, flow state, or cognitive load, and they do not attribute an event
as an interruption. Advanced behavioral-proxy calculations remain scheduled for
Week 3.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Dict

import polars as pl

from processing.data_quality import validate_normalized_events
from processing.normalization import NORMALIZED_COLUMNS


BASELINE_SOURCE_ORDER = (
    "github",
    "slack",
    "vscode_activitywatch",
    "jira",
)


class BaselineMetricError(ValueError):
    """Raised when baseline metrics cannot be calculated from valid events."""


@dataclass(frozen=True)
class BaselineMetrics:
    """Transparent Day 12 supporting metrics for one validated event batch."""

    total_commits: int
    ide_coding_hours: float
    pull_requests_opened: int
    slack_activity_events: int
    jira_ticket_events: int
    normalized_event_count: int
    quality_rejection_count: int
    source_event_counts: Dict[str, int]

    def as_fixture_metrics(self) -> Dict[str, int | float]:
        """Return stable scalar values used by the synthetic dashboard fixture."""
        values = asdict(self)
        values.pop("source_event_counts")
        return values


def calculate_baseline_metrics(events: pl.DataFrame) -> BaselineMetrics:
    """Calculate baseline context metrics from a fully valid normalized frame.

    The function re-runs the Day 11 quality gate as a defensive boundary. It
    refuses a frame with rejected records instead of silently calculating a
    dashboard value from malformed data.
    """
    if not isinstance(events, pl.DataFrame) or tuple(events.columns) != NORMALIZED_COLUMNS:
        raise BaselineMetricError(
            "Baseline metrics require the documented normalized event DataFrame."
        )

    quality_result = validate_normalized_events(events)
    if quality_result.rejected_count:
        raise BaselineMetricError(
            "Baseline metrics require a frame with zero data-quality rejections."
        )
    valid_events = quality_result.valid_events

    return BaselineMetrics(
        total_commits=_total_commits(valid_events),
        ide_coding_hours=_ide_coding_hours(valid_events),
        pull_requests_opened=_event_type_count(valid_events, "pull_request_opened"),
        slack_activity_events=_source_count(valid_events, "slack"),
        jira_ticket_events=_source_count(valid_events, "jira"),
        normalized_event_count=valid_events.height,
        quality_rejection_count=quality_result.rejected_count,
        source_event_counts={
            source: _source_count(valid_events, source)
            for source in BASELINE_SOURCE_ORDER
        },
    )


def _total_commits(events: pl.DataFrame) -> int:
    commit_events = events.filter(pl.col("event_type") == "commit_created")
    if commit_events.is_empty():
        return 0

    commit_counts = commit_events.select(
        pl.col("metadata")
        .str.json_path_match("$.commit_count")
        .cast(pl.Int64, strict=False)
        .alias("commit_count")
    ).get_column("commit_count")
    values = commit_counts.to_list()
    if any(value is None or value < 0 for value in values):
        raise BaselineMetricError(
            "Each commit_created event must have a non-negative numeric commit_count."
        )
    return int(sum(values))


def _ide_coding_hours(events: pl.DataFrame) -> float:
    seconds = (
        events.filter(pl.col("event_type") == "coding_session")
        .select(pl.col("duration_seconds").cast(pl.Float64).sum().alias("seconds"))
        .item()
    )
    return round((float(seconds) if seconds is not None else 0.0) / 3_600, 2)


def _event_type_count(events: pl.DataFrame, event_type: str) -> int:
    return int(events.filter(pl.col("event_type") == event_type).height)


def _source_count(events: pl.DataFrame, source: str) -> int:
    return int(events.filter(pl.col("source") == source).height)
