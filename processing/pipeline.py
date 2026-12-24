"""Day 13 orchestration boundary for normalized synthetic event loading.

This module composes the already-established raw-storage, Polars
normalization, quality-validation, rejection-manifest, and ClickHouse-loading
boundaries.  It is deliberately small so the Airflow DAG can pass only raw
file paths and a run identifier through XCom instead of event payloads.

The function in this module does not calculate flow-state or productivity
metrics.  It handles synthetic event transport only.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from time import perf_counter
from typing import Callable, Dict, Iterable, Optional, Sequence, Union

import polars as pl

from database.clickhouse.load_events import ClickHouseLoadResult, load_validated_events
from database.clickhouse.verify_connection import ClickHouseSettings
from processing.data_quality import (
    DataQualityResult,
    validate_normalized_events,
    write_rejection_manifest,
)
from processing.normalization import normalize_raw_files


PathLike = Union[str, Path]
EventLoader = Callable[[pl.DataFrame, ClickHouseSettings], ClickHouseLoadResult]
Clock = Callable[[], float]


class PipelineError(RuntimeError):
    """Raised when a scheduled processing/load run violates its contract."""


@dataclass(frozen=True)
class PipelineRunResult:
    """Safe aggregate evidence from one raw-to-ClickHouse processing run."""

    raw_file_count: int
    normalized_event_count: int
    valid_event_count: int
    rejected_event_count: int
    existing_event_count: int
    submitted_event_count: int
    load_batch_count: int
    duration_ms: float
    rejection_manifest_path: Optional[str]

    def as_airflow_summary(self) -> Dict[str, object]:
        """Return a JSON-serializable, payload-free Airflow task summary."""

        return {
            "raw_file_count": self.raw_file_count,
            "normalized_event_count": self.normalized_event_count,
            "valid_event_count": self.valid_event_count,
            "rejected_event_count": self.rejected_event_count,
            "existing_event_count": self.existing_event_count,
            "submitted_event_count": self.submitted_event_count,
            "load_batch_count": self.load_batch_count,
            "duration_ms": self.duration_ms,
            "rejection_manifest_path": self.rejection_manifest_path,
        }


def process_raw_events_for_load(
    raw_paths: Iterable[PathLike],
    run_id: str,
    settings: ClickHouseSettings,
    *,
    event_loader: EventLoader = load_validated_events,
    rejection_output_root: Optional[Path] = None,
    clock: Clock = perf_counter,
) -> PipelineRunResult:
    """Normalize, validate, record safe rejections, and idempotently load a run.

    ``raw_paths`` must reference Day 6 synthetic raw envelopes.  The function
    reads them without mutation, validates their normalized representation, and
    calls the Day 11 idempotent loader only for accepted rows.  A rejection
    manifest is written only when the quality boundary withholds records.

    The injected loader and clock make the orchestration behavior testable
    without an Airflow installation or a live ClickHouse service.
    """

    paths = _coerce_raw_paths(raw_paths)
    _validate_run_id(run_id)
    if not isinstance(settings, ClickHouseSettings):
        raise PipelineError("settings must be a ClickHouseSettings instance.")
    if not callable(event_loader):
        raise PipelineError("event_loader must be callable.")

    started_at = clock()
    normalized_events = normalize_raw_files(paths)
    quality_result = validate_normalized_events(normalized_events)
    manifest_path = write_rejection_manifest(
        quality_result,
        run_id,
        output_root=rejection_output_root,
    )
    load_result = _load_valid_events(quality_result, settings, event_loader)
    elapsed_ms = _elapsed_milliseconds(started_at, clock())

    return PipelineRunResult(
        raw_file_count=len(paths),
        normalized_event_count=normalized_events.height,
        valid_event_count=quality_result.valid_count,
        rejected_event_count=quality_result.rejected_count,
        existing_event_count=load_result.existing_count,
        submitted_event_count=load_result.submitted_count,
        load_batch_count=load_result.batch_count,
        duration_ms=elapsed_ms,
        rejection_manifest_path=str(manifest_path) if manifest_path else None,
    )


def _coerce_raw_paths(raw_paths: Iterable[PathLike]) -> Sequence[Path]:
    if isinstance(raw_paths, (str, bytes, Path)):
        paths = (Path(raw_paths),)
    else:
        try:
            paths = tuple(Path(raw_path) for raw_path in raw_paths)
        except TypeError as exc:
            raise PipelineError("raw_paths must be an iterable of file paths.") from exc

    if not paths:
        raise PipelineError("At least one raw JSON path is required.")
    return paths


def _validate_run_id(run_id: str) -> None:
    if not isinstance(run_id, str) or not run_id.strip():
        raise PipelineError("run_id must be a non-empty string.")


def _load_valid_events(
    quality_result: DataQualityResult,
    settings: ClickHouseSettings,
    event_loader: EventLoader,
) -> ClickHouseLoadResult:
    if quality_result.valid_count == 0:
        return ClickHouseLoadResult(0, 0, 0, 0)

    load_result = event_loader(quality_result.valid_events, settings)
    if not isinstance(load_result, ClickHouseLoadResult):
        raise PipelineError("event_loader must return a ClickHouseLoadResult.")
    if load_result.input_count != quality_result.valid_count:
        raise PipelineError("Loader input count must equal the accepted event count.")
    if load_result.existing_count + load_result.submitted_count != load_result.input_count:
        raise PipelineError(
            "Loader existing and submitted counts must account for every accepted event."
        )
    return load_result


def _elapsed_milliseconds(started_at: float, finished_at: float) -> float:
    elapsed = finished_at - started_at
    if elapsed < 0:
        raise PipelineError("clock must not move backwards during pipeline execution.")
    return round(elapsed * 1_000, 3)
