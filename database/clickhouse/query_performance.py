"""Safe timing evidence for the Day 12 baseline ClickHouse aggregate query.

This module intentionally measures one already-documented supporting-metric
query.  It neither creates tables nor derives flow, cognitive-load, or
productivity claims.  Airflow records an aggregate timing and row count only.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from time import perf_counter
from typing import Callable, Optional
from urllib.error import URLError
from urllib.request import Request, urlopen

from database.clickhouse.verify_connection import ClickHouseSettings


PROJECT_ROOT = Path(__file__).resolve().parents[2]
BASELINE_METRICS_SQL_PATH = PROJECT_ROOT / "analytics" / "sql" / "baseline_metrics.sql"
BASELINE_QUERY_NAME = "baseline_supporting_metrics"

RequestOpener = Callable[..., object]
Clock = Callable[[], float]


class QueryPerformanceError(RuntimeError):
    """Raised when the aggregate timing query cannot be measured safely."""


@dataclass(frozen=True)
class QueryPerformanceResult:
    """Payload-free timing evidence for one completed aggregate query."""

    query_name: str
    duration_ms: float
    row_count: int

    def as_airflow_summary(self) -> dict[str, object]:
        """Return JSON-serializable timing evidence for task logs/XCom."""

        return {
            "query_name": self.query_name,
            "duration_ms": self.duration_ms,
            "row_count": self.row_count,
        }


def measure_baseline_query(
    settings: ClickHouseSettings,
    request_opener: Optional[RequestOpener] = None,
    *,
    clock: Clock = perf_counter,
) -> QueryPerformanceResult:
    """Run the static Day 12 aggregate once and return elapsed time plus row count.

    The query is submitted in ClickHouse JSON format so its structural response
    can be checked without logging aggregate values.  Credentials are sent in
    HTTP headers and never copied into errors or summaries.
    """

    if not isinstance(settings, ClickHouseSettings):
        raise QueryPerformanceError("settings must be a ClickHouseSettings instance.")

    request = Request(
        settings.http_url,
        data=_baseline_query_payload(),
        headers={
            "Content-Type": "text/plain; charset=utf-8",
            "X-ClickHouse-User": settings.user,
            "X-ClickHouse-Key": settings.password,
        },
        method="POST",
    )
    opener = urlopen if request_opener is None else request_opener
    started_at = clock()
    try:
        with opener(request, timeout=settings.timeout_seconds) as response:
            status_code = getattr(response, "status", 200)
            response_body = response.read().decode("utf-8")
    except (OSError, URLError, UnicodeDecodeError):
        raise QueryPerformanceError(
            "Could not communicate with ClickHouse while measuring the baseline query."
        ) from None
    elapsed_ms = _elapsed_milliseconds(started_at, clock())

    if status_code != 200:
        raise QueryPerformanceError(
            f"ClickHouse returned unexpected HTTP status {status_code} while measuring."
        )
    row_count = _parse_row_count(response_body)
    return QueryPerformanceResult(
        query_name=BASELINE_QUERY_NAME,
        duration_ms=elapsed_ms,
        row_count=row_count,
    )


def _baseline_query_payload() -> bytes:
    try:
        sql = BASELINE_METRICS_SQL_PATH.read_text(encoding="utf-8").strip()
    except OSError as error:
        raise QueryPerformanceError("Baseline metrics SQL file could not be read.") from error

    statement = sql.rstrip(";").strip()
    if not statement or "SELECT" not in statement.upper():
        raise QueryPerformanceError("Baseline metrics SQL must contain a SELECT statement.")
    return (statement + "\nFORMAT JSON").encode("utf-8")


def _parse_row_count(response_body: str) -> int:
    try:
        payload = json.loads(response_body)
    except json.JSONDecodeError as error:
        raise QueryPerformanceError("ClickHouse returned invalid JSON for the baseline query.") from error

    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        raise QueryPerformanceError("ClickHouse returned an unexpected baseline-query payload.")

    declared_rows = payload.get("rows", len(payload["data"]))
    if isinstance(declared_rows, bool) or not isinstance(declared_rows, int):
        raise QueryPerformanceError("ClickHouse baseline-query row count must be an integer.")
    if declared_rows < 0 or declared_rows != len(payload["data"]):
        raise QueryPerformanceError("ClickHouse baseline-query row count is inconsistent.")
    return declared_rows


def _elapsed_milliseconds(started_at: float, finished_at: float) -> float:
    elapsed = finished_at - started_at
    if elapsed < 0:
        raise QueryPerformanceError("clock must not move backwards during query measurement.")
    return round(elapsed * 1_000, 3)
