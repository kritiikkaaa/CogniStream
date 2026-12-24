"""Daily synthetic developer-event ingestion and baseline-query DAG.

The DAG extracts privacy-safe source-shaped raw envelopes, then invokes the
Day 10–11 normalization, quality, rejection, and idempotent-load boundaries.
It finally records timing evidence for the existing Day 12 baseline aggregate.
Only file paths and small aggregate summaries pass through Airflow XCom.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import logging
from typing import Any, Dict, List

from airflow.sdk import dag, get_current_context, task

from database.clickhouse.query_performance import measure_baseline_query
from database.clickhouse.verify_connection import ClickHouseSettings
from ingestion.raw_ingestion import (
    SUPPORTED_SOURCES,
    ingest_source_to_raw_json,
    summarize_raw_outputs,
)
from processing.pipeline import process_raw_events_for_load


DAG_ID = "daily_developer_event_ingestion"
LOGGER = logging.getLogger("airflow.task")
RETRY_DELAY = timedelta(minutes=5)


@dag(
    dag_id=DAG_ID,
    schedule="@daily",
    start_date=datetime(2026, 12, 18, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["cognistream", "synthetic", "raw-ingestion"],
)
def daily_developer_event_ingestion():
    """Run daily synthetic extraction, validated loading, and timing evidence."""

    @task(
        retries=2,
        retry_delay=RETRY_DELAY,
        retry_exponential_backoff=True,
        execution_timeout=timedelta(minutes=10),
    )
    def extract_source(source: str) -> str:
        context = get_current_context()
        run_id = context["dag_run"].run_id
        LOGGER.info("Starting synthetic raw extraction for source=%s run_id=%s", source, run_id)
        return ingest_source_to_raw_json(source=source, run_id=run_id)

    @task(retries=1, retry_delay=RETRY_DELAY)
    def record_raw_ingestion(raw_paths: List[str]) -> Dict[str, Any]:
        context = get_current_context()
        summary = summarize_raw_outputs(raw_paths, context["dag_run"].run_id)
        LOGGER.info("Raw ingestion complete: %s", summary)
        return summary

    @task(
        retries=2,
        retry_delay=RETRY_DELAY,
        retry_exponential_backoff=True,
        execution_timeout=timedelta(minutes=10),
    )
    def transform_validate_and_load(raw_manifest: Dict[str, Any]) -> Dict[str, Any]:
        """Run the established processing/loading boundary after raw extraction."""

        context = get_current_context()
        raw_paths = raw_manifest.get("raw_paths")
        if not isinstance(raw_paths, list):
            raise ValueError("Raw ingestion manifest must contain a raw_paths list.")
        result = process_raw_events_for_load(
            raw_paths=raw_paths,
            run_id=context["dag_run"].run_id,
            settings=ClickHouseSettings.from_environment(),
        )
        summary = result.as_airflow_summary()
        LOGGER.info("Validated ingestion and loading complete: %s", summary)
        return summary

    @task(retries=1, retry_delay=RETRY_DELAY)
    def measure_baseline_query_performance(
        pipeline_summary: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Measure the one-row baseline aggregate after a successful load task."""

        if not isinstance(pipeline_summary, dict):
            raise ValueError("Pipeline summary must be a dictionary.")
        result = measure_baseline_query(ClickHouseSettings.from_environment())
        summary = result.as_airflow_summary()
        LOGGER.info("Baseline query performance evidence: %s", summary)
        return summary

    raw_paths = [
        extract_source.override(task_id=f"extract_{source}")(source)
        for source in SUPPORTED_SOURCES
    ]
    raw_manifest = record_raw_ingestion(raw_paths)
    pipeline_summary = transform_validate_and_load(raw_manifest)
    measure_baseline_query_performance(pipeline_summary)


daily_developer_event_ingestion()
