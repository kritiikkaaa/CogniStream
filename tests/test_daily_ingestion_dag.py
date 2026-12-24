"""Static validation for the Airflow DAG when Airflow is container-only locally."""

import ast
from pathlib import Path
import unittest


DAG_PATH = (
    Path(__file__).resolve().parents[1] / "airflow" / "dags" / "daily_ingestion.py"
)


class DailyIngestionDagTests(unittest.TestCase):
    """Confirm DAG source without importing container-only Airflow locally."""

    def setUp(self):
        self.source = DAG_PATH.read_text(encoding="utf-8")

    def test_dag_source_parses_without_importing_airflow_locally(self):
        ast.parse(self.source, filename=str(DAG_PATH))

    def test_dag_uses_a_daily_schedule_and_retry_policy(self):
        self.assertIn('schedule="@daily"', self.source)
        self.assertIn("retries=2", self.source)
        self.assertIn("retry_exponential_backoff=True", self.source)
        self.assertIn("RETRY_DELAY = timedelta(minutes=5)", self.source)

    def test_dag_creates_parallel_source_tasks_then_a_manifest_barrier(self):
        self.assertIn("SUPPORTED_SOURCES", self.source)
        self.assertIn('task_id=f"extract_{source}"', self.source)
        self.assertIn("raw_manifest = record_raw_ingestion(raw_paths)", self.source)

    def test_dag_runs_the_existing_validated_loader_after_the_manifest(self):
        self.assertIn("process_raw_events_for_load", self.source)
        self.assertIn("ClickHouseSettings.from_environment()", self.source)
        self.assertIn("pipeline_summary = transform_validate_and_load(raw_manifest)", self.source)
        self.assertIn("retries=2", self.source)

    def test_dag_records_baseline_query_timing_only_after_loading(self):
        self.assertIn("measure_baseline_query", self.source)
        self.assertIn(
            "measure_baseline_query_performance(pipeline_summary)", self.source
        )
