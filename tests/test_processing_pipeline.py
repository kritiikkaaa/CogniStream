"""Tests for Day 13 raw-to-load orchestration without a live scheduler/database."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from database.clickhouse.load_events import ClickHouseLoadResult
from database.clickhouse.verify_connection import ClickHouseSettings
from ingestion.raw_ingestion import extract_raw_events, write_raw_event_batch
from processing.pipeline import PipelineError, process_raw_events_for_load


class ProcessingPipelineTests(unittest.TestCase):
    """Verify the composed transformation/load boundary and retry accounting."""

    settings = ClickHouseSettings(
        host="127.0.0.1",
        http_port=8123,
        database="cognistream",
        user="cognistream",
        password="test-password",
    )

    def test_pipeline_normalizes_validates_and_returns_payload_free_summary(self):
        with TemporaryDirectory() as temporary_directory:
            raw_paths = self._write_source_batches(Path(temporary_directory))
            received = []

            def loader(events, settings):
                received.append((events, settings))
                return ClickHouseLoadResult(
                    input_count=events.height,
                    existing_count=0,
                    submitted_count=events.height,
                    batch_count=1,
                )

            result = process_raw_events_for_load(
                raw_paths,
                "manual__2026-12-25T00:00:00+00:00",
                self.settings,
                event_loader=loader,
                rejection_output_root=Path(temporary_directory) / "rejected",
                clock=iter((10.0, 10.125)).__next__,
            )

            self.assertEqual(4, result.raw_file_count)
            self.assertEqual(13, result.normalized_event_count)
            self.assertEqual(13, result.valid_event_count)
            self.assertEqual(0, result.rejected_event_count)
            self.assertEqual(13, result.submitted_event_count)
            self.assertEqual(125.0, result.duration_ms)
            self.assertIsNone(result.rejection_manifest_path)
            self.assertEqual(1, len(received))
            self.assertEqual(13, received[0][0].height)
            self.assertEqual(self.settings, received[0][1])
            self.assertEqual(
                {
                    "raw_file_count",
                    "normalized_event_count",
                    "valid_event_count",
                    "rejected_event_count",
                    "existing_event_count",
                    "submitted_event_count",
                    "load_batch_count",
                    "duration_ms",
                    "rejection_manifest_path",
                },
                set(result.as_airflow_summary()),
            )

    def test_second_run_reports_existing_events_without_resubmitting_them(self):
        with TemporaryDirectory() as temporary_directory:
            raw_paths = self._write_source_batches(Path(temporary_directory))
            stored_event_ids = set()

            def idempotent_loader(events, settings):
                event_ids = set(events.get_column("event_id").to_list())
                existing_count = len(event_ids.intersection(stored_event_ids))
                missing_event_ids = event_ids.difference(stored_event_ids)
                stored_event_ids.update(missing_event_ids)
                return ClickHouseLoadResult(
                    input_count=events.height,
                    existing_count=existing_count,
                    submitted_count=len(missing_event_ids),
                    batch_count=1 if missing_event_ids else 0,
                )

            first_run = process_raw_events_for_load(
                raw_paths,
                "scheduled__2026-12-25T00:00:00+00:00",
                self.settings,
                event_loader=idempotent_loader,
                clock=iter((1.0, 1.01)).__next__,
            )
            retry_run = process_raw_events_for_load(
                raw_paths,
                "scheduled__2026-12-25T00:00:00+00:00",
                self.settings,
                event_loader=idempotent_loader,
                clock=iter((2.0, 2.01)).__next__,
            )

            self.assertEqual(13, first_run.submitted_event_count)
            self.assertEqual(0, first_run.existing_event_count)
            self.assertEqual(0, retry_run.submitted_event_count)
            self.assertEqual(13, retry_run.existing_event_count)
            self.assertEqual(0, retry_run.load_batch_count)

    def test_pipeline_rejects_an_empty_raw_path_collection(self):
        with self.assertRaisesRegex(PipelineError, "At least one raw JSON path"):
            process_raw_events_for_load(
                [],
                "manual__2026-12-25T00:00:00+00:00",
                self.settings,
            )

    @staticmethod
    def _write_source_batches(root: Path):
        run_id = "scheduled__2026-12-25T00:00:00+00:00"
        extracted_at = datetime(2026, 12, 25, tzinfo=timezone.utc)
        return [
            write_raw_event_batch(
                source=source,
                events=extract_raw_events(source, seed=20261214),
                run_id=run_id,
                output_root=root / "raw",
                extracted_at=extracted_at,
            )
            for source in ("github", "slack", "vscode_activitywatch", "jira")
        ]
