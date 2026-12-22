"""Tests for Day 10 Polars raw-event normalization."""

from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import polars as pl

from ingestion.raw_ingestion import extract_raw_events, write_raw_event_batch
from processing.normalization import (
    NORMALIZED_COLUMNS,
    NormalizationError,
    normalize_raw_envelopes,
    normalize_raw_files,
)


FIXTURE_DIRECTORY = Path(__file__).resolve().parents[1] / "data" / "fixtures"


def _fixture_envelope(file_name: str) -> dict:
    fixture = json.loads((FIXTURE_DIRECTORY / file_name).read_text(encoding="utf-8"))
    events = fixture["events"]
    return {
        "format_version": "1.0",
        "source": fixture["fixture_metadata"]["source"],
        "synthetic": True,
        "event_count": len(events),
        "events": events,
    }


def _all_fixture_envelopes() -> list:
    return [
        _fixture_envelope("github_events.json"),
        _fixture_envelope("slack_events.json"),
        _fixture_envelope("activitywatch_events.json"),
        _fixture_envelope("jira_events.json"),
    ]


class NormalizationTests(unittest.TestCase):
    """Verify deterministic, privacy-aware Polars transformation behavior."""

    def test_normalizes_all_source_fixtures_to_the_unified_schema(self):
        frame = normalize_raw_envelopes(_all_fixture_envelopes())

        self.assertEqual(frame.columns, list(NORMALIZED_COLUMNS))
        self.assertEqual(frame.height, 13)
        self.assertEqual(
            frame.schema["event_timestamp"],
            pl.Datetime("ms", time_zone="UTC"),
        )
        self.assertEqual(
            frame.schema["duration_seconds"],
            pl.Decimal(precision=18, scale=3),
        )
        self.assertEqual(
            set(frame.get_column("source").to_list()),
            {"github", "slack", "vscode_activitywatch", "jira"},
        )
        self.assertEqual(
            set(frame.get_column("event_type").to_list()),
            {
                "commit_created",
                "pull_request_opened",
                "repository_activity",
                "notification_received",
                "message_received",
                "mention_received",
                "ci_cd_alert_received",
                "coding_session",
                "idle_started",
                "application_switched",
                "ticket_started",
                "ticket_transitioned",
                "ticket_completed",
            },
        )

    def test_converts_offset_timestamps_to_utc_milliseconds(self):
        envelope = _fixture_envelope("github_events.json")
        envelope["events"] = [deepcopy(envelope["events"][0])]
        envelope["events"][0]["created_at"] = "2026-12-15T09:30:00.123987+05:30"
        envelope["event_count"] = 1

        normalized = normalize_raw_envelopes([envelope]).to_dicts()[0]

        self.assertEqual(
            normalized["event_timestamp"],
            datetime(2026, 12, 15, 4, 0, 0, 123000, tzinfo=timezone.utc),
        )

    def test_deduplicates_by_event_id_and_deterministically_keeps_first_event(self):
        envelope = _fixture_envelope("github_events.json")
        original = deepcopy(envelope["events"][0])
        duplicate = deepcopy(original)
        duplicate["created_at"] = "2026-12-15T05:00:00Z"
        duplicate["payload"]["distinct_size"] = 99
        envelope["events"] = [original, duplicate]
        envelope["event_count"] = 2

        rows = normalize_raw_envelopes([envelope]).to_dicts()

        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["event_id"], "fixture-github-001")
        self.assertEqual(
            rows[0]["event_timestamp"],
            datetime(2026, 12, 15, 4, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(json.loads(rows[0]["metadata"])["commit_count"], 2)

    def test_whitelists_safe_metadata_without_copying_raw_payloads(self):
        frame = normalize_raw_envelopes(_all_fixture_envelopes())
        metadata_by_event_id = {
            row["event_id"]: json.loads(row["metadata"])
            for row in frame.select(["event_id", "metadata"]).to_dicts()
        }

        self.assertEqual(
            metadata_by_event_id["fixture-github-001"],
            {
                "branch_ref": "refs/heads/main",
                "commit_count": 2,
                "repository_alias": "proj_cognistream",
            },
        )
        self.assertNotIn("commit_ids", metadata_by_event_id["fixture-github-001"])
        self.assertNotIn("channel_id", metadata_by_event_id["fixture-slack-001"])
        self.assertEqual(
            metadata_by_event_id["fixture-activitywatch-003"],
            {
                "from_application_category": "ide",
                "switch_reason": "context_change",
                "to_application_category": "browser",
            },
        )
        self.assertEqual(
            metadata_by_event_id["fixture-jira-001"]["ticket_type"], "story"
        )

    def test_preserves_optional_duration_as_nullable_decimal(self):
        frame = normalize_raw_envelopes(_all_fixture_envelopes())
        rows = {row["event_id"]: row for row in frame.to_dicts()}

        self.assertEqual(
            rows["fixture-activitywatch-001"]["duration_seconds"],
            Decimal("5400.000"),
        )
        self.assertIsNone(rows["fixture-github-001"]["duration_seconds"])
        self.assertEqual(
            rows["fixture-activitywatch-003"]["interruption_category"],
            "application_switch",
        )

    def test_reads_raw_writer_envelopes_without_writing_processed_data(self):
        with TemporaryDirectory() as temporary_directory:
            raw_root = Path(temporary_directory) / "raw"
            raw_paths = [
                write_raw_event_batch(
                    source=source,
                    events=extract_raw_events(source, seed=20261214),
                    run_id="normalization_test",
                    output_root=raw_root,
                    extracted_at=datetime(2026, 12, 22, 4, 0, tzinfo=timezone.utc),
                )
                for source in (
                    "github",
                    "slack",
                    "vscode_activitywatch",
                    "jira",
                )
            ]
            frame = normalize_raw_files(raw_paths)

            self.assertEqual(frame.height, 13)
            self.assertFalse((Path(temporary_directory) / "processed").exists())

    def test_rejects_naive_timestamps_without_creating_rejected_record_output(self):
        envelope = _fixture_envelope("github_events.json")
        envelope["events"] = [deepcopy(envelope["events"][0])]
        envelope["events"][0]["created_at"] = "2026-12-15T04:00:00"
        envelope["event_count"] = 1

        with self.assertRaisesRegex(NormalizationError, "timezone"):
            normalize_raw_envelopes([envelope])

    def test_rejects_envelopes_with_an_incorrect_event_count(self):
        envelope = _fixture_envelope("slack_events.json")
        envelope["event_count"] = 999

        with self.assertRaisesRegex(NormalizationError, "event_count"):
            normalize_raw_envelopes([envelope])
