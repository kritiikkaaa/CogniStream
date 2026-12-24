"""Tests for Day 12 baseline supporting metrics and static SQL."""

from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
import unittest

import polars as pl

from analytics.baseline_metrics import BaselineMetricError, calculate_baseline_metrics
from ingestion.raw_ingestion import extract_raw_events
from processing.data_quality import validate_normalized_events
from processing.normalization import normalize_raw_envelopes


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]


def _validated_synthetic_events() -> pl.DataFrame:
    envelopes = []
    for source in ("github", "slack", "vscode_activitywatch", "jira"):
        source_events = extract_raw_events(source, seed=20261214)
        envelopes.append(
            {
                "format_version": "1.0",
                "source": source,
                "synthetic": True,
                "event_count": len(source_events),
                "events": source_events,
            }
        )
    normalized = normalize_raw_envelopes(envelopes)
    return validate_normalized_events(normalized).valid_events


class BaselineMetricsTests(unittest.TestCase):
    """Verify transparent metrics from validated deterministic mock data."""

    def test_calculates_supporting_metrics_from_validated_synthetic_events(self) -> None:
        metrics = calculate_baseline_metrics(_validated_synthetic_events())

        self.assertEqual(metrics.total_commits, 2)
        self.assertEqual(metrics.ide_coding_hours, 1.75)
        self.assertEqual(metrics.pull_requests_opened, 1)
        self.assertEqual(metrics.slack_activity_events, 4)
        self.assertEqual(metrics.jira_ticket_events, 3)
        self.assertEqual(metrics.normalized_event_count, 13)
        self.assertEqual(metrics.quality_rejection_count, 0)
        self.assertEqual(
            metrics.source_event_counts,
            {
                "github": 3,
                "slack": 4,
                "vscode_activitywatch": 3,
                "jira": 3,
            },
        )

    def test_refuses_metrics_when_quality_validation_would_reject_a_row(self) -> None:
        rows = deepcopy(_validated_synthetic_events().to_dicts())
        rows[0]["developer_id"] = "unmasked_developer"

        with self.assertRaisesRegex(BaselineMetricError, "zero data-quality rejections"):
            calculate_baseline_metrics(pl.DataFrame(rows))

    def test_refuses_commit_events_without_a_safe_numeric_commit_count(self) -> None:
        rows = deepcopy(_validated_synthetic_events().to_dicts())
        for row in rows:
            if row["event_type"] == "commit_created":
                row["metadata"] = '{"commit_count":"not-a-number","repository_alias":"proj_cognistream"}'
        events = pl.DataFrame(rows)

        with self.assertRaisesRegex(BaselineMetricError, "commit_count"):
            calculate_baseline_metrics(events)

    def test_frontend_snapshot_matches_the_calculated_synthetic_metrics(self) -> None:
        fixture = json.loads(
            (
                REPOSITORY_ROOT
                / "frontend"
                / "src"
                / "data"
                / "baselineMetrics.json"
            ).read_text(encoding="utf-8")
        )
        metrics = calculate_baseline_metrics(_validated_synthetic_events())

        self.assertTrue(fixture["fixture_metadata"]["synthetic"])
        self.assertEqual(fixture["fixture_metadata"]["seed"], 20261214)
        self.assertEqual(fixture["metrics"], metrics.as_fixture_metrics())
        self.assertEqual(
            {
                item["source"]: item["validated_events"]
                for item in fixture["source_event_counts"]
            },
            metrics.source_event_counts,
        )

    def test_static_sql_uses_conditional_aggregates_and_no_productivity_claim(self) -> None:
        sql = (
            REPOSITORY_ROOT / "analytics" / "sql" / "baseline_metrics.sql"
        ).read_text(encoding="utf-8")

        self.assertIn("FROM cognistream.developer_events", sql)
        self.assertIn("ifNull(toFloat64(duration_seconds), 0)", sql)
        self.assertIn("sumIf", sql)
        self.assertIn("countIf", sql)
        self.assertIn("JSONExtractUInt(metadata, 'commit_count')", sql)
        self.assertNotRegex(
            sql,
            r"(?i)AS\s+(flow_score|productivity_score|cognitive_load_score)",
        )


if __name__ == "__main__":
    unittest.main()
