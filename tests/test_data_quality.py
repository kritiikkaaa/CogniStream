"""Tests for Day 11 normalized-event quality validation and rejections."""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import polars as pl

from ingestion.raw_ingestion import extract_raw_events
from processing.data_quality import (
    DataQualityError,
    validate_normalized_events,
    write_rejection_manifest,
)
from processing.normalization import normalize_raw_envelopes


def _valid_normalized_events() -> pl.DataFrame:
    envelopes = []
    for source in ("github", "slack", "vscode_activitywatch", "jira"):
        events = extract_raw_events(source, seed=20261214)
        envelopes.append(
            {
                "format_version": "1.0",
                "source": source,
                "synthetic": True,
                "event_count": len(events),
                "events": events,
            }
        )
    return normalize_raw_envelopes(envelopes)


class DataQualityTests(unittest.TestCase):
    """Verify that only valid normalized records can reach ClickHouse loading."""

    def test_accepts_all_normalized_synthetic_fixture_events(self) -> None:
        events = _valid_normalized_events()

        result = validate_normalized_events(events)

        self.assertEqual(result.input_count, 13)
        self.assertEqual(result.valid_count, 13)
        self.assertEqual(result.rejected_count, 0)
        self.assertEqual(result.valid_events.to_dicts(), events.to_dicts())

    def test_rejects_duplicate_event_id_but_keeps_first_record(self) -> None:
        events = _valid_normalized_events()
        duplicate_events = pl.concat([events, events.head(1)], how="vertical")

        result = validate_normalized_events(duplicate_events)

        self.assertEqual(result.valid_count, 13)
        self.assertEqual(result.rejected_count, 1)
        self.assertEqual(result.rejections[0].record_index, 13)
        self.assertEqual(result.rejections[0].reason_codes, ("duplicate_event_id",))

    def test_rejects_non_anonymized_ids_and_prohibited_metadata(self) -> None:
        invalid = _valid_normalized_events().head(1).with_columns(
            [
                pl.lit("person_123").alias("developer_id"),
                pl.lit('{"message":"private content"}').alias("metadata"),
            ]
        )

        result = validate_normalized_events(invalid)

        self.assertEqual(result.valid_count, 0)
        self.assertEqual(result.rejected_count, 1)
        self.assertEqual(
            result.rejections[0].reason_codes,
            ("developer_id_not_anonymized", "metadata_contains_prohibited_field"),
        )

    def test_rejects_metadata_that_is_not_in_canonical_json_form(self) -> None:
        invalid = _valid_normalized_events().head(1).with_columns(
            pl.lit('{"z": 1, "a": 2}').alias("metadata")
        )

        result = validate_normalized_events(invalid)

        self.assertEqual(result.valid_count, 0)
        self.assertEqual(result.rejections[0].reason_codes, ("metadata_not_canonical",))

    def test_rejects_naive_timestamps_and_excess_duration_precision(self) -> None:
        rows = deepcopy(_valid_normalized_events().head(1).to_dicts())
        rows[0]["event_timestamp"] = datetime(2026, 12, 23, 4, 0)
        rows[0]["duration_seconds"] = 1.2345
        invalid = pl.DataFrame(rows)

        result = validate_normalized_events(invalid)

        self.assertEqual(result.valid_count, 0)
        self.assertEqual(
            result.rejections[0].reason_codes,
            ("event_timestamp_naive", "duration_seconds_exceeds_millisecond_precision"),
        )

    def test_writes_redacted_rejection_manifest_atomically(self) -> None:
        invalid = _valid_normalized_events().head(1).with_columns(
            pl.lit('{"text":"must not be retained"}').alias("metadata")
        )
        result = validate_normalized_events(invalid)

        with TemporaryDirectory() as temporary_directory:
            output_path = write_rejection_manifest(
                result,
                run_id="manual__2026-12-23T04:00:00+00:00",
                output_root=Path(temporary_directory),
                rejected_at=datetime(2026, 12, 23, 4, 5, tzinfo=timezone.utc),
            )
            self.assertIsNotNone(output_path)
            manifest_text = output_path.read_text(encoding="utf-8")
            manifest = json.loads(manifest_text)

        self.assertEqual(output_path.name, "quality_rejections.json")
        self.assertEqual(output_path.parent.name, "manual__2026-12-23T04_00_00_00_00")
        self.assertEqual(manifest["rejected_at"], "2026-12-23T04:05:00Z")
        self.assertEqual(manifest["rejected_count"], 1)
        self.assertEqual(
            manifest["rejections"],
            [
                {
                    "record_index": 0,
                    "source": "github",
                    "reason_codes": ["metadata_contains_prohibited_field"],
                }
            ],
        )
        self.assertNotIn("must not be retained", manifest_text)
        self.assertNotIn("event_id", manifest_text)
        self.assertNotIn("developer_id", manifest_text)

    def test_does_not_create_a_manifest_when_every_record_is_valid(self) -> None:
        result = validate_normalized_events(_valid_normalized_events())

        with TemporaryDirectory() as temporary_directory:
            output_path = write_rejection_manifest(
                result,
                run_id="valid_run",
                output_root=Path(temporary_directory),
            )

            self.assertIsNone(output_path)
            self.assertEqual(list(Path(temporary_directory).iterdir()), [])

    def test_rejects_a_frame_that_does_not_match_the_normalized_contract(self) -> None:
        invalid_schema = _valid_normalized_events().drop("metadata")

        with self.assertRaisesRegex(DataQualityError, "documented normalized columns"):
            validate_normalized_events(invalid_schema)


if __name__ == "__main__":
    unittest.main()
