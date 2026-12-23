"""Tests for Day 11 idempotent ClickHouse event loading."""

from __future__ import annotations

import json
import re
import unittest
from urllib.error import URLError

from database.clickhouse.load_events import (
    ClickHouseLoadError,
    load_validated_events,
)
from database.clickhouse.verify_connection import ClickHouseSettings
from ingestion.raw_ingestion import extract_raw_events
from processing.data_quality import validate_normalized_events
from processing.normalization import normalize_raw_envelopes


class _Response:
    def __init__(self, body: bytes, status: int = 200) -> None:
        self.body = body
        self.status = status

    def __enter__(self) -> "_Response":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> bool:
        return False

    def read(self) -> bytes:
        return self.body


def _validated_github_events():
    raw_events = extract_raw_events("github", seed=20261214)
    normalized_events = normalize_raw_envelopes(
        [
            {
                "format_version": "1.0",
                "source": "github",
                "synthetic": True,
                "event_count": len(raw_events),
                "events": raw_events,
            }
        ]
    )
    return validate_normalized_events(normalized_events).valid_events


class ClickHouseLoaderTests(unittest.TestCase):
    """Verify request shapes without requiring a ClickHouse server."""

    def setUp(self) -> None:
        self.settings = ClickHouseSettings(
            host="127.0.0.1",
            http_port=8123,
            database="cognistream",
            user="cognistream",
            password="local-test-password",
        )

    def test_skips_existing_ids_and_inserts_only_missing_rows_with_a_stable_token(self):
        events = _validated_github_events()
        existing_event_id = events.to_dicts()[0]["event_id"]
        calls = []

        def opener(request, timeout):
            calls.append(request)
            body = request.data.decode("utf-8")
            if body.startswith("SELECT event_id"):
                return _Response(f"{existing_event_id}\n".encode("utf-8"))
            return _Response(b"")

        result = load_validated_events(events, self.settings, request_opener=opener)

        self.assertEqual(result.input_count, 3)
        self.assertEqual(result.existing_count, 1)
        self.assertEqual(result.submitted_count, 2)
        self.assertEqual(result.batch_count, 1)
        self.assertEqual(len(calls), 2)

        lookup = calls[0].data.decode("utf-8")
        self.assertIn("SELECT event_id FROM cognistream.developer_events", lookup)
        self.assertIn(existing_event_id, lookup)

        insert_body = calls[1].data.decode("utf-8")
        query, json_lines = insert_body.split("FORMAT JSONEachRow\n", 1)
        self.assertRegex(
            query,
            r"insert_deduplication_token = 'cognistream_[0-9a-f]{64}'",
        )
        inserted_rows = [json.loads(line) for line in json_lines.splitlines()]
        self.assertEqual(len(inserted_rows), 2)
        self.assertNotIn(existing_event_id, {row["event_id"] for row in inserted_rows})
        self.assertEqual(inserted_rows[0]["event_timestamp"], "2026-12-15 04:20:00.000")
        self.assertIsNone(inserted_rows[0]["duration_seconds"])
        self.assertIn("metadata", inserted_rows[0])
        self.assertNotIn("raw_payload", inserted_rows[0])
        self.assertEqual(calls[1].get_header("X-clickhouse-user"), "cognistream")
        self.assertEqual(calls[1].get_header("X-clickhouse-key"), "local-test-password")
        self.assertNotIn(self.settings.password, calls[1].full_url)

    def test_skips_insert_when_every_event_id_already_exists(self):
        events = _validated_github_events()
        stored_ids = "\n".join(row["event_id"] for row in events.to_dicts()) + "\n"
        calls = []

        def opener(request, timeout):
            calls.append(request)
            return _Response(stored_ids.encode("utf-8"))

        result = load_validated_events(events, self.settings, request_opener=opener)

        self.assertEqual(result.existing_count, 3)
        self.assertEqual(result.submitted_count, 0)
        self.assertEqual(result.batch_count, 0)
        self.assertEqual(len(calls), 1)

    def test_batches_rows_and_performs_an_existing_id_lookup_before_each_insert(self):
        events = _validated_github_events()
        calls = []

        def opener(request, timeout):
            calls.append(request)
            return _Response(b"")

        result = load_validated_events(
            events, self.settings, request_opener=opener, batch_size=1
        )

        self.assertEqual(result.existing_count, 0)
        self.assertEqual(result.submitted_count, 3)
        self.assertEqual(result.batch_count, 3)
        self.assertEqual(len(calls), 6)
        self.assertTrue(
            all(
                calls[index].data.decode("utf-8").startswith("SELECT event_id")
                for index in range(0, 6, 2)
            )
        )

    def test_refuses_a_unsafe_database_identifier_before_a_network_request(self):
        unsafe_settings = ClickHouseSettings(
            host="127.0.0.1",
            http_port=8123,
            database="cognistream; DROP DATABASE cognistream",
            user="cognistream",
            password="local-test-password",
        )

        with self.assertRaisesRegex(ClickHouseLoadError, "safe identifier"):
            load_validated_events(
                _validated_github_events(),
                unsafe_settings,
                request_opener=lambda request, timeout: self.fail("must not open"),
            )

    def test_wraps_network_errors_without_exposing_the_password(self):
        def failing_opener(request, timeout):
            raise URLError("connection refused")

        with self.assertRaises(ClickHouseLoadError) as context:
            load_validated_events(
                _validated_github_events(),
                self.settings,
                request_opener=failing_opener,
            )

        self.assertNotIn(self.settings.password, str(context.exception))


if __name__ == "__main__":
    unittest.main()
