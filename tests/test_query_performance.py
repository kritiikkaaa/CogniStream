"""Tests for Day 13 aggregate-query timing evidence without ClickHouse."""

from __future__ import annotations

import json
import traceback
import unittest

from database.clickhouse.query_performance import (
    BASELINE_QUERY_NAME,
    QueryPerformanceError,
    measure_baseline_query,
)
from database.clickhouse.verify_connection import ClickHouseSettings


class _Response:
    def __init__(self, payload: object, status: int = 200):
        self.payload = payload
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, exception_type, exception, traceback):
        return False

    def read(self):
        return json.dumps(self.payload).encode("utf-8")


class QueryPerformanceTests(unittest.TestCase):
    """Check request shape, timing accounting, and safe failures."""

    settings = ClickHouseSettings(
        host="127.0.0.1",
        http_port=8123,
        database="cognistream",
        user="cognistream",
        password="test-password",
    )

    def test_measurement_uses_json_format_and_returns_only_timing_and_row_count(self):
        captured_request = {}

        def opener(request, timeout):
            captured_request["request"] = request
            captured_request["timeout"] = timeout
            return _Response({"data": [{"total_commits": "2"}], "rows": 1})

        result = measure_baseline_query(
            self.settings,
            request_opener=opener,
            clock=iter((100.0, 100.027)).__next__,
        )

        request_payload = captured_request["request"].data.decode("utf-8")
        self.assertIn("SELECT", request_payload)
        self.assertIn("FORMAT JSON", request_payload)
        self.assertNotIn("test-password", captured_request["request"].full_url)
        self.assertEqual(5.0, captured_request["timeout"])
        self.assertEqual(BASELINE_QUERY_NAME, result.query_name)
        self.assertEqual(27.0, result.duration_ms)
        self.assertEqual(1, result.row_count)
        self.assertEqual(
            {
                "query_name": BASELINE_QUERY_NAME,
                "duration_ms": 27.0,
                "row_count": 1,
            },
            result.as_airflow_summary(),
        )

    def test_measurement_rejects_an_inconsistent_clickhouse_row_count(self):
        def opener(request, timeout):
            return _Response({"data": [{}, {}], "rows": 1})

        with self.assertRaisesRegex(QueryPerformanceError, "row count is inconsistent"):
            measure_baseline_query(
                self.settings,
                request_opener=opener,
                clock=iter((1.0, 1.01)).__next__,
            )

    def test_network_error_does_not_echo_the_clickhouse_password(self):
        def opener(request, timeout):
            raise OSError("test-password must not appear in an exception")

        with self.assertRaises(QueryPerformanceError) as captured:
            measure_baseline_query(self.settings, request_opener=opener)

        self.assertNotIn("test-password", str(captured.exception))
        error = captured.exception
        self.assertNotIn(
            "test-password",
            "".join(traceback.format_exception(type(error), error, error.__traceback__)),
        )
