"""Unit tests for the Day 8 ClickHouse deployment verifier."""

from __future__ import annotations

from pathlib import Path
import unittest
from urllib.error import URLError

from database.clickhouse.verify_connection import (
    CONNECTIVITY_QUERY,
    ClickHouseConnectivityError,
    ClickHouseSettings,
    verify_connection,
)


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


class ClickHouseSettingsTests(unittest.TestCase):
    def test_reads_safe_settings_and_keeps_credentials_out_of_url(self) -> None:
        settings = ClickHouseSettings.from_environment(
            {
                "CLICKHOUSE_HOST": "127.0.0.1",
                "CLICKHOUSE_PORT": "8123",
                "CLICKHOUSE_DATABASE": "cognistream",
                "CLICKHOUSE_USER": "cognistream",
                "CLICKHOUSE_PASSWORD": "local-test-password",
                "CLICKHOUSE_CONNECT_TIMEOUT_SECONDS": "3.5",
            }
        )

        self.assertEqual(settings.http_url, "http://127.0.0.1:8123/?database=cognistream")
        self.assertNotIn(settings.password, settings.http_url)
        self.assertEqual(settings.timeout_seconds, 3.5)

    def test_rejects_placeholder_password_and_invalid_port(self) -> None:
        with self.assertRaisesRegex(ValueError, "CHANGE_ME"):
            ClickHouseSettings.from_environment({"CLICKHOUSE_PASSWORD": "CHANGE_ME"})

        with self.assertRaisesRegex(ValueError, "CLICKHOUSE_PORT"):
            ClickHouseSettings.from_environment(
                {"CLICKHOUSE_PASSWORD": "local-test-password", "CLICKHOUSE_PORT": "0"}
            )


class ClickHouseVerificationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.settings = ClickHouseSettings(
            host="127.0.0.1",
            http_port=8123,
            database="cognistream",
            user="cognistream",
            password="local-test-password",
        )

    def test_posts_minimal_query_with_authenticated_headers(self) -> None:
        captured = {}

        def opener(request, timeout):
            captured["request"] = request
            captured["timeout"] = timeout
            return _Response(b"25.8.33.6\tcognistream\t1\n")

        result = verify_connection(self.settings, request_opener=opener)

        self.assertEqual(result.version, "25.8.33.6")
        self.assertEqual(result.database, "cognistream")
        self.assertEqual(captured["request"].method, "POST")
        self.assertEqual(captured["request"].data.decode("utf-8"), CONNECTIVITY_QUERY)
        self.assertEqual(captured["request"].get_header("X-clickhouse-user"), "cognistream")
        self.assertEqual(captured["request"].get_header("X-clickhouse-key"), "local-test-password")

    def test_wraps_network_failure_without_exposing_password(self) -> None:
        def failing_opener(request, timeout):
            raise URLError("connection refused")

        with self.assertRaises(ClickHouseConnectivityError) as context:
            verify_connection(self.settings, request_opener=failing_opener)

        self.assertNotIn(self.settings.password, str(context.exception))

    def test_rejects_an_unexpected_connectivity_response(self) -> None:
        with self.assertRaisesRegex(ClickHouseConnectivityError, "unexpected"):
            verify_connection(
                self.settings,
                request_opener=lambda request, timeout: _Response(b"not-a-check\n"),
            )


class ClickHouseComposeConfigurationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.repository_root = Path(__file__).resolve().parents[1]
        self.compose = (
            self.repository_root / "database" / "clickhouse" / "docker-compose.yaml"
        ).read_text(encoding="utf-8")

    def test_uses_a_pinned_image_local_ports_and_persistent_volumes(self) -> None:
        self.assertIn("clickhouse/clickhouse-server:25.8.33.6", self.compose)
        self.assertIn('"127.0.0.1:${CLICKHOUSE_PORT:-8123}:8123"', self.compose)
        self.assertIn('"127.0.0.1:${CLICKHOUSE_NATIVE_PORT:-9000}:9000"', self.compose)
        self.assertIn("clickhouse-data:/var/lib/clickhouse", self.compose)
        self.assertIn("clickhouse-logs:/var/log/clickhouse-server", self.compose)

    def test_requires_environment_password_and_uses_a_healthcheck(self) -> None:
        self.assertIn("Set CLICKHOUSE_PASSWORD in .env", self.compose)
        self.assertIn("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", self.compose)
        self.assertIn("clickhouse-client --user", self.compose)
        self.assertIn("SELECT 1", self.compose)


if __name__ == "__main__":
    unittest.main()
