"""Static tests for the Day 9 ClickHouse normalized-event DDL."""

from __future__ import annotations

from pathlib import Path
import unittest


class ClickHouseSchemaTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        repository_root = Path(__file__).resolve().parents[1]
        cls.schema = (
            repository_root / "database" / "clickhouse" / "schema.sql"
        ).read_text(encoding="utf-8")

    def test_creates_the_cognistream_database_and_unified_event_table(self) -> None:
        self.assertIn("CREATE DATABASE IF NOT EXISTS cognistream", self.schema)
        self.assertIn(
            "CREATE TABLE IF NOT EXISTS cognistream.developer_events", self.schema
        )

    def test_maps_every_normalized_contract_field_without_raw_payload_columns(self) -> None:
        expected_columns = (
            "event_id String",
            "developer_id LowCardinality(String)",
            "team_id LowCardinality(String)",
            "source LowCardinality(String)",
            "event_type LowCardinality(String)",
            "event_timestamp DateTime64(3, 'UTC')",
            "duration_seconds Nullable(Decimal64(3))",
            "project_id Nullable(String)",
            "interruption_category Nullable(String)",
            "metadata String",
        )

        for column in expected_columns:
            with self.subTest(column=column):
                self.assertIn(column, self.schema)

        self.assertNotRegex(self.schema, r"(?i)raw_payload|message_body|source_code|keystroke")

    def test_uses_utc_millisecond_event_and_ingestion_timestamps(self) -> None:
        self.assertIn("event_timestamp DateTime64(3, 'UTC')", self.schema)
        self.assertIn("event_date Date MATERIALIZED toDate(event_timestamp)", self.schema)
        self.assertIn("ingested_at DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC')", self.schema)

    def test_uses_monthly_partitions_and_timeline_oriented_sorting(self) -> None:
        self.assertIn("PARTITION BY toYYYYMM(event_date)", self.schema)
        self.assertIn(
            "ORDER BY (team_id, developer_id, event_timestamp, event_id)", self.schema
        )
        self.assertIn(
            "PRIMARY KEY (team_id, developer_id, event_timestamp)", self.schema
        )
        self.assertIn("SETTINGS index_granularity = 8192", self.schema)

    def test_keeps_idempotency_as_a_later_loading_concern(self) -> None:
        self.assertIn("ENGINE = MergeTree()", self.schema)
        self.assertNotIn("ReplacingMergeTree", self.schema)
        self.assertNotIn("INSERT INTO", self.schema)


if __name__ == "__main__":
    unittest.main()
