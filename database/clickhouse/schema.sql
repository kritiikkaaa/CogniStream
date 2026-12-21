-- CogniStream normalized developer-event schema (Day 9).
--
-- This file defines physical storage only. It contains no raw source payload,
-- transformation logic, loading statement, analytical query, or retention rule.

CREATE DATABASE IF NOT EXISTS cognistream;

CREATE TABLE IF NOT EXISTS cognistream.developer_events
(
    event_id String,
    developer_id LowCardinality(String),
    team_id LowCardinality(String),
    source LowCardinality(String),
    event_type LowCardinality(String),
    event_timestamp DateTime64(3, 'UTC'),
    event_date Date MATERIALIZED toDate(event_timestamp),
    duration_seconds Nullable(Decimal64(3)),
    project_id Nullable(String),
    interruption_category Nullable(String),
    metadata String,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC'),
    schema_version UInt8 DEFAULT 1
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_date)
ORDER BY (team_id, developer_id, event_timestamp, event_id)
PRIMARY KEY (team_id, developer_id, event_timestamp)
SETTINGS index_granularity = 8192;
