# Unified ClickHouse event schema

## Status and scope

This is the Day 9 physical storage design for normalized CogniStream events. The DDL is in `schema.sql` and has static unit-test and Compose-configuration evidence. Day 10 supplies an in-memory Polars DataFrame matching its insertion columns, and Day 11 validates that DataFrame before passing valid rows to an idempotent loader. The DDL has **not** been applied to a live server because Docker Desktop is unavailable locally; no table, row, or query result is claimed.

The schema intentionally does not itself implement Day 11 quality/rejection/idempotent loading, Day 12 metrics, or later analytical queries. Day 11 code remains outside the DDL and has not loaded this table. Raw source payloads remain separate in raw JSON storage and are not columns in this table.

## Logical-to-physical mapping

| Normalized contract field | ClickHouse column | Physical type | Storage rule |
| --- | --- | --- | --- |
| `event_id` | `event_id` | `String` | Stable event identifier. ClickHouse does not enforce uniqueness; Day 11 will implement idempotent loading. |
| `developer_id` | `developer_id` | `LowCardinality(String)` | Required anonymized developer alias; first-class ordering dimension. |
| `team_id` | `team_id` | `LowCardinality(String)` | Required anonymized team alias; first sorting dimension. |
| `source` | `source` | `LowCardinality(String)` | Required source name. |
| `event_type` | `event_type` | `LowCardinality(String)` | Required safe source activity label. |
| `event_timestamp` | `event_timestamp` | `DateTime64(3, 'UTC')` | Required source-event instant, normalized to UTC with millisecond precision. |
| derived | `event_date` | `Date MATERIALIZED toDate(event_timestamp)` | Derived UTC date used only for monthly partitioning. It is not accepted from raw input. |
| `duration_seconds` | `duration_seconds` | `Nullable(Decimal64(3))` | Optional non-negative duration with millisecond precision. Day 10 validates the non-negative rule. |
| `project_id` | `project_id` | `Nullable(String)` | Optional anonymized grouping alias. |
| `interruption_category` | `interruption_category` | `Nullable(String)` | Optional controlled label; its final rule set belongs to Day 15. |
| `metadata` | `metadata` | `String` | Required canonical JSON object containing safe source-specific attributes only. It must never embed raw payloads or prohibited data. |
| derived | `ingested_at` | `DateTime64(3, 'UTC')` | Database-assigned UTC ingestion instant, defaulting to `now64(3, 'UTC')`. It never replaces event time. |
| derived | `schema_version` | `UInt8` | Defaults to `1` for explicit schema-evolution tracking. |

## Timestamp policy

1. A source event time must arrive as an offset-aware ISO 8601 value.
2. Day 10 parses it, rejects naïve/invalid values through the contract boundary, converts it to UTC, and truncates to milliseconds in Polars.
3. `event_timestamp DateTime64(3, 'UTC')` stores the event instant with UTC column metadata. `event_date` is materialized from that UTC value.
4. `ingested_at` records when ClickHouse accepts the normalized row. It is an audit value, not a substitute for source-event time, Airflow run time, or extraction time.
5. Client, server, and display time zones must not change stored event instants. Any future presentation-layer conversion occurs only after querying UTC data.

## Partition and ordering strategy

```sql
PARTITION BY toYYYYMM(event_date)
ORDER BY (team_id, developer_id, event_timestamp, event_id)
PRIMARY KEY (team_id, developer_id, event_timestamp)
```

- **Monthly partitions** support time-bounded maintenance and date-range partition pruning without producing a partition per developer, team, or day.
- **Team then developer then event time** aligns storage locality and the sparse primary index with expected developer/team timeline queries over time ranges.
- **`event_id` as the final sorting value** gives deterministic order when events share a timestamp, without making it the leading query dimension.
- The primary key is a sparse index, not a uniqueness constraint. The event identifier supports Day 11 idempotency logic, but a duplicate insert is not prevented by this DDL alone.
- The default `index_granularity = 8192` is made explicit for review evidence; no performance claim is made until representative ingestion and query measurements exist.

## Apply after runtime is available

After Docker Desktop is running and the Day 8 `.env` setup is complete, apply the DDL from the repository root:

```bash
docker compose --env-file .env -f database/clickhouse/docker-compose.yaml exec -T clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"' < database/clickhouse/schema.sql
```

Then inspect the server-reported table definition:

```bash
docker compose --env-file .env -f database/clickhouse/docker-compose.yaml exec clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "SHOW CREATE TABLE cognistream.developer_events"'
```

Record the actual output only after a successful server run. Do not run Day 10 transformations or insert records as part of this Day 9 DDL application.
