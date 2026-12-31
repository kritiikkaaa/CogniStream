# Proposed Data Dictionary

## Scope and status

This is the Day 2 proposal for a source-neutral normalized event contract. Day 10 implements an in-memory Polars transformation in `processing/normalization.py`; it maps Day 6 raw envelopes to this contract, safely serializes whitelisted metadata, deduplicates event IDs, and converts timestamps to UTC milliseconds. Day 11 validates the resulting DataFrame, writes redacted rejection evidence when needed, and provides valid rows to an idempotent ClickHouse loader. No runtime server, rejected-output file, or database row is claimed. Day 8 adds a ClickHouse server deployment configuration, and Day 9 adds the static-tested physical DDL in `database/clickhouse/schema.sql`.

## Normalized event contract

| Field | Logical type | Required | Rules and example |
| --- | --- | --- | --- |
| `event_id` | string | Yes | Stable, unique synthetic identifier, for example `evt-github-001`. It will support deduplication. |
| `developer_id` | string | Yes | Anonymized stable identifier, for example `dev_001`; never a name or email address. |
| `team_id` | string | Yes | Anonymized team identifier, for example `team_alpha`. |
| `source` | string enum | Yes | One of `github`, `slack`, `vscode_activitywatch`, or `jira`. |
| `event_type` | string | Yes | Source-specific safe activity label, for example `commit_created` or `notification_received`. |
| `event_timestamp` | ISO 8601 UTC timestamp string | Yes | Offset-aware input; validator canonicalizes to UTC `Z`, for example `2026-12-14T04:00:00Z`. Day 9 physical representation: `DateTime64(3, 'UTC')`. |
| `duration_seconds` | non-negative number | No | Applies to events with duration, such as IDE sessions or idle periods. Omit when unavailable. Day 9 physical representation: `Nullable(Decimal64(3))`. |
| `project_id` | string | No | Anonymized project/repository/ticket grouping identifier, for example `proj_cognistream`. |
| `interruption_category` | string | No | Controlled categories will be finalized with the flow methodology; examples include `automated_ci_cd_alert`, `mention`, `meeting`, and `application_switch`. |
| `metadata` | JSON object | Yes | Safe source-specific context only, for example `{"repository": "synthetic-repository"}`. Must be JSON-serializable. Day 9 stores its canonical serialized form in a ClickHouse `String`; it is not a raw-payload field. |

The contract accepts no other top-level fields. This forces source-specific, safe details into `metadata` and prevents accidental inclusion of raw provider content. `metadata` must never contain source code, private message body, keystrokes, real names, emails, tokens, or credentials.

## Timestamp convention

- Event producers provide ISO 8601 timestamps with either an explicit numeric offset or `Z`.
- The validation boundary rejects timestamps without timezone information.
- The normalized value is UTC and ends with `Z`.
- Extraction time, ingestion time, and Airflow run time are separate audit concepts; they must not replace source event time.
- Day 10 parses valid source timestamps through Polars, converts their instants to `Datetime('ms', 'UTC')`, and truncates sub-millisecond precision. The Day 11 loader will map that value to ClickHouse `DateTime64(3, 'UTC')`.

## Day 10 normalized processing representation

`normalize_raw_envelopes()` and `normalize_raw_files()` return an in-memory
Polars DataFrame with the contract fields in ClickHouse insertion order. Required
identifiers and dimensions are cleaned strings; `event_timestamp` is
`Datetime('ms', 'UTC')`; `duration_seconds` is nullable `Decimal(18, 3)`; and
`metadata` is canonical JSON text containing only source-specific allowlisted
attributes. Nullable optional fields are represented as null rather than absent
columns to match the Day 9 physical schema.

Deduplication is deterministic: when multiple raw events use the same global
`event_id`, the first supplied event is retained before output is sorted by team,
developer, time, and event ID. Day 10 raises a `NormalizationError` for a
malformed envelope or invalid contract record. Day 11 additionally evaluates
the normalized rows, keeps only valid records for loading, and records redacted
reason/index/source rejection evidence rather than silently discarding failures.

## Day 9 physical ClickHouse design

`database/clickhouse/schema.sql` maps the contract to `cognistream.developer_events`. It adds the derived `event_date Date MATERIALIZED toDate(event_timestamp)` for `toYYYYMM(event_date)` monthly partitions, plus `ingested_at DateTime64(3, 'UTC')` and `schema_version UInt8` audit columns. The sort key is `(team_id, developer_id, event_timestamp, event_id)` and the sparse primary key is its timeline-oriented prefix `(team_id, developer_id, event_timestamp)`.

This table deliberately has no raw JSON column, no flow metric, and no idempotency engine. `event_id` is retained for Day 11 deduplication/loading logic, because ClickHouse primary keys do not enforce uniqueness. See [the detailed schema design](../database/clickhouse/SCHEMA.md) for physical types, timestamp rules, and runtime application instructions.

## Source-specific examples

| Source | Example event types | Safe metadata examples | Excluded data |
| --- | --- | --- | --- |
| GitHub | `commit_created`, `pull_request_opened`, `repository_activity` | synthetic repository alias, PR state, commit count | source diff, commit message body, real account identity |
| Slack | `notification_received`, `message_received`, `mention_received`, `ci_cd_alert_received` | channel class, alert class, synthetic notification ID | message text, private channel name, participant identities |
| VSCode Activity Watch | `coding_session`, `idle_started`, `application_switched` | application category, session marker | file paths, source code, keystrokes |
| Jira | `ticket_transitioned`, `ticket_started`, `ticket_completed` | synthetic ticket type, transition type | ticket description, real assignee identity |

## Raw payload separation

The Days 3–5 extractors validate source-shaped synthetic records in memory. Day 6 adds an atomic raw JSON envelope at `data/raw/<safe-run-id>/<source>.json`, including format version, source, synthetic marker, extraction time, event count, and source-shaped events. Day 10 reads those envelopes without modifying them and emits the in-memory representation above. Day 11 writes rejected-record manifests at `data/rejected/<safe-run-id>/quality_rejections.json` only when necessary; these manifests never repeat raw fields or metadata. Raw payloads must not be embedded in `metadata`, and the dashboard/API must use aggregates rather than raw records. The raw writer, normalization, quality, and rejection boundaries are unit-tested; Airflow container execution is pending Docker daemon availability.

## Day 15 analytical design boundary

The [proposed flow methodology](FLOW_METHODOLOGY.md) interprets eligible
`coding_session` and `idle_started` durations as half-open intervals beginning
at `event_timestamp`; application switches and Slack delivery events are points.
These are planned analytical interpretations of existing fields, not new event
columns or evidence that flow detection has run. Source event labels such as
`interruption_category=message` do not prove a person was interrupted.

## Day 12 metric boundary

The Day 12 baseline calculator consumes only the Day 11-valid normalized
DataFrame. It reads `metadata.commit_count` only for normalized
`commit_created` events and sums `duration_seconds` only for
`coding_session` events. The resulting metrics are safe aggregates over
synthetic data; no dashboard component receives raw rows or metadata. See
`BASELINE_METRICS.md` for formulas, snapshot values, and explicit exclusions.

## Day 7 frontend-preview boundary

The Week 1 React/Tremor scaffold does not consume raw payloads, normalized events, or the proposed contract directly. Its `frontend/src/data/dashboardPreview.ts` contains four fixed, clearly labelled synthetic fixture counts (two records for each source) solely to verify dashboard rendering. Those values are not a production data model, a productivity metric, a flow measurement, or an API response. Normalized-event fields must remain the only basis for later calculated dashboard results after the scheduled transformation, storage, and API work.
