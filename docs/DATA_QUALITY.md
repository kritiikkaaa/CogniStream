# Data-quality and idempotent-loading policy

## Status and scope

Day 11 implements and unit-tests quality validation, redacted rejected-record
manifests, and a client-side idempotent ClickHouse loader for synthetic
normalized events. Docker Desktop is unavailable locally, so no schema has been
applied, no rejection manifest has been written to project data storage, and no
ClickHouse request has been sent to a live server.

This policy applies to the Day 10 Polars DataFrame only. It neither changes raw
JSON envelopes nor calculates analytical metrics.

## Quality rules

`processing.data_quality.validate_normalized_events()` checks every record for:

- the documented normalized columns, in documented order;
- non-empty event, developer, team, source, type, and metadata fields;
- anonymized `dev_`, `team_`, and optional `proj_` identifiers;
- supported source values and stable safe-format event IDs;
- aware UTC timestamps with at most millisecond precision;
- nullable, finite, non-negative durations with at most three decimal places;
- non-empty optional interruption categories;
- canonical JSON-object metadata no larger than 16 KiB; and
- prohibited metadata keys such as message text, source code, file paths,
  keystrokes, emails, tokens, or window titles.

The first valid occurrence of an event ID is accepted. Later occurrences in the
same normalized DataFrame receive the `duplicate_event_id` reason and are not
sent to ClickHouse.

## Rejected-record handling

`write_rejection_manifest()` writes an atomic JSON manifest under the ignored
`data/rejected/<safe-run-id>/quality_rejections.json` path only when a batch has
failures. It records the normalized input row index, allowlisted source, and
reason codes. It deliberately does **not** retain event IDs, developer IDs,
project IDs, metadata, or a raw event payload. The independent raw envelope and
run ID remain the controlled debugging reference.

## Loading and idempotency

`database.clickhouse.load_events.load_validated_events()` accepts only the
quality result's `valid_events` DataFrame. For each bounded batch it:

1. queries already stored event IDs;
2. omits those IDs from the insert;
3. serializes only the Day 9 insertion columns as `JSONEachRow`; and
4. assigns a deterministic `insert_deduplication_token` derived from the
   canonical batch content.

This combines rerun protection through event-ID lookup with safe retry behavior
for an identical submitted batch. The loader does not insert `ingested_at` or
derived fields; ClickHouse supplies those defaults. It is designed for this
single local, single-writer development stack. Concurrent independent writers
could still race between the lookup and insert, so production concurrency needs
additional coordination before any broader deployment.

The loader is statically tested only. A successful local server startup, DDL
application, real load, and post-load row-count verification remain required
runtime evidence once Docker is available.
