# Baseline supporting metrics

## Status and boundary

Day 12 implements transparent baseline metrics over the deterministic mock-data
seed `20261214`. The result is a validated synthetic snapshot rendered by the
local Tremor dashboard; it is not a live ClickHouse query or API response.

These are supporting workflow-context metrics only. They must not be presented
as a developer-productivity score, a flow-state measure, a cognitive-load
diagnosis, or an interruption-attribution result.

## Calculation path

```text
Deterministic mock APIs
  → Day 10 normalization
  → Day 11 quality validation (zero rejected rows)
  → Day 12 Polars baseline calculator
  → tested frontend snapshot fixture and Tremor cards
```

`analytics/baseline_metrics.py` defensively re-runs the quality gate and refuses
to calculate metrics if even one input record would be rejected. The frontend
snapshot in `frontend/src/data/baselineMetrics.json` is checked by Python tests
against the calculated result so its values cannot silently drift from the
synthetic scenario.

## Current validated synthetic snapshot

| Metric | Value | Method | Interpretation boundary |
| --- | ---: | --- | --- |
| Total commits | 2 | Sum `commit_count` from normalized `commit_created` metadata | Repository activity context only. |
| IDE coding hours | 1.75 h | Sum validated `coding_session.duration_seconds` ÷ 3,600 | Time labelled as synthetic IDE coding, not productivity or flow. |
| Pull requests opened | 1 | Count `pull_request_opened` events | Repository context only. |
| Slack activity events | 4 | Count normalized Slack events | Not yet classified or attributed as interruptions. |
| Jira ticket events | 3 | Count normalized Jira events | Task context only, not a throughput score. |
| Validated events | 13 | Count rows after the Day 11 quality gate | Snapshot coverage; zero rows were rejected. |

The static ClickHouse equivalent is in
`analytics/sql/baseline_metrics.sql`. It uses conditional aggregates and JSON
extraction but remains unexecuted until Docker, ClickHouse schema application,
and real loading evidence exist.

## Explicit exclusions

- No 90-minute flow-block detection.
- No interruption attribution or Context-Switching Tax.
- No individual ranking, target, score, or clinical interpretation.
- No real developer telemetry, source code, message content, or keystrokes.
