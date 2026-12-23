# Target Architecture

## Status

This is the **target design**, not a claim that the platform is operational. On Day 12, the repository includes deterministic mock sources, in-memory extractors, a daily Airflow DAG, raw-event persistence code, Polars normalization and quality validation, privacy-safe rejected-record manifests, a Polars baseline-metric calculation, static ClickHouse baseline SQL, a Vite React/Tremor dashboard with tested synthetic baseline cards, a pinned ClickHouse Docker Compose configuration, and a static-tested physical unified-event DDL with an idempotent HTTP loading client. The dashboard is not connected to an API and makes no productivity, clinical, flow-state, or cognitive-load claim. Docker Compose configuration renders successfully, but the local Docker daemon is unavailable, so neither Airflow nor ClickHouse container runtime evidence is available. FastAPI and advanced analytical work remain scheduled for later days.

## Data flow

```mermaid
flowchart LR
    GH[Mock GitHub events]
    SL[Mock Slack events]
    IDE[Mock VSCode Activity Watch events]
    JIRA[Mock Jira events]

    GH --> EX[Python source extractors]
    SL --> EX
    IDE --> EX
    JIRA --> EX

    EX --> AF[Apache Airflow daily ingestion DAG]
    AF --> RAW[Immutable raw JSON storage]
    RAW --> PL[Polars cleaning and normalization]
    PL --> CH[(ClickHouse unified event tables)]
    CH --> AN[SQL and Polars analytical layer]
    AN --> API[FastAPI aggregated analytics API]
    API --> UI[React + Tremor.js dashboard]

    AF -. task logs and retries .-> OBS[Pipeline logs and execution evidence]
    PL -. validation failures .-> REJ[Rejected-record output]
```

## Component responsibilities

| Component | Responsibility | Scheduled implementation |
| --- | --- | --- |
| Mock APIs | Generate reproducible, anonymized source-shaped events and realistic interruption scenarios. GitHub, Slack, VSCode Activity Watch, and Jira mock-source coverage is implemented. | Days 3–5 complete |
| Python extractors | Read mock provider payloads safely. All four source extractors validate in-memory raw event shape and privacy constraints; raw JSON output is deferred. | Days 3–5 complete; raw output: Day 6 |
| Apache Airflow | Orchestrate daily extraction with parallel source tasks, retries, task logs, and a final raw-output manifest task. | Day 6 configuration and static validation complete; container runtime blocked; Day 13 integration planned |
| Raw JSON storage | Atomically retain source-faithful, synthetic payload envelopes separately for replay and debugging. | Day 6 writer/unit tests complete; Airflow-run output blocked pending Docker daemon |
| Polars | Day 10 reads raw envelopes in memory, whitelists safe source details, validates the unified contract, cleans records, converts timestamps to UTC milliseconds, and deterministically deduplicates event IDs. Day 11 quality-checks the normalized DataFrame and creates redacted rejection manifests when needed. | Day 10–11 transformation/quality complete; Day 16 sessionization planned |
| ClickHouse | Day 8 provides a pinned local Docker Compose deployment, loopback-only ports, named volumes, password-required configured user, health check, and a safe HTTP connection verifier. Day 9 adds the unified `MergeTree` event DDL. Day 11 adds an HTTP `JSONEachRow` loader that omits existing event IDs and uses deterministic insert tokens. | Configuration: Day 8; DDL/static schema tests: Day 9; static loader tests: Day 11; runtime loading/query work pending Docker |
| SQL analytics | Day 12 provides a static, unexecuted ClickHouse baseline aggregate query. It reports only commits, IDE coding hours, pull requests, Slack activity, Jira activity, and validated event count. | Baseline SQL: Day 12 complete; runtime execution and advanced analytics: Days 13 and 17–19 |
| FastAPI | Provide authenticated/configured, aggregated, validated, error-safe data endpoints without exposing raw private data. | Days 22–24 |
| React + Tremor.js | Day 7 provides a tested Vite/React/Tailwind/Tremor shell. Day 12 adds five cards and a source-coverage chart from a tested, deterministic validated-synthetic snapshot, plus visible advanced-analytics boundaries. It will later present live metrics, timelines, breakdowns, filters, and API states. | Scaffold: Day 7; static baseline cards: Day 12 complete; advanced UI/API work: Days 20–26 |

## Event boundaries

1. A source adapter emits a raw, source-specific synthetic payload. Days 3–5 implement this boundary for GitHub, Slack, VSCode Activity Watch, and Jira.
2. The Day 6 raw writer stores each source independently with source, extraction time, and sanitized run identifier. Its temporary-directory tests pass; container-run output awaits Docker runtime availability.
3. The Day 10 transformer maps privacy-safe source fields to the unified event contract, canonicalizes safe metadata, uses Polars to convert source times to UTC milliseconds, and retains the first occurrence of each event ID. It returns an in-memory DataFrame only.
4. The Day 11 quality boundary withholds invalid rows, writes only redacted reason/index/source evidence when requested, and supplies valid rows to the loader. It does not modify raw data.
5. Day 9 maps valid normalized events to a `MergeTree` DDL. Day 11's loader checks existing event IDs and assigns a stable token to every insert batch because the DDL itself is not a uniqueness guarantee.
6. The analytical layer returns aggregates and documented proxies, never raw source content, to FastAPI and the dashboard. Day 12 provides only a local deterministic baseline snapshot; its static SQL has not run and its cards are not API-backed. Advanced behavioral-proxy analytics remain future work.

## Data and privacy design

- All initial data is synthetic; source identifiers use stable aliases such as `dev_001` and `team_alpha`.
- Raw payloads are separate from normalized records. They are not copied into the normalized contract.
- `metadata` is limited to safe, source-specific attributes. It must not contain source code, private message text, keystrokes, credentials, or direct personal identifiers.
- Timestamps are exchanged as offset-aware ISO 8601 strings and normalized to UTC (`Z`). The Week 2 physical database mapping will use an explicit UTC time type.
- Event identifiers will be deterministic and used later for deduplication/idempotent loading.
- Secrets are injected through environment variables. `.env.example` contains placeholders only.

## Local-environment direction

Docker Compose is the intended reproducibility boundary once Airflow, ClickHouse, backend, and frontend services are introduced. Day 8 adds `database/clickhouse/docker-compose.yaml`, which pins `clickhouse/clickhouse-server:25.8.33.6`, binds its HTTP/native interfaces only to loopback, retains database/log volumes by name, and requires a non-placeholder password from ignored `.env`. Day 9 adds `database/clickhouse/schema.sql`, but its runtime application and connection check remain pending until the local Docker daemon is running. The Day 7 frontend is currently a standalone Vite development/build project and is not containerized; full-stack container composition is scheduled later.
