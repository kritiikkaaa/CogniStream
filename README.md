# CogniStream — Developer Flow-State & Cognitive Load Analytics

CogniStream is a developer-focused analytics platform for identifying engineering friction, uninterrupted coding sessions, interruptions, and context switching. It helps engineering managers improve developer experience and notification policies without treating commits, lines of code, or closed tickets as the primary measure of productivity.

> Flow state and cognitive load in this project are behavioral proxies derived from synthetic activity events. They are not clinical or psychological measurements.

## Current status

**Day 12 — Baseline supporting metrics and Tremor cards (24 December 2026).** The dashboard now renders a tested deterministic synthetic snapshot: total commits, IDE coding hours, pull requests, Slack activity, and validated-event coverage. These are workflow-context metrics only—not a productivity, flow-state, or cognitive-load score. Static ClickHouse SQL is present, but no schema or record has been applied to a live server because Docker's daemon is unavailable locally.

## Planned architecture

```text
Mock developer sources → Python extractors → Airflow daily runs → raw JSON
→ Polars normalization → ClickHouse event tables → SQL/Polars analytics
→ FastAPI aggregation API → React + Tremor.js dashboard
```

The mock sources model GitHub, Slack, VSCode Activity Watch, and Jira events using deterministic, anonymized synthetic data. GitHub emits commit, pull-request, and repository-activity events; Slack emits notification, message metadata, mention, and automated CI/CD-alert events; Activity Watch emits coding-session, idle, and application-switch events; and Jira emits ticket start, transition, and completion events. The Day 6 DAG writes each source as an atomic raw JSON envelope before any normalization. The local container runtime must be started before that scheduled path can execute.

## Planned technology stack

- Python for extraction and processing
- Apache Airflow for scheduled ingestion
- ClickHouse for time-series OLAP storage
- Polars and SQL for data transformation and analytics
- FastAPI for the aggregation API
- React and Tremor.js for the dashboard
- Docker Compose for a reproducible local environment

## Documentation

- [Project requirements](docs/PROJECT_REQUIREMENTS.md)
- [Target architecture](docs/ARCHITECTURE.md)
- [Day-wise roadmap](docs/DEVELOPMENT_ROADMAP.md)
- [Proposed data dictionary](docs/DATA_DICTIONARY.md)
- [Data-quality and loading policy](docs/DATA_QUALITY.md)
- [Baseline-metric methodology](docs/BASELINE_METRICS.md)
- [Daily progress evidence](docs/DAILY_PROGRESS.md)
- [Requirements traceability](docs/REQUIREMENTS_TRACEABILITY.md)

## Python setup and verification

The Day 10 processor pins `polars==1.32.2`, a stable release compatible with the
project host's Python 3.9 runtime. Install the project dependencies, then run
the complete Python suite:

```bash
python3 -m pip install -e ".[dev]"
PYTHONPYCACHEPREFIX=/tmp/cognistream-python-cache python3 -m unittest discover -s tests -v
```

`processing/normalization.py` accepts Day 6 raw JSON envelopes or raw-file
paths and returns an in-memory Polars DataFrame. It performs no database writes,
rejected-record persistence, or analytics calculations.

`processing/data_quality.py` separates valid normalized rows from failures and
can write a privacy-safe rejection manifest. Only its valid output belongs in
`database/clickhouse/load_events.py`; see the [data-quality policy](docs/DATA_QUALITY.md).

## Frontend scaffold

The Day 7 dashboard lives in `frontend/`. It uses pinned React 18, Vite, Tailwind CSS, and Tremor dependencies recorded in `frontend/package.json` and `frontend/package-lock.json`. It deliberately uses fixed, safe fixture counts to validate the page structure; it does not fetch raw records, call an API, or calculate any analytic result.

```bash
cd frontend
npm ci
npm run check
npm test
npm run build
npm run dev
```

The local development server binds to `127.0.0.1:5173`. Baseline supporting metrics are scheduled for Day 12 after ClickHouse storage and validated transformations exist.

## ClickHouse local deployment

The Day 8 ClickHouse service lives in `database/clickhouse/`. It is a single local server for synthetic development data only. The Day 9 physical schema is documented in [the schema design guide](database/clickhouse/SCHEMA.md); normalization and loading are intentionally scheduled for Days 10–11. Copy `.env.example` to ignored `.env`, replace `CLICKHOUSE_PASSWORD=CHANGE_ME`, start Docker Desktop, then follow the checked connection steps in [the ClickHouse deployment guide](database/clickhouse/README.md). The service binds to `127.0.0.1` rather than a public interface.

See `AGENTS.md` before continuing the project in a future session. Do not commit `.env`, private API credentials, assignment letters, personal details, or real developer telemetry.
