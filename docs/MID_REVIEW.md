# Mid-review evidence — Weeks 1 and 2

**Review scope:** planned internship weeks 13–19 and 20–26 December 2026.

**Actual check date:** 24 December 2026, Asia/Kolkata. The user requested the
Day 14 review scheduled for 26 December; this is an early review of the work
available on the actual date, not a claim of work performed on 26 December.

## Requirements and evidence

| Requirement | Evidence available on the actual check date | Status |
| --- | --- | --- |
| Synthetic GitHub, Slack, IDE extraction; Jira additional source | Four mock APIs and extractors; deterministic seed, fixture and privacy tests included in the Python suite. | Implemented and locally tested. |
| Daily Airflow extraction and raw JSON | DAG and raw writer; static DAG and temporary-file tests; Compose configuration renders. | Code tested without Airflow runtime. A successful DAG parse/run and actual task logs are missing. |
| React/Tremor scaffold and base cards | Eight frontend unit/render tests, TypeScript check, production build. Cards use a labelled synthetic snapshot. | Locally tested; no backend or live database integration. |
| ClickHouse deployment and unified time-series schema | Pinned Compose configuration and static DDL tests; schema uses UTC millisecond timestamps, monthly partitions and timeline-oriented ordering. | Configuration and DDL tests pass. Service startup, actual schema application and time-series query performance are not verified. |
| Polars cleaning, normalization and data quality | Normalization, UTC conversion, deduplication, quality and redacted-rejection unit tests. | In-memory behavior locally tested; malformed envelopes may fail before the rejection-manifest boundary. |
| Idempotent loading and Airflow integration | Mocked HTTP-loader tests and simulated repeat-run tests: 13 synthetic events submitted in the simulation's first run; 13 already present and zero submitted on the second. | Implemented for a single local writer; real server loads, retries and concurrency behavior remain unverified. |
| SQL and query performance | Static baseline SQL and query-timing client tested with mocked HTTP and clock. | No live SQL result or measured query latency. A mocked duration is not a benchmark. |
| Weekly write-ups | `docs/weekly/WEEK_1_WRITEUP.md` and `docs/weekly/WEEK_2_WRITEUP.md` exist in the repository. | Prepared as documents; portal submission of either has not been verified. |
| Ten qualifying commit days | Local `main` history has commits dated on 12 distinct author-date days, 13–24 December, in the recorded `+05:30` timestamps. | Portal qualification, character thresholds, timezone interpretation and current count are unverified. The supplied screenshot only showed 1/10 at its earlier capture. Do not infer eligibility from Git dates alone. |

## Checks run on 24 December

- `python3 -m unittest discover -s tests -q`: **111 tests passed**.
- In `frontend/`, `npm run check`, `npm test` (**8 tests passed**) and
  `npm run build` passed. Vite reported a **997.44 kB** minified JS chunk and a
  warning for chunks above 500 kB; optimization remains scheduled for Day 26.
- Both Compose files passed `docker compose --env-file .env.example -f ... config --quiet`.
  This checks rendered configuration only and uses a placeholder password.
- `python3 -m pip check`: no broken requirements; pip warned its cache was not
  writable. Python `compileall` passed.
- `docker info`: failed because the Docker daemon socket was unavailable;
  `.env` was absent. No local Airflow or ClickHouse command was found on PATH.
- No tracked PDF, `.env`, raw/rejected-data file or `node_modules` path was
  found by the reviewed path check. Ignore rules covered representative paths.

## Remaining actions for a real demonstration

1. Start Docker Desktop and confirm `docker info` reports a server. Create an
   ignored `.env` with a non-placeholder local password as described in the
   [ClickHouse guide](../database/clickhouse/README.md).
2. Start ClickHouse, verify its health and connection, apply the schema and
   inspect it using the [schema guide](../database/clickhouse/SCHEMA.md).
3. Build and start Airflow using the [Airflow guide](../airflow/README.md).
   Confirm the DAG parses, run it and retain actual task outcomes, logs and
   record counts. Verify the Docker Desktop networking and mount permissions.
4. Rerun the processing task for the same raw run, inspect actual stored counts
   and submitted/existing counts, and record the actual baseline-query timing.
   A single timing alone is not a performance benchmark.
5. Check the internship portal for the actual count of qualifying days and
   submit both weekly write-ups if required. Do not alter commit timestamps or
   claim completion until the portal confirms it.

The original confidential PDF paths were unavailable on this check date. The
review used the prior extracted [project requirements](PROJECT_REQUIREMENTS.md)
and the earlier dashboard screenshot; it did not reread the PDFs. Flow state
and cognitive load remain behavioral proxies, and the 40% example is not a
measured result.
