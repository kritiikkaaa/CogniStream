# Development Roadmap

## Scheduling principle

Only the current day’s tasks may be implemented. Status reflects the repository state after Day 2 foundation work; future items remain planned. Dates use the internship’s Asia/Kolkata schedule.

| Day | Date | Planned objective | Status |
| --- | --- | --- | --- |
| 1 | 13 Dec 2026 | Initialize repository and README. | Verified: portal-confirmed; remote history has a 13 Dec README update. |
| 2 | 14 Dec 2026 | Analyze requirements, audit repository, design architecture and event contract, establish foundation and documentation. | Complete — documentation, configuration, contract validation, and available checks verified. |
| 3 | 15 Dec 2026 | Implement mock GitHub API, extraction module, fixtures, and tests. | Complete — deterministic mock API, in-memory extractor, fixture, and 13 dedicated tests verified. |
| 4 | 16 Dec 2026 | Implement mock Slack extraction, notification and CI/CD-alert scenarios, and tests. | Complete — deterministic mock API, in-memory extractor, fixture, and 12 dedicated tests verified. |
| 5 | 17 Dec 2026 | Implement mock VSCode Activity Watch and Jira extraction, fixtures, and tests. | Complete — deterministic mock APIs, in-memory extractors, fixtures, and 24 dedicated tests verified. |
| 6 | 18 Dec 2026 | Configure local Airflow; implement daily ingestion DAG, retries, dependencies, logs, and raw JSON output. | Configuration and code complete — 65 tests and Compose rendering verified; Airflow runtime blocked because Docker daemon is unavailable. |
| 7 | 19 Dec 2026 | Initialize React and Tremor.js; scaffold dashboard, validate Week 1, and prepare Week 1 write-up. | Complete — Vite React/Tailwind/Tremor synthetic-preview shell, 5 frontend tests, production build, local-server check, Week 1 validation, and evidence-based write-up verified. |
| 8 | 20 Dec 2026 | Deploy ClickHouse and verify connectivity. | Deployment configuration and static verification complete — pinned Compose service, health check, safe connection verifier, 7 deployment tests, and Compose rendering verified. Runtime startup/connectivity blocked because Docker daemon is unavailable. |
| 9 | 21 Dec 2026 | Design unified event schema, timestamp policy, partitions, and ordering. | Complete — static-tested `MergeTree` DDL maps the unified contract to UTC millisecond storage, monthly partitions, and developer-timeline ordering. Runtime table application remains blocked by unavailable Docker daemon. |
| 10 | 22 Dec 2026 | Implement Polars cleanup, normalization, deduplication, and timestamp conversion. | Complete — tested in-memory Polars raw-envelope normalizer whitelists safe metadata, converts timestamps to UTC milliseconds, and deterministically deduplicates event IDs; rejected-record handling and loading remain Day 11 work. |
| 11 | 23 Dec 2026 | Implement data-quality validation, rejected records, and idempotent ClickHouse loading. | Complete — 8 quality/rejection and 5 static loader tests validate redacted rejection evidence, safe request construction, existing-ID skips, deterministic retry tokens, and batching. Live schema/load evidence remains blocked by Docker. |
| 12 | 24 Dec 2026 | Implement baseline analytics and Tremor.js cards using validated mock data. | Complete — Polars metrics, static ClickHouse SQL, a Python-verified frontend snapshot, and five Tremor supporting-metric cards implemented. Live query/API integration remains future work. |
| 13 | 25 Dec 2026 | Integrate transformation/loading with Airflow; test query performance and ingestion reliability. | Integration and simulated reliability/timing tests implemented; real DAG execution, loading and query performance blocked by Docker daemon. |
| 14 | 26 Dec 2026 | Complete mid-review testing/evidence, Week 2 write-up, and Week 1–2 verification. | Local checks and write-up prepared on 24 Dec at user's request; live DAG, ClickHouse, performance and portal evidence remain blocked/unverified. |
| 15 | 27 Dec 2026 | Define flow metrics, session boundaries, categories, idle thresholds, and switching rules. | Methodology and acceptance scenarios documented on 28 Dec; implementation and scenario execution remain Day 16. |
| 16 | 28 Dec 2026 | Implement Polars sessionization and 90-minute uninterrupted flow-block detection. | Planned |
| 17 | 29 Dec 2026 | Implement advanced ClickHouse SQL for developer/team analytics. | Planned |
| 18 | 30 Dec 2026 | Implement interruption attribution and context-switch analysis. | Planned |
| 19 | 31 Dec 2026 | Implement, document, and edge-case test Context-Switching Tax. | Planned |
| 20 | 1 Jan 2027 | Build friction charts, activity timelines, interruption breakdowns, and filters. | Planned |
| 21 | 2 Jan 2027 | Validate advanced analytics/visualizations and prepare Week 3 write-up. | Planned |
| 22 | 3 Jan 2027 | Initialize FastAPI backend and configuration. | Planned |
| 23 | 4 Jan 2027 | Implement ClickHouse connectivity and aggregated analytics endpoints. | Planned |
| 24 | 5 Jan 2027 | Implement validation, secure configuration, access controls, CORS, and API errors. | Planned |
| 25 | 6 Jan 2027 | Connect React/Tremor to API with loading, empty, and error states. | Planned |
| 26 | 7 Jan 2027 | Refine responsiveness, optimize queries, and measure API performance. | Planned |
| 27 | 8 Jan 2027 | Conduct integration, end-to-end, and analytical evaluation tests. | Planned |
| 28 | 9 Jan 2027 | Resolve defects, complete Week 4 integration, and prepare Week 4 write-up. | Planned |
| 29 | 10 Jan 2027 | Complete technical docs, diagrams, setup instructions, and dictionaries. | Planned |
| 30 | 11 Jan 2027 | Prepare final report, findings, evaluation results, and limitations. | Planned |
| 31 | 12 Jan 2027 | Create the final professional presentation. | Planned |
| 32 | 13 Jan 2027 | Prepare demonstration, verify reproducibility, and complete final QA. | Planned |
| 33 | 14 Jan 2027 | Verify submission requirements and resolve remaining blockers. | Planned |

## Weekly checkpoints

- **Week 1 (13–19 Dec):** GitHub, Slack, and IDE mock ingestion; Airflow setup; React/Tremor scaffold; Week 1 write-up.
- **Week 2 (20–26 Dec):** ClickHouse, unified schema, Polars, data quality, loading, base cards, mid-review evidence, Week 2 write-up.
- **Week 3 (27 Dec–2 Jan):** documented flow analytics, context-switch logic/tax, charts, validation, Week 3 write-up.
- **Week 4 (3–9 Jan):** FastAPI, frontend API integration, security/performance/e2e testing, Week 4 write-up.
