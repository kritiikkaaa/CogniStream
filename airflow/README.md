# Local Airflow Environment

This directory provides a local Docker Compose environment for the synthetic ingestion DAG. The Day 13 image extends Apache Airflow `3.4.1` with Polars `1.32.2`; the host Python `3.9.6` is not used to run Airflow.

The environment is for local development and demonstration, not production. Airflow's `standalone` command exposes its UI only on `127.0.0.1:8080`; the project is mounted read-only, with separate writable mounts for raw data, rejected-record manifests, and Airflow logs.

## Prerequisites

- Docker Desktop or Docker Engine with at least 4 GB of memory available to Docker.
- Docker Compose v2.14 or later.
- The repository root must remain available at `../` relative to this directory.
- Start ClickHouse and apply `database/clickhouse/schema.sql` using the [schema instructions](../database/clickhouse/SCHEMA.md); the current DDL and baseline SQL use the `cognistream` database.
- Copy the root `.env.example` to ignored `.env`, set a non-placeholder password, and use `--env-file .env` with both Compose projects. Keep credentials out of logs and Git.

## Validate and start

From the repository root:

```bash
docker compose --env-file .env -f airflow/docker-compose.yaml config --quiet
docker compose --env-file .env -f airflow/docker-compose.yaml up --build
```

After the container is healthy, open `http://127.0.0.1:8080`, inspect `daily_developer_event_ingestion`, and trigger it manually for a local demonstration. Airflow prints the standalone credentials to its container logs; do not add them to `.env.example`, source code, fixtures, or Git.

The DAG runs four parallel source tasks (`github`, `slack`, `vscode_activitywatch`, and `jira`), a raw-output manifest barrier, normalization/quality/loading, and then a baseline query-timing task. Extraction and loading have retries, exponential backoff, a ten-minute timeout, and task logs. The processing summary reports counts; the timing task reports elapsed client wall time and row count, not the aggregate result values. A single timing is not a performance benchmark.

Raw files are written atomically under ignored `data/raw/<safe-run-id>/`; rejected rows produce a redacted manifest under ignored `data/rejected/<safe-run-id>/`. XCom contains file paths and small summaries rather than raw event payloads. Loader retries look up event IDs and use deterministic batch tokens; this is designed for a single local writer and is not a concurrency guarantee.

Airflow uses `COGNISTREAM_CLICKHOUSE_HOST=host.docker.internal` to reach the host-published ClickHouse HTTP port. The ClickHouse Compose project publishes that port only on host loopback. Docker Desktop forwarding and write permissions on mounted paths must be verified in the actual environment; on Linux, host-gateway access to a loopback-only published port may not work. Do not expose ClickHouse publicly to bypass this limitation.

After triggering the DAG, inspect each task's actual logs and the ClickHouse row count. To assess retry behavior, rerun the processing task for the same raw run and confirm the submitted count does not increase. Record actual timings and counts, Docker version, and any errors; no such live results are available yet.

To stop the development environment:

```bash
docker compose --env-file .env -f airflow/docker-compose.yaml down
```

For the official local-development and Docker guidance, see the Apache Airflow documentation:

- <https://airflow.apache.org/docs/apache-airflow/3.4.1/howto/docker-compose/>
- <https://airflow.apache.org/docs/apache-airflow/3.4.1/installation/prerequisites.html>
