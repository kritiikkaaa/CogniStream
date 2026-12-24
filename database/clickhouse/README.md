# Local ClickHouse deployment

This Day 8 configuration deploys a **single local ClickHouse server** for the CogniStream synthetic-data project. It deliberately creates no tables, schemas, users beyond the one configured account, transformations, or analytical queries. Day 9 supplies the un-applied normalized-event DDL and its storage decisions in [SCHEMA.md](SCHEMA.md). Day 11 supplies quality validation and an idempotent loader, but neither has run against a live server. Use the schema/application instructions only after Docker is available.

## Safety and persistence

- The server image is pinned to `clickhouse/clickhouse-server:25.8.33.6`, an LTS patch release selected for reproducibility.
- HTTP (`8123`) and native (`9000`) ports bind only to `127.0.0.1`; do not expose this development configuration publicly.
- Credentials come from `.env`; the committed `.env.example` contains only the `CHANGE_ME` placeholder.
- Docker named volumes retain the database and server logs. Stopping the service does not delete them.

## Start and verify

1. Start Docker Desktop and wait until `docker info` displays a **Server** section.
2. From the repository root, copy the environment template and replace `CLICKHOUSE_PASSWORD=CHANGE_ME` with a local, non-placeholder password:

   ```bash
   cp .env.example .env
   ```

3. Start the local service and wait for its health check:

   ```bash
   docker compose --env-file .env -f database/clickhouse/docker-compose.yaml up -d
   docker compose --env-file .env -f database/clickhouse/docker-compose.yaml ps
   ```

4. Verify directly inside the container:

   ```bash
   docker compose --env-file .env -f database/clickhouse/docker-compose.yaml exec clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "SELECT version(), currentDatabase(), 1 FORMAT TabSeparated"'
   ```

5. Verify the loopback HTTP connection with the project checker. It does not print the password:

   ```bash
   set -a
   . ./.env
   set +a
   python3 -m database.clickhouse.verify_connection
   ```

The expected successful result includes a ClickHouse version, the `cognistream` database, and `1` as the final field. Record actual output in the daily progress log; never invent a version or connection result.

## Day 11 loading boundary

After the schema is applied, Day 13 orchestration calls
`processing.data_quality.validate_normalized_events()` followed by
`database.clickhouse.load_events.load_validated_events()` with only the valid
DataFrame. The loader uses `JSONEachRow`, looks up existing event IDs first, and
sets a deterministic `insert_deduplication_token` for each submitted batch.
Rejected rows go only to an ignored, redacted manifest under `data/rejected/`.
The Airflow setup and runtime checks are described in [its guide](../../airflow/README.md). No live insert or row-count result has been verified until the local service is actually running.

## Stop the service

```bash
docker compose --env-file .env -f database/clickhouse/docker-compose.yaml down
```

This retains named volumes. Do not use `down -v` unless intentionally deleting all local ClickHouse data.
