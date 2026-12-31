# Finnhub Kafka Medallion Platform

Finnhub streaming ingestion, Kafka, and medallion warehouse pipelines (bronze landing in Postgres, batch export to MinIO, then Snowflake via Airflow).

## Ingestion services

Component-level docs live next to the entrypoints:

| Service | Documentation | Entry script |
| :--- | :--- | :--- |
| Finnhub WebSocket → Kafka (bronze publish) | [Producer README](src/ingestion/producer/README.md) | `src/ingestion/producer/finnhub_producer.py` |
| Kafka → Postgres (bronze landing) | [Consumer README](src/ingestion/consumer/README.md) | `src/ingestion/consumer/postgres_consumer.py` |

```text
Finnhub WS  →  Kafka (finnhub.trades.raw)  →  Postgres (raw_finnhub_trades)
                  finnhub.trades.dlq              pipeline_watermarks → …
```

### Ingestion timing (at a glance)

The **producer** does not poll Finnhub on a timer; Finnhub’s WebSocket **pushes** trades as they happen, and each frame is published to Kafka right away (with up to ~50 ms Kafka `linger.ms` batching). The **consumer** batches Kafka reads into Postgres on row count and time thresholds (`BATCH_SIZE`, `FLUSH_INTERVAL_SEC`). See [producer timing](src/ingestion/producer/README.md#timing--ingestion-latency) and [consumer batching](src/ingestion/consumer/README.md#timing--postgres-batching) for full detail.

## Local stack

Run **all** `docker compose` commands from the **repository root** (where `.env` and `docker/` live). If your shell is in `src/ingestion/producer`, `cd` up first or paths like `--env-file .env` and `-f docker/docker-compose.yml` will not resolve.

```bash
cd /path/to/finnhub-kafka-medallion-platform
```

1. Copy `.env.example` to `.env` and set `FINNHUB_API_KEY` (and Postgres password).
2. Start infrastructure:

   ```bash
   docker compose -f docker/docker-compose.yml --env-file .env up -d
   ```

   To run ingestion **inside** the Compose network (`kafka:9092`, `postgres` — same as repo `.env`), build one shared image (`docker/ingestion.Dockerfile` installs the project via `pip install .` from `pyproject.toml`) and start producer + consumer:

   ```bash
   docker compose -f docker/docker-compose.yml --env-file .env up -d --build finnhub-producer postgres-consumer
   ```

   After code or dependency changes, rebuild with `--build`. Locally you can also `pip install -e .` and run `finnhub-producer` / `finnhub-postgres-consumer` from the repo root.

   `finnhub_airflow_init` is a **one-shot** container: it runs DB migrations and creates the `admin` user, then **exits**. That is expected—check with `docker compose ... ps -a` for `Exited (0)`, not `Up`. Web UI: http://localhost:8081 (login `admin` / `admin`). Ensure `.env` includes `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` (see `.env.example`).

   **MinIO** (S3-compatible staging): API http://localhost:9000, console http://localhost:9001. Log in with `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` from `.env`. `finnhub_minio_init` is also one-shot: it creates bucket `finnhub-staging` and exits 0. Inside Compose, clients use `MINIO_ENDPOINT=http://minio:9000`.

   After changing the Airflow image (`docker/airflow.Dockerfile`), rebuild:

   ```bash
   docker compose -f docker/docker-compose.yml --env-file .env up -d --build airflow-webserver airflow-scheduler
   ```

## Postgres → MinIO export (Airflow)

DAG [`pg_to_minio_finnhub_trades`](airflow/dags/pg_to_minio_finnhub_trades.py) runs every 5 minutes (or trigger it in the UI). It reads new `raw_finnhub_trades` rows using watermark `pg_to_minio_finnhub_trades` and writes Parquet to:

```text
s3://finnhub-staging/staging/finnhub_trades/dt=YYYY-MM-DD/hour=HH/run_id=<run>/part-00000.parquet
```

Defaults: 10,000 rows per file, 100,000 rows per run (`EXPORT_ROWS_PER_FILE`, `EXPORT_MAX_ROWS_PER_RUN`). The watermark advances only after uploads succeed.

```bash
docker compose -f docker/docker-compose.yml --env-file .env exec airflow-scheduler \
  airflow dags unpause pg_to_minio_finnhub_trades
docker compose -f docker/docker-compose.yml --env-file .env exec airflow-scheduler \
  airflow dags trigger pg_to_minio_finnhub_trades
```

3. Install the package (Python 3.11+) and run producer and consumer as described in the READMEs above. On the host, use `KAFKA_BOOTSTRAP_SERVERS=localhost:29092` and `POSTGRES_HOST=localhost` where noted.

## Snowflake warehouse (Terraform)

Terraform sets up Snowflake infrastructure only: `FINNHUB_DW`, medallion schemas, `FINNHUB_XSMALL_WH`, and `FINNHUB_RW_ROLE`. See [`infra/terraform/README.md`](infra/terraform/README.md).

```bash
cd infra/terraform/envs/dev
terraform init
terraform plan
terraform apply
```

## Snowflake objects (Flyway)

Flyway creates `stg_` staging tables, `int_` silver views, `fct_` gold dynamic tables, `sem_` semantic views, the internal stage, and the Parquet file format. Bronze objects are versioned (`V`) migrations. Silver, gold, and semantic are repeatable (`R`) migrations. See [`flyway/README.md`](flyway/README.md). Airflow loads MinIO Parquet into staging; Snowflake refreshes gold.

```bash
cd flyway
flyway -environment=dev info
flyway -environment=dev migrate
```

Snowflake JDBC may log `169.254.169.254` / `metadata.google.internal` timeouts on a laptop. Those probes are harmless if `flyway info` still lists the migrations.

## MinIO → Snowflake medallion (Airflow)

DAG [`minio_to_snowflake_finnhub_trades`](airflow/dags/minio_to_snowflake_finnhub_trades.py) PUTs MinIO Parquet into `@FINNHUB_DW.BRONZE.MINIO_LANDING`, `COPY INTO` a load table, and `MERGE`s `BRONZE.STG_FINNHUB_TRADES` on `EVENT_ID`. It then refreshes `GOLD.FCT_TRADES_DAILY`. Silver and semantic stay Flyway repeatable views. Snowflake primary keys are informational, so the staging MERGE keeps re-runs idempotent.

```bash
docker compose -f docker/docker-compose.yml --env-file .env exec airflow-scheduler \
  airflow dags unpause minio_to_snowflake_finnhub_trades
docker compose -f docker/docker-compose.yml --env-file .env exec airflow-scheduler \
  airflow dags trigger minio_to_snowflake_finnhub_trades
```


## CI/CD

Development happens on a child branch. Open a pull request into `main`. Direct pushes to `main` are blocked.

GitHub Actions runs these workflows:

| Workflow | When | What |
|---|---|---|
| [`CI`](.github/workflows/ci.yml) | pull requests and pushes to `main` | pytest, ruff, Terraform validate, Flyway layout, SQLFluff lint, Snowflake compile |
| [`CD Flyway`](.github/workflows/cd-flyway.yml) | merge to `main` that changes `flyway/` | `flyway migrate` against Snowflake |
| [`CD Drop CI schema`](.github/workflows/cd-drop-ci-schema.yml) | pull request closed | drop `FINNHUB_DW.CI_<pr_name>` |

Pull requests do **not** migrate Snowflake. On a PR, CI builds only the changed Flyway objects and their downstream dependents into `FINNHUB_DW.CI_<pr_name>`. Unchanged upstream objects are read from the live medallion schemas. If a bronze table itself changed, CI copies that live table into the CI schema. The CI objects stay in place so you can query and compare them. `<pr_name>` is the PR branch name, uppercased, with non-alphanumeric characters replaced by `_`. Live `BRONZE` / `SILVER` / `GOLD` / `SEMANTIC` objects stay unchanged. After the PR is merged or closed, GitHub Actions drops the CI schema. The warehouse is updated only after `main` changes.

CI Snowflake compile and CD Flyway need these GitHub Actions secrets:

- `SNOWFLAKE_ORGANIZATION_NAME`
- `SNOWFLAKE_ACCOUNT_NAME`
- `SNOWFLAKE_DATABASE`
- `SNOWFLAKE_WAREHOUSE`
- `SNOWFLAKE_FLYWAY_USER`
- `SNOWFLAKE_FLYWAY_ROLE`
- `SNOWFLAKE_PRIVATE_KEY` (PEM contents of the Flyway RSA private key)

```bash
git checkout -b feature/my-change
# edit, commit, push the branch, open a PR
```

Format Snowflake SQL locally before opening a PR:

```bash
sqlfluff fix flyway/sql
sqlfluff lint flyway/sql
```

Run the same compile check locally after exporting the Flyway Snowflake variables:

```bash
export SNOWFLAKE_CI_SCHEMA="CI_LOCAL_MANUAL"
python .github/scripts/compile_flyway_sql.py
```

To rebuild every object locally, set `SNOWFLAKE_CI_FULL=1`. To simulate one changed file:

```bash
export SNOWFLAKE_CI_CHANGED_FILES="flyway/sql/04_semantic/R__04_semantic_sem_trades_symbol_summary.sql"
```

After a successful PR compile, inspect the objects in Snowflake. Example for branch `ci/keep-schema-until-merge`:

```sql
SHOW SCHEMAS LIKE 'CI_%' IN DATABASE FINNHUB_DW;
SELECT * FROM FINNHUB_DW.CI_CI_KEEP_SCHEMA_UNTIL_MERGE.FCT_TRADES_DAILY;
SELECT TRADE_DATE, SYMBOL, TRADE_COUNT, TOTAL_VOLUME, VWAP
FROM FINNHUB_DW.GOLD.FCT_TRADES_DAILY
MINUS
SELECT TRADE_DATE, SYMBOL, TRADE_COUNT, TOTAL_VOLUME, VWAP
FROM FINNHUB_DW.CI_CI_KEEP_SCHEMA_UNTIL_MERGE.FCT_TRADES_DAILY;
```

## Tests

Kafka **producer–consumer payload contracts** (golden JSON under [`tests/fixtures/`](tests/fixtures/), no broker required) and warehouse path helpers:

```bash
pip install -e ".[dev]"
pytest tests/test_trade_kafka_contract.py tests/test_pg_to_minio_layout.py tests/test_snowflake_load.py tests/test_compile_flyway_sql.py -v
```

Postgres schema and watermark tables are initialized via `docker/postgres/init.sql`.