# Finnhub Kafka Medallion Platform

This project streams US stock trades from Finnhub into a local medallion warehouse. Kafka and Postgres land the raw events. Airflow exports Parquet to MinIO and loads Snowflake. Terraform creates the Snowflake infrastructure. Flyway creates the warehouse objects. GitHub Actions validates pull requests and migrates Snowflake after merge.

Use this README to reproduce the full pipeline from a clean machine. Deeper notes live next to each component.

## Architecture

```text
Finnhub WebSocket
        │
        ▼
Kafka  finnhub.trades.raw          invalid frames → finnhub.trades.dlq
        │
        ▼
Postgres  raw_finnhub_trades       bronze landing
        │
        ▼
MinIO  staging/finnhub_trades/...  Parquet batches
        │
        ▼
Snowflake
  BRONZE.STG_FINNHUB_TRADES
  SILVER.INT_FINNHUB_TRADES
  GOLD.FCT_TRADES_DAILY            dynamic table
  SEMANTIC.SEM_TRADES_DAILY
  SEMANTIC.SEM_TRADES_SYMBOL_SUMMARY
```

| Layer | Owner | What it creates |
|---|---|---|
| Local runtime | Docker Compose | Kafka, Postgres, MinIO, Airflow, producer, consumer |
| Snowflake infrastructure | Terraform | `FINNHUB_DW`, schemas, `FINNHUB_XSMALL_WH`, `FINNHUB_RW_ROLE`, `FINNHUB_FLYWAY_ROLE` |
| Snowflake objects | Flyway | file format, stage, `stg_` / `int_` / `fct_` / `sem_` objects |
| Data movement | Airflow | Postgres → MinIO → Snowflake staging, then gold refresh |
| Validation and migrate | GitHub Actions | PR checks, Flyway CD, CI schema cleanup |

Bronze Flyway files are versioned (`V`). Silver, gold, and semantic files are repeatable (`R`). Airflow writes only to staging. Downstream objects read from staging.

## Prerequisites

Install these before the first run:

| Tool | Why |
|---|---|
| Docker Desktop | Local Kafka, Postgres, MinIO, Airflow |
| Python 3.11–3.13 | Package install and tests. This repo pins 3.12.9 in `.python-version` |
| Terraform 1.9+ | Snowflake infrastructure |
| Flyway CLI | Snowflake object migrations |
| Snowflake account | Warehouse |
| Finnhub API key | WebSocket trades. Free tier allows one active socket per key |
| OpenSSL | RSA key pair for Snowflake JWT |

You also need a Snowsight login that can act as `ACCOUNTADMIN` for the first Terraform apply. Flyway and GitHub Actions use `FINNHUB_FLYWAY_ROLE` after that apply.

## 1. Clone and create a Python environment

```bash
git clone https://github.com/canon14/finnhub-kafka-medallion-platform.git
cd finnhub-kafka-medallion-platform

python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Run every later command from the repository root unless a step says otherwise.

## 2. Create a Snowflake RSA key pair

Snowflake login for Terraform, Flyway, and Airflow uses key-pair JWT. Keep the private key outside the repo.

```bash
mkdir -p "$HOME/.snowflake/finnhub-dev"
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out "$HOME/.snowflake/finnhub-dev/rsa_key.p8" -nocrypt
openssl rsa -in "$HOME/.snowflake/finnhub-dev/rsa_key.p8" -pubout -out "$HOME/.snowflake/finnhub-dev/rsa_key.pub"
```

Copy the public key body for the Snowflake user:

```bash
grep -v 'BEGIN\|END' "$HOME/.snowflake/finnhub-dev/rsa_key.pub" | tr -d '\n'
```

## 3. Bootstrap the Snowflake service user

In Snowsight, as `ACCOUNTADMIN`:

```sql
SELECT CURRENT_ORGANIZATION_NAME(), CURRENT_ACCOUNT_NAME(), CURRENT_ACCOUNT();

CREATE USER IF NOT EXISTS TERRAFORM_SVC
  TYPE = SERVICE
  COMMENT = 'Terraform provisioning (dev)';

GRANT ROLE ACCOUNTADMIN TO USER TERRAFORM_SVC;

ALTER USER TERRAFORM_SVC SET RSA_PUBLIC_KEY='paste_public_key_here';
```

Save the organization name and account name. Terraform and Flyway need those two values. The older account locator alone is not enough.

## 4. Configure `.env`

```bash
cp .env.example .env
```

Edit `.env`:

1. Set `FINNHUB_API_KEY`.
2. Change `POSTGRES_PASSWORD` and `MINIO_ROOT_PASSWORD` from the example values.
3. Update `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` so the password matches `POSTGRES_PASSWORD`.
4. Set Snowflake values:
   - `SNOWFLAKE_ORGANIZATION_NAME`
   - `SNOWFLAKE_ACCOUNT_NAME`
   - `SNOWFLAKE_ACCOUNT` as `org-account`
   - `SNOWFLAKE_PRIVATE_KEY_HOST_FILE` to the absolute path of `rsa_key.p8`

`.env` is gitignored. Do not commit it.

Inside Docker, Kafka is `kafka:9092` and Postgres is `postgres`. On the host, use `localhost:29092` and `localhost`.

## 5. Start the local stack

```bash
docker compose -f docker/docker-compose.yml --env-file .env up -d --build
```

This starts Kafka, Postgres, Adminer, MinIO, Airflow, the Finnhub producer, and the Postgres consumer.

Check status:

```bash
docker compose -f docker/docker-compose.yml --env-file .env ps -a
```

Expected one-shot containers:

- `finnhub_minio_init` creates bucket `finnhub-staging` and exits 0
- `finnhub_airflow_init` migrates the Airflow metadata DB, creates user `admin`, and exits 0

Those two containers should show `Exited (0)`, not `Up`.

Local UIs:

| Service | URL | Login |
|---|---|---|
| Airflow | http://localhost:8081 | `admin` / `admin` |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Adminer | http://localhost:8080 | Postgres credentials from `.env` |

If you change ingestion or Airflow code, rebuild:

```bash
docker compose -f docker/docker-compose.yml --env-file .env up -d --build
```

To run the producer and consumer on the host instead of in Compose:

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:29092 finnhub-producer
KAFKA_BOOTSTRAP_SERVERS=localhost:29092 POSTGRES_HOST=localhost finnhub-postgres-consumer
```

Finnhub trade volume is highest during US market hours. Outside those hours the producer can sit connected with few or no ticks.

## 6. Confirm bronze landing in Postgres

Wait until the producer and consumer have been running, then:

```bash
docker compose -f docker/docker-compose.yml --env-file .env exec postgres \
  psql -U finnhub_user -d finnhub_stream -c "SELECT COUNT(*) FROM raw_finnhub_trades;"
```

You should see a growing row count after trades arrive. Component details:

- [Producer README](src/ingestion/producer/README.md)
- [Consumer README](src/ingestion/consumer/README.md)

Postgres tables come from [`docker/postgres/init.sql`](docker/postgres/init.sql). That script runs only on first volume creation. To rerun it, recreate the volume with `docker compose ... down -v`.

## 7. Create Snowflake infrastructure with Terraform

Export JWT credentials. Unset password variables so the provider does not see both password and private key.

```bash
export SNOWFLAKE_ORGANIZATION_NAME="YOUR_ORG"
export SNOWFLAKE_ACCOUNT_NAME="YOUR_ACCOUNT"
export SNOWFLAKE_USER="TERRAFORM_SVC"
export SNOWFLAKE_ROLE="ACCOUNTADMIN"
export SNOWFLAKE_AUTHENTICATOR="SNOWFLAKE_JWT"
export SNOWFLAKE_PRIVATE_KEY="$(cat "$HOME/.snowflake/finnhub-dev/rsa_key.p8")"
unset SNOWFLAKE_PASSWORD SNOWFLAKE_PROFILE
```

Apply:

```bash
cd infra/terraform/envs/dev
cp terraform.tfvars.example terraform.tfvars
# optional: add your Snowsight username to grant_app_role_to_users
terraform init
terraform plan
terraform apply
cd ../../..
```

Terraform creates infrastructure only:

- database `FINNHUB_DW`
- schemas `BRONZE`, `SILVER`, `GOLD`, `SEMANTIC`
- warehouse `FINNHUB_XSMALL_WH`
- role `FINNHUB_RW_ROLE`
- role `FINNHUB_FLYWAY_ROLE`

It does not create tables or views. Full notes: [`infra/terraform/README.md`](infra/terraform/README.md).

## 8. Create Snowflake objects with Flyway

Flyway must run from `flyway/` with `-environment=dev`. Export a different set of variables than Terraform:

```bash
export SNOWFLAKE_ORGANIZATION_NAME="YOUR_ORG"
export SNOWFLAKE_ACCOUNT_NAME="YOUR_ACCOUNT"
export SNOWFLAKE_DATABASE="FINNHUB_DW"
export SNOWFLAKE_WAREHOUSE="FINNHUB_XSMALL_WH"
export SNOWFLAKE_FLYWAY_USER="TERRAFORM_SVC"
export SNOWFLAKE_FLYWAY_ROLE="FINNHUB_FLYWAY_ROLE"
export SNOWFLAKE_PRIVATE_KEY_FILE="$HOME/.snowflake/finnhub-dev/rsa_key.p8"

cd flyway
flyway -environment=dev info
flyway -environment=dev migrate
flyway -environment=dev validate
cd ..
```

After migrate, Snowflake should contain:

| Layer | Object |
|---|---|
| Bronze | `BRONZE.FINNHUB_PARQUET` |
| Bronze | `BRONZE.MINIO_LANDING` |
| Bronze | `BRONZE.STG_FINNHUB_TRADES` |
| Silver | `SILVER.INT_FINNHUB_TRADES` |
| Gold | `GOLD.FCT_TRADES_DAILY` |
| Semantic | `SEMANTIC.SEM_TRADES_DAILY` |
| Semantic | `SEMANTIC.SEM_TRADES_SYMBOL_SUMMARY` |

Snowflake JDBC may log `169.254.169.254` / `metadata.google.internal` timeouts on a laptop. Those probes are harmless if `flyway info` still lists the migrations.

Object layout and later `ALTER` / `R` edits: [`flyway/README.md`](flyway/README.md).

## 9. Run the Airflow DAGs

Both DAGs are scheduled every 5 minutes and start paused until you unpause them.

Postgres → MinIO:

```bash
docker compose -f docker/docker-compose.yml --env-file .env exec airflow-scheduler \
  airflow dags unpause pg_to_minio_finnhub_trades
docker compose -f docker/docker-compose.yml --env-file .env exec airflow-scheduler \
  airflow dags trigger pg_to_minio_finnhub_trades
```

That DAG reads new `raw_finnhub_trades` rows from watermark `pg_to_minio_finnhub_trades` and writes:

```text
s3://finnhub-staging/staging/finnhub_trades/dt=YYYY-MM-DD/hour=HH/run_id=<run>/part-00000.parquet
```

MinIO → Snowflake:

```bash
docker compose -f docker/docker-compose.yml --env-file .env exec airflow-scheduler \
  airflow dags unpause minio_to_snowflake_finnhub_trades
docker compose -f docker/docker-compose.yml --env-file .env exec airflow-scheduler \
  airflow dags trigger minio_to_snowflake_finnhub_trades
```

That DAG PUTs Parquet to `@FINNHUB_DW.BRONZE.MINIO_LANDING`, `COPY INTO` a load table, and `MERGE`s `BRONZE.STG_FINNHUB_TRADES` on `EVENT_ID`. It then refreshes `GOLD.FCT_TRADES_DAILY`. Silver and semantic objects are views, so they show the new gold rows without a separate rebuild.

Confirm the DAG runs succeeded in the Airflow UI before querying Snowflake.

## 10. Verify the warehouse

In Snowsight:

```sql
SELECT COUNT(*) FROM FINNHUB_DW.BRONZE.STG_FINNHUB_TRADES;
SELECT COUNT(*) FROM FINNHUB_DW.SILVER.INT_FINNHUB_TRADES;
SELECT COUNT(*) FROM FINNHUB_DW.GOLD.FCT_TRADES_DAILY;
SELECT * FROM FINNHUB_DW.SEMANTIC.SEM_TRADES_DAILY ORDER BY TRADE_DATE, SYMBOL;
SELECT * FROM FINNHUB_DW.SEMANTIC.SEM_TRADES_SYMBOL_SUMMARY ORDER BY SYMBOL;
```

Staging and silver counts should match. Gold and semantic daily counts are one row per trade date and symbol. The symbol summary is one row per symbol.

## Tests

These tests do not need Kafka, Postgres, MinIO, or Snowflake:

```bash
pip install -e ".[dev]"
ruff check src airflow/dags tests .github/scripts
pytest tests/test_trade_kafka_contract.py \
       tests/test_pg_to_minio_layout.py \
       tests/test_snowflake_load.py \
       tests/test_compile_flyway_sql.py -v
python .github/scripts/check_flyway_layout.py
sqlfluff lint flyway/sql
```

Golden Kafka payloads live under [`tests/fixtures/`](tests/fixtures/).

## CI/CD

Development happens on a child branch. Open a pull request into `main`. Direct pushes to `main` are blocked.

| Workflow | When | What |
|---|---|---|
| [`CI`](.github/workflows/ci.yml) | pull requests and pushes to `main` | pytest, ruff, Terraform validate, Flyway layout, SQLFluff lint, Snowflake compile |
| [`CD Flyway`](.github/workflows/cd-flyway.yml) | merge to `main` that changes `flyway/` | `flyway migrate` against Snowflake |
| [`CD Drop CI schema`](.github/workflows/cd-drop-ci-schema.yml) | pull request closed | drop `FINNHUB_DW.CI_<pr_name>` |

Pull requests do not migrate Snowflake. CI builds the changed Flyway objects into `FINNHUB_DW.CI_<pr_name>` so they can be queried before merge. After merge, Flyway CD updates the live warehouse.

Full pipeline notes, secrets, inspection SQL, and failure modes: [`.github/CICD.md`](.github/CICD.md).

## Repository map

```text
.
├── airflow/dags/                 Airflow DAGs
├── docker/                       Compose stack and Postgres init SQL
├── flyway/                       Snowflake object migrations
├── infra/terraform/              Snowflake infrastructure
├── src/ingestion/                Finnhub producer and Postgres consumer
├── src/warehouse/                MinIO export and Snowflake load
├── tests/                        Contract and helper tests
├── .github/                      CI/CD workflows, scripts, and handbook
├── .env.example                  Local configuration template
└── pyproject.toml                Package, pytest, ruff, SQLFluff
```

## Troubleshooting

| Symptom | What to check |
|---|---|
| `docker compose` cannot find `.env` | Run Compose from the repository root |
| Producer publishes nothing | Market hours, `FINNHUB_API_KEY`, and whether another process already holds the free-tier socket |
| Postgres count stays 0 | `docker compose ... logs postgres-consumer` and Kafka topic `finnhub.trades.raw` |
| Airflow UI is down | `finnhub_airflow_init` should be `Exited (0)`; rebuild if the image changed |
| Airflow Snowflake task fails on the key file | `SNOWFLAKE_PRIVATE_KEY_HOST_FILE` must be an absolute path that exists before Compose starts |
| Terraform login 404 | Use organization name + account name, not the locator alone |
| Terraform `private_key` conflicts with `password` | `unset SNOWFLAKE_PASSWORD SNOWFLAKE_PROFILE` |
| Flyway cannot resolve env vars | Export the Flyway variables and run from `flyway/` with `-environment=dev` |
| Flyway checksum mismatch | An applied bronze `V` file changed. See [`flyway/README.md`](flyway/README.md) |
| Gold count stays 0 after a successful load | Confirm `minio_to_snowflake_finnhub_trades` refreshed `FCT_TRADES_DAILY` |

## Stop the stack

```bash
docker compose -f docker/docker-compose.yml --env-file .env down
```

Add `-v` only when you intend to delete local Kafka, Postgres, and MinIO data.
