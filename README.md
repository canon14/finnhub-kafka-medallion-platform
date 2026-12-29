# Finnhub Kafka Medallion Platform

Finnhub streaming ingestion, Kafka, and medallion warehouse pipelines (bronze landing in Postgres, batch export toward Snowflake via Airflow).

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

## Local stack

1. Copy `.env.example` to `.env` and set `FINNHUB_API_KEY` (and Postgres password).
2. Start infrastructure from the repo root:

   ```bash
   docker compose -f docker/docker-compose.yml --env-file .env up -d
   ```

   To run ingestion **inside** the Compose network (`kafka:9092`, `postgres` — same as repo `.env`), build one shared image (`docker/ingestion.Dockerfile` installs the project via `pip install .` from `pyproject.toml`) and start producer + consumer:

   ```bash
   docker compose -f docker/docker-compose.yml --env-file .env up -d --build finnhub-producer postgres-consumer
   ```

   After code or dependency changes, rebuild with `--build`. Locally you can also `pip install -e .` and run `finnhub-producer` / `finnhub-postgres-consumer` from the repo root.

   `finnhub_airflow_init` is a **one-shot** container: it runs DB migrations and creates the `admin` user, then **exits**. That is expected—check with `docker compose ... ps -a` for `Exited (0)`, not `Up`. Web UI: http://localhost:8081 (login `admin` / `admin`). Ensure `.env` includes `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` (see `.env.example`).

3. Install the package (Python 3.11+) and run producer and consumer as described in the READMEs above. On the host, use `KAFKA_BOOTSTRAP_SERVERS=localhost:29092` and `POSTGRES_HOST=localhost` where noted.

Postgres schema and watermark tables are initialized via `docker/postgres/init.sql`.