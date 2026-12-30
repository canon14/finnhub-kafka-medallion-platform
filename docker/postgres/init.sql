-- TIP: If you ever change init.sql, 
-- Postgres won't re-run it unless you recreate the volume with docker compose -f docker/docker-compose.yml down -v.

-- Raw landing table for Finnhub trade events from Kafka
CREATE TABLE IF NOT EXISTS raw_finnhub_trades (
    event_id          VARCHAR(64) PRIMARY KEY,
    symbol            VARCHAR(16) NOT NULL,
    price             NUMERIC(18, 6) NOT NULL,
    volume            NUMERIC(18, 6) NOT NULL,
    trade_ts_ms       BIGINT NOT NULL,
    trade_ts_utc      TIMESTAMPTZ NOT NULL,
    trade_conditions  JSONB,
    raw_payload       JSONB NOT NULL,
    kafka_topic       VARCHAR(128) NOT NULL,
    kafka_partition   INT NOT NULL,
    kafka_offset      BIGINT NOT NULL,
    ingested_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Index for fast incremental watermark pulls by Airflow
CREATE INDEX IF NOT EXISTS idx_raw_finnhub_trades_ingested_at
    ON raw_finnhub_trades (ingested_at);

CREATE INDEX IF NOT EXISTS idx_raw_finnhub_trades_symbol_ts
    ON raw_finnhub_trades (symbol, trade_ts_utc);

-- High-water-mark tracking table for Airflow batch extraction to Snowflake
CREATE TABLE IF NOT EXISTS pipeline_watermarks (
    pipeline_name     VARCHAR(128) PRIMARY KEY,
    last_ingested_at  TIMESTAMPTZ NOT NULL,
    last_event_id     VARCHAR(64) NOT NULL DEFAULT '',
    last_kafka_offset BIGINT,
    last_batch_id     VARCHAR(64),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Seed initial watermark so the first Airflow run pulls from the beginning
INSERT INTO pipeline_watermarks (pipeline_name, last_ingested_at, last_event_id, last_kafka_offset, last_batch_id)
VALUES ('pg_to_minio_finnhub_trades', '1970-01-01 00:00:00+00', '', -1, 'INIT')
ON CONFLICT (pipeline_name) DO NOTHING;

-- Optional: separate metadata database for Airflow
CREATE DATABASE airflow_meta;