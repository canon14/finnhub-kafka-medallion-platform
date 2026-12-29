"""
Kafka raw trades → Postgres consumer (bronze landing layer).

Reads JSON trade events from the Finnhub trades topic (same schema the producer
writes), validates them, and bulk-inserts into ``raw_finnhub_trades``. Kafka
topic/partition/offset are stored per row for lineage and debugging.

Delivery semantics: offsets are committed only after a successful Postgres
commit, so a crash after insert does not lose data (at-least-once). Duplicate
``event_id`` values are ignored via ``ON CONFLICT DO NOTHING``.

Run as a long-lived process; batches by count and time, and shuts down cleanly
on SIGINT/SIGTERM after flushing the in-memory batch.
"""

import json
import logging
import signal
import time
from datetime import datetime, timezone
from typing import Any

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException
from pydantic import BaseModel, Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("postgres_consumer")

# Idempotent insert: event_id is the primary key; replays or redeliveries are safe.
INSERT_SQL = """
INSERT INTO raw_finnhub_trades (
    event_id,
    symbol,
    price,
    volume,
    trade_ts_ms,
    trade_ts_utc,
    trade_conditions,
    raw_payload,
    kafka_topic,
    kafka_partition,
    kafka_offset,
    ingested_at
)
VALUES (
    %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, %s, %s, %s
)
ON CONFLICT (event_id) DO NOTHING
"""


class Settings(BaseSettings):
    """Runtime config from environment / ``.env`` (Kafka, Postgres, batch tuning)."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kafka_bootstrap_servers: str = ${KAFKA_BOOTSTRAP_SERVERS}
    kafka_trades_topic: str = ${KAFKA_TRADES_TOPIC}
    kafka_consumer_group: str = ${KAFKA_CONSUMER_GROUP}

    postgres_host: str = ${POSTGRES_HOST}
    postgres_port: int = ${POSTGRES_PORT}
    postgres_db: str = ${POSTGRES_DB}
    postgres_user: str = ${POSTGRES_USER}
    postgres_password: str = ${POSTGRES_PASSWORD}

    batch_size: int = 100
    flush_interval_sec: float = 5.0
    poll_timeout_sec: float = 1.0

    @property
    def postgres_dsn(self) -> str:
        """Keyword DSN string for ``psycopg.connect``."""
        return (
            f"host={self.postgres_host} "
            f"port={self.postgres_port} "
            f"dbname={self.postgres_db} "
            f"user={self.postgres_user} "
            f"password={self.postgres_password}"
        )


class EnrichedTradePayload(BaseModel):
    """
    Expected JSON shape of each Kafka message value.

    Aligns with the producer's enriched trade event; extra validation here
    rejects bad payloads before they hit Postgres.
    """

    event_id: str = Field(min_length=1, max_length=64)
    symbol: str = Field(min_length=1, max_length=16)
    price: float = Field(gt=0)
    volume: float = Field(ge=0)
    trade_ts_ms: int = Field(gt=0)
    trade_ts_utc: str
    trade_conditions: list[str] | None = None
    ingested_at: str | None = None
    raw_payload: dict[str, Any] = Field(default_factory=dict)


class PostgresTradeConsumer:
    """
    Polls Kafka, buffers rows, and flushes to Postgres in batches.

    Manual offset commits pair with transactional inserts so the consumer group
    does not advance past data that failed to land in the warehouse.
    """

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "group.id": settings.kafka_consumer_group,
                "auto.offset.reset": "earliest",
                # We commit only after Postgres succeeds; no auto-commit.
                "enable.auto.commit": False,
                # Allow long batch inserts without the broker evicting the member.
                "max.poll.interval.ms": 300000,
                "session.timeout.ms": 45000,
            }
        )
        self._running = True
        self._batch_rows: list[tuple[Any, ...]] = []
        self._last_flush = time.monotonic()

    def request_stop(self) -> None:
        """Signal the poll loop to exit after the next iteration (used by signal handlers)."""
        logger.info("Shutdown signal received; flushing remaining batch...")
        self._running = False

    def _connect_pg(self) -> psycopg.Connection[Any]:
        """Open a connection with explicit transactions (autocommit off)."""
        return psycopg.connect(self.settings.postgres_dsn, autocommit=False)

    def _build_row(self, msg: Any) -> tuple[Any, ...] | None:
        """
        Decode one Kafka record into an ``executemany`` parameter tuple.

        Returns ``None`` for tombstones, decode/validation failures, or other
        skips. Skipped offsets are still eligible to be committed on flush so
        poison messages do not stall the partition indefinitely.
        """
        raw_value = msg.value()
        if raw_value is None:
            logger.warning("Skipping null-value message at offset=%s", msg.offset())
            return None

        try:
            decoded = json.loads(raw_value.decode("utf-8"))
            event = EnrichedTradePayload.model_validate(decoded)
        except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
            logger.error(
                "Malformed event at partition=%s offset=%s: %s",
                msg.partition(),
                msg.offset(),
                exc,
            )
            return None

        ingested_at = event.ingested_at or datetime.now(timezone.utc).isoformat()
        conditions_json = (
            json.dumps(event.trade_conditions) if event.trade_conditions is not None else None
        )

        return (
            event.event_id,
            event.symbol.strip().upper(),
            event.price,
            event.volume,
            event.trade_ts_ms,
            event.trade_ts_utc,
            conditions_json,
            json.dumps(event.raw_payload),
            msg.topic(),
            msg.partition(),
            msg.offset(),
            ingested_at,
        )

    def _flush_batch(self, pg_conn: psycopg.Connection[Any]) -> None:
        """
        Insert buffered rows in one transaction, then commit Kafka offsets.

        On failure, rolls back Postgres and re-raises so ``run()`` can surface
        the error; offsets are not advanced until a successful flush.
        """
        if not self._batch_rows:
            self._last_flush = time.monotonic()
            return

        rows_to_insert = self._batch_rows
        count = len(rows_to_insert)

        try:
            with pg_conn.cursor() as cur:
                cur.executemany(INSERT_SQL, rows_to_insert)
            pg_conn.commit()
        except Exception:
            pg_conn.rollback()
            logger.exception("Postgres batch insert failed for %d rows; rolling back.", count)
            raise

        self.consumer.commit(asynchronous=False)
        logger.info("Inserted/deduped %d rows into Postgres and committed offsets.", count)

        self._batch_rows = []
        self._last_flush = time.monotonic()

    def run(self) -> None:
        """
        Main loop: subscribe, poll, batch, flush.

        Flushes when ``batch_size`` is reached or ``flush_interval_sec`` elapses
        with pending rows. Also flushes on idle polls when the time threshold
        is met (low-traffic symbols still land promptly).
        """
        self.consumer.subscribe([self.settings.kafka_trades_topic])
        logger.info(
            "Subscribed to topic=%s group=%s",
            self.settings.kafka_trades_topic,
            self.settings.kafka_consumer_group,
        )

        pg_conn = self._connect_pg()
        try:
            while self._running:
                msg = self.consumer.poll(timeout=self.settings.poll_timeout_sec)
                if msg is None:
                    if self._batch_rows and (
                        time.monotonic() - self._last_flush >= self.settings.flush_interval_sec
                    ):
                        self._flush_batch(pg_conn)
                    continue

                if msg.error():
                    err = msg.error()
                    if err.code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(err)

                row = self._build_row(msg)
                if row is not None:
                    self._batch_rows.append(row)

                should_flush = len(self._batch_rows) >= self.settings.batch_size or (
                    self._batch_rows
                    and time.monotonic() - self._last_flush >= self.settings.flush_interval_sec
                )
                if should_flush:
                    self._flush_batch(pg_conn)

            self._flush_batch(pg_conn)
        finally:
            try:
                pg_conn.close()
            finally:
                self.consumer.close()
                logger.info("Consumer stopped cleanly.")


def main() -> None:
    """CLI entrypoint: load settings, wire SIGINT/SIGTERM, run until stopped."""
    settings = Settings()
    runner = PostgresTradeConsumer(settings)

    def _handle_signal(signum: int, _frame: Any) -> None:
        logger.info("Received signal %s", signum)
        runner.request_stop()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    runner.run()


if __name__ == "__main__":
    main()