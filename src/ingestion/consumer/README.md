# Postgres Kafka Consumer (`postgres_consumer.py`)

## Overview
`postgres_consumer.py` reads enriched trade JSON from the raw Kafka topic, validates each message with Pydantic, and bulk-inserts into Postgres table `raw_finnhub_trades` (bronze landing layer). Every row stores Kafka topic, partition, and offset for lineage. Offsets are committed only after a successful Postgres transaction, so the pipeline is at-least-once with idempotent deduplication on `event_id`.

## Data Flow

```text
Kafka `finnhub.trades.raw` (consumer group)
       │
       ▼
Poll + JSON decode
       │
       ├── null value / decode error / ValidationError ──▶ log + skip row*
       │
       ▼
Buffer parameter tuples (in-memory batch)
       │
       ├── len(batch) >= BATCH_SIZE
       └── OR idle/time since last flush >= FLUSH_INTERVAL_SEC
       │
       ▼
`executemany` → `raw_finnhub_trades` (ON CONFLICT (event_id) DO NOTHING)
       │
       ▼
Postgres COMMIT, then synchronous Kafka offset COMMIT

* Skipped messages are still covered when offsets advance on flush, so one bad
  payload does not block the partition forever (poison-pill handling).
```

## Configuration (`Settings`)
Loaded from `.env` and environment variables via `pydantic-settings`:

| Variable | Default | Notes |
| :--- | :--- | :--- |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Use `localhost:29092` when running on the host outside Docker. |
| `KAFKA_TRADES_TOPIC` | `finnhub.trades.raw` | Must match the producer's main topic. |
| `KAFKA_CONSUMER_GROUP` | `finnhub-pg-consumer` | Offset commits are per group; use a new group id only when you intend to replay from `auto.offset.reset`. |
| `POSTGRES_HOST` | `postgres` | Use `localhost` when Postgres is exposed on the host (`5432`). |
| `POSTGRES_PORT` | `5432` | |
| `POSTGRES_DB` | `finnhub_stream` | Schema created by `docker/postgres/init.sql`. |
| `POSTGRES_USER` | `finnhub_user` | |
| `POSTGRES_PASSWORD` | *(see `.env`)* | |
| `BATCH_SIZE` | `100` | Flush when the in-memory batch reaches this many rows. |
| `FLUSH_INTERVAL_SEC` | `5.0` | Also flush when this many seconds pass with pending rows (including on idle polls). |
| `POLL_TIMEOUT_SEC` | `1.0` | Kafka `Consumer.poll` timeout; controls loop responsiveness and time-based flush checks. |

## Core Models & Postgres Landing
* **`EnrichedTradePayload`:** Expects the same JSON shape the producer publishes (`event_id`, `symbol`, `price`, `volume`, `trade_ts_ms`, `trade_ts_utc`, optional `trade_conditions` / `ingested_at`, `raw_payload`). Rejects invalid ticks before they touch the database.
* **`raw_finnhub_trades`:** Primary key `event_id` (max 64 chars). Indexes on `ingested_at` and `(symbol, trade_ts_utc)` support downstream Airflow batch pulls to Snowflake (see `pipeline_watermarks` in `init.sql`).
* **Row normalization:** `symbol` is stripped and uppercased on insert; `trade_conditions` and `raw_payload` are stored as JSONB.

## Consumer & Delivery Guarantees
* **`enable.auto.commit=False`:** Offsets move forward only in `_flush_batch` after `pg_conn.commit()` succeeds.
* **`auto.offset.reset=earliest`:** New consumer groups read from the start of retained log segments (replay behavior depends on retention and group id).
* **At-least-once:** A crash after Postgres commit but before Kafka commit may re-insert the same batch; duplicates are harmless because of `ON CONFLICT DO NOTHING`.
* **Batch failure:** On insert error, Postgres rolls back and offsets are not committed; the consumer raises and the process can be restarted after fixing the DB.

Kafka client tuning in code:
* `max.poll.interval.ms=300000` — allows long batch inserts without the broker treating the member as dead.
* `session.timeout.ms=45000` — standard consumer group session window.

## Timing & Postgres batching

This service is **not** on the same cadence as the [Finnhub producer](../producer/README.md#timing--ingestion-latency). The producer pushes to Kafka in near real time; **this consumer deliberately batches** before writing to Postgres. There is no fixed “sync Postgres every N seconds” cron—behavior comes from the poll loop and two flush thresholds.

### Main loop (Kafka → memory → Postgres)

1. **`Consumer.poll(timeout=POLL_TIMEOUT_SEC)`** (default **1.0 s**): Blocks up to one second waiting for the next record. This is **not** a Postgres or Kafka “ingest interval”; it only paces how often the loop wakes up when the topic is quiet.
2. **On each valid message:** Decode, validate with Pydantic, append one row tuple to an in-memory **`_batch_rows`** list. No database I/O yet.
3. **Flush triggers** (whichever comes first while there are pending rows):
   * **Count:** `len(_batch_rows) >= BATCH_SIZE` (default **100**) → `_flush_batch()` immediately after handling that message.
   * **Time:** `time.monotonic() - _last_flush >= FLUSH_INTERVAL_SEC` (default **5.0 s**) → `_flush_batch()` after the message that crossed the threshold, **or** on an **idle poll** (`poll` returned `None`) if the batch is non-empty and the interval elapsed. That idle path keeps **low-traffic** periods from holding rows in memory for a full 100-count batch.
4. **`_flush_batch()`:** Single Postgres transaction (`executemany` + `COMMIT`), then **synchronous** `consumer.commit()`. Kafka offsets advance only after Postgres succeeds.

### What this means for latency

| Stage | Typical behavior |
| :--- | :--- |
| Trade → Kafka | Dominated by the producer (WebSocket + up to ~50 ms `linger.ms`). |
| Kafka → consumer process | One `poll()` away; usually sub-second unless the consumer is down or lagging. |
| Consumer process → `raw_finnhub_trades` | **Up to ~5 s** after the last buffered row in quiet periods (`FLUSH_INTERVAL_SEC`), or sooner when **100 rows** accumulate in busy periods. |

So “Postgres landing latency” is **bounded by `FLUSH_INTERVAL_SEC` in the worst case** (sparse ticks), and **roughly batch-fill rate** when volume is high—not by `POLL_TIMEOUT_SEC` alone.

Tuning trade-offs:

* **Lower `FLUSH_INTERVAL_SEC`** — fresher rows in Postgres, more frequent commits (more DB and offset-commit overhead).
* **Higher `BATCH_SIZE`** — fewer round-trips under load, slightly longer wait before the count-based flush.
* **Lower `POLL_TIMEOUT_SEC`** — slightly more responsive time-based and idle flushes; slightly more CPU from wakeups.

### Skipped messages (poison pills)

Malformed payloads produce **no row** in `_batch_rows`, but the message was still **consumed** from Kafka. On the next flush, **`consumer.commit()`** advances offsets for the whole consumption window, so bad records do not block the partition indefinitely. They are **logged**, not written to `finnhub.trades.dlq` (that path is producer-side).

### Timestamps in landed rows

| Column | Meaning |
| :--- | :--- |
| `trade_ts_ms` / `trade_ts_utc` | Trade time from the enriched event (Finnhub). |
| `ingested_at` | Producer’s `ingested_at` when present; otherwise set at **consumer** validation time. |
| *(landing time)* | Not stored separately; a row’s visibility in Postgres is ~flush time (after the batch containing it commits). |

There is **no** explicit “Kafka-to-Postgres latency” metric in code—compare `ingested_at`, `trade_ts_utc`, and query time if you need SLIs.

### Shutdown

`SIGINT` / `SIGTERM` stop the poll loop and run a **final `_flush_batch()`** so buffered rows are not left only in memory.

## Operational Notes & Troubleshooting
* **Producer must be running (or topic prefilled):** With no messages, the consumer still runs; time-based flush simply no-ops on an empty batch.
* **Lag / empty table:** Confirm `KAFKA_TRADES_TOPIC` and `KAFKA_BOOTSTRAP_SERVERS` match the producer. Check consumer group lag with your cluster tooling.
* **Malformed events:** Search logs for `Malformed event at partition=...`; fix upstream or filter at the producer/DLQ path—this consumer does not write to `finnhub.trades.dlq`.
* **Duplicates in metrics, not in PK:** `Inserted/deduped N rows` counts rows in the batch; some may be conflicts ignored by Postgres.
* **Graceful shutdown:** `SIGINT` and `SIGTERM` set `_running=False`, then `run()` performs a final `_flush_batch` before closing Postgres and the Kafka consumer.
* **Schema changes:** If you alter `init.sql`, recreate the Postgres volume (`docker compose ... down -v`) or migrate manually—init scripts do not re-run on an existing data directory.

### Quick verification (Postgres)
```sql
SELECT COUNT(*) FROM raw_finnhub_trades;
SELECT symbol, price, trade_ts_utc, kafka_partition, kafka_offset
FROM raw_finnhub_trades
ORDER BY ingested_at DESC
LIMIT 10;
```

## Running Locally
From the repository root (with Docker stack up: Kafka + Postgres):

```bash
# Inside Docker network (example: same `.env` as compose)
python src/ingestion/consumer/postgres_consumer.py

# On host machine against exposed listeners
KAFKA_BOOTSTRAP_SERVERS=localhost:29092 \
POSTGRES_HOST=localhost \
python src/ingestion/consumer/postgres_consumer.py
```

Run the Finnhub producer in parallel (or replay an existing topic) so `finnhub.trades.raw` receives events.