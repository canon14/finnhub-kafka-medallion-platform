# Finnhub WebSocket Kafka Producer (`finnhub_producer.py`)

## Overview
`finnhub_producer.py` connects to Finnhub's real-time stock trade WebSocket stream, validates every tick with Pydantic, enriches it with a deterministic idempotency key (`event_id`), and publishes to Kafka. Frames that fail JSON parsing, structure checks, or schema validation are routed to a dead-letter topic (`finnhub.trades.dlq`) so a single malformed payload does not crash ingestion.

## Data Flow

```text
Finnhub WS (wss://ws.finnhub.io)
       │
       ▼
JSON parse & type filter ("ping" skipped; non-"trade" ignored)
       │
       ├── invalid JSON / non-list `data` ──▶ finnhub.trades.dlq
       │
       ▼
Pydantic `FinnhubTradeTick` validation
       │
       ├── ValidationError ─────────────────▶ finnhub.trades.dlq
       │
       ▼
`EnrichedTradeEvent` + SHA-256 `event_id`
       │
       ▼
Kafka `finnhub.trades.raw` (key = symbol, lz4, idempotent)
```

## Configuration (`Settings`)
Loaded from `.env` and environment variables via `pydantic-settings`:

| Variable | Default | Notes |
| :--- | :--- | :--- |
| `FINNHUB_API_KEY` | *required* | Free tier allows **1 active WebSocket connection** per key. |
| `FINNHUB_WS_URL` | `wss://ws.finnhub.io` | Finnhub WebSocket endpoint. |
| `FINNHUB_SYMBOLS` | `AAPL,MSFT,NVDA,SPY` | Comma-separated symbols; normalized to uppercase via `.symbols`. |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Use `localhost:29092` when running on the host outside Docker. |
| `KAFKA_TRADES_TOPIC` | `finnhub.trades.raw` | Main partitioned topic for valid trade events. |
| `KAFKA_DLQ_TOPIC` | `finnhub.trades.dlq` | Quarantine topic for malformed frames and validation failures. |
| `WS_RECONNECT_MIN_SEC` | `1.0` | Initial reconnect backoff delay in seconds. |
| `WS_RECONNECT_MAX_SEC` | `60.0` | Maximum reconnect backoff delay (doubles per failure). |

## Core Models & Idempotency
* **`FinnhubTradeTick`:** Validates raw Finnhub tick fields using aliases (`s` -> `symbol`, `p` -> `price > 0`, `v` -> `volume >= 0`, `t` -> `trade_ts_ms > 0`, optional `c` -> `conditions`).
* **`build_event_id(tick)`:** Computes `sha256("{symbol}|{trade_ts_ms}|{price}|{volume}|{sorted_conditions}")`. Enables `ON CONFLICT DO NOTHING` in Postgres and idempotent `MERGE` operations in Snowflake.
* **`EnrichedTradeEvent`:** Wraps normalized fields, UTC ISO timestamp (`trade_ts_utc`), `ingested_at`, `source = "finnhub_ws"`, and the original `raw_payload` for auditing and replay.

## Kafka Producer Guarantees
* `enable.idempotence=True`, `acks="all"`, `retries=5`: Prevents duplicate broker appends during transient retries.
* `linger.ms=50`, `compression.type="lz4"`: Batches ticks lightly for throughput without sacrificing near-real-time latency.
* Partition key is UTF-8 `event.symbol`, preserving per-ticker ordering within a partition.

## Timing & ingestion latency

There is **no fixed schedule** such as “poll Finnhub every N seconds.” Ingestion is **event-driven**:

1. **Finnhub → producer:** After connect, the app subscribes per symbol and blocks on the WebSocket `recv()` loop. Trades arrive **when Finnhub pushes them** (bursty during market hours; sparse or absent off hours). This is not HTTP polling.
2. **`recv()` 5 second timeout:** If no frame arrives for 5 seconds, the loop wakes only to call `producer.poll(0)` so Kafka delivery callbacks still run, then waits again. It does **not** trigger a new API fetch on that timer.
3. **Producer → Kafka:** Each validated tick calls `produce()` immediately. The Kafka client may delay sending up to **`linger.ms` (50 ms)** to micro-batch records before a broker request. `poll(0)` after each WebSocket frame keeps the outbound queue moving without blocking on flush.
4. **Reconnect backoff:** `WS_RECONNECT_MIN_SEC` / `WS_RECONNECT_MAX_SEC` apply only after WebSocket errors, not between normal ticks.

### Timestamps in each event

| Field | Meaning |
| :--- | :--- |
| `trade_ts_ms` / `trade_ts_utc` | When the **trade occurred** (from Finnhub). |
| `ingested_at` | When the producer **handled the WebSocket frame** (UTC ISO). All ticks in the same frame share one `ingested_at`. |

Rough end-to-end latency from trade time to Kafka is reflected by **`ingested_at` minus trade time**, plus up to ~50 ms from `linger.ms` (and network/broker time). The code does not emit a separate latency metric.

### Downstream (Postgres consumer)

The [Postgres consumer](../consumer/README.md#timing--postgres-batching) is **not** on the same cadence: it buffers Kafka messages and flushes by **`BATCH_SIZE`** and **`FLUSH_INTERVAL_SEC`**. That affects how often rows appear in `raw_finnhub_trades`, not how often this producer reads Finnhub.

## Operational Notes & Troubleshooting
* **Market hours:** Outside US market hours, weekends, and holidays, ticks may be sparse or absent.
* **Graceful shutdown:** `SIGINT` and `SIGTERM` trigger `_stop_event` and call `producer.flush(timeout=15)` before exit.
* **Schema drift / lag:** If Postgres row counts fall behind expected ticks, inspect `finnhub.trades.dlq` first for `pydantic_validation_error` or `json_decode_error` entries.

## Running Locally
From the repository root:

```bash
# Inside Docker network (example)
python src/ingestion/producer/finnhub_producer.py

# On host machine against exposed KRaft listener
KAFKA_BOOTSTRAP_SERVERS=localhost:29092 python src/ingestion/producer/finnhub_producer.py
```