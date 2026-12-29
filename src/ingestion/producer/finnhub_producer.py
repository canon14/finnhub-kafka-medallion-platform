"""
Finnhub WebSocket → Kafka producer (bronze / raw ingestion).

Connects to Finnhub's trade stream for configured symbols, validates each tick,
enriches it with ingestion metadata and a stable event_id, and publishes JSON
to the raw trades topic. Malformed frames go to a dead-letter topic (DLQ).

Run as a long-lived process; reconnects on WebSocket failures with exponential
backoff and shuts down cleanly on SIGINT/SIGTERM (flush in-flight Kafka sends).
"""

import asyncio
import hashlib
import json
import logging
import signal
from datetime import datetime, timezone
from typing import Any

import websockets
from confluent_kafka import KafkaError, Producer
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("finnhub_producer")


class Settings(BaseSettings):
    """Runtime config from environment / `.env` (see `.env.example`)."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    finnhub_api_key: str
    finnhub_ws_url: str = ${FINNHUB_WS_URL}
    # Comma-separated tickers; parsed into `symbols` below.
    finnhub_symbols: str = ${FINNHUB_SYMBOLS}

    kafka_bootstrap_servers: str = ${KAFKA_BOOTSTRAP_SERVERS}
    kafka_trades_topic: str = ${KAFKA_TRADES_TOPIC}
    kafka_dlq_topic: str = ${KAFKA_DLQ_TOPIC}

    # WebSocket reconnect delay grows between min and max (see `run()`).
    ws_reconnect_min_sec: float = 1.0
    ws_reconnect_max_sec: float = 60.0

    @property
    def symbols(self) -> list[str]:
        """Normalized ticker list used for subscribe messages."""
        return [s.strip().upper() for s in self.finnhub_symbols.split(",") if s.strip()]


class FinnhubTradeTick(BaseModel):
    """
    One trade inside a Finnhub `type=trade` WebSocket payload.

    Field names match Finnhub's JSON keys (`s`, `p`, `v`, `t`, `c`).
    """

    model_config = ConfigDict(populate_by_name=True)

    symbol: str = Field(alias="s", min_length=1, max_length=16)
    price: float = Field(alias="p", gt=0)
    volume: float = Field(alias="v", ge=0)
    trade_ts_ms: int = Field(alias="t", gt=0)
    conditions: list[str] | None = Field(default=None, alias="c")


class EnrichedTradeEvent(BaseModel):
    """
    Canonical event written to Kafka: validated tick + lineage fields.

    Downstream consumers can key/partition on `symbol` and dedupe on `event_id`.
    """

    event_id: str
    symbol: str
    price: float
    volume: float
    trade_ts_ms: int
    trade_ts_utc: str
    trade_conditions: list[str] | None
    ingested_at: str
    source: str = "finnhub_ws"
    raw_payload: dict[str, Any]  # Original tick as received (audit / reprocessing).


def build_event_id(tick: FinnhubTradeTick) -> str:
    """
    Deterministic id for idempotent downstream loads.

    Same symbol, time, price, volume, and condition set always yields the same SHA-256 hex.
    Conditions are sorted so order in the wire payload does not change the id.
    """
    cond = ",".join(sorted(tick.conditions)) if tick.conditions else ""
    raw_key = f"{tick.symbol}|{tick.trade_ts_ms}|{tick.price}|{tick.volume}|{cond}"
    return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()


def delivery_callback(err: KafkaError | None, msg: Any) -> None:
    """Async acknowledgment from librdkafka after a produce attempt."""
    if err is not None:
        logger.error("Kafka delivery failed for topic=%s: %s", msg.topic(), err)


class FinnhubKafkaProducer:
    """Owns the Kafka client and the Finnhub WebSocket read loop."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        # Idempotent producer + acks=all: at-least-once with broker-side dedup window.
        self.producer = Producer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "client.id": "finnhub-ws-producer",
                "enable.idempotence": True,
                "acks": "all",
                "retries": 5,
                "linger.ms": 50,
                "compression.type": "lz4",
            }
        )
        self._stop_event = asyncio.Event()

    def request_stop(self) -> None:
        """Signal handlers call this; `run()` exits its loops and flushes Kafka."""
        logger.info("Shutdown signal received; draining Kafka producer...")
        self._stop_event.set()

    def _publish_dlq(self, reason: str, raw_text: str, extra: dict[str, Any] | None = None) -> None:
        """Send unparseable or invalid payloads to the DLQ for inspection / replay."""
        dlq_payload = {
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "reason": reason,
            "raw_text": raw_text,
            "extra": extra or {},
        }
        self.producer.produce(
            topic=self.settings.kafka_dlq_topic,
            value=json.dumps(dlq_payload).encode("utf-8"),
            callback=delivery_callback,
        )
        # Non-blocking: drive delivery callbacks without waiting for flush.
        self.producer.poll(0)

    def _handle_message(self, raw_text: str) -> None:
        """
        Parse one WebSocket text frame: ignore pings, validate trades, produce to Kafka.

        A single frame may contain multiple ticks in `data`.
        """
        try:
            payload = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            self._publish_dlq("json_decode_error", raw_text, {"error": str(exc)})
            return

        msg_type = payload.get("type")
        if msg_type == "ping":
            return
        if msg_type != "trade":
            logger.debug("Ignoring non-trade frame type=%s", msg_type)
            return

        ticks = payload.get("data")
        if not isinstance(ticks, list):
            self._publish_dlq("invalid_trade_data_list", raw_text)
            return

        # Shared ingestion timestamp for all ticks in this batch frame.
        now_iso = datetime.now(timezone.utc).isoformat()

        for tick_raw in ticks:
            try:
                tick = FinnhubTradeTick.model_validate(tick_raw)
            except ValidationError as exc:
                self._publish_dlq(
                    "pydantic_validation_error",
                    json.dumps(tick_raw),
                    {"errors": exc.errors(include_url=False)},
                )
                continue

            event = EnrichedTradeEvent(
                event_id=build_event_id(tick),
                symbol=tick.symbol.strip().upper(),
                price=tick.price,
                volume=tick.volume,
                trade_ts_ms=tick.trade_ts_ms,
                trade_ts_utc=datetime.fromtimestamp(
                    tick.trade_ts_ms / 1000.0, tz=timezone.utc
                ).isoformat(),
                trade_conditions=tick.conditions,
                ingested_at=now_iso,
                raw_payload=tick_raw,
            )

            self.producer.produce(
                topic=self.settings.kafka_trades_topic,
                key=event.symbol.encode("utf-8"),
                value=event.model_dump_json().encode("utf-8"),
                headers=[("schema_version", b"1"), ("event_id", event.event_id.encode("utf-8"))],
                callback=delivery_callback,
            )

        self.producer.poll(0)

    async def run(self) -> None:
        """
        Connect, subscribe, read messages until stop; reconnect with backoff on errors.

        Uses `recv` with a timeout so we periodically `poll()` Kafka even when
        the market is quiet (callbacks and internal queues still need service).
        """
        backoff = self.settings.ws_reconnect_min_sec
        ws_uri = f"{self.settings.finnhub_ws_url}?token={self.settings.finnhub_api_key}"

        while not self._stop_event.is_set():
            try:
                logger.info("Connecting to Finnhub WebSocket...")
                async with websockets.connect(
                    ws_uri,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=10,
                ) as ws:
                    backoff = self.settings.ws_reconnect_min_sec
                    for symbol in self.settings.symbols:
                        sub_msg = json.dumps({"type": "subscribe", "symbol": symbol})
                        await ws.send(sub_msg)
                        logger.info("Subscribed to %s", symbol)

                    while not self._stop_event.is_set():
                        try:
                            raw_msg = await asyncio.wait_for(ws.recv(), timeout=5.0)
                        except asyncio.TimeoutError:
                            self.producer.poll(0)
                            continue

                        if isinstance(raw_msg, bytes):
                            raw_msg = raw_msg.decode("utf-8", errors="replace")
                        self._handle_message(raw_msg)

            except asyncio.CancelledError:
                break
            except Exception as exc:
                if self._stop_event.is_set():
                    break
                logger.warning("WebSocket error (%s). Reconnecting in %.1fs...", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, self.settings.ws_reconnect_max_sec)

        remaining = self.producer.flush(timeout=15)
        if remaining > 0:
            logger.warning("%d Kafka messages still unflushed after shutdown.", remaining)
        logger.info("Producer stopped cleanly.")


def main() -> None:
    settings = Settings()
    runner = FinnhubKafkaProducer(settings)

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, runner.request_stop)
        except NotImplementedError:
            # Signal handlers not available on some platforms (e.g. Windows).
            pass

    try:
        loop.run_until_complete(runner.run())
    finally:
        loop.close()


if __name__ == "__main__":
    main()