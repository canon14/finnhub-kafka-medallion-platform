"""Producer–consumer contract tests for finnhub.trades.raw JSON payloads."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ingestion.consumer.postgres_consumer import EnrichedTradePayload
from ingestion.producer.finnhub_producer import (
    EnrichedTradeEvent,
    FinnhubTradeTick,
    build_event_id,
)

CONSUMER_REQUIRED_KEYS = frozenset(
    {
        "event_id",
        "symbol",
        "price",
        "volume",
        "trade_ts_ms",
        "trade_ts_utc",
        "raw_payload",
    }
)


def _load_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _build_enriched_event(
    tick: FinnhubTradeTick,
    tick_raw: dict[str, Any],
    ingested_at: str,
) -> EnrichedTradeEvent:
    """Mirror producer `_handle_message` enrichment (fixed clock for tests)."""
    return EnrichedTradeEvent(
        event_id=build_event_id(tick),
        symbol=tick.symbol.strip().upper(),
        price=tick.price,
        volume=tick.volume,
        trade_ts_ms=tick.trade_ts_ms,
        trade_ts_utc=datetime.fromtimestamp(
            tick.trade_ts_ms / 1000.0, tz=timezone.utc
        ).isoformat(),
        trade_conditions=tick.conditions,
        ingested_at=ingested_at,
        raw_payload=tick_raw,
    )


def test_golden_enriched_trade_v1_consumer_accepts(fixtures_dir: Path) -> None:
    data = _load_json(fixtures_dir / "enriched_trade_v1.json")
    EnrichedTradePayload.model_validate(data)


def test_golden_enriched_trade_v1_producer_model_accepts(fixtures_dir: Path) -> None:
    data = _load_json(fixtures_dir / "enriched_trade_v1.json")
    EnrichedTradeEvent.model_validate(data)


def test_build_event_id_matches_golden(fixtures_dir: Path) -> None:
    golden = _load_json(fixtures_dir / "enriched_trade_v1.json")
    tick_raw = _load_json(fixtures_dir / "finnhub_trade_tick_v1.json")
    tick = FinnhubTradeTick.model_validate(tick_raw)
    assert build_event_id(tick) == golden["event_id"]


def test_producer_round_trip_json_consumer_accepts(fixtures_dir: Path) -> None:
    golden = _load_json(fixtures_dir / "enriched_trade_v1.json")
    tick_raw = _load_json(fixtures_dir / "finnhub_trade_tick_v1.json")
    tick = FinnhubTradeTick.model_validate(tick_raw)

    event = _build_enriched_event(tick, tick_raw, ingested_at=golden["ingested_at"])
    wire = json.loads(event.model_dump_json())

    assert wire["event_id"] == golden["event_id"]
    assert wire["trade_ts_utc"] == golden["trade_ts_utc"]

    EnrichedTradePayload.model_validate(wire)
    assert CONSUMER_REQUIRED_KEYS <= wire.keys()