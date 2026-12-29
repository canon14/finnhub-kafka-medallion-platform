# Kafka trade contract fixtures (v1)

`enriched_trade_v1.json` is the canonical **value** JSON for topic `finnhub.trades.raw`. The producer also sets Kafka headers `schema_version=1` and `event_id=<hex>`; headers are not represented in these files.

`finnhub_trade_tick_v1.json` is the Finnhub wire tick used in tests to rebuild enriched events via `build_event_id` and the same field mapping as the producer.

When the wire contract changes incompatibly, add `enriched_trade_v2.json` (and new tests); keep v1 fixtures for backward-compatibility tests if needed.