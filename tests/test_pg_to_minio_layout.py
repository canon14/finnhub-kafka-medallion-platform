from datetime import datetime, timezone

from warehouse.pg_to_minio import (
    ExportSettings,
    chunk_rows,
    run_prefix,
    sanitize_run_id,
)


def _settings() -> ExportSettings:
    return ExportSettings(
        postgres_host="postgres",
        postgres_port=5432,
        postgres_db="finnhub_stream",
        postgres_user="finnhub_user",
        postgres_password="x",
        minio_endpoint="http://minio:9000",
        minio_access_key="finnhub_minio",
        minio_secret_key="x",
        minio_bucket="finnhub-staging",
        staging_prefix="staging/",
        rows_per_file=10000,
        max_rows_per_run=100000,
    )


def test_sanitize_run_id_strips_airflow_punctuation() -> None:
    assert sanitize_run_id("manual__2026-12-30T17:06:00+00:00") == (
        "manual__2026-12-30T17_06_00_00_00"
    )


def test_run_prefix_uses_utc_hive_partitions() -> None:
    prefix = run_prefix(
        _settings(),
        datetime(2026, 12, 30, 17, 6, tzinfo=timezone.utc),
        "manual__2026-12-30T17:06:00+00:00",
    )
    assert prefix == (
        "staging/finnhub_trades/dt=2026-12-30/hour=17/"
        "run_id=manual__2026-12-30T17_06_00_00_00/"
    )


def test_chunk_rows_splits_on_rows_per_file() -> None:
    rows = [{"i": i} for i in range(25000)]
    chunks = list(chunk_rows(rows, 10000))
    assert [len(c) for c in chunks] == [10000, 10000, 5000]
