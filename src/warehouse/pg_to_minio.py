"""Incremental export of ``raw_finnhub_trades`` to MinIO as Parquet.

Reads the pipeline watermark, selects new rows with a composite cursor
``(ingested_at, event_id)``, writes chunked Parquet objects, then advances
the watermark only after every upload succeeds.
"""

from __future__ import annotations

import io
import json
import logging
import os
import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import boto3
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.client import Config
from psycopg.rows import dict_row

logger = logging.getLogger(__name__)

PIPELINE_NAME = "pg_to_minio_finnhub_trades"
DATASET_PREFIX = "finnhub_trades"

SELECT_SQL = """
SELECT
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
FROM raw_finnhub_trades
WHERE (ingested_at, event_id) > (%s, %s)
ORDER BY ingested_at ASC, event_id ASC
LIMIT %s
"""

PARQUET_SCHEMA = pa.schema(
    [
        ("event_id", pa.string()),
        ("symbol", pa.string()),
        ("price", pa.float64()),
        ("volume", pa.float64()),
        ("trade_ts_ms", pa.int64()),
        ("trade_ts_utc", pa.timestamp("us", tz="UTC")),
        ("trade_conditions", pa.string()),
        ("raw_payload", pa.string()),
        ("kafka_topic", pa.string()),
        ("kafka_partition", pa.int32()),
        ("kafka_offset", pa.int64()),
        ("ingested_at", pa.timestamp("us", tz="UTC")),
    ]
)


@dataclass(frozen=True)
class ExportSettings:
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    minio_bucket: str
    staging_prefix: str
    rows_per_file: int
    max_rows_per_run: int

    @classmethod
    def from_env(cls) -> ExportSettings:
        return cls(
            postgres_host=os.environ.get("POSTGRES_HOST", "postgres"),
            postgres_port=int(os.environ.get("POSTGRES_PORT", "5432")),
            postgres_db=os.environ["POSTGRES_DB"],
            postgres_user=os.environ["POSTGRES_USER"],
            postgres_password=os.environ["POSTGRES_PASSWORD"],
            minio_endpoint=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
            minio_access_key=os.environ["MINIO_ROOT_USER"],
            minio_secret_key=os.environ["MINIO_ROOT_PASSWORD"],
            minio_bucket=os.environ.get("MINIO_BUCKET", "finnhub-staging"),
            staging_prefix=os.environ.get("MINIO_STAGING_PREFIX", "staging/"),
            rows_per_file=int(os.environ.get("EXPORT_ROWS_PER_FILE", "10000")),
            max_rows_per_run=int(os.environ.get("EXPORT_MAX_ROWS_PER_RUN", "100000")),
        )

    @property
    def postgres_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} "
            f"dbname={self.postgres_db} user={self.postgres_user} "
            f"password={self.postgres_password}"
        )


def sanitize_run_id(run_id: str) -> str:
    """Make an Airflow run id safe as a single S3 key segment."""
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", run_id).strip("_")
    return cleaned or "unknown_run"


def staging_prefix(settings: ExportSettings) -> str:
    prefix = settings.staging_prefix.strip("/")
    return f"{prefix}/" if prefix else ""


def run_prefix(settings: ExportSettings, run_ts: datetime, run_id: str) -> str:
    ts = run_ts.astimezone(UTC)
    return (
        f"{staging_prefix(settings)}{DATASET_PREFIX}/"
        f"dt={ts:%Y-%m-%d}/hour={ts:%H}/run_id={sanitize_run_id(run_id)}/"
    )


def chunk_rows(rows: Sequence[dict[str, Any]], size: int) -> Iterable[Sequence[dict[str, Any]]]:
    if size < 1:
        raise ValueError("rows_per_file must be >= 1")
    for i in range(0, len(rows), size):
        yield rows[i : i + size]


def _json_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return json.dumps(value, default=str)


def rows_to_table(rows: Sequence[dict[str, Any]]) -> pa.Table:
    arrays = {
        "event_id": [r["event_id"] for r in rows],
        "symbol": [r["symbol"] for r in rows],
        "price": [float(r["price"]) for r in rows],
        "volume": [float(r["volume"]) for r in rows],
        "trade_ts_ms": [int(r["trade_ts_ms"]) for r in rows],
        "trade_ts_utc": [r["trade_ts_utc"] for r in rows],
        "trade_conditions": [_json_text(r["trade_conditions"]) for r in rows],
        "raw_payload": [_json_text(r["raw_payload"]) for r in rows],
        "kafka_topic": [r["kafka_topic"] for r in rows],
        "kafka_partition": [int(r["kafka_partition"]) for r in rows],
        "kafka_offset": [int(r["kafka_offset"]) for r in rows],
        "ingested_at": [r["ingested_at"] for r in rows],
    }
    return pa.Table.from_pydict(arrays, schema=PARQUET_SCHEMA)


def table_to_parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()


def s3_client(settings: ExportSettings):
    return boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_access_key,
        aws_secret_access_key=settings.minio_secret_key,
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}, signature_version="s3v4"),
    )


def ensure_watermark_schema(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            ALTER TABLE pipeline_watermarks
            ADD COLUMN IF NOT EXISTS last_event_id VARCHAR(64) NOT NULL DEFAULT ''
            """
        )
        cur.execute(
            """
            INSERT INTO pipeline_watermarks (
                pipeline_name, last_ingested_at, last_kafka_offset, last_batch_id, last_event_id
            )
            VALUES (%s, '1970-01-01 00:00:00+00', -1, 'INIT', '')
            ON CONFLICT (pipeline_name) DO NOTHING
            """,
            (PIPELINE_NAME,),
        )
    conn.commit()


def read_watermark(conn: psycopg.Connection) -> tuple[datetime, str]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT last_ingested_at, last_event_id
            FROM pipeline_watermarks
            WHERE pipeline_name = %s
            """,
            (PIPELINE_NAME,),
        )
        row = cur.fetchone()
    if row is None:
        raise RuntimeError(f"Missing watermark row for {PIPELINE_NAME}")
    return row[0], row[1] or ""


def fetch_new_rows(
    conn: psycopg.Connection,
    last_ingested_at: datetime,
    last_event_id: str,
    limit: int,
) -> list[dict[str, Any]]:
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(SELECT_SQL, (last_ingested_at, last_event_id, limit))
        return list(cur.fetchall())


def advance_watermark(
    conn: psycopg.Connection,
    last_row: dict[str, Any],
    run_id: str,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE pipeline_watermarks
            SET last_ingested_at = %s,
                last_event_id = %s,
                last_kafka_offset = %s,
                last_batch_id = %s,
                updated_at = NOW()
            WHERE pipeline_name = %s
            """,
            (
                last_row["ingested_at"],
                last_row["event_id"],
                last_row["kafka_offset"],
                run_id[:64],
                PIPELINE_NAME,
            ),
        )
    conn.commit()


def export_new_trades_to_minio(run_id: str, run_ts: datetime | None = None) -> dict[str, Any]:
    """Export new landing rows to MinIO. Safe to retry for the same ``run_id``."""
    settings = ExportSettings.from_env()
    run_ts = run_ts or datetime.now(UTC)
    prefix = run_prefix(settings, run_ts, run_id)

    with psycopg.connect(settings.postgres_dsn) as conn:
        ensure_watermark_schema(conn)
        last_ingested_at, last_event_id = read_watermark(conn)
        rows = fetch_new_rows(
            conn, last_ingested_at, last_event_id, settings.max_rows_per_run
        )

        if not rows:
            logger.info("No new raw_finnhub_trades rows after watermark; nothing to export.")
            return {"exported_rows": 0, "files": [], "prefix": prefix}

        client = s3_client(settings)
        uploaded: list[str] = []
        for idx, chunk in enumerate(chunk_rows(rows, settings.rows_per_file)):
            key = f"{prefix}part-{idx:05d}.parquet"
            body = table_to_parquet_bytes(rows_to_table(chunk))
            client.put_object(
                Bucket=settings.minio_bucket,
                Key=key,
                Body=body,
                ContentType="application/octet-stream",
            )
            uploaded.append(key)
            logger.info("Uploaded s3://%s/%s (%s rows)", settings.minio_bucket, key, len(chunk))

        success_key = f"{prefix}_SUCCESS"
        client.put_object(
            Bucket=settings.minio_bucket,
            Key=success_key,
            Body=b"",
            ContentType="application/octet-stream",
        )
        uploaded.append(success_key)

        advance_watermark(conn, rows[-1], run_id)

    logger.info("Exported %s rows to s3://%s/%s", len(rows), settings.minio_bucket, prefix)
    return {
        "exported_rows": len(rows),
        "files": uploaded,
        "prefix": prefix,
        "bucket": settings.minio_bucket,
    }
