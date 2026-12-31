"""Load MinIO Parquet into the Snowflake staging table.

Airflow downloads staged Parquet from MinIO, PUTs it to the Snowflake
internal stage created by Flyway, and MERGEs bronze staging. Silver,
gold, and semantic objects are Flyway models; this job refreshes the
gold dynamic table after staging lands.
"""

from __future__ import annotations

import logging
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import boto3
from botocore.client import Config
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization

logger = logging.getLogger(__name__)

DATASET_PREFIX = "finnhub_trades"
STAGE_NAME = "FINNHUB_DW.BRONZE.MINIO_LANDING"
FILE_FORMAT = "FINNHUB_DW.BRONZE.FINNHUB_PARQUET"
STAGING_TABLE = "FINNHUB_DW.BRONZE.STG_FINNHUB_TRADES"
GOLD_DYNAMIC_TABLE = "FINNHUB_DW.GOLD.FCT_TRADES_DAILY"

# Snowflake PRIMARY KEY constraints are informational, so staging loads MERGE on EVENT_ID.
CREATE_STAGING_LOAD_SQL = """
CREATE TEMPORARY TABLE IF NOT EXISTS FINNHUB_DW.BRONZE.STG_FINNHUB_TRADES_LOAD (
    EVENT_ID           VARCHAR(64),
    SYMBOL             VARCHAR(16),
    PRICE              FLOAT,
    VOLUME             FLOAT,
    TRADE_TS_MS        NUMBER(38, 0),
    TRADE_TS_UTC       TIMESTAMP_TZ,
    TRADE_CONDITIONS   VARIANT,
    RAW_PAYLOAD        VARIANT,
    KAFKA_TOPIC        VARCHAR(128),
    KAFKA_PARTITION    NUMBER(38, 0),
    KAFKA_OFFSET       NUMBER(38, 0),
    INGESTED_AT        TIMESTAMP_TZ,
    SOURCE_FILE        VARCHAR
)
"""

COPY_STAGING_LOAD_SQL = f"""
COPY INTO FINNHUB_DW.BRONZE.STG_FINNHUB_TRADES_LOAD (
    EVENT_ID, SYMBOL, PRICE, VOLUME, TRADE_TS_MS, TRADE_TS_UTC,
    TRADE_CONDITIONS, RAW_PAYLOAD, KAFKA_TOPIC, KAFKA_PARTITION,
    KAFKA_OFFSET, INGESTED_AT, SOURCE_FILE
)
FROM (
    SELECT
        $1:event_id::VARCHAR,
        $1:symbol::VARCHAR,
        $1:price::FLOAT,
        $1:volume::FLOAT,
        $1:trade_ts_ms::NUMBER,
        $1:trade_ts_utc::TIMESTAMP_TZ,
        IFF(
            $1:trade_conditions IS NULL OR $1:trade_conditions::VARCHAR IN ('', 'null'),
            NULL,
            PARSE_JSON($1:trade_conditions::VARCHAR)
        ),
        PARSE_JSON($1:raw_payload::VARCHAR),
        $1:kafka_topic::VARCHAR,
        $1:kafka_partition::NUMBER,
        $1:kafka_offset::NUMBER,
        $1:ingested_at::TIMESTAMP_TZ,
        METADATA$FILENAME
    FROM @{STAGE_NAME}
)
FILE_FORMAT = (FORMAT_NAME = '{FILE_FORMAT}')
PATTERN = '.*[.]parquet'
ON_ERROR = 'ABORT_STATEMENT'
FORCE = TRUE
"""

MERGE_STAGING_SQL = f"""
MERGE INTO {STAGING_TABLE} AS t
USING (
    SELECT
        EVENT_ID, SYMBOL, PRICE, VOLUME, TRADE_TS_MS, TRADE_TS_UTC,
        TRADE_CONDITIONS, RAW_PAYLOAD, KAFKA_TOPIC, KAFKA_PARTITION,
        KAFKA_OFFSET, INGESTED_AT, SOURCE_FILE
    FROM FINNHUB_DW.BRONZE.STG_FINNHUB_TRADES_LOAD
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY EVENT_ID
        ORDER BY INGESTED_AT DESC
    ) = 1
) AS s
ON t.EVENT_ID = s.EVENT_ID
WHEN NOT MATCHED THEN INSERT (
    EVENT_ID, SYMBOL, PRICE, VOLUME, TRADE_TS_MS, TRADE_TS_UTC,
    TRADE_CONDITIONS, RAW_PAYLOAD, KAFKA_TOPIC, KAFKA_PARTITION,
    KAFKA_OFFSET, INGESTED_AT, SOURCE_FILE
) VALUES (
    s.EVENT_ID, s.SYMBOL, s.PRICE, s.VOLUME, s.TRADE_TS_MS, s.TRADE_TS_UTC,
    s.TRADE_CONDITIONS, s.RAW_PAYLOAD, s.KAFKA_TOPIC, s.KAFKA_PARTITION,
    s.KAFKA_OFFSET, s.INGESTED_AT, s.SOURCE_FILE
)
"""

REFRESH_GOLD_SQL = f"ALTER DYNAMIC TABLE {GOLD_DYNAMIC_TABLE} REFRESH"


@dataclass(frozen=True)
class LoadSettings:
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    minio_bucket: str
    staging_prefix: str
    snowflake_account: str
    snowflake_user: str
    snowflake_role: str
    snowflake_warehouse: str
    snowflake_database: str
    snowflake_private_key_file: str

    @classmethod
    def from_env(cls) -> LoadSettings:
        org = os.environ.get("SNOWFLAKE_ORGANIZATION_NAME", "").strip()
        account_name = os.environ.get("SNOWFLAKE_ACCOUNT_NAME", "").strip()
        account = os.environ.get("SNOWFLAKE_ACCOUNT", "").strip()
        if org and account_name:
            account = f"{org}-{account_name}"
        if not account:
            raise RuntimeError(
                "Set SNOWFLAKE_ORGANIZATION_NAME and SNOWFLAKE_ACCOUNT_NAME, "
                "or SNOWFLAKE_ACCOUNT as org-account"
            )
        return cls(
            minio_endpoint=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
            minio_access_key=os.environ["MINIO_ROOT_USER"],
            minio_secret_key=os.environ["MINIO_ROOT_PASSWORD"],
            minio_bucket=os.environ.get("MINIO_BUCKET", "finnhub-staging"),
            staging_prefix=os.environ.get("MINIO_STAGING_PREFIX", "staging/"),
            snowflake_account=account,
            snowflake_user=os.environ["SNOWFLAKE_USER"],
            snowflake_role=os.environ.get("SNOWFLAKE_ROLE", "FINNHUB_RW_ROLE"),
            snowflake_warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "FINNHUB_XSMALL_WH"),
            snowflake_database=os.environ.get("SNOWFLAKE_DATABASE", "FINNHUB_DW"),
            snowflake_private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"],
        )


def staging_prefix(settings: LoadSettings) -> str:
    prefix = settings.staging_prefix.strip("/")
    return f"{prefix}/" if prefix else ""


def dataset_prefix(settings: LoadSettings) -> str:
    return f"{staging_prefix(settings)}{DATASET_PREFIX}/"


def is_parquet_key(key: str) -> bool:
    return key.endswith(".parquet")


def stage_dir_for_key(key: str) -> str:
    """Return the Snowflake stage directory that mirrors a MinIO object key."""
    parent = key.rsplit("/", 1)[0]
    return f"{parent}/" if parent else ""


def put_sql(local_path: str, key: str) -> str:
    stage_dir = stage_dir_for_key(key)
    return (
        f"PUT file://{local_path} @{STAGE_NAME}/{stage_dir} "
        "AUTO_COMPRESS=FALSE OVERWRITE=FALSE"
    )


def s3_client(settings: LoadSettings):
    return boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_access_key,
        aws_secret_access_key=settings.minio_secret_key,
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}, signature_version="s3v4"),
    )


def list_parquet_keys(settings: LoadSettings) -> list[str]:
    client = s3_client(settings)
    keys: list[str] = []
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(
        Bucket=settings.minio_bucket, Prefix=dataset_prefix(settings)
    ):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if is_parquet_key(key):
                keys.append(key)
    keys.sort()
    return keys


def load_private_key_bytes(path: str) -> bytes:
    pem = Path(path).read_bytes()
    private_key = serialization.load_pem_private_key(
        pem, password=None, backend=default_backend()
    )
    return private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def snowflake_connect(settings: LoadSettings):
    import snowflake.connector

    return snowflake.connector.connect(
        account=settings.snowflake_account,
        user=settings.snowflake_user,
        private_key=load_private_key_bytes(settings.snowflake_private_key_file),
        role=settings.snowflake_role,
        warehouse=settings.snowflake_warehouse,
        database=settings.snowflake_database,
        schema="BRONZE",
    )


def _count(cur, sql: str) -> int:
    cur.execute(sql)
    row = cur.fetchone()
    return int(row[0]) if row and row[0] is not None else 0


def load_minio_to_snowflake() -> dict[str, Any]:
    """PUT MinIO Parquet into staging, then refresh the gold dynamic table."""
    settings = LoadSettings.from_env()
    keys = list_parquet_keys(settings)
    if not keys:
        logger.info("No MinIO Parquet files under %s", dataset_prefix(settings))

    client = s3_client(settings)
    put_count = 0
    conn = snowflake_connect(settings)
    try:
        cur = conn.cursor()
        with tempfile.TemporaryDirectory(prefix="finnhub-sf-load-") as tmp:
            tmp_dir = Path(tmp)
            for key in keys:
                local_dir = tmp_dir / key.replace("/", "__")
                local_dir.mkdir(parents=True, exist_ok=True)
                local_path = local_dir / Path(key).name
                client.download_file(settings.minio_bucket, key, str(local_path))
                sql = put_sql(str(local_path), key)
                logger.info("PUT %s -> @%s/%s", key, STAGE_NAME, stage_dir_for_key(key))
                cur.execute(sql)
                put_count += 1

        logger.info("COPY stage files into staging load table from @%s", STAGE_NAME)
        cur.execute(CREATE_STAGING_LOAD_SQL)
        cur.execute("TRUNCATE TABLE FINNHUB_DW.BRONZE.STG_FINNHUB_TRADES_LOAD")
        cur.execute(COPY_STAGING_LOAD_SQL)
        copy_rows = cur.fetchall()

        logger.info("MERGE staging on EVENT_ID")
        cur.execute(MERGE_STAGING_SQL)
        staging_merge = cur.fetchone()

        logger.info("Refresh gold dynamic table %s", GOLD_DYNAMIC_TABLE)
        cur.execute(REFRESH_GOLD_SQL)

        counts = {
            "staging_rows": _count(cur, f"SELECT COUNT(*) FROM {STAGING_TABLE}"),
            "silver_rows": _count(cur, "SELECT COUNT(*) FROM FINNHUB_DW.SILVER.INT_FINNHUB_TRADES"),
            "gold_rows": _count(cur, f"SELECT COUNT(*) FROM {GOLD_DYNAMIC_TABLE}"),
            "semantic_rows": _count(
                cur, "SELECT COUNT(*) FROM FINNHUB_DW.SEMANTIC.SEM_TRADES_DAILY"
            ),
        }
        cur.close()
    finally:
        conn.close()

    result = {
        "parquet_files": len(keys),
        "put_files": put_count,
        "copy_results": [list(r) for r in copy_rows] if keys else [],
        "staging_merge": list(staging_merge) if staging_merge else [],
        **counts,
    }
    logger.info("Snowflake staging load complete: %s", result)
    return result
