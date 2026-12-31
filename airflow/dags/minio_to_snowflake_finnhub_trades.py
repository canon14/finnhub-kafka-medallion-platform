"""Airflow DAG: MinIO Parquet → Snowflake staging, then refresh gold."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from warehouse.snowflake_load import load_minio_to_snowflake


def _load(**_context) -> dict:
    return load_minio_to_snowflake()


with DAG(
    dag_id="minio_to_snowflake_finnhub_trades",
    description="PUT MinIO Parquet into Snowflake staging and refresh gold",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "finnhub",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["finnhub", "snowflake", "staging", "gold"],
) as dag:
    PythonOperator(
        task_id="load_minio_to_snowflake",
        python_callable=_load,
    )
