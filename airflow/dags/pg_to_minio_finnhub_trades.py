"""Airflow DAG: incremental Postgres landing → MinIO Parquet staging."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from warehouse.pg_to_minio import export_new_trades_to_minio


def _export(**context) -> dict:
    run_id = context["run_id"]
    logical = context.get("logical_date") or context.get("execution_date")
    run_ts = logical if logical is not None else datetime.now(timezone.utc)
    if run_ts.tzinfo is None:
        run_ts = run_ts.replace(tzinfo=timezone.utc)
    return export_new_trades_to_minio(run_id=run_id, run_ts=run_ts)


with DAG(
    dag_id="pg_to_minio_finnhub_trades",
    description="Export new raw_finnhub_trades rows to MinIO staging Parquet",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "finnhub",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["finnhub", "minio", "bronze"],
) as dag:
    PythonOperator(
        task_id="export_new_trades_to_minio",
        python_callable=_export,
    )
