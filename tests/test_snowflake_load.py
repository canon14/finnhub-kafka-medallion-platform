from warehouse.snowflake_load import (
    GOLD_DYNAMIC_TABLE,
    STAGING_TABLE,
    LoadSettings,
    dataset_prefix,
    is_parquet_key,
    put_sql,
    stage_dir_for_key,
)


def _settings() -> LoadSettings:
    return LoadSettings(
        minio_endpoint="http://minio:9000",
        minio_access_key="finnhub_minio",
        minio_secret_key="x",
        minio_bucket="finnhub-staging",
        staging_prefix="staging/",
        snowflake_account="org-account",
        snowflake_user="TERRAFORM_SVC",
        snowflake_role="FINNHUB_RW_ROLE",
        snowflake_warehouse="FINNHUB_XSMALL_WH",
        snowflake_database="FINNHUB_DW",
        snowflake_private_key_file="/run/secrets/snowflake_rsa_key.p8",
    )


def test_dataset_prefix_uses_staging_and_dataset() -> None:
    assert dataset_prefix(_settings()) == "staging/finnhub_trades/"


def test_is_parquet_key_skips_success_markers() -> None:
    assert is_parquet_key("staging/finnhub_trades/dt=2026-12-31/part-00000.parquet")
    assert not is_parquet_key("staging/finnhub_trades/dt=2026-12-31/_SUCCESS")


def test_stage_dir_mirrors_minio_key_parent() -> None:
    key = (
        "staging/finnhub_trades/dt=2026-12-31/hour=15/"
        "run_id=scheduled__2026-12-31T15_00_00_00_00/part-00000.parquet"
    )
    assert stage_dir_for_key(key) == (
        "staging/finnhub_trades/dt=2026-12-31/hour=15/"
        "run_id=scheduled__2026-12-31T15_00_00_00_00/"
    )


def test_put_sql_keeps_parquet_uncompressed_on_stage_path() -> None:
    key = "staging/finnhub_trades/dt=2026-12-31/hour=15/run_id=abc/part-00000.parquet"
    sql = put_sql("/tmp/part-00000.parquet", key)
    assert sql.startswith("PUT file:///tmp/part-00000.parquet ")
    assert "@FINNHUB_DW.BRONZE.MINIO_LANDING/staging/finnhub_trades/" in sql
    assert "AUTO_COMPRESS=FALSE" in sql
    assert "OVERWRITE=FALSE" in sql


def test_staging_and_gold_objects_use_layer_prefixes() -> None:
    assert STAGING_TABLE == "FINNHUB_DW.BRONZE.STG_FINNHUB_TRADES"
    assert GOLD_DYNAMIC_TABLE == "FINNHUB_DW.GOLD.FCT_TRADES_DAILY"
