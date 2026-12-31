# Flyway — Snowflake medallion objects

Flyway creates tables, views, dynamic tables, stages, and file formats inside `FINNHUB_DW`.
Terraform stays limited to warehouse, database, schemas, roles, and grants.
Airflow loads MinIO Parquet into staging. Downstream logic lives in Flyway SQL.

```text
flyway/
  flyway.toml
  sql/
    01_bronze/     file format, internal stage, stg_ table
    02_silver/     int_ view
    03_gold/       fct_ dynamic table
    04_semantic/   sem_ view
```

| Layer | Prefix | Object | Name |
|-------|--------|--------|------|
| Bronze | `stg_` | table | `BRONZE.STG_FINNHUB_TRADES` |
| Silver | `int_` | view | `SILVER.INT_FINNHUB_TRADES` |
| Gold | `fct_` | dynamic table | `GOLD.FCT_TRADES_DAILY` |
| Semantic | `sem_` | view | `SEMANTIC.SEM_TRADES_DAILY` |

Version numbers are unique across folders:

| Folder | Versions |
|--------|----------|
| `01_bronze` | `V1.0.x` |
| `02_silver` | `V1.1.x` |
| `03_gold` | `V1.2.x` |
| `04_semantic` | `V1.3.x` |

## Run migrations

```bash
export SNOWFLAKE_ORGANIZATION_NAME="RJDLJFQ"
export SNOWFLAKE_ACCOUNT_NAME="HJ63573"
export SNOWFLAKE_DATABASE="FINNHUB_DW"
export SNOWFLAKE_WAREHOUSE="FINNHUB_XSMALL_WH"
export SNOWFLAKE_FLYWAY_USER="TERRAFORM_SVC"
export SNOWFLAKE_FLYWAY_ROLE="ACCOUNTADMIN"
export SNOWFLAKE_PRIVATE_KEY_FILE="$HOME/.snowflake/finnhub-dev/rsa_key.p8"

cd flyway
flyway -environment=dev info
flyway -environment=dev migrate
```

`ACCOUNTADMIN` is used for the first migrate so Flyway can create `BRONZE.FLYWAY_SCHEMA_HISTORY`. Later runs can switch `SNOWFLAKE_FLYWAY_ROLE` to `FINNHUB_RW_ROLE` after that table exists and grants are confirmed.

## After migrate

```sql
SHOW FILE FORMATS IN SCHEMA FINNHUB_DW.BRONZE;
SHOW STAGES IN SCHEMA FINNHUB_DW.BRONZE;
SHOW TABLES IN SCHEMA FINNHUB_DW.BRONZE;
SHOW VIEWS IN SCHEMA FINNHUB_DW.SILVER;
SHOW DYNAMIC TABLES IN SCHEMA FINNHUB_DW.GOLD;
SHOW VIEWS IN SCHEMA FINNHUB_DW.SEMANTIC;
SELECT * FROM FINNHUB_DW.BRONZE.FLYWAY_SCHEMA_HISTORY ORDER BY "installed_rank";
```
