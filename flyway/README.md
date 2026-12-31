# Flyway — Snowflake medallion objects

Flyway creates tables, views, dynamic tables, stages, and file formats inside `FINNHUB_DW`.
Terraform stays limited to warehouse, database, schemas, roles, and grants.
Airflow loads MinIO Parquet into staging. Downstream logic lives in Flyway SQL.

```text
flyway/
  flyway.toml
  sql/
    01_bronze/     V: file format, internal stage, stg_ table
    02_silver/     R: int_ view
    03_gold/       R: fct_ dynamic table
    04_semantic/   R: sem_ view
```

| Layer | Prefix | Object | Name | Flyway |
|-------|--------|--------|------|--------|
| Bronze | `stg_` | table | `BRONZE.STG_FINNHUB_TRADES` | `V` |
| Silver | `int_` | view | `SILVER.INT_FINNHUB_TRADES` | `R` |
| Gold | `fct_` | dynamic table | `GOLD.FCT_TRADES_DAILY` | `R` |
| Semantic | `sem_` | view | `SEMANTIC.SEM_TRADES_DAILY` | `R` |

Bronze stays versioned because tables, stages, and file formats keep state. Silver, gold, and semantic are repeatable `CREATE OR REPLACE` definitions. Flyway runs pending `V` files first, then reruns any `R` file whose checksum changed.

Repeatable files run in description order, so the names keep silver before gold before semantic:

| Folder | Files |
|--------|-------|
| `01_bronze` | `V1.0.x__...` and later bronze alters such as `V1.4.0__...` |
| `02_silver` | `R__02_silver_int_finnhub_trades.sql` |
| `03_gold` | `R__03_gold_fct_trades_daily.sql` |
| `04_semantic` | `R__04_semantic_sem_trades_daily.sql` |

Edit an `R__` file in place when a downstream definition changes. Add a new bronze `V` file when `STG_FINNHUB_TRADES` needs an `ALTER`.

## Run migrations

```bash
export SNOWFLAKE_ORGANIZATION_NAME="YOUR_ORG"
export SNOWFLAKE_ACCOUNT_NAME="YOUR_ACCOUNT"
export SNOWFLAKE_DATABASE="FINNHUB_DW"
export SNOWFLAKE_WAREHOUSE="FINNHUB_XSMALL_WH"
export SNOWFLAKE_FLYWAY_USER="TERRAFORM_SVC"
export SNOWFLAKE_FLYWAY_ROLE="FINNHUB_FLYWAY_ROLE"
export SNOWFLAKE_PRIVATE_KEY_FILE="$HOME/.snowflake/finnhub-dev/rsa_key.p8"

cd flyway
flyway -environment=dev info
flyway -environment=dev migrate
```

Apply Terraform before the first Flyway run. Terraform creates `FINNHUB_FLYWAY_ROLE`, grants it object privileges, and transfers ownership of existing Flyway objects so this role can run `CREATE OR REPLACE`. Do not use `ACCOUNTADMIN` for Flyway or CI.

After this repo’s CI/CD is enabled, merge Flyway changes to `main` and GitHub Actions runs `flyway migrate`. Laptop migrate remains available for local debugging.

CI lints `flyway/sql` with SQLFluff using the Snowflake dialect. Format locally with `sqlfluff fix flyway/sql` before opening a PR.

On pull requests, CI compiles the changed Flyway objects and their downstream dependents in `FINNHUB_DW.CI_<pr_name>`, and reads unchanged upstream objects from the live schemas. That CI schema stays in place so you can query it. Live medallion objects are not migrated until the PR lands on `main`. After the PR is merged or closed, GitHub Actions drops the CI schema.

The full CI/CD design, including schema naming, defer, inspection SQL, and required checks, is in [`.github/CICD.md`](../.github/CICD.md).

If an already applied bronze `V` file is reformatted, Flyway checksums change. After that change is on `main`, run `flyway -environment=dev repair` once so `BRONZE.FLYWAY_SCHEMA_HISTORY` matches the reformatted files, then `migrate` / `validate`.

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
