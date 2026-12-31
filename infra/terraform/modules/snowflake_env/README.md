# snowflake_env

Snowflake infrastructure for the Finnhub medallion warehouse. This module does **not** create tables, views, stages, or file formats.

## Creates

| Object | Default name |
|--------|----------------|
| Database | `FINNHUB_DW` |
| Schemas | `BRONZE`, `SILVER`, `GOLD`, `SEMANTIC` |
| Warehouse | `FINNHUB_XSMALL_WH` (X-Small, auto-suspend 60s) |
| Roles | `FINNHUB_RW_ROLE`, `FINNHUB_FLYWAY_ROLE` |

Schema grants let both roles create tables, dynamic tables, views, stages, and file formats later. `FINNHUB_FLYWAY_ROLE` also receives `CREATE SCHEMA` on the database so CI can build `CI_<pr_name>` schemas. Existing Flyway objects are owned by `FINNHUB_FLYWAY_ROLE`.

## Smoke test (Snowsight)

```sql
USE ROLE FINNHUB_RW_ROLE;
USE WAREHOUSE FINNHUB_XSMALL_WH;
USE DATABASE FINNHUB_DW;
SHOW SCHEMAS;
```
