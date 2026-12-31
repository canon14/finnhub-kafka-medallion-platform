# snowflake_env

Snowflake infrastructure for the Finnhub medallion warehouse. This module does **not** create tables, views, stages, or file formats.

## Creates

| Object | Default name |
|--------|----------------|
| Database | `FINNHUB_DW` |
| Schemas | `BRONZE`, `SILVER`, `GOLD`, `SEMANTIC` |
| Warehouse | `FINNHUB_XSMALL_WH` (X-Small, auto-suspend 60s) |
| Role | `FINNHUB_RW_ROLE` |

Schema grants let `FINNHUB_RW_ROLE` create tables, dynamic tables, views, stages, and file formats later. Future grants cover objects created after apply.

## Smoke test (Snowsight)

```sql
USE ROLE FINNHUB_RW_ROLE;
USE WAREHOUSE FINNHUB_XSMALL_WH;
USE DATABASE FINNHUB_DW;
SHOW SCHEMAS;
```
