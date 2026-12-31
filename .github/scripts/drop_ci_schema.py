#!/usr/bin/env python3
"""Drop the PR inspection schema after the pull request is closed."""

from __future__ import annotations

import os
import sys

from compile_flyway_sql import drop_schema, scratch_schema_name, snowflake_connect


def main() -> int:
    database = os.environ.get("SNOWFLAKE_DATABASE", "FINNHUB_DW")
    schema = scratch_schema_name()
    conn = snowflake_connect()
    try:
        cur = conn.cursor()
        drop_schema(cur, database, schema)
        cur.close()
    except Exception as exc:
        print(f"Drop CI schema failed: {exc}", file=sys.stderr)
        return 1
    finally:
        conn.close()
    print(f"Dropped {database}.{schema}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
