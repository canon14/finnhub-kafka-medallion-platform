#!/usr/bin/env python3
"""Compile Flyway SQL in a disposable Snowflake schema.

Rewrites live medallion object names into a scratch schema, executes every
current Flyway file in order, verifies the objects compile, then drops the
scratch schema. Live BRONZE/SILVER/GOLD/SEMANTIC objects are not modified.
"""

from __future__ import annotations

import os
import re
import sys
from pathlib import Path

from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization

ROOT = Path(__file__).resolve().parents[2]
SQL_ROOT = ROOT / "flyway" / "sql"
LIVE_SCHEMAS = ("BRONZE", "SILVER", "GOLD", "SEMANTIC")
LIVE_NAME_RE = re.compile(
    r"FINNHUB_DW\.(BRONZE|SILVER|GOLD|SEMANTIC)\.",
    re.IGNORECASE,
)
VERSION_RE = re.compile(r"^V(\d+(?:\.\d+)*)__", re.IGNORECASE)
CREATE_RE = re.compile(
    r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:TRANSIENT\s+)?"
    r"(FILE\s+FORMAT|STAGE|DYNAMIC\s+TABLE|TABLE|VIEW)\s+"
    r"(?:IF\s+NOT\s+EXISTS\s+)?([A-Z0-9_\.]+)",
    re.IGNORECASE,
)
SAFE_SCHEMA_RE = re.compile(r"^CI_[A-Z0-9_]+$")


def scratch_schema_name() -> str:
    explicit = os.environ.get("SNOWFLAKE_CI_SCHEMA", "").strip().upper()
    if explicit:
        name = explicit
    else:
        pr_number = os.environ.get("GITHUB_PR_NUMBER", "local").strip() or "local"
        run_id = os.environ.get("GITHUB_RUN_ID", "manual").strip() or "manual"
        name = f"CI_PR_{pr_number}_{run_id}"
    name = re.sub(r"[^A-Z0-9_]", "_", name.upper())
    if not SAFE_SCHEMA_RE.match(name):
        raise RuntimeError(f"Unsafe scratch schema name: {name}")
    return name


def rewrite_sql(sql: str, schema: str, database: str = "FINNHUB_DW") -> str:
    return LIVE_NAME_RE.sub(f"{database}.{schema}.", sql)


def _version_key(path: Path) -> tuple[int, ...]:
    match = VERSION_RE.match(path.name)
    if not match:
        raise RuntimeError(f"Bronze file is not versioned: {path.name}")
    return tuple(int(part) for part in match.group(1).split("."))


def flyway_sql_files(sql_root: Path = SQL_ROOT) -> list[Path]:
    bronze_dir = sql_root / "01_bronze"
    files = sorted(bronze_dir.glob("V*.sql"), key=_version_key)
    for folder in ("02_silver", "03_gold", "04_semantic"):
        files.extend(sorted((sql_root / folder).glob("R__*.sql")))
    if not files:
        raise RuntimeError(f"No Flyway SQL files found under {sql_root}")
    return files


def created_objects(sql: str) -> list[tuple[str, str]]:
    objects: list[tuple[str, str]] = []
    for match in CREATE_RE.finditer(sql):
        kind = re.sub(r"\s+", " ", match.group(1).upper())
        name = match.group(2).split(".")[-1].upper()
        objects.append((kind, name))
    return objects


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


def snowflake_connect():
    import snowflake.connector

    org = os.environ.get("SNOWFLAKE_ORGANIZATION_NAME", "").strip()
    account_name = os.environ.get("SNOWFLAKE_ACCOUNT_NAME", "").strip()
    if not org or not account_name:
        raise RuntimeError("Set SNOWFLAKE_ORGANIZATION_NAME and SNOWFLAKE_ACCOUNT_NAME")
    key_file = os.environ.get("SNOWFLAKE_PRIVATE_KEY_FILE", "").strip()
    if not key_file:
        raise RuntimeError("Set SNOWFLAKE_PRIVATE_KEY_FILE")
    return snowflake.connector.connect(
        account=f"{org}-{account_name}",
        user=os.environ["SNOWFLAKE_FLYWAY_USER"],
        private_key=load_private_key_bytes(key_file),
        role=os.environ.get("SNOWFLAKE_FLYWAY_ROLE", "ACCOUNTADMIN"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "FINNHUB_XSMALL_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "FINNHUB_DW"),
    )


def _show_names(cur, sql: str) -> set[str]:
    cur.execute(sql)
    cols = [col[0].lower() for col in cur.description]
    name_idx = cols.index("name") if "name" in cols else 1
    return {str(row[name_idx]).upper() for row in cur.fetchall()}


def drop_stale_pr_schemas(cur, database: str, schema: str) -> None:
    pr_number = os.environ.get("GITHUB_PR_NUMBER", "").strip()
    if not pr_number:
        return
    prefix = f"CI_PR_{pr_number}_"
    cur.execute(f"SHOW SCHEMAS LIKE '{prefix}%' IN DATABASE {database}")
    cols = [col[0].lower() for col in cur.description]
    name_idx = cols.index("name") if "name" in cols else 1
    for row in cur.fetchall():
        stale = str(row[name_idx]).upper()
        if stale != schema and SAFE_SCHEMA_RE.match(stale):
            print(f"Dropping leftover scratch schema {database}.{stale}")
            cur.execute(f"DROP SCHEMA IF EXISTS {database}.{stale} CASCADE")


def assert_live_objects(cur, database: str) -> None:
    live_checks = (
        f"SELECT COUNT(*) FROM {database}.BRONZE.STG_FINNHUB_TRADES",
        f"SELECT COUNT(*) FROM {database}.SILVER.INT_FINNHUB_TRADES",
        f"SELECT COUNT(*) FROM {database}.GOLD.FCT_TRADES_DAILY",
        f"SELECT COUNT(*) FROM {database}.SEMANTIC.SEM_TRADES_DAILY",
    )
    for sql in live_checks:
        cur.execute(sql)
        print(f"Live object still queryable: {sql} -> {cur.fetchone()[0]}")


def verify_objects(cur, database: str, schema: str, objects: list[tuple[str, str]]) -> None:
    present = {
        "FILE FORMAT": _show_names(cur, f"SHOW FILE FORMATS IN SCHEMA {database}.{schema}"),
        "STAGE": _show_names(cur, f"SHOW STAGES IN SCHEMA {database}.{schema}"),
        "TABLE": _show_names(cur, f"SHOW TABLES IN SCHEMA {database}.{schema}"),
        "DYNAMIC TABLE": _show_names(
            cur, f"SHOW DYNAMIC TABLES IN SCHEMA {database}.{schema}"
        ),
        "VIEW": _show_names(cur, f"SHOW VIEWS IN SCHEMA {database}.{schema}"),
    }
    missing = [
        f"{kind} {name}"
        for kind, name in objects
        if name not in present.get(kind, set())
    ]
    if missing:
        raise RuntimeError("Scratch schema is missing objects: " + ", ".join(missing))

    for kind, name in objects:
        if kind in {"TABLE", "DYNAMIC TABLE", "VIEW"}:
            cur.execute(f"SELECT COUNT(*) FROM {database}.{schema}.{name}")
            count = cur.fetchone()[0]
            print(f"Compiled {kind} {database}.{schema}.{name} ({count} rows)")
        else:
            print(f"Compiled {kind} {database}.{schema}.{name}")


def compile_flyway_sql() -> str:
    database = os.environ.get("SNOWFLAKE_DATABASE", "FINNHUB_DW")
    schema = scratch_schema_name()
    files = flyway_sql_files()
    rewritten_objects: list[tuple[str, str]] = []
    conn = snowflake_connect()
    try:
        cur = conn.cursor()
        drop_stale_pr_schemas(cur, database, schema)
        print(f"Creating scratch schema {database}.{schema}")
        cur.execute(f"CREATE TRANSIENT SCHEMA IF NOT EXISTS {database}.{schema}")
        try:
            for path in files:
                original = path.read_text()
                rewritten = rewrite_sql(original, schema, database)
                if LIVE_NAME_RE.search(rewritten):
                    raise RuntimeError(f"Live schema name remained in {path}")
                print(f"Compiling {path.relative_to(ROOT)}")
                cur.execute(rewritten)
                rewritten_objects.extend(created_objects(rewritten))
            verify_objects(cur, database, schema, rewritten_objects)
            assert_live_objects(cur, database)
        finally:
            print(f"Dropping scratch schema {database}.{schema}")
            cur.execute(f"DROP SCHEMA IF EXISTS {database}.{schema} CASCADE")
        cur.close()
    finally:
        conn.close()
    print("Snowflake compile check passed")
    return schema


def main() -> int:
    try:
        compile_flyway_sql()
    except Exception as exc:
        print(f"Snowflake compile check failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
