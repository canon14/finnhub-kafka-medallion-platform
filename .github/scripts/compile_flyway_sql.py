#!/usr/bin/env python3
"""Compile changed Flyway SQL in a PR Snowflake schema and keep it for inspection.

Builds only the objects changed in the pull request plus their downstream
dependents. Unchanged upstream objects are read from the live medallion
schemas. The CI schema stays in place after a successful compile and is dropped
when the pull request is closed.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from dataclasses import dataclass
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
OBJECT_REF_RE = re.compile(
    r"\bFINNHUB_DW\.(BRONZE|SILVER|GOLD|SEMANTIC)\.([A-Z0-9_]+)\b",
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
INSPECT_ROLE = "FINNHUB_RW_ROLE"


@dataclass(frozen=True)
class FlywayModel:
    path: Path
    kind: str
    name: str
    live_schema: str
    depends_on: frozenset[str]


def sanitize_pr_name(pr_name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9]+", "_", pr_name).strip("_").upper()
    if not cleaned:
        raise RuntimeError(f"PR name cannot be converted to a schema identifier: {pr_name}")
    return cleaned


def scratch_schema_name() -> str:
    explicit = os.environ.get("SNOWFLAKE_CI_SCHEMA", "").strip().upper()
    if explicit:
        name = explicit
    else:
        pr_name = (
            os.environ.get("GITHUB_PR_NAME", "").strip()
            or os.environ.get("GITHUB_HEAD_REF", "").strip()
            or "local"
        )
        name = f"CI_{sanitize_pr_name(pr_name)}"
    name = re.sub(r"[^A-Z0-9_]", "_", name.upper())
    if not SAFE_SCHEMA_RE.match(name):
        raise RuntimeError(f"Unsafe scratch schema name: {name}")
    return name


def rewrite_sql(sql: str, schema: str, database: str = "FINNHUB_DW") -> str:
    return LIVE_NAME_RE.sub(f"{database}.{schema}.", sql)


def rewrite_sql_for_selection(
    sql: str,
    schema: str,
    selected: set[str],
    database: str = "FINNHUB_DW",
) -> str:
    def replace(match: re.Match[str]) -> str:
        object_name = match.group(2).upper()
        if object_name in selected:
            return f"{database}.{schema}.{object_name}"
        return match.group(0)

    return OBJECT_REF_RE.sub(replace, sql)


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


def created_object_schemas(sql: str) -> list[tuple[str, str, str]]:
    objects: list[tuple[str, str, str]] = []
    for match in CREATE_RE.finditer(sql):
        kind = re.sub(r"\s+", " ", match.group(1).upper())
        parts = match.group(2).upper().split(".")
        name = parts[-1]
        live_schema = parts[-2] if len(parts) >= 2 else ""
        objects.append((kind, name, live_schema))
    return objects


def referenced_objects(sql: str) -> set[str]:
    return {match.group(2).upper() for match in OBJECT_REF_RE.finditer(sql)}


def parse_models(sql_root: Path = SQL_ROOT) -> dict[str, FlywayModel]:
    models: dict[str, FlywayModel] = {}
    for path in flyway_sql_files(sql_root):
        sql = path.read_text()
        created = created_object_schemas(sql)
        if len(created) != 1:
            raise RuntimeError(f"{path} must create exactly one object")
        kind, name, live_schema = created[0]
        if name in models:
            raise RuntimeError(f"Duplicate Flyway object name: {name}")
        depends_on = frozenset(referenced_objects(sql) - {name})
        models[name] = FlywayModel(
            path=path,
            kind=kind,
            name=name,
            live_schema=live_schema,
            depends_on=depends_on,
        )
    return models


def downstream_map(models: dict[str, FlywayModel]) -> dict[str, set[str]]:
    children = {name: set() for name in models}
    for model in models.values():
        for dependency in model.depends_on:
            if dependency in children:
                children[dependency].add(model.name)
    return children


def select_models(models: dict[str, FlywayModel], changed_paths: set[Path]) -> set[str]:
    selected = {
        model.name
        for model in models.values()
        if model.path.resolve() in {path.resolve() for path in changed_paths}
    }
    children = downstream_map(models)
    pending = list(selected)
    while pending:
        current = pending.pop()
        for child in children.get(current, ()):
            if child not in selected:
                selected.add(child)
                pending.append(child)
    return selected


def _git_changed_sql_files() -> list[Path] | None:
    base_ref = os.environ.get("GITHUB_BASE_REF", "main").strip() or "main"
    candidates = [f"origin/{base_ref}", base_ref]
    for candidate in candidates:
        result = subprocess.run(
            ["git", "diff", "--name-only", f"{candidate}...HEAD", "--", "flyway/sql"],
            cwd=ROOT,
            check=False,
            capture_output=True,
            text=True,
        )
        if result.returncode == 0:
            return [ROOT / line for line in result.stdout.splitlines() if line.strip()]
    return None


def changed_flyway_files(models: dict[str, FlywayModel]) -> list[Path]:
    override = os.environ.get("SNOWFLAKE_CI_CHANGED_FILES", "").strip()
    if override:
        return [ROOT / item.strip() for item in override.split(",") if item.strip()]
    if os.environ.get("SNOWFLAKE_CI_FULL", "").strip() == "1":
        return [model.path for model in models.values()]
    changed = _git_changed_sql_files()
    if changed is None:
        print("Could not diff Flyway SQL against the base branch; building every object")
        return [model.path for model in models.values()]
    return changed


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
        role=os.environ.get("SNOWFLAKE_FLYWAY_ROLE", "FINNHUB_FLYWAY_ROLE"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "FINNHUB_XSMALL_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "FINNHUB_DW"),
    )


def _show_names(cur, sql: str) -> set[str]:
    cur.execute(sql)
    cols = [col[0].lower() for col in cur.description]
    name_idx = cols.index("name") if "name" in cols else 1
    return {str(row[name_idx]).upper() for row in cur.fetchall()}


def _column_names(cur, table_name: str) -> list[str]:
    cur.execute(f"SHOW COLUMNS IN TABLE {table_name}")
    cols = [col[0].lower() for col in cur.description]
    name_idx = cols.index("column_name") if "column_name" in cols else 2
    return [str(row[name_idx]).upper() for row in cur.fetchall()]


def drop_schema(cur, database: str, schema: str) -> None:
    if not SAFE_SCHEMA_RE.match(schema):
        raise RuntimeError(f"Refusing to drop unsafe schema name: {schema}")
    print(f"Dropping scratch schema {database}.{schema}")
    cur.execute(f"DROP SCHEMA IF EXISTS {database}.{schema} CASCADE")


def drop_legacy_pr_schemas(cur, database: str) -> None:
    pr_number = os.environ.get("GITHUB_PR_NUMBER", "").strip()
    if not pr_number:
        return
    prefix = f"CI_PR_{pr_number}_"
    cur.execute(f"SHOW SCHEMAS LIKE '{prefix}%' IN DATABASE {database}")
    cols = [col[0].lower() for col in cur.description]
    name_idx = cols.index("name") if "name" in cols else 1
    for row in cur.fetchall():
        stale = str(row[name_idx]).upper()
        if SAFE_SCHEMA_RE.match(stale):
            drop_schema(cur, database, stale)


def live_table_exists(cur, database: str, schema: str, table: str) -> bool:
    names = _show_names(cur, f"SHOW TABLES LIKE '{table}' IN SCHEMA {database}.{schema}")
    return table.upper() in names


def hydrate_selected_tables(
    cur,
    database: str,
    schema: str,
    models: dict[str, FlywayModel],
    selected: set[str],
) -> None:
    for name in selected:
        model = models[name]
        if model.kind != "TABLE":
            continue
        live_table = f"{database}.{model.live_schema}.{model.name}"
        ci_table = f"{database}.{schema}.{model.name}"
        if not live_table_exists(cur, database, model.live_schema, model.name):
            print(f"No live table {live_table}; leaving {ci_table} empty")
            continue
        live_cols = set(_column_names(cur, live_table))
        ci_cols = [col for col in _column_names(cur, ci_table) if col in live_cols]
        if not ci_cols:
            raise RuntimeError(f"No shared columns between {live_table} and {ci_table}")
        column_sql = ", ".join(ci_cols)
        print(f"Copying live rows into {ci_table}")
        cur.execute(
            f"INSERT INTO {ci_table} ({column_sql}) SELECT {column_sql} FROM {live_table}"
        )


def refresh_dynamic_tables(
    cur,
    database: str,
    schema: str,
    objects: list[tuple[str, str]],
) -> None:
    for kind, name in objects:
        if kind != "DYNAMIC TABLE":
            continue
        fq_name = f"{database}.{schema}.{name}"
        print(f"Refreshing {fq_name}")
        cur.execute(f"ALTER DYNAMIC TABLE {fq_name} REFRESH")
        cur.execute(f"ALTER DYNAMIC TABLE {fq_name} SUSPEND")
        print(f"Suspended {fq_name} until the PR is closed")


def grant_inspect_access(cur, database: str, schema: str) -> None:
    role = os.environ.get("SNOWFLAKE_CI_INSPECT_ROLE", INSPECT_ROLE).strip() or INSPECT_ROLE
    statements = (
        f"GRANT USAGE ON SCHEMA {database}.{schema} TO ROLE {role}",
        f"GRANT SELECT ON ALL TABLES IN SCHEMA {database}.{schema} TO ROLE {role}",
        f"GRANT SELECT ON ALL VIEWS IN SCHEMA {database}.{schema} TO ROLE {role}",
        f"GRANT SELECT ON ALL DYNAMIC TABLES IN SCHEMA {database}.{schema} TO ROLE {role}",
    )
    for sql in statements:
        cur.execute(sql)
    print(f"Granted inspect access on {database}.{schema} to {role}")


def write_job_summary(database: str, schema: str, selected: set[str]) -> None:
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY", "").strip()
    if not summary_path:
        return
    objects = ", ".join(sorted(selected)) if selected else "(none)"
    Path(summary_path).write_text(
        "\n".join(
            [
                "## Snowflake CI schema",
                "",
                f"Inspect `{database}.{schema}` until this pull request is merged or closed.",
                "",
                f"Built objects: {objects}",
                "",
                "```sql",
                f"SHOW VIEWS IN SCHEMA {database}.{schema};",
                f"SHOW DYNAMIC TABLES IN SCHEMA {database}.{schema};",
                "```",
                "",
            ]
        )
    )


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


def compile_flyway_sql() -> str | None:
    database = os.environ.get("SNOWFLAKE_DATABASE", "FINNHUB_DW")
    schema = scratch_schema_name()
    models = parse_models()
    changed_paths = changed_flyway_files(models)
    selected = select_models(models, set(changed_paths))
    if not selected:
        print("No Flyway SQL changes detected; skipping Snowflake compile")
        return None

    selected_models = [
        models[name]
        for name in (model.name for model in models.values())
        if name in selected
    ]
    print("Selected CI objects: " + ", ".join(model.name for model in selected_models))
    rewritten_objects: list[tuple[str, str]] = []
    conn = snowflake_connect()
    succeeded = False
    try:
        cur = conn.cursor()
        drop_legacy_pr_schemas(cur, database)
        drop_schema(cur, database, schema)
        print(f"Creating scratch schema {database}.{schema}")
        cur.execute(f"CREATE TRANSIENT SCHEMA {database}.{schema}")
        try:
            for model in selected_models:
                original = model.path.read_text()
                rewritten = rewrite_sql_for_selection(original, schema, selected, database)
                deferred = referenced_objects(rewritten) - selected - {model.name}
                if deferred:
                    print(
                        f"Deferring upstream objects for {model.name}: "
                        + ", ".join(sorted(deferred))
                    )
                print(f"Compiling {model.path.relative_to(ROOT)}")
                cur.execute(rewritten)
                rewritten_objects.extend(created_objects(rewritten))
            hydrate_selected_tables(cur, database, schema, models, selected)
            refresh_dynamic_tables(cur, database, schema, rewritten_objects)
            verify_objects(cur, database, schema, rewritten_objects)
            grant_inspect_access(cur, database, schema)
            assert_live_objects(cur, database)
            succeeded = True
        finally:
            if not succeeded:
                drop_schema(cur, database, schema)
        cur.close()
    finally:
        conn.close()
    print(f"Snowflake compile check passed; inspect {database}.{schema} until the PR closes")
    write_job_summary(database, schema, selected)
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
