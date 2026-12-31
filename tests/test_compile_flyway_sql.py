import importlib.util
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / ".github" / "scripts" / "compile_flyway_sql.py"
SPEC = importlib.util.spec_from_file_location("compile_flyway_sql", SCRIPT)
assert SPEC and SPEC.loader
compile_flyway_sql = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(compile_flyway_sql)


def test_rewrite_sql_replaces_live_medallion_schemas() -> None:
    sql = (
        "CREATE OR REPLACE VIEW FINNHUB_DW.SILVER.INT_FINNHUB_TRADES AS "
        "SELECT * FROM FINNHUB_DW.BRONZE.STG_FINNHUB_TRADES"
    )
    rewritten = compile_flyway_sql.rewrite_sql(sql, "CI_KEEP_SCHEMA_UNTIL_MERGE")
    assert "FINNHUB_DW.CI_KEEP_SCHEMA_UNTIL_MERGE.INT_FINNHUB_TRADES" in rewritten
    assert "FINNHUB_DW.CI_KEEP_SCHEMA_UNTIL_MERGE.STG_FINNHUB_TRADES" in rewritten
    assert "FINNHUB_DW.SILVER." not in rewritten
    assert "FINNHUB_DW.BRONZE." not in rewritten


def test_scratch_schema_name_uses_pr_branch(monkeypatch) -> None:
    monkeypatch.delenv("SNOWFLAKE_CI_SCHEMA", raising=False)
    monkeypatch.setenv("GITHUB_PR_NAME", "ggozali_test_create_symbol_summary_semantic")
    assert (
        compile_flyway_sql.scratch_schema_name()
        == "CI_GGOZALI_TEST_CREATE_SYMBOL_SUMMARY_SEMANTIC"
    )


def test_scratch_schema_name_sanitizes_hyphens(monkeypatch) -> None:
    monkeypatch.delenv("SNOWFLAKE_CI_SCHEMA", raising=False)
    monkeypatch.setenv("GITHUB_PR_NAME", "ci/keep-schema-until-merge")
    assert compile_flyway_sql.scratch_schema_name() == "CI_CI_KEEP_SCHEMA_UNTIL_MERGE"


def test_flyway_sql_files_follow_medallion_order() -> None:
    files = [path.name for path in compile_flyway_sql.flyway_sql_files()]
    assert files[:3] == [
        "V1.0.0__bronze_file_format.sql",
        "V1.0.1__bronze_internal_stage.sql",
        "V1.0.2__bronze_stg_finnhub_trades.sql",
    ]
    assert files[3].startswith("R__02_")
    assert files[4].startswith("R__03_")
    assert all(name.startswith("R__04_") for name in files[5:])


def test_created_objects_reads_rewritten_view_name() -> None:
    sql = (
        "CREATE OR REPLACE VIEW FINNHUB_DW.CI_KEEP_SCHEMA_UNTIL_MERGE.SEM_TRADES_DAILY "
        "AS SELECT 1"
    )
    assert compile_flyway_sql.created_objects(sql) == [("VIEW", "SEM_TRADES_DAILY")]


def test_rewritten_flyway_files_leave_no_live_schema_names() -> None:
    for path in compile_flyway_sql.flyway_sql_files():
        rewritten = compile_flyway_sql.rewrite_sql(
            path.read_text(), "CI_KEEP_SCHEMA_UNTIL_MERGE"
        )
        assert compile_flyway_sql.LIVE_NAME_RE.search(rewritten) is None
        assert compile_flyway_sql.created_objects(rewritten)
