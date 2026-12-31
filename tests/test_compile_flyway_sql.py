import importlib.util
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / ".github" / "scripts" / "compile_flyway_sql.py"
SPEC = importlib.util.spec_from_file_location("compile_flyway_sql", SCRIPT)
assert SPEC and SPEC.loader
compile_flyway_sql = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = compile_flyway_sql
SPEC.loader.exec_module(compile_flyway_sql)

SQL_ROOT = Path(__file__).resolve().parents[1] / "flyway" / "sql"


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


def test_symbol_summary_depends_only_on_daily_semantic_view() -> None:
    models = compile_flyway_sql.parse_models()
    assert models["SEM_TRADES_SYMBOL_SUMMARY"].depends_on == frozenset({"SEM_TRADES_DAILY"})
    assert models["FCT_TRADES_DAILY"].depends_on == frozenset({"INT_FINNHUB_TRADES"})
    assert models["MINIO_LANDING"].depends_on == frozenset({"FINNHUB_PARQUET"})


def test_semantic_only_change_selects_that_view() -> None:
    models = compile_flyway_sql.parse_models()
    changed = {SQL_ROOT / "04_semantic" / "R__04_semantic_sem_trades_symbol_summary.sql"}
    assert compile_flyway_sql.select_models(models, changed) == {"SEM_TRADES_SYMBOL_SUMMARY"}


def test_gold_change_selects_gold_and_semantic_dependents() -> None:
    models = compile_flyway_sql.parse_models()
    changed = {SQL_ROOT / "03_gold" / "R__03_gold_fct_trades_daily.sql"}
    assert compile_flyway_sql.select_models(models, changed) == {
        "FCT_TRADES_DAILY",
        "SEM_TRADES_DAILY",
        "SEM_TRADES_SYMBOL_SUMMARY",
    }


def test_silver_change_selects_downstream_models() -> None:
    models = compile_flyway_sql.parse_models()
    changed = {SQL_ROOT / "02_silver" / "R__02_silver_int_finnhub_trades.sql"}
    assert compile_flyway_sql.select_models(models, changed) == {
        "INT_FINNHUB_TRADES",
        "FCT_TRADES_DAILY",
        "SEM_TRADES_DAILY",
        "SEM_TRADES_SYMBOL_SUMMARY",
    }


def test_file_format_change_selects_stage_only() -> None:
    models = compile_flyway_sql.parse_models()
    changed = {SQL_ROOT / "01_bronze" / "V1.0.0__bronze_file_format.sql"}
    assert compile_flyway_sql.select_models(models, changed) == {
        "FINNHUB_PARQUET",
        "MINIO_LANDING",
    }


def test_selective_rewrite_defers_unchanged_upstream() -> None:
    sql = (
        "CREATE OR REPLACE VIEW FINNHUB_DW.SEMANTIC.SEM_TRADES_SYMBOL_SUMMARY AS "
        "SELECT * FROM FINNHUB_DW.SEMANTIC.SEM_TRADES_DAILY"
    )
    rewritten = compile_flyway_sql.rewrite_sql_for_selection(
        sql,
        "CI_DEPENDENCY_AWARE_COMPILE",
        {"SEM_TRADES_SYMBOL_SUMMARY"},
    )
    assert "FINNHUB_DW.CI_DEPENDENCY_AWARE_COMPILE.SEM_TRADES_SYMBOL_SUMMARY" in rewritten
    assert "FINNHUB_DW.SEMANTIC.SEM_TRADES_DAILY" in rewritten
    assert "FINNHUB_DW.CI_DEPENDENCY_AWARE_COMPILE.SEM_TRADES_DAILY" not in rewritten


def test_selective_rewrite_points_selected_downstream_to_ci() -> None:
    sql = (
        "CREATE OR REPLACE VIEW FINNHUB_DW.SEMANTIC.SEM_TRADES_DAILY AS "
        "SELECT * FROM FINNHUB_DW.GOLD.FCT_TRADES_DAILY"
    )
    rewritten = compile_flyway_sql.rewrite_sql_for_selection(
        sql,
        "CI_DEPENDENCY_AWARE_COMPILE",
        {"FCT_TRADES_DAILY", "SEM_TRADES_DAILY"},
    )
    assert "FINNHUB_DW.CI_DEPENDENCY_AWARE_COMPILE.SEM_TRADES_DAILY" in rewritten
    assert "FINNHUB_DW.CI_DEPENDENCY_AWARE_COMPILE.FCT_TRADES_DAILY" in rewritten
    assert "FINNHUB_DW.GOLD.FCT_TRADES_DAILY" not in rewritten
