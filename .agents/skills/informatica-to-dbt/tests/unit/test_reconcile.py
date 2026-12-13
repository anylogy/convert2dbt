from __future__ import annotations

import subprocess

import duckdb
import pytest

from inf2dbt.reconcile.canonicalizer import (
    NULL_SENTINEL,
    ColumnSpec,
    build_row_hash_expression,
    canonicalize_column_expr,
    normalize_logical_type,
    sort_canonical_columns,
)
from inf2dbt.reconcile.query_builder import (
    ReconcileSuiteConfig,
    TableReconcileSpec,
    ThresholdRule,
    build_count_and_aggregates_query,
    build_keyed_diff_query,
    build_row_hash_multiset_query,
)
from inf2dbt.reconcile.reladiff_adapter import build_reladiff_command, run_reladiff
from inf2dbt.reconcile.runner import execute_reconcile_suite, run_duckdb_reconciliation


def test_canonicalizer_sorting_null_sentinel_and_cross_dialect_transforms() -> None:
    cols = [
        ColumnSpec(name='"Z_Col"', logical_type="STRING"),
        ColumnSpec(name="[a_col]", logical_type="DATE"),
        ColumnSpec(name="`m_ts`", logical_type="TIMESTAMP"),
        ColumnSpec(name="amt", logical_type="DECIMAL", scale=2),
    ]
    ordered = sort_canonical_columns(cols)
    assert [c.name for c in ordered] == ["[a_col]", "amt", "`m_ts`", '"Z_Col"']

    s_default = canonicalize_column_expr(ColumnSpec(name="c1", logical_type="STRING"), "postgres")
    assert NULL_SENTINEL in s_default
    assert "TRIM" not in s_default
    assert "RTRIM(" in canonicalize_column_expr(
        ColumnSpec(name="c1", logical_type="STRING", raw_type="CHAR(8)"), "postgres"
    )

    s_ora = canonicalize_column_expr(
        ColumnSpec(name="c1", logical_type="STRING"),
        "oracle",
        oracle_empty_as_null=True,
    )
    assert "= '')" in s_ora and NULL_SENTINEL in s_ora

    assert "YYYY-MM-DD" in canonicalize_column_expr(
        ColumnSpec(name="d1", logical_type="DATE"), "postgres"
    )
    tz_col = ColumnSpec(name="t1", logical_type="TIMESTAMP", raw_type="TIMESTAMP WITH TIME ZONE")
    assert "AT TIME ZONE 'UTC'" in canonicalize_column_expr(tz_col, "postgres")
    assert "SYS_EXTRACT_UTC" in canonicalize_column_expr(tz_col, "oracle")
    assert "%Y-%m-%d" in canonicalize_column_expr(
        ColumnSpec(name="d1", logical_type="DATE"), "duckdb"
    )

    h_duck = build_row_hash_expression(cols, dialect="duckdb", algorithm="sha256")
    assert h_duck.startswith("sha256(CONCAT_WS('|', ")
    h_td = build_row_hash_expression(
        cols,
        dialect="teradata",
        hash_expression_override="SYSLIB.SHA256({payload})",
    )
    assert h_td.startswith("SYSLIB.SHA256(")
    assert " || '|' || " in h_td

    assert normalize_logical_type("NUMBER(10, 0)") == ("INTEGER", 0)
    assert normalize_logical_type("NUMERIC(18, 4)") == ("DECIMAL", 4)
    assert normalize_logical_type("TIMESTAMP WITH TIME ZONE") == ("TIMESTAMP", None)


def test_duckdb_null_vs_empty_string_never_collide() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t1 (id INT, val VARCHAR)")
    con.execute("INSERT INTO t1 VALUES (1, NULL), (2, ''), (3, '  abc  ')")
    cols = [
        ColumnSpec(name="id", logical_type="INTEGER"),
        ColumnSpec(name="val", logical_type="STRING"),
    ]
    h_expr = build_row_hash_expression(cols, dialect="duckdb")
    rows = con.execute(f"SELECT id, {h_expr} FROM t1 ORDER BY id").fetchall()
    assert rows[0][1] != rows[1][1]
    assert len(rows[0][1]) == 64
    con.close()


def test_query_builders_thresholds_filters_and_column_mapping() -> None:
    cols = [
        ColumnSpec(name="id", logical_type="INTEGER"),
        ColumnSpec(name="score", logical_type="FLOAT"),
        ColumnSpec(name="etl_load_ts", logical_type="TIMESTAMP"),
    ]
    spec = TableReconcileSpec(
        model_name="fct_scores",
        source_table="legacy.fct_scores",
        target_table="dbt.fct_scores",
        join_columns=["id"],
        drop_columns=["etl_load_ts"],
        threshold_columns={"score": ThresholdRule(reason="test tolerance", abs_tol=0.01)},
        source_filter="id > 0",
        target_filter="id > 0",
    )
    q_cnt = build_count_and_aggregates_query(
        spec.source_table,
        cols,
        join_columns=spec.join_columns,
        drop_columns=spec.drop_columns,
        filter_sql=spec.source_filter,
    )
    assert "WHERE id > 0" in q_cnt
    assert "etl_load_ts" not in q_cnt
    assert "_distinct_key_count" in q_cnt

    q_row = build_row_hash_multiset_query(
        spec.source_table,
        cols,
        drop_columns=spec.drop_columns,
        threshold_columns=spec.threshold_columns,
        filter_sql=spec.source_filter,
    )
    assert "etl_load_ts" not in q_row
    assert '"score"' not in q_row

    q_diff = build_keyed_diff_query(spec, cols, cols)
    assert "FULL OUTER JOIN" in q_diff
    assert "0.01" in q_diff
    assert "LIMIT 50" in q_diff


def test_reladiff_adapter_command_and_mocked_results() -> None:
    spec = TableReconcileSpec(
        model_name="dim_cust",
        source_table="legacy.dim_cust",
        target_table="dbt.dim_cust",
        join_columns=["cust_id"],
        source_connection="postgresql://u:p@localhost/legacy",
        target_connection="postgresql://u:p@localhost/dbt",
        sample_limit=25,
    )
    cmd = build_reladiff_command(spec, compare_columns=["name", "status"])
    assert "-k" in cmd and "cust_id" in cmd
    assert "--limit" in cmd and "25" in cmd

    def _pass_runner(c: list[str]) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(c, 0, stdout="", stderr="")

    res_ok = run_reladiff(spec, reladiff_executable="reladiff", runner=_pass_runner)
    assert res_ok.matched is True
    assert res_ok.mismatch_count == 0
    assert res_ok.diagnostics == []

    def _diff_runner(c: list[str]) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(c, 1, stdout="- 42, Alice\n+ 42, Alicia\n", stderr="")

    res_fail = run_reladiff(spec, reladiff_executable="reladiff", runner=_diff_runner)
    assert res_fail.matched is False
    assert res_fail.mismatch_count == 2
    assert any(d.code == "INF-REC-003" for d in res_fail.diagnostics)


def test_duckdb_reconciliation_catches_schema_and_tolerance_diffs() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE SCHEMA legacy; CREATE SCHEMA target;")
    con.execute("CREATE TABLE legacy.t_ok (id INT, amt DOUBLE, note VARCHAR)")
    con.execute("CREATE TABLE target.t_ok (id INT, amt DOUBLE, note VARCHAR)")
    con.execute("INSERT INTO legacy.t_ok VALUES (1, 10.0000, '  hi  '), (2, 20.5000, NULL)")
    con.execute("INSERT INTO target.t_ok VALUES (1, 10.0005, '  hi  '), (2, 20.5000, NULL)")

    suite_ok = ReconcileSuiteConfig(
        engine="duckdb",
        tier="all",
        tables=[
            TableReconcileSpec(
                model_name="t_ok",
                source_table="legacy.t_ok",
                target_table="target.t_ok",
                join_columns=["id"],
                threshold_columns={"amt": ThresholdRule(reason="test tolerance", abs_tol=0.001)},
            )
        ],
    )
    res_ok = run_duckdb_reconciliation(suite_ok, con=con)
    assert res_ok.passed is True
    assert [r.tier for r in res_ok.tier_results] == ["schema", "count", "row", "data"]

    con.execute("CREATE TABLE target.t_bad_schema (id INT, wrong_col VARCHAR)")
    suite_bad = ReconcileSuiteConfig(
        engine="duckdb",
        tier="all",
        tables=[
            TableReconcileSpec(
                model_name="t_bad_schema",
                source_table="legacy.t_ok",
                target_table="target.t_bad_schema",
                join_columns=["id"],
            )
        ],
    )
    res_bad = run_duckdb_reconciliation(suite_bad, con=con)
    assert res_bad.passed is False
    assert [(r.tier, r.verdict) for r in res_bad.tier_results] == [
        ("schema", "FAIL"),
        ("count", "NOT_RUN"),
        ("row", "NOT_RUN"),
        ("data", "NOT_RUN"),
    ]
    assert any(d.code == "INF-REC-001" for d in res_bad.diagnostics)

    mode_a = execute_reconcile_suite(suite_ok, engine="audit-helper-ext")
    assert mode_a.passed is False
    assert mode_a.status == "NOT_RUN"
    assert len(mode_a.emitted_files) == 1
    assert "audit_helper_ext.compare_all_columns" in mode_a.emitted_files[0].content
    con.close()
    assert pytest is not None
