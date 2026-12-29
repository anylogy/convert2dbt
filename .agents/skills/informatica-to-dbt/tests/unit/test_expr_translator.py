from __future__ import annotations

import sqlglot

from inf2dbt.convert.expr_translator import (
    TODO_MARKER,
    map_informatica_datatype,
    strip_jinja_for_sqlglot,
    translate_expression,
    transpile_sql_override,
    use_session_timezone,
)
from inf2dbt.models.diagnostics import ErrorSeverity


def test_iif_isnull_coalesce_and_decode_lowering() -> None:
    r1 = translate_expression("IIF(ISNULL(x), 'UNKNOWN', x)", target_dialect="postgres")
    assert r1.diagnostics == []
    assert "COALESCE(x, 'UNKNOWN')" in r1.sql

    r2 = translate_expression(
        "DECODE(TRUE, a > 10, 'HIGH', a > 5, 'MED', 'LOW')",
        target_dialect="postgres",
    )
    assert r2.diagnostics == []
    assert "CASE WHEN a > 10 THEN 'HIGH' WHEN a > 5 THEN 'MED' ELSE 'LOW' END" in r2.sql

    r3 = translate_expression(
        "DECODE(status_cd, 'A', 'Active', 'I', 'Inactive', 'Other')",
        target_dialect="duckdb",
    )
    assert r3.diagnostics == []
    assert (
        "CASE status_cd WHEN 'A' THEN 'Active' WHEN 'I' THEN 'Inactive' ELSE 'Other' END" in r3.sql
    )


def test_functional_in_date_and_string_helpers() -> None:
    expr = "DECODE(TRUE, IN(GVT_NOA_CODE, '840', '841', '842', 0), 'Y', 'N')"
    res = translate_expression(expr, target_dialect="postgres")
    assert res.diagnostics == []
    assert "GVT_NOA_CODE IN ('840', '841', '842')" in res.sql
    sqlglot.parse_one(res.sql, read="postgres")

    r_diff = translate_expression("DATE_DIFF(SYSDATE, hired_date, 'DAY')", target_dialect="duckdb")
    assert r_diff.diagnostics == []
    sqlglot.parse_one(r_diff.sql, read="duckdb")

    with use_session_timezone("UTC"):
        r_add = translate_expression(
            "ADD_TO_DATE(SESSSTARTTIME, 'D', -10)", target_dialect="postgres"
        )
    assert r_add.diagnostics == []
    assert "{{ run_started_at" in r_add.sql
    sqlglot.parse_one(strip_jinja_for_sqlglot(r_add.sql), read="postgres")

    r_spaces = translate_expression("IIF(IS_SPACES(col1), NULL, col1)", target_dialect="postgres")
    assert r_spaces.diagnostics == []
    sqlglot.parse_one(r_spaces.sql, read="postgres")


def test_comments_vars_conditional_agg_and_unconnected_lookup() -> None:
    r_comment = translate_expression(
        "RECORD_TYPE_FLAG = 'D'\n\n--RECORD_TYPE_FLAG = 'H' OR",
        target_dialect="postgres",
    )
    assert r_comment.diagnostics == []
    assert r_comment.sql == "RECORD_TYPE_FLAG = 'D'"

    r_var = translate_expression("first_name != $$VAR100", target_dialect="postgres")
    assert "{{ var('var100') }}" in r_var.sql

    r_agg = translate_expression("SUM(amount, flag = 'Y')", target_dialect="postgres")
    assert r_agg.diagnostics == []
    assert "CASE WHEN flag = 'Y' THEN amount END" in r_agg.sql

    r_lkp = translate_expression(":LKP.LKP_EMP(emp_id)", target_dialect="postgres")
    assert any(
        d.code == "INF-GEN-001" and d.severity == ErrorSeverity.ERROR for d in r_lkp.diagnostics
    )
    assert TODO_MARKER in r_lkp.sql
    sqlglot.parse_one(r_lkp.sql, read="postgres")


def test_sql_override_transpilation_and_parse_errors() -> None:
    oracle_sql = "SELECT NVL(A.COL1, 'X') AS COL1, SYSDATE AS RUN_DT FROM MY_TBL A"
    res = transpile_sql_override(
        oracle_sql,
        source_dialect="Oracle",
        target_dialect="postgres",
    )
    assert res.diagnostics == []
    assert "COALESCE" in res.sql.upper()
    sqlglot.parse_one(res.sql, read="postgres")

    bad = transpile_sql_override(
        "SELECT FROM WHERE (((",
        source_dialect="Oracle",
        target_dialect="postgres",
        source_artifact="F/m_bad",
    )
    assert any(d.code == "INF-PRS-001" for d in bad.diagnostics)

    assert (
        map_informatica_datatype("decimal", "postgres", precision=12, scale=2) == "numeric(12, 2)"
    )
    assert map_informatica_datatype("string", "spark") == "string"
