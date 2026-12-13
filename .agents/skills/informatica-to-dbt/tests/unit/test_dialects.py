from __future__ import annotations

import duckdb
import sqlglot
from sqlglot import exp
from sqlglot.errors import ErrorLevel

from inf2dbt.convert import expr_translator
from inf2dbt.convert.dialects import (
    DuckDBLocal,
    InfaCondAgg,
    InfaDateDiff,
    InfaPrefixIn,
    InfaSystimestamp,
    InformaticaDialect,
    OracleExadata19c,
)
from inf2dbt.convert.expr_translator import translate_expression


def test_legacy_string_rewriters_and_raw_splices_are_removed() -> None:
    removed = (
        "_strip_comments_outside_strings",
        "_rewrite_functional_in",
        "_rewrite_decode_calls",
        "_rewrite_conditional_aggregates",
        "_rename_calls_outside_literals",
        "_MAX_TRANSFORM_PASSES",
        "_raw",
        "_RAW_SQL_TOKEN",
    )
    for name in removed:
        assert not hasattr(expr_translator, name), f"{name} must not remain in expr_translator"


def test_prefix_and_infix_in_together() -> None:
    src = "IN(status, 'Ab', 'Cd', 0) AND col IN ('X', 'Y')"
    parsed = sqlglot.parse_one(src, read=InformaticaDialect)
    assert any(isinstance(n, InfaPrefixIn) for n in parsed.walk())
    assert any(isinstance(n, exp.In) for n in parsed.walk())

    res = translate_expression(src, target_dialect="duckdb")
    assert res.diagnostics == []
    assert "(LOWER(status) IN ('ab', 'cd'))" in res.sql
    assert "col IN ('X', 'Y')" in res.sql
    got = duckdb.sql(
        f"SELECT {res.sql} FROM (SELECT 'aB' AS status, 'X' AS col)"
    ).fetchall()[0][0]
    assert got is True

    nested = translate_expression(
        "IIF(NOT IN(status, 'A', 'B'), SUM(amt, flag = 1), 0)",
        target_dialect="oracle",
    )
    assert nested.diagnostics == []
    assert "CASE WHEN flag = 1 THEN amt END" in nested.sql
    assert "status IN ('A', 'B')" in nested.sql


def test_decode_true_and_null_matching_via_decode_case() -> None:
    parsed = sqlglot.parse_one("DECODE(TRUE, a > 1, 'X', 'Y')", read=InformaticaDialect)
    assert isinstance(parsed, exp.DecodeCase)

    r_true = translate_expression(
        "DECODE(TRUE, a > 1, 'X', a = 1, 'E', 'Y')", target_dialect="oracle"
    )
    assert r_true.diagnostics == []
    assert r_true.sql == "CASE WHEN a > 1 THEN 'X' WHEN a = 1 THEN 'E' ELSE 'Y' END"

    r_null = translate_expression(
        "DECODE(x, NULL, 'empty', 'a', 'hit', 'miss')", target_dialect="duckdb"
    )
    assert r_null.diagnostics == []
    assert duckdb.sql(
        f"SELECT {r_null.sql} FROM (SELECT CAST(NULL AS VARCHAR) AS x)"
    ).fetchall()[0][0] == "empty"


def test_conditional_and_standard_aggregates() -> None:
    p_cond = sqlglot.parse_one("SUM(amt, flag = 1)", read=InformaticaDialect)
    assert isinstance(p_cond, InfaCondAgg)

    p_std = sqlglot.parse_one("SUM(amt)", read=InformaticaDialect)
    assert isinstance(p_std, exp.Sum)

    p_dist = sqlglot.parse_one("SUM(DISTINCT amt)", read=InformaticaDialect)
    assert isinstance(p_dist, exp.Sum) and isinstance(p_dist.this, exp.Distinct)

    p_star = sqlglot.parse_one("COUNT(*)", read=InformaticaDialect)
    assert isinstance(p_star, exp.Count) and isinstance(p_star.this, exp.Star)

    p_win = sqlglot.parse_one("SUM(amt) OVER (PARTITION BY dept)", read=InformaticaDialect)
    assert isinstance(p_win, exp.Window)

    res = translate_expression("COUNT(emp_id, active_flag = 'Y')", target_dialect="oracle")
    assert res.diagnostics == []
    assert res.sql == "COUNT(CASE WHEN active_flag = 'Y' THEN emp_id END)"

    res_star = translate_expression("COUNT(*, active_flag = 'Y')", target_dialect="oracle")
    assert res_star.diagnostics == []
    assert res_star.sql == "COUNT(CASE WHEN active_flag = 'Y' THEN 1 END)"


def test_date_diff_and_systimestamp_parser_nodes() -> None:
    p_dd = sqlglot.parse_one("DATE_DIFF(d1, d2, 'DD')", read=InformaticaDialect)
    assert isinstance(p_dd, InfaDateDiff)
    assert len(p_dd.expressions) == 3

    for expr in ("SYSTIMESTAMP", "SYSTIMESTAMP()", "SYSTIMESTAMP('MS')"):
        p_ts = sqlglot.parse_one(expr, read=InformaticaDialect)
        assert isinstance(p_ts, InfaSystimestamp)

    r_ms = translate_expression("SYSTIMESTAMP('MS')", target_dialect="oracle")
    assert r_ms.diagnostics == []
    assert r_ms.sql == "CAST(SYSTIMESTAMP AS TIMESTAMP(3))"

    r_bare = translate_expression("SYSTIMESTAMP", target_dialect="oracle")
    assert r_bare.diagnostics == []
    assert r_bare.sql == "SYSTIMESTAMP"


def test_commented_out_unconnected_lookup_does_not_emit_diagnostic() -> None:
    expr = "col_a\n-- :LKP.LKP_OLD(col_a)\n/* :LKP.LKP_OTHER(col_b) */"
    res = translate_expression(expr, target_dialect="oracle")
    assert res.diagnostics == []
    assert res.sql == "col_a"


def test_oracle_exadata_19c_generator() -> None:
    md5_sql = exp.MD5(this=exp.column("k")).sql(
        dialect=OracleExadata19c, unsupported_level=ErrorLevel.RAISE
    )
    assert md5_sql == "LOWER(RAWTOHEX(STANDARD_HASH(k, 'MD5')))"

    unsized = exp.Cast(this=exp.column("x"), to=exp.DataType.build("VARCHAR")).sql(
        dialect=OracleExadata19c, unsupported_level=ErrorLevel.RAISE
    )
    assert unsized == "CAST(x AS VARCHAR2(4000))"

    sized = exp.Cast(this=exp.column("x"), to=exp.DataType.build("VARCHAR(20)")).sql(
        dialect=OracleExadata19c, unsupported_level=ErrorLevel.RAISE
    )
    assert sized == "CAST(x AS VARCHAR2(20))"

    assert translate_expression("REPLACECHR(1, s, 'ab', NULL)", target_dialect="oracle").sql == (
        "TRANSLATE(s, '#ab', '#')"
    )
    assert translate_expression("ADD_TO_DATE(d, 'DD', 5)", target_dialect="oracle").sql == (
        "(d + NUMTODSINTERVAL(5, 'DAY'))"
    )


def test_duckdb_local_generator() -> None:
    dd = translate_expression("DATE_DIFF(d1, d2, 'DD')", target_dialect="duckdb")
    assert dd.diagnostics == []
    val = duckdb.sql(
        f"SELECT {dd.sql} FROM "
        "(SELECT TIMESTAMP '2026-01-11 00:00:00' AS d1, TIMESTAMP '2026-01-01 00:00:00' AS d2)"
    ).fetchall()[0][0]
    assert float(val) == 10.0

    parsed = sqlglot.parse_one("SELECT 1", read="duckdb")
    assert parsed.sql(dialect=DuckDBLocal, unsupported_level=ErrorLevel.RAISE) == "SELECT 1"
