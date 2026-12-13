from __future__ import annotations

import duckdb
import pytest
import sqlglot

from inf2dbt.convert.expr_translator import (
    map_informatica_datatype,
    strip_jinja_for_sqlglot,
    translate_expression,
    transpile_sql_override,
)

_DIALECTS = ("postgres", "duckdb", "oracle", "tsql", "spark", "trino", "teradata")


def _duck(expression: str, row: dict[str, object], **kwargs: object) -> object:
    res = translate_expression(expression, target_dialect="duckdb", **kwargs)
    assert res.diagnostics == [], res.diagnostics
    cols = ", ".join(f"{v} AS {k}" for k, v in row.items()) or "1 AS dummy"
    return duckdb.sql(f"SELECT {res.sql} FROM (SELECT {cols}) AS t").fetchall()[0][0]


_STRING_COLS = {c: "string" for c in ("a", "b", "f", "l")}


@pytest.mark.parametrize(
    ("a", "b", "expected"),
    [
        ("'x'", "'y'", "xy"),
        ("'x'", "CAST(NULL AS VARCHAR)", "x"),
        ("CAST(NULL AS VARCHAR)", "'y'", "y"),
        ("CAST(NULL AS VARCHAR)", "CAST(NULL AS VARCHAR)", None),
        ("''", "CAST(NULL AS VARCHAR)", ""),
    ],
)
def test_concat_treats_null_as_empty(a: str, b: str, expected: str | None) -> None:
    row = {"a": a, "b": b}
    assert _duck("a || b", row, col_types=_STRING_COLS) == expected
    assert _duck("CONCAT(a, b)", row, col_types=_STRING_COLS) == expected


def test_concat_chain_with_literal_never_null() -> None:
    row = {"f": "CAST(NULL AS VARCHAR)", "l": "'Doe'"}
    assert _duck("f || ' ' || l", row, col_types=_STRING_COLS) == " Doe"
    row = {"f": "CAST(NULL AS VARCHAR)", "l": "CAST(NULL AS VARCHAR)"}
    assert _duck("f || ' ' || l", row, col_types=_STRING_COLS) == " "
    assert _duck("CONCAT(CONCAT(f, l), l)", row, col_types=_STRING_COLS) is None


@pytest.mark.parametrize("dialect", _DIALECTS)
def test_concat_is_null_safe_in_every_dialect(dialect: str) -> None:
    res = translate_expression("a || b", target_dialect=dialect, col_types=_STRING_COLS)
    assert res.diagnostics == []
    sql = res.sql.upper()
    if dialect == "oracle":
        # Oracle || already ignores NULL operands.
        assert sql == "A || B"
    else:
        assert "A IS NULL AND B IS NULL THEN NULL" in sql
        assert "CONCAT" in sql or "COALESCE" in sql
    sqlglot.parse_one(res.sql, read=dialect)


_D1 = "TIMESTAMP '1997-01-01 00:00:00'"
_D2 = "TIMESTAMP '1997-03-28 00:00:00'"


@pytest.mark.parametrize(
    ("fmt", "expected"),
    [
        ("DD", -86.0),
        ("D", -86.0),
        ("HH", -86.0 * 24),
        ("HH24", -86.0 * 24),
        ("MI", -86.0 * 24 * 60),
        ("SS", -86.0 * 86400),
        ("MS", -86.0 * 86400 * 1000),
        ("MM", -(2 + 27 / 31)),
        ("MON", -(2 + 27 / 31)),
        ("YYYY", -(2 + 27 / 31) / 12),
        ("Y", -(2 + 27 / 31) / 12),
    ],
)
def test_date_diff_units_duckdb(fmt: str, expected: float) -> None:
    got = _duck(f"DATE_DIFF(d1, d2, '{fmt}')", {"d1": _D1, "d2": _D2})
    assert float(got) == pytest.approx(expected)


def test_date_diff_fractional_days_and_dates() -> None:
    row = {"d1": "TIMESTAMP '2024-01-02 12:00:00'", "d2": "DATE '2024-01-01'"}
    assert float(_duck("DATE_DIFF(d1, d2, 'DD')", row)) == pytest.approx(1.5)
    assert float(_duck("date_diff(d1, d2, 'hh')", row)) == pytest.approx(36.0)


def test_date_diff_postgres_keeps_unit_and_fraction() -> None:
    res = translate_expression("DATE_DIFF(d1, d2, 'HH')", target_dialect="postgres")
    assert res.diagnostics == []
    assert "AGE(" not in res.sql
    assert res.sql == (
        "(EXTRACT(EPOCH FROM (CAST(d1 AS TIMESTAMP) - CAST(d2 AS TIMESTAMP))) / 3600.0)"
    )
    res_mm = translate_expression("DATE_DIFF(d1, d2, 'MM')", target_dialect="postgres")
    assert "DATE_TRUNC('MONTH'" in res_mm.sql
    sqlglot.parse_one(res_mm.sql, read="postgres")


@pytest.mark.parametrize("dialect", _DIALECTS)
@pytest.mark.parametrize("fmt", ["DD", "HH", "MM", "YY", "SS"])
def test_date_diff_parses_in_every_dialect(dialect: str, fmt: str) -> None:
    res = translate_expression(f"DATE_DIFF(d1, d2, '{fmt}')", target_dialect=dialect)
    assert res.diagnostics == []
    sqlglot.parse_one(res.sql, read=dialect)


@pytest.mark.parametrize("expr", ["DATE_DIFF(d1, d2, 'Q')", "DATE_DIFF(d1, d2, fmt_col)"])
def test_date_diff_bad_format_is_an_error(expr: str) -> None:
    res = translate_expression(expr, target_dialect="postgres")
    assert [d.code for d in res.diagnostics] == ["INF-PRS-002"]
    assert res.diagnostics[0].severity == "ERROR"
    assert "TODO(inf2dbt): INF-PRS-002" in res.sql


def test_to_decimal_keeps_fraction() -> None:
    assert float(_duck("TO_DECIMAL(s)", {"s": "'12.345'"})) == pytest.approx(12.345)
    assert str(_duck("TO_DECIMAL(s, 2)", {"s": "'12.345'"})).startswith("12.3")
    assert str(_duck("TO_DECIMAL(s, 0)", {"s": "'12'"})) == "12"
    pg = translate_expression("TO_DECIMAL(s)", target_dialect="postgres").sql
    assert pg == "CAST(s AS DECIMAL)"
    assert translate_expression("TO_DECIMAL(s, 3)", target_dialect="postgres").sql == (
        "CAST(s AS DECIMAL(38, 3))"
    )


def test_to_decimal_result_scale() -> None:
    res = translate_expression("TO_DECIMAL(s)", target_dialect="duckdb", result_scale=4)
    assert res.sql == "CAST(s AS DECIMAL(38, 4))"
    res = translate_expression("TO_DECIMAL(s, 1)", target_dialect="duckdb", result_scale=4)
    assert res.sql == "CAST(s AS DECIMAL(38, 1))"


@pytest.mark.parametrize(
    ("expr", "expected"),
    [
        ("SUBSTR(s, 1, 3)", "abc"),
        ("SUBSTR(s, 0, 2)", "ab"),
        ("SUBSTR(s, 0)", "abcdef"),
        ("SUBSTR(s, -3)", "def"),
        ("SUBSTR(s, -3, 2)", "de"),
        ("SUBSTR(s, -6, 1)", "a"),
        ("SUBSTR(s, -7, 2)", ""),
        ("SUBSTR(s, 2, 0)", ""),
        ("SUBSTR(s, 2, -1)", ""),
        ("SUBSTR(s, 10)", ""),
        ("SUBSTR(s, i, n)", "de"),
    ],
)
def test_substr_informatica_positions(expr: str, expected: str) -> None:
    assert _duck(expr, {"s": "'abcdef'", "i": "-3", "n": "2"}) == expected


@pytest.mark.parametrize(("i", "n", "expected"), [(0, 2, "ab"), (2, 2, "bc"), (-2, 5, "ef"),
                                                  (2, 0, ""), (2, -4, ""), (-9, 1, "")])
def test_substr_dynamic_args(i: int, n: int, expected: str) -> None:
    assert _duck("SUBSTR(s, i, n)", {"s": "'abcdef'", "i": str(i), "n": str(n)}) == expected


def test_substr_null_input_stays_null() -> None:
    assert _duck("SUBSTR(s, -2, 1)", {"s": "CAST(NULL AS VARCHAR)"}) is None
    assert _duck("SUBSTR(s, 1, 0)", {"s": "CAST(NULL AS VARCHAR)"}) is None


@pytest.mark.parametrize("dialect", _DIALECTS)
def test_substr_parses_in_every_dialect(dialect: str) -> None:
    for expr in ("SUBSTR(s, -3)", "SUBSTR(s, 0, 2)", "SUBSTR(s, i, n)"):
        res = translate_expression(expr, target_dialect=dialect)
        assert res.diagnostics == []
        sqlglot.parse_one(res.sql, read=dialect)
    assert "FROM -3" not in translate_expression("SUBSTR(s, -3)").sql


def test_string_var_is_quoted_literal() -> None:
    res = translate_expression(
        "first_name != $$VAR100 AND n = $$N", target_dialect="postgres", string_vars=["Var100"]
    )
    assert res.diagnostics == []
    assert "'{{ var(\"var100\") | string | replace(\"'\", \"''\") }}'" in res.sql
    assert "n = {{ var('n') }}" in res.sql
    stripped = strip_jinja_for_sqlglot(res.sql)
    assert stripped == "first_name <> 'var_var100' AND n = 'var_n'"
    sqlglot.parse_one(stripped, read="postgres")


def test_string_var_renders_escaped_with_jinja() -> None:
    jinja2 = pytest.importorskip("jinja2")
    res = translate_expression("$$NAME", target_dialect="postgres", string_vars=["name"])
    rendered = jinja2.Template(res.sql).render(var=lambda name, *_: "O'Brien")
    assert rendered == "'O''Brien'"
    assert duckdb.sql(f"SELECT {rendered}").fetchall()[0][0] == "O'Brien"


def test_unquoted_var_default_is_unchanged() -> None:
    res = translate_expression("first_name != $$VAR100", target_dialect="postgres")
    assert "{{ var('var100') }}" in res.sql


@pytest.mark.parametrize(
    ("dialect", "expected"),
    [
        ("postgres", "timestamp"),
        ("duckdb", "timestamp"),
        ("spark", "timestamp"),
        ("trino", "timestamp"),
        ("teradata", "timestamp(6)"),
        ("tsql", "datetime2"),
        ("oracle", "date"),
    ],
)
def test_source_date_keeps_time_of_day(dialect: str, expected: str) -> None:
    assert map_informatica_datatype("date", dialect) == expected
    if dialect != "oracle":
        assert map_informatica_datatype("datetime", dialect) == expected


def test_tsql_has_its_own_type_map() -> None:
    assert map_informatica_datatype("date/time", "sql server") == "datetime2"
    assert map_informatica_datatype("decimal", "tsql", precision=12, scale=2) == "decimal(12, 2)"
    assert map_informatica_datatype("string", "tsql", precision=50) == "nvarchar(50)"


def test_parse_error_messages_have_no_ansi_escapes() -> None:
    res = translate_expression("a +* (", target_dialect="postgres")
    assert res.diagnostics
    assert all("\x1b" not in d.message for d in res.diagnostics)
    bad = transpile_sql_override("SELECT FROM WHERE (((", target_dialect="postgres")
    assert bad.diagnostics
    assert all("\x1b" not in d.message for d in bad.diagnostics)
