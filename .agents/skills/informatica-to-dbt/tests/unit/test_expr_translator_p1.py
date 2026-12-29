from __future__ import annotations

import datetime as dt
import re

import duckdb
import pytest
import sqlglot

from inf2dbt.convert.expr_translator import translate_expression
from inf2dbt.models.diagnostics import ErrorSeverity

_DIALECTS = ("postgres", "duckdb", "oracle", "tsql", "spark", "trino", "teradata")
_NULL_S = "CAST(NULL AS VARCHAR)"


def _duck(expression: str, row: dict[str, object] | None = None, **kwargs: object) -> object:
    res = translate_expression(expression, target_dialect="duckdb", **kwargs)
    assert res.diagnostics == [], res.diagnostics
    cols = ", ".join(f"{v} AS {k}" for k, v in (row or {}).items()) or "1 AS dummy"
    return duckdb.sql(f"SELECT {res.sql} FROM (SELECT {cols}) AS t").fetchall()[0][0]


def _blocked(expression: str, dialect: str, code: str, **kwargs: object) -> str:
    res = translate_expression(expression, target_dialect=dialect, **kwargs)
    assert [d.code for d in res.diagnostics] == [code], res.diagnostics
    assert res.diagnostics[0].severity == ErrorSeverity.ERROR
    expected_type = "VARCHAR2(4000)" if dialect == "oracle" else "VARCHAR"
    assert res.sql.startswith(f"CAST(NULL AS {expected_type}) /* TODO(inf2dbt): " + code)
    return res.diagnostics[0].message


@pytest.mark.parametrize("dialect", _DIALECTS)
@pytest.mark.parametrize("expr", ["FIRST(x)", "LAST(x)", "FIRST(x, y = 'a')", "LAST(x, y > 1)"])
def test_first_last_without_order_is_blocked(dialect: str, expr: str) -> None:
    message = _blocked(expr, dialect, "INF-GEN-006")
    assert "order" in message


_GROUP_ROWS = (
    "(VALUES (1, 'g', CAST(NULL AS VARCHAR), 'a'), (2, 'g', 'p', 'b'), (3, 'g', 'q', 'a'),"
    " (4, 'g', 'r', 'b'), (5, 'g', CAST(NULL AS VARCHAR), 'a'), (6, 'h', CAST(NULL AS VARCHAR),"
    " 'a')) AS t(k, grp, x, y)"
)


@pytest.mark.parametrize(
    ("expr", "expected"),
    [
        ("FIRST(x)", {"g": "p", "h": None}),
        ("LAST(x)", {"g": "r", "h": None}),
        ("FIRST(x, y = 'a')", {"g": "q", "h": None}),
        ("LAST(x, y = 'a')", {"g": "q", "h": None}),
        ("LAST(x, y = 'z')", {"g": None, "h": None}),
    ],
)
def test_first_last_with_order_by_duckdb(expr: str, expected: dict[str, str | None]) -> None:
    res = translate_expression(expr, target_dialect="duckdb", order_by="k")
    assert res.diagnostics == []
    rows = duckdb.sql(f"SELECT grp, {res.sql} FROM {_GROUP_ROWS} GROUP BY grp").fetchall()
    assert dict(rows) == expected


def test_first_last_with_order_by_other_dialects() -> None:
    pg_first = translate_expression("FIRST(x, y > 1)", target_dialect="postgres", order_by="k")
    assert pg_first.sql == (
        "(ARRAY_AGG(x ORDER BY k) FILTER(WHERE x IS NOT NULL AND (y > 1)))[1]"
    )
    pg_last = translate_expression("LAST(x)", target_dialect="postgres", order_by="k")
    assert pg_last.sql.startswith("(ARRAY_AGG(x ORDER BY k) FILTER(WHERE x IS NOT NULL))[")
    assert "CARDINALITY(" in pg_last.sql
    trino_last = translate_expression("LAST(x)", target_dialect="trino", order_by="k")
    assert trino_last.sql == (
        "ELEMENT_AT(ARRAY_AGG(x ORDER BY k) FILTER(WHERE x IS NOT NULL), -1)"
    )
    for dialect in ("postgres", "trino"):
        res = translate_expression("FIRST(x)", target_dialect=dialect, order_by="k")
        sqlglot.parse_one(f"SELECT {res.sql} FROM t", read=dialect)
    oracle_first = translate_expression("FIRST(x)", target_dialect="oracle", order_by="k")
    assert oracle_first.sql == (
        "MAX(CASE WHEN x IS NOT NULL THEN x END) KEEP (DENSE_RANK FIRST "
        "ORDER BY CASE WHEN x IS NOT NULL THEN 0 ELSE 1 END, k)"
    )
    for dialect in ("tsql", "spark", "teradata"):
        _blocked("FIRST(x)", dialect, "INF-GEN-006", order_by="k")


@pytest.mark.parametrize("dialect", _DIALECTS)
@pytest.mark.parametrize(
    "expr", ["SYSTIMESTAMP", "SYSTIMESTAMP()", "SYSTIMESTAMP('SS')", "SYSTIMESTAMP('ms')"]
)
def test_systimestamp_is_translated(dialect: str, expr: str) -> None:
    res = translate_expression(expr, target_dialect=dialect)
    assert res.diagnostics == []
    if dialect != "oracle":
        assert "SYSTIMESTAMP" not in res.sql.upper()
    sqlglot.parse_one(f"SELECT {res.sql}", read=dialect)


def test_systimestamp_precision_duckdb() -> None:
    now = _duck("SYSTIMESTAMP('MS')")
    assert isinstance(now, dt.datetime)
    assert now.microsecond % 1000 == 0
    assert _duck("SYSTIMESTAMP('SS')").microsecond == 0
    assert translate_expression("SYSTIMESTAMP", target_dialect="duckdb").sql == (
        translate_expression("SYSDATE", target_dialect="duckdb").sql
    )


def test_systimestamp_bad_precision_is_an_error() -> None:
    _blocked("SYSTIMESTAMP('XX')", "postgres", "INF-PRS-002")


def test_systimestamp_inside_string_literal_is_kept() -> None:
    assert _duck("'SYSTIMESTAMP(1)'") == "SYSTIMESTAMP(1)"


@pytest.mark.parametrize(
    ("expr", "s", "expected"),
    [
        ("REPLACECHR(1, s, 'ab', 'x')", "'aAbBc'", "xAxBc"),
        ("REPLACECHR(0, s, 'ab', 'x')", "'aAbBc'", "xxxxc"),
        ("REPLACECHR(NULL, s, 'ab', 'x')", "'aAbBc'", "xxxxc"),
        ("REPLACECHR(1, s, 'ab', 'xyz')", "'abc'", "xxc"),
        ("REPLACECHR(1, s, 'ab', NULL)", "'abcab'", "c"),
        ("REPLACECHR(0, s, 'AB', '')", "'abcAB'", "c"),
        ("REPLACECHR(1, s, '', 'x')", "'abc'", "abc"),
        ("REPLACECHR(1, s, NULL, 'x')", "'abc'", "abc"),
        ("REPLACECHR(1, s, 'ab', 'x')", _NULL_S, None),
        ("REPLACECHR(1, s, '''', '')", "'O''Brien'", "OBrien"),
    ],
)
def test_replacechr_duckdb(expr: str, s: str, expected: str | None) -> None:
    assert _duck(expr, {"s": s}) == expected


def test_replacechr_dialect_text() -> None:
    sql = translate_expression("REPLACECHR(1, s, 'ab', NULL)", target_dialect="oracle").sql
    # Oracle '' is NULL, so a kept sentinel character carries the removal.
    assert sql == "TRANSLATE(s, '#ab', '#')"
    sql = translate_expression("REPLACECHR(0, s, 'a', 'x')", target_dialect="spark").sql
    assert sql == "TRANSLATE(s, 'aA', 'xx')"
    for dialect in ("tsql", "teradata"):
        _blocked("REPLACECHR(1, s, 'ab', 'x')", dialect, "INF-PRS-002")


@pytest.mark.parametrize(
    "expr",
    [
        "REPLACECHR(flag, s, 'ab', 'x')",
        "REPLACECHR(1, s, old_set, 'x')",
        "REPLACECHR(1, s, 'ab', new_ch)",
        "REPLACECHR(1, s, 'ab')",
    ],
)
def test_replacechr_non_literal_args_are_errors(expr: str) -> None:
    _blocked(expr, "postgres", "INF-PRS-002")


@pytest.mark.parametrize(
    ("expr", "s", "expected"),
    [
        ("REPLACESTR(1, s, 'ab', 'X')", "'abABab'", "XABX"),
        ("REPLACESTR(0, s, 'ab', 'X')", "'abABab'", "XXX"),
        ("REPLACESTR(1, s, 'ab', NULL)", "'abcab'", "c"),
        ("REPLACESTR(1, s, 'ab', new_s)", "'abcab'", "c"),
        ("REPLACESTR(1, s, 'a.', 'c*', '-')", "'a.bc*ab'", "-b-ab"),
        ("REPLACESTR(1, s, 'X', 'ab', '')", "'aXb'", "ab"),
        ("REPLACESTR(1, s, 'a', 'b', 'ab')", "'ab'", "abab"),
        ("REPLACESTR(0, s, 'MR.', 'dr.', 'X')", "'Mr. Dr. mr'", "X X mr"),
        ("REPLACESTR(1, s, '', NULL, 'X')", "'abc'", "abc"),
        ("REPLACESTR(1, s, 'a', 'X')", _NULL_S, None),
    ],
)
def test_replacestr_duckdb(expr: str, s: str, expected: str | None) -> None:
    assert _duck(expr, {"s": s, "new_s": _NULL_S}) == expected


def test_replacestr_dialect_text() -> None:
    def sql(expr: str, dialect: str) -> str:
        res = translate_expression(expr, target_dialect=dialect)
        assert res.diagnostics == []
        return res.sql

    multi = "REPLACESTR(0, s, 'a.', 'cd', '')"
    assert sql(multi, "postgres") == r"REGEXP_REPLACE(s, 'a\.|cd', '', 'gi')"
    assert sql(multi, "oracle") == r"REGEXP_REPLACE(s, 'a\.|cd', '', 1, 0, 'i')"
    assert sql(multi, "trino") == r"REGEXP_REPLACE(s, '(?i)a\.|cd', '')"
    # Spark string literals use backslash escapes.
    assert sql(multi, "spark") == r"REGEXP_REPLACE(s, '(?i)a\\.|cd', '')"
    assert sql("REPLACESTR(1, s, 'ab', 'X')", "teradata") == (
        "REGEXP_REPLACE(s, 'ab', 'X', 1, 0, 'c')"
    )
    assert sql("REPLACESTR(1, s, 'ab', 'X')", "oracle") == "REPLACE(s, 'ab', 'X')"


@pytest.mark.parametrize(
    ("expr", "dialect"),
    [
        ("REPLACESTR(1, s, 'ab', 'abc', 'X')", "duckdb"),
        ("REPLACESTR(0, s, 'AB', 'abc', 'X')", "duckdb"),
        ("REPLACESTR(1, s, 'a', 'b', '$1')", "duckdb"),
        ("REPLACESTR(1, s, 'a', 'b', new_s)", "duckdb"),
        ("REPLACESTR(1, s, old_s, 'X')", "duckdb"),
        ("REPLACESTR(flag, s, 'a', 'X')", "duckdb"),
        ("REPLACESTR(1, s, 'a')", "duckdb"),
        ("REPLACESTR(1, s, 'a', 'X')", "tsql"),
    ],
)
def test_replacestr_unsafe_forms_are_errors(expr: str, dialect: str) -> None:
    _blocked(expr, dialect, "INF-PRS-002")


@pytest.mark.parametrize("dialect", _DIALECTS)
def test_abort_blocks_instead_of_null(dialect: str) -> None:
    message = _blocked("IIF(amount < 0, ABORT('negative amount'), amount)", dialect, "INF-GEN-006")
    assert "ABORT" in message


@pytest.mark.parametrize(
    ("x", "expected"),
    [(_NULL_S, "null"), ("'a'", "a"), ("'b'", "other")],
)
def test_decode_matches_null_to_null(x: str, expected: str) -> None:
    assert _duck("DECODE(x, NULL, 'null', 'a', 'a', 'other')", {"x": x}) == expected


def test_decode_without_null_search_keeps_simple_case() -> None:
    res = translate_expression("DECODE(x, 'a', 1, 2)", target_dialect="postgres")
    assert res.sql == "CASE x WHEN 'a' THEN 1 ELSE 2 END"
    assert _duck("DECODE(x, 'a', 1, 2)", {"x": _NULL_S}) == 2


@pytest.mark.parametrize(
    ("expr", "x", "expected"),
    [
        ("IN(x, 'Ab', 'c', 0)", "'aB'", True),
        ("IN(x, 'Ab', 'c', 1)", "'aB'", False),
        ("IN(x, 'Ab', 'c')", "'aB'", False),
        ("IN(x, 'Ab', 'c', 0)", "'d'", False),
        ("IN(x, 'Ab', 'c', 0)", _NULL_S, None),
        ("IN(x, 1, 2)", "2", True),
    ],
)
def test_in_case_flag_duckdb(expr: str, x: str, expected: bool | None) -> None:
    assert _duck(expr, {"x": x}) is expected


def test_in_case_flag_text() -> None:
    res = translate_expression("IN(x, 'Ab', 'c', 0)", target_dialect="postgres")
    assert res.sql == "(LOWER(x) IN ('ab', 'c'))"
    res = translate_expression("IN(x, '840', '841', 0)", target_dialect="postgres")
    assert res.sql == "(x IN ('840', '841'))"


_D = "TIMESTAMP '2020-01-31 10:20:30'"


@pytest.mark.parametrize(
    ("fmt", "amount", "expected"),
    [
        ("YYYY", 1, dt.datetime(2021, 1, 31, 10, 20, 30)),
        ("Y", -1, dt.datetime(2019, 1, 31, 10, 20, 30)),
        ("MM", 1, dt.datetime(2020, 2, 29, 10, 20, 30)),
        ("MON", 3, dt.datetime(2020, 4, 30, 10, 20, 30)),
        ("MONTH", -2, dt.datetime(2019, 11, 30, 10, 20, 30)),
        ("DD", 1, dt.datetime(2020, 2, 1, 10, 20, 30)),
        ("DDD", 2, dt.datetime(2020, 2, 2, 10, 20, 30)),
        ("DY", -1, dt.datetime(2020, 1, 30, 10, 20, 30)),
        ("D", 1, dt.datetime(2020, 2, 1, 10, 20, 30)),
        ("HH", 14, dt.datetime(2020, 2, 1, 0, 20, 30)),
        ("HH12", 1, dt.datetime(2020, 1, 31, 11, 20, 30)),
        ("HH24", 1, dt.datetime(2020, 1, 31, 11, 20, 30)),
        ("MI", 40, dt.datetime(2020, 1, 31, 11, 0, 30)),
        ("SS", 30, dt.datetime(2020, 1, 31, 10, 21, 0)),
        ("MS", 5, dt.datetime(2020, 1, 31, 10, 20, 30, 5000)),
        ("US", 7, dt.datetime(2020, 1, 31, 10, 20, 30, 7)),
    ],
)
def test_add_to_date_units_duckdb(fmt: str, amount: int, expected: dt.datetime) -> None:
    assert _duck(f"ADD_TO_DATE(d, '{fmt}', {amount})", {"d": _D}) == expected


def test_add_to_date_month_end_keeps_day() -> None:
    row = {"d": "TIMESTAMP '2020-04-30 00:00:00'"}
    assert _duck("ADD_TO_DATE(d, 'MM', 1)", row) == dt.datetime(2020, 5, 30)
    row = {"d": "TIMESTAMP '2020-02-29 00:00:00'"}
    assert _duck("ADD_TO_DATE(d, 'YYYY', 1)", row) == dt.datetime(2021, 2, 28)


@pytest.mark.parametrize("dialect", _DIALECTS)
@pytest.mark.parametrize("expr", ["ADD_TO_DATE(d, 'Q', 1)", "ADD_TO_DATE(d, unit_col, 1)"])
def test_add_to_date_unknown_unit_is_an_error(dialect: str, expr: str) -> None:
    _blocked(expr, dialect, "INF-PRS-002")


@pytest.mark.parametrize("dialect", ("postgres", "duckdb", "spark", "trino", "tsql"))
@pytest.mark.parametrize("fmt", ["YYYY", "MM", "DD", "HH24", "MI", "SS", "MS"])
def test_add_to_date_parses_in_dialect(dialect: str, fmt: str) -> None:
    res = translate_expression(f"ADD_TO_DATE(d, '{fmt}', n)", target_dialect=dialect)
    assert res.diagnostics == []
    assert "ADD_TO_DATE" not in res.sql.upper()
    sqlglot.parse_one(f"SELECT {res.sql} FROM t", read=dialect)


def test_add_to_date_dialect_text() -> None:
    def sql(expr: str, dialect: str) -> str:
        return translate_expression(expr, target_dialect=dialect).sql

    assert sql("ADD_TO_DATE(d, 'NS', 5)", "tsql") == "DATEADD(NANOSECOND, 5, d)"
    assert sql("ADD_TO_DATE(d, 'MM', n)", "teradata") == "ADD_MONTHS(d, n)"
    assert sql("ADD_TO_DATE(d, 'DD', n)", "oracle") == "(d + NUMTODSINTERVAL(n, 'DAY'))"
    oracle_months = sql("ADD_TO_DATE(d, 'MM', n)", "oracle")
    assert oracle_months.startswith("LEAST(ADD_MONTHS(d, n), ")
    for dialect, fmt in (("duckdb", "NS"), ("postgres", "NS"), ("trino", "US")):
        _blocked(f"ADD_TO_DATE(d, '{fmt}', 1)", dialect, "INF-PRS-002")


def test_to_date_default_format_duckdb() -> None:
    row = {"s": "'01/02/2020 10:11:12'"}
    assert _duck("TO_DATE(s)", row) == dt.datetime(2020, 1, 2, 10, 11, 12)
    assert _duck("TO_DATE(s, 'MM/DD/YYYY HH24:MI:SS')", row) == dt.datetime(
        2020, 1, 2, 10, 11, 12
    )
    row = {"s": "'2020-01-02'"}
    assert _duck("TO_DATE(s)", row, default_date_format="YYYY-MM-DD") == dt.datetime(
        2020, 1, 2
    )


def test_to_date_default_format_text() -> None:
    def sql(dialect: str) -> str:
        res = translate_expression("TO_DATE(s)", target_dialect=dialect)
        assert res.diagnostics == []
        return res.sql

    assert sql("postgres") == "CAST(TO_TIMESTAMP(s, 'MM/DD/YYYY HH24:MI:SS') AS TIMESTAMP)"
    assert sql("oracle") == "TO_DATE(s, 'MM/DD/YYYY HH24:MI:SS')"
    assert sql("duckdb") == "STRPTIME(s, '%m/%d/%Y %H:%M:%S')"
    assert sql("trino") == "DATE_PARSE(s, '%m/%d/%Y %T')"
    for dialect in ("tsql", "teradata"):
        _blocked("TO_DATE(s)", dialect, "INF-PRS-002")


_INFA_ONLY_RE = re.compile(
    r"\b(TO_DECIMAL|GET_DATE_PART|IIF|ISNULL|TO_INTEGER|DECODE|ADD_TO_DATE|REPLACESTR)\s*\(",
    re.IGNORECASE,
)
_V_CHAR = "(TO_CHAR(TO_DECIMAL(x, 2)))"
_V_POS = f"(INSTR({_V_CHAR}, '.'))"
_V_BEFORE = f"(SUBSTR({_V_CHAR}, {_V_POS} - 3, 3))"
_V_AFTER = f"(SUBSTR({_V_CHAR}, {_V_POS} + 1, 2))"
_NESTED = (
    "IIF(NOT ISNULL(x), IIF((IIF(ABS(x) > 999.99, TRUE, FALSE)) = TRUE, "
    f"(SIGN(x)) * TO_DECIMAL({_V_BEFORE} || '.' || {_V_AFTER}, 2), x), 0)"
)


@pytest.mark.parametrize("dialect", ("postgres", "duckdb"))
@pytest.mark.parametrize(
    "expr",
    [
        _NESTED,
        "SUBSTR(TO_CHAR(GET_DATE_PART(IIF(ISNULL(d), d2, d), 'MM')), -2, 2)",
        "LPAD(TO_CHAR(TO_INTEGER(IIF(ISNULL(n), 0, TO_DECIMAL(n, 2)))), 5, '0')",
        "DATE_DIFF(ADD_TO_DATE(IIF(ISNULL(d), d2, d), 'DD', TO_INTEGER(n)), d2, 'DD')",
        "REPLACESTR(1, SUBSTR(TO_CHAR(TO_DECIMAL(n, 2)), 1, 4), '.', '')",
        "CONCAT(TO_CHAR(GET_DATE_PART(d, 'YYYY')), DECODE(TRUE, ISNULL(n), 'x', 'y'))",
    ],
)
def test_nested_informatica_functions_are_translated(dialect: str, expr: str) -> None:
    res = translate_expression(expr, target_dialect=dialect)
    assert res.diagnostics == [], res.diagnostics
    assert not _INFA_ONLY_RE.search(res.sql), res.sql
    sqlglot.parse_one(f"SELECT {res.sql} FROM t", read=dialect)


@pytest.mark.parametrize(
    ("x", "expected"),
    [
        ("123.45", "123.45"),
        ("1234.56", "234.56"),
        ("-98765.4", "-765.40"),
        ("CAST(NULL AS DECIMAL(10, 2))", "0"),
    ],
)
def test_nested_number_reformat_duckdb(x: str, expected: str) -> None:
    value = _duck(_NESTED, {"x": x})
    assert f"{value:.2f}" == f"{float(expected):.2f}"


def test_nested_date_part_substr_duckdb() -> None:
    row = {"d": "TIMESTAMP '2020-11-05 00:00:00'", "d2": "TIMESTAMP '2020-01-01 00:00:00'"}
    assert _duck("SUBSTR(TO_CHAR(GET_DATE_PART(IIF(ISNULL(d), d2, d), 'MM')), -2, 2)", row) == "11"


def test_unknown_informatica_function_is_never_passed_through() -> None:
    _blocked("REG_EXTRACT(s, '([0-9]+)', 1)", "postgres", "INF-PRS-002")
    _blocked("IIF(x)", "duckdb", "INF-PRS-002")
