from __future__ import annotations

import duckdb
import jinja2
import pytest

from inf2dbt.convert.deterministic import DeterministicConversionEngine
from inf2dbt.convert.expr_translator import translate_expression
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.ir import ConnectorIR, MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_workflow_hierarchy

_NUM = {"n": "decimal", "amt": "decimal"}
_DATE = {"d": "date/time"}
_TEXT = {"s": "string"}


def _duck(expression: str, row: dict[str, str], col_types: dict[str, str]) -> object:
    res = translate_expression(expression, target_dialect="duckdb", col_types=col_types)
    assert res.diagnostics == [], res.diagnostics
    cols = ", ".join(f"{v} AS {k}" for k, v in row.items())
    return duckdb.sql(f"SELECT {res.sql} FROM (SELECT {cols}) AS t").fetchall()[0][0]


def _blocked(expression: str, dialect: str, col_types: dict[str, str]) -> str:
    res = translate_expression(expression, target_dialect=dialect, col_types=col_types)
    assert [d.code for d in res.diagnostics] == ["INF-PRS-002"], (res.sql, res.diagnostics)
    assert "TODO(inf2dbt): INF-PRS-002" in res.sql
    return res.diagnostics[0].message


@pytest.mark.parametrize("fname", ["TO_INTEGER", "TO_BIGINT"])
@pytest.mark.parametrize(
    ("value", "flag", "expected"),
    [
        ("CAST(15.68 AS DECIMAL(10, 2))", ", TRUE", 15),
        ("CAST(-15.68 AS DECIMAL(10, 2))", ", TRUE", -15),
        ("CAST(15.68 AS DECIMAL(10, 2))", ", 1", 15),
        ("CAST(-15.68 AS DECIMAL(10, 2))", ", -2", -15),
        ("CAST(15.68 AS DECIMAL(10, 2))", ", FALSE", 16),
        ("CAST(15.68 AS DECIMAL(10, 2))", "", 16),
        ("CAST(15.68 AS DECIMAL(10, 2))", ", 0", 16),
        ("CAST(-15.68 AS DECIMAL(10, 2))", ", FALSE", -16),
        ("CAST(-15.68 AS DECIMAL(10, 2))", "", -16),
        ("CAST(-15.23 AS DECIMAL(10, 2))", "", -15),
        ("CAST(2.5 AS DECIMAL(10, 2))", "", 3),
        ("CAST(-2.5 AS DECIMAL(10, 2))", "", -3),
        # A DuckDB DOUBLE -> INTEGER cast rounds half to even; the rule must not.
        ("CAST(2.5 AS DOUBLE)", "", 3),
        ("CAST(-2.5 AS DOUBLE)", "", -3),
        ("CAST(2.5 AS DOUBLE)", ", TRUE", 2),
        ("CAST(NULL AS DECIMAL(10, 2))", ", TRUE", None),
    ],
)
def test_to_integer_flag_truncates_or_rounds_on_duckdb(
    fname: str, value: str, flag: str, expected: int | None
) -> None:
    assert _duck(f"{fname}(n{flag})", {"n": value}, _NUM) == expected


@pytest.mark.parametrize(
    ("value", "flag", "expected"),
    [
        ("'15.6789'", ", TRUE", 15),
        ("'15.6789'", ", FALSE", 16),
        ("'   123.87'", ", TRUE", 123),
        ("'   123.87'", ", FALSE", 124),
        ("'-15.6789'", ", TRUE", -15),
        ("'-15.6789'", ", FALSE", -16),
        ("'-15.23'", ", FALSE", -15),
    ],
)
def test_to_integer_of_string_follows_the_flag_on_duckdb(
    value: str, flag: str, expected: int
) -> None:
    assert _duck(f"TO_INTEGER(s{flag})", {"s": value}, _TEXT) == expected


_TO_INTEGER_SQL = {
    # Oracle ROUND(NUMBER) rounds half away from zero (Oracle SQL Language Reference, ROUND
    # (number)); CAST(x AS NUMBER) also stops BINARY_DOUBLE input from rounding half to even.
    "oracle": (
        "CAST(TRUNC(CAST(n AS NUMBER)) AS INT)",
        "CAST(ROUND(CAST(n AS NUMBER)) AS INT)",
    ),
    # Postgres round(numeric) breaks ties away from zero; round(double precision) does not.
    "postgres": (
        "CAST(TRUNC(CAST(n AS DECIMAL)) AS INT)",
        "CAST(ROUND(CAST(n AS DECIMAL)) AS INT)",
    ),
    "duckdb": (
        "CAST(TRUNC(CAST(n AS DECIMAL(38, 18))) AS INT)",
        "CAST(ROUND(CAST(n AS DECIMAL(38, 18))) AS INT)",
    ),
    # Spark casts a fractional value to an integral type by truncation; ROUND is HALF_UP.
    "spark": (
        "CAST(CAST(CAST(n AS DECIMAL(38, 18)) AS BIGINT) AS INT)",
        "CAST(ROUND(CAST(n AS DECIMAL(38, 18))) AS INT)",
    ),
    "trino": (
        "CAST(TRUNCATE(CAST(n AS DECIMAL(38, 18))) AS INTEGER)",
        "CAST(ROUND(CAST(n AS DECIMAL(38, 18))) AS INTEGER)",
    ),
    # Teradata ROUND and DECIMAL casts follow the RoundHalfwayMagUp setting, so the
    # translator adds half with the sign of the value and truncates.
    "teradata": (
        "CAST(TRUNC(CAST(n AS DECIMAL(38, 18))) AS INT)",
        "CAST(TRUNC(CAST(n AS DECIMAL(38, 18)) + SIGN(CAST(n AS DECIMAL(38, 18))) * 0.5) AS INT)",
    ),
}


@pytest.mark.parametrize("dialect", sorted(_TO_INTEGER_SQL))
def test_to_integer_rendered_sql_per_dialect(dialect: str) -> None:
    trunc_sql, round_sql = _TO_INTEGER_SQL[dialect]
    for expr, expected in (
        ("TO_INTEGER(n, TRUE)", trunc_sql),
        ("TO_INTEGER(n, 5)", trunc_sql),
        ("TO_INTEGER(n, FALSE)", round_sql),
        ("TO_INTEGER(n, 0)", round_sql),
        ("TO_INTEGER(n)", round_sql),
    ):
        res = translate_expression(expr, target_dialect=dialect, col_types=_NUM)
        assert res.diagnostics == [], res.diagnostics
        assert res.sql == expected, (expr, res.sql)
    big = translate_expression("TO_BIGINT(n, TRUE)", target_dialect=dialect, col_types=_NUM)
    # Oracle INT and BIGINT are both NUMBER(38).
    big_type = "INT" if dialect == "oracle" else "BIGINT"
    assert big.sql == trunc_sql.rpartition(" AS ")[0] + f" AS {big_type})"


@pytest.mark.parametrize("dialect", sorted(_TO_INTEGER_SQL))
@pytest.mark.parametrize(
    "expr",
    ["TO_INTEGER(n, f)", "TO_INTEGER(n, NULL)", "TO_INTEGER(n, 1.5)", "TO_BIGINT(n, 'T')"],
)
def test_to_integer_non_literal_flag_blocks(dialect: str, expr: str) -> None:
    message = _blocked(expr, dialect, {**_NUM, "f": "integer"})
    assert "flag" in message


@pytest.mark.parametrize("expr", ["TO_INTEGER(d)", "TO_INTEGER(n, TRUE, 1)", "TO_BIGINT()"])
def test_to_integer_bad_argument_blocks(expr: str) -> None:
    _blocked(expr, "duckdb", {**_NUM, **_DATE})


def test_to_char_date_uses_powercenter_default_format_on_duckdb() -> None:
    row = {"d": "TIMESTAMP '2024-01-15 10:20:30.789'"}
    assert _duck("TO_CHAR(d)", row, _DATE) == "01/15/2024 10:20:30"
    assert _duck("TO_CHAR(d)", {"d": "DATE '2024-01-15'"}, _DATE) == "01/15/2024 00:00:00"
    assert _duck("TO_CHAR(d)", {"d": "CAST(NULL AS TIMESTAMP)"}, _DATE) is None


def test_to_char_date_follows_session_date_format() -> None:
    res = translate_expression(
        "TO_CHAR(d)",
        target_dialect="duckdb",
        col_types=_DATE,
        default_date_format="YYYY-MM-DD HH24:MI:SS",
    )
    assert res.sql == "STRFTIME(d, '%Y-%m-%d %H:%M:%S')"


_TO_CHAR_DATE_SQL = {
    "oracle": "TO_CHAR(d, 'MM/DD/YYYY HH24:MI:SS')",
    "postgres": "TO_CHAR(d, 'MM/DD/YYYY HH24:MI:SS')",
    "teradata": "TO_CHAR(d, 'MM/DD/YYYY HH24:MI:SS')",
    "duckdb": "STRFTIME(d, '%m/%d/%Y %H:%M:%S')",
    "spark": "DATE_FORMAT(d, 'MM/dd/yyyy HH:mm:ss')",
    "trino": "DATE_FORMAT(d, '%m/%d/%Y %T')",
}


@pytest.mark.parametrize("dialect", sorted(_TO_CHAR_DATE_SQL))
def test_to_char_date_rendered_sql_per_dialect(dialect: str) -> None:
    res = translate_expression("TO_CHAR(d)", target_dialect=dialect, col_types=_DATE)
    assert res.diagnostics == [], res.diagnostics
    assert res.sql == _TO_CHAR_DATE_SQL[dialect]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("CAST(0.5 AS DECIMAL(10, 2))", "0.5"),
        ("CAST(-0.5 AS DECIMAL(10, 2))", "-0.5"),
        ("CAST(1010.90 AS DECIMAL(10, 2))", "1010.9"),
        ("CAST(15.00 AS DECIMAL(10, 2))", "15"),
        ("CAST(15.68 AS DECIMAL(10, 2))", "15.68"),
        ("CAST(0 AS DECIMAL(10, 2))", "0"),
        ("CAST(100 AS INTEGER)", "100"),
        ("CAST(-1200 AS BIGINT)", "-1200"),
        ("CAST(0.000000000001 AS DECIMAL(38, 12))", "0.000000000001"),
        ("CAST(15.0 AS DOUBLE)", "15"),
        ("CAST(0.5 AS DOUBLE)", "0.5"),
        ("CAST(NULL AS DECIMAL(10, 2))", None),
    ],
)
def test_to_char_number_is_plain_decimal_text_on_duckdb(value: str, expected: str | None) -> None:
    assert _duck("TO_CHAR(n)", {"n": value}, _NUM) == expected


_NUM_TEXT_TAIL = "'([.][0-9]*[1-9])0+$|[.]0+$'"
_TO_CHAR_NUMBER_SQL = {
    # Oracle TO_CHAR(n, 'TM9') is the text minimum (no trailing zeros, fixed notation up to
    # 64 characters) but drops the leading zero of 0.5 ('.5'); the nlsparam pins the '.'.
    "oracle": (
        "REGEXP_REPLACE(TO_CHAR(CAST(n AS NUMBER), 'TM9', 'NLS_NUMERIC_CHARACTERS=''.,'''), "
        "'^(-?)[.]', '\\10.')"
    ),
    # Postgres NUMERIC text never uses an exponent and keeps the leading zero.
    "postgres": (
        f"REGEXP_REPLACE(CAST(CAST(n AS DECIMAL) AS VARCHAR), {_NUM_TEXT_TAIL}, '\\1', 'g')"
    ),
    "duckdb": f"REGEXP_REPLACE(CAST(n AS TEXT), {_NUM_TEXT_TAIL}, '\\1', 'g')",
    "spark": f"REGEXP_REPLACE(CAST(n AS STRING), {_NUM_TEXT_TAIL}, '$1')",
    "trino": f"REGEXP_REPLACE(CAST(n AS VARCHAR), {_NUM_TEXT_TAIL}, '$1')",
}


@pytest.mark.parametrize("dialect", sorted(_TO_CHAR_NUMBER_SQL))
def test_to_char_number_rendered_sql_per_dialect(dialect: str) -> None:
    res = translate_expression("TO_CHAR(n)", target_dialect=dialect, col_types=_NUM)
    assert res.diagnostics == [], res.diagnostics
    assert res.sql == _TO_CHAR_NUMBER_SQL[dialect]


@pytest.mark.parametrize("dialect", ["teradata", "tsql"])
def test_to_char_number_blocks_where_the_text_form_is_not_guaranteed(dialect: str) -> None:
    _blocked("TO_CHAR(n)", dialect, _NUM)
    _blocked("n || '-'", dialect, _NUM)


@pytest.mark.parametrize("dialect", ["oracle", "postgres", "duckdb", "spark", "trino"])
def test_to_char_unknown_datatype_blocks(dialect: str) -> None:
    message = _blocked("TO_CHAR(x)", dialect, {})
    assert "datatype" in message


@pytest.mark.parametrize("dialect", ["oracle", "postgres", "duckdb", "teradata"])
def test_to_char_string_stays_a_cast(dialect: str) -> None:
    res = translate_expression("TO_CHAR(s)", target_dialect=dialect, col_types=_TEXT)
    assert res.diagnostics == []
    assert res.sql.startswith("CAST(s AS ")


@pytest.mark.parametrize(
    ("fmt", "expected"),
    [
        ("YYYYMMDD", "20240115"),
        ("MM/DD/YYYY", "01/15/2024"),
        ("yyyy-mm-dd hh24:mi:ss", "2024-01-15 22:20:30"),
        ("HH12:MI", "10:20"),
        ("DD.MM.YY", "15.01.24"),
    ],
)
def test_to_char_with_supported_format_on_duckdb(fmt: str, expected: str) -> None:
    row = {"d": "TIMESTAMP '2024-01-15 22:20:30'"}
    assert _duck(f"TO_CHAR(d, '{fmt}')", row, _DATE) == expected


@pytest.mark.parametrize(
    ("dialect", "expected"),
    [
        ("trino", "DATE_FORMAT(d, '%Y%m%d')"),
        ("spark", "DATE_FORMAT(d, 'yyyyMMdd')"),
        ("oracle", "TO_CHAR(d, 'YYYYMMDD')"),
        ("postgres", "TO_CHAR(d, 'YYYYMMDD')"),
    ],
)
def test_to_char_with_format_rendered_sql(dialect: str, expected: str) -> None:
    res = translate_expression("TO_CHAR(d, 'YYYYMMDD')", target_dialect=dialect, col_types=_DATE)
    assert res.diagnostics == [], res.diagnostics
    assert res.sql == expected


@pytest.mark.parametrize("dialect", ["duckdb", "spark", "trino"])
@pytest.mark.parametrize("fmt", ["MON DD YYYY", "DDD", "YYYY Q", "HH:MI AM", "SS.MS", 'YYYY"x"'])
def test_to_char_with_unsupported_format_blocks(dialect: str, fmt: str) -> None:
    message = _blocked(f"TO_CHAR(d, '{fmt}')", dialect, _DATE)
    assert "format" in message


def test_concat_number_operand_uses_powercenter_text_on_duckdb() -> None:
    assert _duck("amt || '-'", {"amt": "CAST(0.50 AS DECIMAL(10, 2))"}, _NUM) == "0.5-"
    assert _duck("amt || '-'", {"amt": "CAST(-15.60 AS DECIMAL(10, 2))"}, _NUM) == "-15.6-"
    assert _duck("CONCAT(amt, 'x')", {"amt": "CAST(7 AS INTEGER)"}, _NUM) == "7x"
    row = {"amt": "CAST(NULL AS DECIMAL(10, 2))", "n": "CAST(NULL AS DECIMAL(10, 2))"}
    assert _duck("amt || n", row, _NUM) is None


def test_concat_date_operand_uses_powercenter_default_format_on_duckdb() -> None:
    row = {"d": "TIMESTAMP '2024-01-15 10:20:30'"}
    assert _duck("'at ' || d", row, _DATE) == "at 01/15/2024 10:20:30"


def test_concat_number_operand_rendered_sql() -> None:
    ora = translate_expression("amt || '-'", target_dialect="oracle", col_types=_NUM)
    assert ora.diagnostics == []
    assert ora.sql == (
        "REGEXP_REPLACE(TO_CHAR(CAST(amt AS NUMBER), 'TM9', 'NLS_NUMERIC_CHARACTERS=''.,'''), "
        "'^(-?)[.]', '\\10.') || '-'"
    )
    ora_d = translate_expression("CONCAT('x', d)", target_dialect="oracle", col_types=_DATE)
    assert ora_d.sql == "CONCAT('x', TO_CHAR(d, 'MM/DD/YYYY HH24:MI:SS'))"
    pg = translate_expression("amt || '-'", target_dialect="postgres", col_types=_NUM)
    assert pg.sql == (
        f"CONCAT(REGEXP_REPLACE(CAST(CAST(amt AS DECIMAL) AS VARCHAR), {_NUM_TEXT_TAIL}, "
        "'\\1', 'g'), '-')"
    )


@pytest.mark.parametrize("dialect", ["oracle", "postgres", "duckdb", "spark", "trino"])
def test_concat_unknown_operand_blocks(dialect: str) -> None:
    message = _blocked("x || '-'", dialect, {})
    assert "datatype" in message


def test_concat_of_text_operands_is_unchanged() -> None:
    res = translate_expression("s || '-' || s", target_dialect="oracle", col_types=_TEXT)
    assert res.sql == "s || '-' || s"


def _p(name: str, ptype: str, dtype: str, **kw: object) -> PortIR:
    return PortIR(name=name, datatype=dtype, port_type=ptype, **kw)


def _c(a: str, af: str, b: str, bf: str) -> ConnectorIR:
    return ConnectorIR(from_instance=a, from_field=af, to_instance=b, to_field=bf)


def _mapping() -> MappingIR:
    cols = [
        _p("ID", "OUTPUT", "integer", precision=10),
        _p("AMT", "OUTPUT", "decimal", precision=10, scale=2),
        _p("DT", "OUTPUT", "date/time", precision=29),
    ]
    src = NodeIR(
        instance_name="SRC", transformation_name="SRC", node_type="Source Definition", ports=cols
    )
    sq = NodeIR(
        instance_name="SQ_SRC",
        transformation_name="SQ_SRC",
        node_type="Source Qualifier",
        associated_sources=["SRC"],
        ports=[p.model_copy(update={"port_type": "INPUT/OUTPUT"}) for p in cols],
    )
    outs = [
        ("O_TRUNC", "integer", "TO_INTEGER(AMT, TRUE)"),
        ("O_ROUND", "integer", "TO_INTEGER(AMT)"),
        ("O_DT", "string", "TO_CHAR(DT)"),
        ("O_AMT", "string", "TO_CHAR(AMT)"),
        ("O_CAT", "string", "AMT || '-'"),
    ]
    exp1 = NodeIR(
        instance_name="EXP1",
        transformation_name="EXP1",
        node_type="Expression",
        ports=[
            _p("ID", "INPUT/OUTPUT", "integer", precision=10),
            _p("AMT", "INPUT", "decimal", precision=10, scale=2),
            _p("DT", "INPUT", "date/time", precision=29),
            *[_p(n, "OUTPUT", t, precision=40, expression=e) for n, t, e in outs],
        ],
    )
    tgt_cols = [("ID", "integer"), *[(n, t) for n, t, _ in outs]]
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[_p(n, "INPUT", t, precision=40) for n, t in tgt_cols],
    )
    return MappingIR(
        source_file="i81.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_i81",
        nodes=[src, sq, exp1, tgt],
        connectors=[
            *[_c("SRC", p.name, "SQ_SRC", p.name) for p in cols],
            *[_c("SQ_SRC", p.name, "EXP1", p.name) for p in cols],
            *[_c("EXP1", n, "TGT", n) for n, _ in tgt_cols],
        ],
    )


def test_end_to_end_conversion_values_on_duckdb() -> None:
    mapping = _mapping()
    prop = plan_workflow_hierarchy(None, [mapping], {}, workflow_name_fallback="wf_i81")
    res = DeterministicConversionEngine().convert(mapping, prop, "duckdb", ProjectConfig())
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    mart = next(
        f
        for f in res.files
        if f.relative_path.parts[1] == "marts" and f.relative_path.suffix == ".sql"
    )
    con = duckdb.connect()
    con.execute(
        "create table src as select * from (values "
        "(1, 15.68::DECIMAL(10, 2), TIMESTAMP '2024-01-15 10:20:30'), "
        "(2, -15.68::DECIMAL(10, 2), TIMESTAMP '1999-12-31 23:59:59'), "
        "(3, 0.50::DECIMAL(10, 2), TIMESTAMP '2024-02-29 00:00:00')) t(id, amt, dt)"
    )
    rendered = jinja2.Environment(undefined=jinja2.StrictUndefined).from_string(
        mart.content
    ).render(
        config=lambda **_k: "",
        ref=lambda name: "src",
        source=lambda _s, t: t,
        var=lambda k, d=None: d,
        is_incremental=lambda: False,
    )
    rows = sorted(con.execute(rendered).fetchall())
    assert rows == [
        (1, 15, 16, "01/15/2024 10:20:30", "15.68", "15.68-"),
        (2, -15, -16, "12/31/1999 23:59:59", "-15.68", "-15.68-"),
        (3, 0, 1, "02/29/2024 00:00:00", "0.5", "0.5-"),
    ]


@pytest.mark.parametrize(
    ("expr", "row", "expected"),
    [
        ("SUBSTR(n, 1, 3)", {"n": "CAST(0.50 AS DECIMAL(10, 2))"}, "0.5"),
        ("LPAD(n, 6, '0')", {"n": "CAST(12.30 AS DECIMAL(10, 2))"}, "0012.3"),
        ("INSTR(n, '.')", {"n": "CAST(1010.90 AS DECIMAL(10, 2))"}, 5),
        ("LENGTH(n)", {"n": "CAST(15.00 AS DECIMAL(10, 2))"}, 2),
        ("LENGTH(d)", {"d": "TIMESTAMP '2024-01-15 10:20:30'"}, 19),
        ("SUBSTR(d, 1, 10)", {"d": "TIMESTAMP '2024-01-15 10:20:30'"}, "01/15/2024"),
        ("REPLACECHR(0, n, '.', '')", {"n": "CAST(-0.50 AS DECIMAL(10, 2))"}, "-05"),
    ],
)
def test_string_function_converts_number_and_date_like_powercenter(
    expr: str, row: dict[str, str], expected: object
) -> None:
    assert _duck(expr, row, {**_NUM, **_DATE}) == expected


def test_string_function_number_argument_on_oracle_keeps_leading_zero() -> None:
    res = translate_expression("SUBSTR(n, 1, 3)", target_dialect="oracle", col_types=_NUM)
    assert res.sql == (
        "SUBSTR(REGEXP_REPLACE(TO_CHAR(CAST(n AS NUMBER), 'TM9', "
        "'NLS_NUMERIC_CHARACTERS=''.,'''), '^(-?)[.]', '\\10.'), 1, 3)"
    )
    res = translate_expression("SUBSTR(s, 1, 3)", target_dialect="oracle", col_types=_TEXT)
    assert res.sql == "SUBSTR(s, 1, 3)"


@pytest.mark.parametrize(
    ("value", "scale", "expected"),
    [
        ("'15.6789'", 3, "15.679"),
        ("'-15.6789'", 3, "-15.679"),
        ("'0.0025'", 3, "0.003"),
        ("'-0.0025'", 3, "-0.003"),
        ("'   123.87'", 3, "123.870"),
    ],
)
def test_to_decimal_rounds_half_away_from_zero_on_duckdb(
    value: str, scale: int, expected: str
) -> None:
    assert str(_duck(f"TO_DECIMAL(s, {scale})", {"s": value}, _TEXT)) == expected


def test_to_decimal_teradata_rounds_half_away_from_zero_explicitly() -> None:
    res = translate_expression("TO_DECIMAL(s, 2)", target_dialect="teradata", col_types=_TEXT)
    assert res.sql == (
        "CAST(TRUNC(CAST(s AS DECIMAL(38, 18)) + SIGN(CAST(s AS DECIMAL(38, 18))) * 0.005, 2)"
        " AS DECIMAL(38, 2))"
    )


@pytest.mark.parametrize("expr", ["TO_DECIMAL(s, x)", "TO_DECIMAL(s, 29)", "TO_DECIMAL(s, -1)"])
def test_to_decimal_scale_must_be_a_literal_from_0_to_28(expr: str) -> None:
    message = _blocked(expr, "duckdb", {**_TEXT, "x": "integer"})
    assert "scale" in message


def _add_string_handoffs(mapping: MappingIR) -> None:
    exp1 = next(n for n in mapping.nodes if n.instance_name == "EXP1")
    tgt = next(n for n in mapping.nodes if n.instance_name == "TGT")
    exp1.ports.extend(
        [
            _p("S_EXPR_AMT", "OUTPUT", "string", precision=40, expression="AMT"),
            _p("S_EXPR_DT", "OUTPUT", "string", precision=40, expression="DT"),
            _p("S_IO_AMT", "INPUT/OUTPUT", "string", precision=40),
            _p("D_AMT", "INPUT/OUTPUT", "decimal", precision=10, scale=2),
        ]
    )
    tgt.ports.extend(
        _p(n, "INPUT", "string", precision=40)
        for n in ("S_EXPR_AMT", "S_EXPR_DT", "S_IO_AMT", "S_TGT_AMT")
    )
    mapping.connectors.extend(
        [
            _c("SQ_SRC", "AMT", "EXP1", "S_IO_AMT"),
            _c("SQ_SRC", "AMT", "EXP1", "D_AMT"),
            _c("EXP1", "S_EXPR_AMT", "TGT", "S_EXPR_AMT"),
            _c("EXP1", "S_EXPR_DT", "TGT", "S_EXPR_DT"),
            _c("EXP1", "S_IO_AMT", "TGT", "S_IO_AMT"),
            _c("EXP1", "D_AMT", "TGT", "S_TGT_AMT"),
        ]
    )


def test_number_and_date_into_string_ports_get_powercenter_text_on_duckdb() -> None:
    mapping = _mapping()
    _add_string_handoffs(mapping)
    prop = plan_workflow_hierarchy(None, [mapping], {}, workflow_name_fallback="wf_i81")
    res = DeterministicConversionEngine().convert(mapping, prop, "duckdb", ProjectConfig())
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    mart = next(
        f
        for f in res.files
        if f.relative_path.parts[1] == "marts" and f.relative_path.suffix == ".sql"
    )
    con = duckdb.connect()
    con.execute(
        "create table src as select * from (values "
        "(1, 15.68::DECIMAL(10, 2), TIMESTAMP '2024-01-15 10:20:30'), "
        "(3, 0.50::DECIMAL(10, 2), TIMESTAMP '2024-02-29 00:00:00')) t(id, amt, dt)"
    )
    rendered = jinja2.Environment(undefined=jinja2.StrictUndefined).from_string(
        mart.content
    ).render(
        config=lambda **_k: "",
        ref=lambda name: "src",
        source=lambda _s, t: t,
        var=lambda k, d=None: d,
        is_incremental=lambda: False,
    )
    rows = sorted(
        con.execute(
            f"select id, s_expr_amt, s_expr_dt, s_io_amt, s_tgt_amt from ({rendered})"
        ).fetchall()
    )
    assert rows == [
        (1, "15.68", "01/15/2024 10:20:30", "15.68", "15.68"),
        (3, "0.5", "02/29/2024 00:00:00", "0.5", "0.5"),
    ]


def test_number_into_string_port_blocks_where_the_target_has_no_text_form() -> None:
    mapping = _mapping()
    _add_string_handoffs(mapping)
    prop = plan_workflow_hierarchy(None, [mapping], {}, workflow_name_fallback="wf_i81")
    res = DeterministicConversionEngine().convert(mapping, prop, "teradata", ProjectConfig())
    blocked = [
        d.message
        for d in res.diagnostics
        if d.code == "INF-GEN-006" and "writes a number or date into the string type" in d.message
    ]
    assert len(blocked) == 3, [d.message for d in res.diagnostics]
    mart = next(
        f
        for f in res.files
        if f.relative_path.parts[1] == "marts" and f.relative_path.suffix == ".sql"
    )
    content = mart.content.lower()
    assert "inf-gen-006 number or date into string port s_expr_amt" in content
    assert "inf-gen-006 number or date into string port s_io_amt" in content
    assert "inf-gen-006 number or date into string s_tgt_amt" in content
