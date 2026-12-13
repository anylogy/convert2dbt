from __future__ import annotations

import datetime
from pathlib import Path

import duckdb
import jinja2
import pytest
import sqlglot

from inf2dbt.convert.deterministic import (
    DeterministicConversionEngine,
    emit_project_scaffolding,
)
from inf2dbt.convert.expr_translator import (
    strip_jinja_for_sqlglot,
    translate_expression,
    transpile_sql_override,
)
from inf2dbt.convert.typeflow import ValueInfo, ValueType, ViolationKind, evaluate_sql
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.ir import (
    ConnectorIR,
    MappingIR,
    MappingVariableIR,
    NodeIR,
    PortIR,
)
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies, plan_workflow_hierarchy
from inf2dbt.validate.dbt_validator import run_offline_duckdb_explain
from inf2dbt.validate.static_validator import validate_emitted_files

_DIALECTS = ("postgres", "duckdb", "oracle", "teradata", "spark", "trino", "tsql")
_FIXTURES = Path(__file__).resolve().parents[5] / "tests" / "fixtures" / "informatica"


def _port(name: str, ptype: str = "INPUT/OUTPUT", datatype: str = "string", **kw: object) -> PortIR:
    return PortIR(name=name, datatype=datatype, port_type=ptype, **kw)


def _convert_single(
    mapping: MappingIR,
    *,
    dialect: str = "duckdb",
    target_name: str = "tgt.sql",
):
    prop = plan_workflow_hierarchy(None, [mapping], {}, workflow_name_fallback="wf_issue39")
    res = DeterministicConversionEngine().convert(
        mapping, prop, dialect, ProjectConfig(target_dialect=dialect)
    )
    mart = next(f for f in res.files if f.relative_path.name == target_name)
    return res, mart.content, prop


def _render_dbt_sql(
    sql: str,
    *,
    table_map: dict[str, str] | None = None,
    vars_map: dict[str, object] | None = None,
) -> str:
    tmap = table_map or {}
    vmap = vars_map or {}

    def _ref(name: str) -> str:
        if name in tmap:
            return tmap[name]
        for suffix, phys in tmap.items():
            if name.endswith(suffix):
                return phys
        return name

    def _source(src: str, tbl: str) -> str:
        return tmap.get(tbl, tbl)

    def _var(key: str, default: object = None) -> object:
        return vmap.get(key, default)

    return (
        jinja2.Environment(undefined=jinja2.StrictUndefined)
        .from_string(sql)
        .render(
            config=lambda **_kw: "",
            ref=_ref,
            source=_source,
            var=_var,
        )
    )


def _duck_eval(
    expr: str,
    from_sql: str,
    *,
    col_types: dict[object, object] | None = None,
    var_types: dict[str, str] | None = None,
) -> object:
    res = translate_expression(
        expr,
        target_dialect="duckdb",
        col_types=col_types,
        var_types=var_types,
    )
    assert res.diagnostics == [], res.diagnostics
    assert "TODO(inf2dbt)" not in res.sql, res.sql
    return duckdb.sql(f"SELECT {res.sql} FROM {from_sql}").fetchall()[0][0]


@pytest.mark.parametrize(
    ("ts_sql", "fmt", "expected"),
    [
        ("TIMESTAMP '2024-03-15 14:25:09.987654'", "YYYY", 2024),
        ("TIMESTAMP '2024-03-15 14:25:09.987654'", "YYY", 2024),
        ("TIMESTAMP '2024-03-15 14:25:09.987654'", "YY", 2024),
        ("TIMESTAMP '2024-03-15 14:25:09.987654'", "Y", 2024),
        ("TIMESTAMP '2024-03-15 14:25:09.987654'", "MM", 3),
        ("TIMESTAMP '2024-03-15 14:25:09.987654'", "MON", 3),
        ("TIMESTAMP '2024-03-15 14:25:09.987654'", "MONTH", 3),
        ("TIMESTAMP '2024-03-15 14:25:09.987654'", "DD", 15),
        ("DATE '2024-01-01'", "DDD", 1),
        ("DATE '2024-03-15'", "DDD", 75),
        ("DATE '2024-12-31'", "DDD", 366),
        ("DATE '2023-12-31'", "DDD", 365),
        ("DATE '2024-03-15'", "ddd", 75),
        ("TIMESTAMP '2024-03-15 14:25:09.987654'", "HH", 14),
        ("TIMESTAMP '2024-03-15 14:25:09.987654'", "HH24", 14),
        ("TIMESTAMP '2024-03-15 14:25:09.987654'", "MI", 25),
        ("TIMESTAMP '2024-03-15 14:25:09.987654'", "SS", 9),
        ("TIMESTAMP '2024-03-15 14:25:09.987654'", "MS", 987),
        ("TIMESTAMP '2024-03-15 14:25:09.987654'", "US", 987654),
        ("CAST(NULL AS TIMESTAMP)", "DDD", None),
        ("CAST(NULL AS TIMESTAMP)", "MS", None),
    ],
)
def test_get_date_part_duckdb_runtime_semantics(
    ts_sql: str, fmt: str, expected: int | None
) -> None:
    got = _duck_eval(f"GET_DATE_PART(d, '{fmt}')", f"(SELECT {ts_sql} AS d) AS t")
    assert got == expected


@pytest.mark.parametrize("dialect", _DIALECTS)
def test_get_date_part_ddd_and_ss_all_dialects_parse_and_never_fallback_to_year(
    dialect: str,
) -> None:
    res_ddd = translate_expression("GET_DATE_PART(d, 'DDD')", target_dialect=dialect)
    assert res_ddd.diagnostics == [], (dialect, res_ddd.diagnostics)
    assert "TODO(inf2dbt)" not in res_ddd.sql
    assert "EXTRACT(YEAR" not in res_ddd.sql.upper()
    sqlglot.parse_one(res_ddd.sql, read=dialect)

    if dialect == "oracle":
        assert "TO_CHAR" in res_ddd.sql.upper() and "'DDD'" in res_ddd.sql
    elif dialect == "spark":
        assert "DAYOFYEAR" in res_ddd.sql.upper()
    elif dialect == "tsql":
        assert "DATEPART" in res_ddd.sql.upper() and "DAYOFYEAR" in res_ddd.sql.upper()
    elif dialect == "teradata":
        assert "TD_DAY_OF_YEAR" in res_ddd.sql.upper()
    elif dialect == "duckdb":
        assert "DAYOFYEAR" in res_ddd.sql.upper() or "DOY" in res_ddd.sql.upper()
    else:
        assert "DOY" in res_ddd.sql.upper()

    res_ss = translate_expression("GET_DATE_PART(d, 'SS')", target_dialect=dialect)
    assert res_ss.diagnostics == [], (dialect, res_ss.diagnostics)
    sqlglot.parse_one(res_ss.sql, read=dialect)
    if dialect in ("postgres", "oracle", "teradata"):
        assert "FLOOR" in res_ss.sql.upper()


@pytest.mark.parametrize(
    ("dialect", "fmt", "supported"),
    [
        ("duckdb", "MS", True),
        ("duckdb", "US", True),
        ("duckdb", "NS", False),
        ("postgres", "MS", True),
        ("postgres", "US", True),
        ("postgres", "NS", False),
        ("oracle", "MS", True),
        ("oracle", "US", True),
        ("oracle", "NS", True),
        ("tsql", "MS", True),
        ("tsql", "US", True),
        ("tsql", "NS", True),
        ("trino", "MS", True),
        ("trino", "US", False),
        ("trino", "NS", False),
        ("spark", "MS", False),
        ("teradata", "MS", False),
    ],
)
def test_get_date_part_subsecond_precision_support(dialect: str, fmt: str, supported: bool) -> None:
    res = translate_expression(f"GET_DATE_PART(d, '{fmt}')", target_dialect=dialect)
    if supported:
        assert res.diagnostics == [], (dialect, fmt, res.diagnostics)
        assert "TODO(inf2dbt)" not in res.sql
        sqlglot.parse_one(res.sql, read=dialect)
    else:
        assert any(d.code == "INF-PRS-002" for d in res.diagnostics), (
            dialect,
            fmt,
            res.diagnostics,
        )
        assert "TODO(inf2dbt): INF-PRS-002" in res.sql


@pytest.mark.parametrize(
    "expr",
    [
        "GET_DATE_PART(d, 'D')",
        "GET_DATE_PART(d, 'DY')",
        "GET_DATE_PART(d, 'DAY')",
        "GET_DATE_PART(d, 'HH12')",
        "GET_DATE_PART(d, 'Q')",
        "GET_DATE_PART(d, 'WW')",
        "GET_DATE_PART(d, 'YEAR')",
        "GET_DATE_PART(d, 'BOGUS')",
        "GET_DATE_PART(d, '')",
        "GET_DATE_PART(d, fmt_col)",
        "GET_DATE_PART(d, NULL)",
        "GET_DATE_PART(d)",
        "GET_DATE_PART(d, 'YYYY', 1)",
    ],
)
def test_get_date_part_invalid_or_ambiguous_fails_closed(expr: str) -> None:
    res = translate_expression(expr, target_dialect="duckdb")
    assert any(d.code == "INF-PRS-002" for d in res.diagnostics), (expr, res.diagnostics)
    assert "TODO(inf2dbt): INF-PRS-002" in res.sql
    assert "EXTRACT(YEAR" not in res.sql.upper()


@pytest.mark.parametrize("dialect", ("duckdb", "postgres", "spark", "teradata", "tsql"))
def test_get_date_part_ddd_typeflow_rejects_text_input(dialect: str) -> None:
    res = translate_expression("GET_DATE_PART(s, 'DDD')", target_dialect=dialect)
    assert res.diagnostics == []
    info, violation = evaluate_sql(
        res.sql,
        dialect=dialect,
        col_types={(None, "s"): ValueInfo(ValueType.TEXT)},
    )
    assert info.kind == ValueType.NUMERIC
    assert violation is not None and violation.kind == ViolationKind.TEXT_IN_TEMPORAL_OP, (
        dialect,
        res.sql,
        violation,
    )


@pytest.mark.parametrize("dialect", _DIALECTS)
@pytest.mark.parametrize(
    "expr",
    [
        "ERROR('transformation error')",
        "ERROR('invalid negative amount')",
        "ERROR(err_msg_col)",
        "ERROR()",
        "IIF(amt < 0, ERROR('transformation error'), amt)",
    ],
)
def test_error_function_fails_closed_all_dialects_and_oracle_placeholder_has_length(
    dialect: str, expr: str
) -> None:
    res = translate_expression(expr, target_dialect=dialect)
    assert any(d.code == "INF-GEN-006" for d in res.diagnostics), (dialect, expr, res.diagnostics)
    assert "TODO(inf2dbt): INF-GEN-006" in res.sql
    assert res.sql.strip().upper() != "NULL"
    sqlglot.parse_one(res.sql, read=dialect)
    if dialect == "oracle":
        assert "CAST(NULL AS VARCHAR2(4000))" in res.sql
        assert "AS VARCHAR)" not in res.sql
    else:
        assert "CAST(NULL AS VARCHAR)" in res.sql


def test_output_port_boilerplate_error_default_is_ignored_while_active_expression_blocks() -> None:
    def _build_mapping(*, active_error: bool) -> MappingIR:
        out_expr = "IIF(AMT < 0, ERROR('transformation error'), AMT)" if active_error else "AMT * 2"
        return MappingIR(
            source_file="err.xml",
            source_sha256="1" * 64,
            folder_name="FIN",
            mapping_name="m_err",
            nodes=[
                NodeIR(
                    instance_name="SRC",
                    transformation_name="SRC",
                    node_type="Source Definition",
                    ports=[_port("AMT", "OUTPUT", "decimal", precision=10, scale=2)],
                ),
                NodeIR(
                    instance_name="SQ",
                    transformation_name="SQ",
                    node_type="Source Qualifier",
                    associated_sources=["SRC"],
                    ports=[_port("AMT", "INPUT/OUTPUT", "decimal", precision=10, scale=2)],
                ),
                NodeIR(
                    instance_name="EXP",
                    transformation_name="EXP",
                    node_type="Expression",
                    ports=[
                        _port("AMT", "INPUT", "decimal", precision=10, scale=2),
                        _port(
                            "OUT_AMT",
                            "OUTPUT",
                            "decimal",
                            precision=10,
                            scale=2,
                            expression=out_expr,
                            default_value="ERROR('transformation error')",
                        ),
                    ],
                ),
                NodeIR(
                    instance_name="TGT",
                    transformation_name="TGT",
                    node_type="Target Definition",
                    ports=[_port("OUT_AMT", "INPUT", "decimal", precision=10, scale=2)],
                ),
            ],
            connectors=[
                ConnectorIR(
                    from_instance="SRC", from_field="AMT", to_instance="SQ", to_field="AMT"
                ),
                ConnectorIR(
                    from_instance="SQ", from_field="AMT", to_instance="EXP", to_field="AMT"
                ),
                ConnectorIR(
                    from_instance="EXP", from_field="OUT_AMT", to_instance="TGT", to_field="OUT_AMT"
                ),
            ],
        )

    clean_res, clean_sql, _ = _convert_single(_build_mapping(active_error=False))
    assert clean_res.status == "CONVERTED", clean_res.diagnostics
    assert "TODO(inf2dbt)" not in clean_sql

    blocked_res, blocked_sql, _ = _convert_single(
        _build_mapping(active_error=True), dialect="oracle"
    )
    assert blocked_res.status == "PARTIAL"
    assert any(d.code == "INF-GEN-006" for d in blocked_res.diagnostics)
    assert "TODO(inf2dbt): INF-GEN-006" in blocked_sql
    assert "CAST(NULL AS VARCHAR2(4000))" in blocked_sql


@pytest.mark.parametrize(
    ("expr", "from_sql", "col_types", "var_types", "expected"),
    [
        ("IIF(a > 1, 5)", "(SELECT 2 AS a) AS t", None, None, 5),
        ("IIF(a > 1, 5)", "(SELECT 1 AS a) AS t", None, None, 0),
        ("IIF(a > 1, 5)", "(SELECT CAST(NULL AS INT) AS a) AS t", None, None, 0),
        ("IIF(a > 1, -3.5)", "(SELECT 0 AS a) AS t", None, None, 0),
        ("IIF(a > 1, 'yes')", "(SELECT 2 AS a) AS t", None, None, "yes"),
        ("IIF(a > 1, 'yes')", "(SELECT 0 AS a) AS t", None, None, ""),
        ("IIF(a > 1, 'yes')", "(SELECT CAST(NULL AS INT) AS a) AS t", None, None, ""),
        (
            "IIF(a > 1, TO_DATE('2024-03-15', 'YYYY-MM-DD'))",
            "(SELECT 2 AS a) AS t",
            None,
            None,
            datetime.datetime(2024, 3, 15, 0, 0),
        ),
        (
            "IIF(a > 1, TO_DATE('2024-03-15', 'YYYY-MM-DD'))",
            "(SELECT 0 AS a) AS t",
            None,
            None,
            None,
        ),
        ("IIF(a > 1, TRUE)", "(SELECT 2 AS a) AS t", None, None, True),
        ("IIF(a > 1, TRUE)", "(SELECT 0 AS a) AS t", None, None, False),
        ("IIF(IS_NUMBER(s), TO_INTEGER(s))", "(SELECT '42' AS s) AS t", None, None, 42),
        ("IIF(IS_NUMBER(s), TO_INTEGER(s))", "(SELECT 'abc' AS s) AS t", None, None, 0),
        (
            "IIF(IS_NUMBER(s), TO_INTEGER(s))",
            "(SELECT CAST(NULL AS VARCHAR) AS s) AS t",
            None,
            None,
            0,
        ),
        (
            "IIF(a > 1, x)",
            "(SELECT 0 AS a, 99 AS x) AS t",
            {"x": "decimal"},
            None,
            0,
        ),
        (
            "IIF(a > 1, x)",
            "(SELECT 0 AS a, 'hello' AS x) AS t",
            {"x": "string"},
            None,
            "",
        ),
        (
            "IIF(a > 1, x)",
            "(SELECT 0 AS a, DATE '2024-01-01' AS x) AS t",
            {"x": "date/time"},
            None,
            None,
        ),
        (
            "IIF(a > 1, x)",
            "(SELECT 0 AS a, TRUE AS x) AS t",
            {"x": "boolean"},
            None,
            False,
        ),
    ],
)
def test_two_arg_iif_duckdb_runtime_semantics(
    expr: str,
    from_sql: str,
    col_types: dict[object, object] | None,
    var_types: dict[str, str] | None,
    expected: object,
) -> None:
    got = _duck_eval(expr, from_sql, col_types=col_types, var_types=var_types)
    assert got == expected


def test_two_arg_iif_typed_mapping_variable_default() -> None:
    num_res = translate_expression(
        "IIF(a > 1, $$BONUS)", target_dialect="duckdb", var_types={"bonus": "decimal"}
    )
    assert num_res.diagnostics == []
    assert "ELSE 0 END" in num_res.sql.upper()

    str_res = translate_expression(
        "IIF(a > 1, $$TAG)", target_dialect="duckdb", var_types={"tag": "string"}
    )
    assert str_res.diagnostics == []
    assert "ELSE '' END" in str_res.sql.upper()


@pytest.mark.parametrize(
    ("expr", "col_types"),
    [
        ("IIF(a > 1, mystery_col)", None),
        ("IIF(a > 1, NULL)", None),
        ("IIF(a > 1, raw_blob)", {"raw_blob": "binary"}),
        ("IIF(a > 1, $$UNKNOWN_VAR)", None),
    ],
)
def test_two_arg_iif_unknown_or_binary_type_fails_closed(
    expr: str, col_types: dict[object, object] | None
) -> None:
    res = translate_expression(expr, target_dialect="duckdb", col_types=col_types)
    assert any(d.code == "INF-PRS-002" for d in res.diagnostics), (expr, res.diagnostics)
    assert "TODO(inf2dbt): INF-PRS-002" in res.sql


def test_two_arg_iif_deterministic_expression_mapping_in_duckdb() -> None:
    mapping = MappingIR(
        source_file="iif2.xml",
        source_sha256="2" * 64,
        folder_name="SALES",
        mapping_name="m_iif2",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[
                    _port("ID", "OUTPUT", "integer"),
                    _port("SALES", "OUTPUT", "decimal", precision=10, scale=2),
                    _port("COMMISSION", "OUTPUT", "decimal", precision=10, scale=2),
                    _port("EMP_NAME", "OUTPUT", "string", precision=40),
                    _port("HIRE_DT", "OUTPUT", "date/time"),
                ],
            ),
            NodeIR(
                instance_name="SQ",
                transformation_name="SQ",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                ports=[
                    _port("ID", "INPUT/OUTPUT", "integer"),
                    _port("SALES", "INPUT/OUTPUT", "decimal", precision=10, scale=2),
                    _port("COMMISSION", "INPUT/OUTPUT", "decimal", precision=10, scale=2),
                    _port("EMP_NAME", "INPUT/OUTPUT", "string", precision=40),
                    _port("HIRE_DT", "INPUT/OUTPUT", "date/time"),
                ],
            ),
            NodeIR(
                instance_name="EXP",
                transformation_name="EXP",
                node_type="Expression",
                ports=[
                    _port("ID", "INPUT/OUTPUT", "integer"),
                    _port("SALES", "INPUT", "decimal", precision=10, scale=2),
                    _port("COMMISSION", "INPUT", "decimal", precision=10, scale=2),
                    _port("EMP_NAME", "INPUT", "string", precision=40),
                    _port("HIRE_DT", "INPUT", "date/time"),
                    _port(
                        "V_COMM",
                        "LOCAL VARIABLE",
                        "decimal",
                        precision=10,
                        scale=2,
                        expression="IIF(SALES > 500, COMMISSION)",
                    ),
                    _port(
                        "OUT_COMM",
                        "OUTPUT",
                        "decimal",
                        precision=10,
                        scale=2,
                        expression="V_COMM",
                    ),
                    _port(
                        "OUT_TAG",
                        "OUTPUT",
                        "string",
                        precision=40,
                        expression="IIF(SALES > 500, EMP_NAME)",
                    ),
                    _port(
                        "OUT_DT",
                        "OUTPUT",
                        "date/time",
                        expression="IIF(SALES > 500, HIRE_DT)",
                    ),
                ],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[
                    _port("ID", "INPUT", "integer"),
                    _port("OUT_COMM", "INPUT", "decimal", precision=10, scale=2),
                    _port("OUT_TAG", "INPUT", "string", precision=40),
                    _port("OUT_DT", "INPUT", "date/time"),
                ],
            ),
        ],
        connectors=[
            *[
                ConnectorIR(from_instance="SRC", from_field=f, to_instance="SQ", to_field=f)
                for f in ("ID", "SALES", "COMMISSION", "EMP_NAME", "HIRE_DT")
            ],
            *[
                ConnectorIR(from_instance="SQ", from_field=f, to_instance="EXP", to_field=f)
                for f in ("ID", "SALES", "COMMISSION", "EMP_NAME", "HIRE_DT")
            ],
            *[
                ConnectorIR(from_instance="EXP", from_field=f, to_instance="TGT", to_field=f)
                for f in ("ID", "OUT_COMM", "OUT_TAG", "OUT_DT")
            ],
        ],
    )
    res, sql, _ = _convert_single(mapping)
    assert res.status == "CONVERTED", res.diagnostics

    con = duckdb.connect(":memory:")
    con.execute(
        "CREATE TABLE src_t (id INT, sales DECIMAL(10,2), commission DECIMAL(10,2), "
        "emp_name VARCHAR, hire_dt TIMESTAMP)"
    )
    con.execute(
        "INSERT INTO src_t VALUES "
        "(1, 600.00, 50.00, 'Alice', TIMESTAMP '2024-01-10 00:00:00'), "
        "(2, 200.00, 20.00, 'Bob', TIMESTAMP '2024-02-20 00:00:00'), "
        "(3, NULL, 10.00, 'Cara', TIMESTAMP '2024-03-30 00:00:00')"
    )
    rendered = _render_dbt_sql(sql, table_map={"__src": "src_t"})
    rows = con.execute(f"SELECT * FROM ({rendered}) ORDER BY id").fetchall()
    con.close()

    assert rows[0] == (1, 50, "Alice", datetime.datetime(2024, 1, 10, 0, 0))
    assert rows[1] == (2, 0, "", None)
    assert rows[2] == (3, 0, "", None)


@pytest.mark.parametrize(
    ("s_sql", "pat_sql", "expected"),
    [
        ("'123'", "'[0-9]+'", True),
        ("'0'", "'[0-9]+'", True),
        ("'abc123def'", "'[0-9]+'", False),
        ("'123abc'", "'[0-9]+'", False),
        ("'abc123'", "'[0-9]+'", False),
        ("'123' || CHR(10)", "'[0-9]+'", False),
        ("''", "'[0-9]+'", False),
        ("CAST(NULL AS VARCHAR)", "'[0-9]+'", None),
        ("'123'", "CAST(NULL AS VARCHAR)", None),
        ("'a'", "'a|b'", True),
        ("'b'", "'a|b'", True),
        ("'ax'", "'a|b'", False),
        ("'xb'", "'a|b'", False),
        ("'ab'", "'a|b'", False),
        ("'ABC'", "'(?i)[a-z]+'", True),
        ("'ABC1'", "'(?i)[a-z]+'", False),
    ],
)
def test_reg_match_duckdb_full_string_semantics(
    s_sql: str, pat_sql: str, expected: bool | None
) -> None:
    if pat_sql.startswith("'"):
        got = _duck_eval(f"REG_MATCH(s, {pat_sql})", f"(SELECT {s_sql} AS s) AS t")
        assert got is expected
    got_dyn = _duck_eval("REG_MATCH(s, pat)", f"(SELECT {s_sql} AS s, {pat_sql} AS pat) AS t")
    assert got_dyn is expected


def test_reg_match_duckdb_three_valued_filter() -> None:
    pos = translate_expression("REG_MATCH(s, '[0-9]+')", target_dialect="duckdb")
    neg = translate_expression("NOT REG_MATCH(s, '[0-9]+')", target_dialect="duckdb")
    assert pos.diagnostics == [] and neg.diagnostics == []
    rows_sql = "(VALUES (1, '123'), (2, 'abc123'), (3, CAST(NULL AS VARCHAR))) AS t(id, s)"
    assert [
        r[0]
        for r in duckdb.sql(f"SELECT id FROM {rows_sql} WHERE {pos.sql} ORDER BY id").fetchall()
    ] == [1]
    assert [
        r[0]
        for r in duckdb.sql(f"SELECT id FROM {rows_sql} WHERE {neg.sql} ORDER BY id").fetchall()
    ] == [2]


def test_reg_match_multi_dialect_anchoring_and_fail_closed() -> None:
    d_res = translate_expression("REG_MATCH(s, '[0-9]+')", target_dialect="duckdb")
    assert d_res.diagnostics == []
    assert "REGEXP_FULL_MATCH" in d_res.sql.upper()
    sqlglot.parse_one(d_res.sql, read="duckdb")

    pg_static = translate_expression("REG_MATCH(s, '[0-9]+')", target_dialect="postgres")
    assert pg_static.diagnostics == []
    assert "'^(?:[0-9]+)$'" in pg_static.sql
    sqlglot.parse_one(pg_static.sql, read="postgres")

    pg_flag = translate_expression("REG_MATCH(s, '(?i)[a-z]+')", target_dialect="postgres")
    assert pg_flag.diagnostics == []
    assert "'(?i)^(?:[a-z]+)$'" in pg_flag.sql
    sqlglot.parse_one(pg_flag.sql, read="postgres")

    pg_dyn = translate_expression("REG_MATCH(s, pat)", target_dialect="postgres")
    assert pg_dyn.diagnostics == []
    assert "'^(?:'" in pg_dyn.sql and "')$'" in pg_dyn.sql
    sqlglot.parse_one(pg_dyn.sql, read="postgres")

    ora_static = translate_expression("REG_MATCH(s, '[0-9]+')", target_dialect="oracle")
    assert ora_static.diagnostics == []
    assert r"\A([0-9]+)\z" in ora_static.sql
    sqlglot.parse_one(ora_static.sql, read="oracle")

    ora_backref = translate_expression(r"REG_MATCH(s, '([a-z])\1')", target_dialect="oracle")
    assert any(d.code == "INF-PRS-002" for d in ora_backref.diagnostics)
    assert "TODO(inf2dbt): INF-PRS-002" in ora_backref.sql

    ora_dyn = translate_expression("REG_MATCH(s, pat)", target_dialect="oracle")
    assert any(d.code == "INF-PRS-002" for d in ora_dyn.diagnostics)
    assert "TODO(inf2dbt): INF-PRS-002" in ora_dyn.sql

    td_res = translate_expression("REG_MATCH(s, '[0-9]+')", target_dialect="teradata")
    assert td_res.diagnostics == []
    assert "REGEXP_SIMILAR" in td_res.sql.upper() and "= 1" in td_res.sql
    sqlglot.parse_one(td_res.sql, read="teradata")

    sp_res = translate_expression("REG_MATCH(s, '[0-9]+')", target_dialect="spark")
    assert sp_res.diagnostics == []
    assert "RLIKE" in sp_res.sql.upper() and "(?:[0-9]+)" in sp_res.sql
    sqlglot.parse_one(sp_res.sql, read="spark")

    sp_dyn = translate_expression("REG_MATCH(s, pat)", target_dialect="spark")
    assert sp_dyn.diagnostics == []
    assert "CONCAT" in sp_dyn.sql.upper()
    sqlglot.parse_one(sp_dyn.sql, read="spark")

    tr_res = translate_expression("REG_MATCH(s, '[0-9]+')", target_dialect="trino")
    assert tr_res.diagnostics == []
    assert "REGEXP_LIKE" in tr_res.sql.upper() and r"\A(?:[0-9]+)\z" in tr_res.sql
    sqlglot.parse_one(tr_res.sql, read="trino")

    ts_res = translate_expression("REG_MATCH(s, '[0-9]+')", target_dialect="tsql")
    assert any(d.code == "INF-PRS-002" for d in ts_res.diagnostics)
    assert "TODO(inf2dbt): INF-PRS-002" in ts_res.sql

    for bad in ("REG_MATCH(s)", "REG_MATCH(s, '[0-9]+', 1)"):
        bad_res = translate_expression(bad, target_dialect="duckdb")
        assert any(d.code == "INF-PRS-002" for d in bad_res.diagnostics), bad


def test_input_port_defaultvalue_expression_honours_null_replacement_in_duckdb() -> None:
    mapping = MappingIR(
        source_file="exp_def.xml",
        source_sha256="3" * 64,
        folder_name="FIN",
        mapping_name="m_exp_def",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[
                    _port("ID", "OUTPUT", "integer"),
                    _port("AMT", "OUTPUT", "integer"),
                    _port("STATUS", "OUTPUT", "string", precision=20),
                ],
            ),
            NodeIR(
                instance_name="SQ",
                transformation_name="SQ",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                ports=[
                    _port("ID", "INPUT/OUTPUT", "integer"),
                    _port("AMT", "INPUT/OUTPUT", "integer"),
                    _port("STATUS", "INPUT/OUTPUT", "string", precision=20),
                ],
            ),
            NodeIR(
                instance_name="EXP",
                transformation_name="EXP",
                node_type="Expression",
                ports=[
                    _port("ID", "INPUT/OUTPUT", "integer"),
                    _port("AMT", "INPUT", "integer", default_value="0"),
                    _port(
                        "STATUS",
                        "INPUT/OUTPUT",
                        "string",
                        precision=20,
                        default_value="'UNKNOWN'",
                    ),
                    _port("AMT_PLUS_10", "OUTPUT", "integer", expression="AMT + 10"),
                ],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[
                    _port("ID", "INPUT", "integer"),
                    _port("AMT_PLUS_10", "INPUT", "integer"),
                    _port("STATUS", "INPUT", "string", precision=20),
                ],
            ),
        ],
        connectors=[
            *[
                ConnectorIR(from_instance="SRC", from_field=f, to_instance="SQ", to_field=f)
                for f in ("ID", "AMT", "STATUS")
            ],
            *[
                ConnectorIR(from_instance="SQ", from_field=f, to_instance="EXP", to_field=f)
                for f in ("ID", "AMT", "STATUS")
            ],
            ConnectorIR(from_instance="EXP", from_field="ID", to_instance="TGT", to_field="ID"),
            ConnectorIR(
                from_instance="EXP",
                from_field="AMT_PLUS_10",
                to_instance="TGT",
                to_field="AMT_PLUS_10",
            ),
            ConnectorIR(
                from_instance="EXP", from_field="STATUS", to_instance="TGT", to_field="STATUS"
            ),
        ],
    )
    res, sql, _ = _convert_single(mapping)
    assert res.status == "CONVERTED", res.diagnostics

    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE src_t (id INT, amt INT, status VARCHAR)")
    con.execute("INSERT INTO src_t VALUES (1, 25, 'OPEN'), (2, NULL, NULL), (3, 0, 'CLOSED')")
    rendered = _render_dbt_sql(sql, table_map={"__src": "src_t"})
    rows = con.execute(f"SELECT * FROM ({rendered}) ORDER BY id").fetchall()
    con.close()

    assert rows == [
        (1, 35, "OPEN"),
        (2, 10, "UNKNOWN"),
        (3, 10, "CLOSED"),
    ]


@pytest.mark.parametrize(
    ("default_expr", "referenced"),
    [
        ("ERROR('null not allowed')", True),
        ("ERROR('null not allowed')", False),
        ("'not_a_number'", True),
    ],
)
def test_input_port_defaultvalue_error_or_type_mismatch_blocks(
    default_expr: str, referenced: bool
) -> None:
    out_expr = "AMT + 1" if referenced else "ID"
    mapping = MappingIR(
        source_file="exp_blk.xml",
        source_sha256="4" * 64,
        folder_name="FIN",
        mapping_name="m_exp_blk",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[
                    _port("ID", "OUTPUT", "integer"),
                    _port("AMT", "OUTPUT", "integer"),
                ],
            ),
            NodeIR(
                instance_name="SQ",
                transformation_name="SQ",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                ports=[
                    _port("ID", "INPUT/OUTPUT", "integer"),
                    _port("AMT", "INPUT/OUTPUT", "integer"),
                ],
            ),
            NodeIR(
                instance_name="EXP",
                transformation_name="EXP",
                node_type="Expression",
                ports=[
                    _port("ID", "INPUT/OUTPUT", "integer"),
                    _port("AMT", "INPUT", "integer", default_value=default_expr),
                    _port("OUT_VAL", "OUTPUT", "integer", expression=out_expr),
                ],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[_port("OUT_VAL", "INPUT", "integer")],
            ),
        ],
        connectors=[
            ConnectorIR(from_instance="SRC", from_field="ID", to_instance="SQ", to_field="ID"),
            ConnectorIR(from_instance="SRC", from_field="AMT", to_instance="SQ", to_field="AMT"),
            ConnectorIR(from_instance="SQ", from_field="ID", to_instance="EXP", to_field="ID"),
            ConnectorIR(from_instance="SQ", from_field="AMT", to_instance="EXP", to_field="AMT"),
            ConnectorIR(
                from_instance="EXP", from_field="OUT_VAL", to_instance="TGT", to_field="OUT_VAL"
            ),
        ],
    )
    res, sql, _ = _convert_single(mapping)
    assert res.status == "PARTIAL"
    assert any(d.code == "INF-GEN-006" for d in res.diagnostics), res.diagnostics
    assert "TODO(inf2dbt)" in sql


def test_input_port_defaultvalue_filter_and_sorter_in_duckdb() -> None:
    mapping = MappingIR(
        source_file="fil_srt_def.xml",
        source_sha256="5" * 64,
        folder_name="HR",
        mapping_name="m_fil_srt_def",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[
                    _port("STATUS", "OUTPUT", "string", precision=20),
                    _port("REGION", "OUTPUT", "string", precision=20),
                ],
            ),
            NodeIR(
                instance_name="SQ",
                transformation_name="SQ",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                ports=[
                    _port("STATUS", "INPUT/OUTPUT", "string", precision=20),
                    _port("REGION", "INPUT/OUTPUT", "string", precision=20),
                ],
            ),
            NodeIR(
                instance_name="FIL",
                transformation_name="FIL",
                node_type="Filter",
                attributes={"Filter Condition": "STATUS = 'ACTIVE'"},
                ports=[
                    _port(
                        "STATUS",
                        "INPUT/OUTPUT",
                        "string",
                        precision=20,
                        default_value="'ACTIVE'",
                    ),
                    _port("REGION", "INPUT/OUTPUT", "string", precision=20),
                ],
            ),
            NodeIR(
                instance_name="SRT",
                transformation_name="SRT",
                node_type="Sorter",
                attributes={"Distinct": "YES"},
                ports=[
                    _port("STATUS", "INPUT/OUTPUT", "string", precision=20),
                    _port(
                        "REGION",
                        "INPUT/OUTPUT",
                        "string",
                        precision=20,
                        default_value="'NA'",
                    ),
                ],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[
                    _port("STATUS", "INPUT", "string", precision=20),
                    _port("REGION", "INPUT", "string", precision=20),
                ],
            ),
        ],
        connectors=[
            ConnectorIR(
                from_instance="SRC", from_field="STATUS", to_instance="SQ", to_field="STATUS"
            ),
            ConnectorIR(
                from_instance="SRC", from_field="REGION", to_instance="SQ", to_field="REGION"
            ),
            ConnectorIR(
                from_instance="SQ", from_field="STATUS", to_instance="FIL", to_field="STATUS"
            ),
            ConnectorIR(
                from_instance="SQ", from_field="REGION", to_instance="FIL", to_field="REGION"
            ),
            ConnectorIR(
                from_instance="FIL", from_field="STATUS", to_instance="SRT", to_field="STATUS"
            ),
            ConnectorIR(
                from_instance="FIL", from_field="REGION", to_instance="SRT", to_field="REGION"
            ),
            ConnectorIR(
                from_instance="SRT", from_field="STATUS", to_instance="TGT", to_field="STATUS"
            ),
            ConnectorIR(
                from_instance="SRT", from_field="REGION", to_instance="TGT", to_field="REGION"
            ),
        ],
    )
    res, sql, _ = _convert_single(mapping)
    assert res.status == "CONVERTED", res.diagnostics

    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE src_t (status VARCHAR, region VARCHAR)")
    con.execute(
        "INSERT INTO src_t VALUES "
        "(NULL, NULL), ('ACTIVE', 'NA'), ('ACTIVE', 'EMEA'), ('INACTIVE', 'US')"
    )
    rendered = _render_dbt_sql(sql, table_map={"__src": "src_t"})
    rows = con.execute(f"SELECT * FROM ({rendered}) ORDER BY region").fetchall()
    con.close()
    assert rows == [("ACTIVE", "EMEA"), ("ACTIVE", "NA")]


def test_input_port_defaultvalue_router_in_duckdb() -> None:
    mapping = MappingIR(
        source_file="rtr_def.xml",
        source_sha256="6" * 64,
        folder_name="FIN",
        mapping_name="m_rtr_def",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[
                    _port("ID", "OUTPUT", "integer"),
                    _port("AMT", "OUTPUT", "integer"),
                ],
            ),
            NodeIR(
                instance_name="SQ",
                transformation_name="SQ",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                ports=[
                    _port("ID", "INPUT/OUTPUT", "integer"),
                    _port("AMT", "INPUT/OUTPUT", "integer"),
                ],
            ),
            NodeIR(
                instance_name="RTR",
                transformation_name="RTR",
                node_type="Router",
                attributes={"group_expression:NON_NEG": "AMT >= 0"},
                ports=[
                    _port("ID", "INPUT", "integer", group_name="INPUT"),
                    _port("AMT", "INPUT", "integer", group_name="INPUT", default_value="0"),
                    _port("ID1", "OUTPUT", "integer", group_name="NON_NEG", ref_field="ID"),
                    _port("AMT1", "OUTPUT", "integer", group_name="NON_NEG", ref_field="AMT"),
                    _port("ID2", "OUTPUT", "integer", group_name="DEFAULT1", ref_field="ID"),
                    _port("AMT2", "OUTPUT", "integer", group_name="DEFAULT1", ref_field="AMT"),
                ],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[
                    _port("ID", "INPUT", "integer"),
                    _port("AMT", "INPUT", "integer"),
                ],
            ),
        ],
        connectors=[
            ConnectorIR(from_instance="SRC", from_field="ID", to_instance="SQ", to_field="ID"),
            ConnectorIR(from_instance="SRC", from_field="AMT", to_instance="SQ", to_field="AMT"),
            ConnectorIR(from_instance="SQ", from_field="ID", to_instance="RTR", to_field="ID"),
            ConnectorIR(from_instance="SQ", from_field="AMT", to_instance="RTR", to_field="AMT"),
            ConnectorIR(from_instance="RTR", from_field="ID1", to_instance="TGT", to_field="ID"),
            ConnectorIR(from_instance="RTR", from_field="AMT1", to_instance="TGT", to_field="AMT"),
        ],
    )
    res, sql, _ = _convert_single(mapping)
    assert res.status == "CONVERTED", res.diagnostics

    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE src_t (id INT, amt INT)")
    con.execute("INSERT INTO src_t VALUES (1, 10), (2, NULL), (3, -5)")
    rendered = _render_dbt_sql(sql, table_map={"__src": "src_t"})
    rows = con.execute(f"SELECT * FROM ({rendered}) ORDER BY id").fetchall()
    con.close()
    assert rows == [(1, 10), (2, 0)]


def test_input_port_defaultvalue_joiner_master_outer_preserves_unmatched_nulls_in_duckdb() -> None:
    mapping = MappingIR(
        source_file="jnr_def.xml",
        source_sha256="7" * 64,
        folder_name="CRM",
        mapping_name="m_jnr_def",
        nodes=[
            NodeIR(
                instance_name="SRC_D",
                transformation_name="SRC_D",
                node_type="Source Definition",
                ports=[
                    _port("CUST_ID", "OUTPUT", "integer"),
                    _port("ORDER_AMT", "OUTPUT", "integer"),
                ],
            ),
            NodeIR(
                instance_name="SQ_D",
                transformation_name="SQ_D",
                node_type="Source Qualifier",
                associated_sources=["SRC_D"],
                ports=[
                    _port("CUST_ID", "INPUT/OUTPUT", "integer"),
                    _port("ORDER_AMT", "INPUT/OUTPUT", "integer"),
                ],
            ),
            NodeIR(
                instance_name="SRC_M",
                transformation_name="SRC_M",
                node_type="Source Definition",
                ports=[
                    _port("M_CUST_ID", "OUTPUT", "integer"),
                    _port("TIER", "OUTPUT", "string", precision=20),
                ],
            ),
            NodeIR(
                instance_name="SQ_M",
                transformation_name="SQ_M",
                node_type="Source Qualifier",
                associated_sources=["SRC_M"],
                ports=[
                    _port("M_CUST_ID", "INPUT/OUTPUT", "integer"),
                    _port("TIER", "INPUT/OUTPUT", "string", precision=20),
                ],
            ),
            NodeIR(
                instance_name="JNR",
                transformation_name="JNR",
                node_type="Joiner",
                attributes={
                    "Join Type": "Master Outer Join",
                    "Join Condition": "CUST_ID = M_CUST_ID",
                },
                ports=[
                    _port("CUST_ID", "INPUT/OUTPUT", "integer"),
                    _port("ORDER_AMT", "INPUT/OUTPUT", "integer"),
                    _port(
                        "M_CUST_ID",
                        "INPUT/OUTPUT",
                        "integer",
                        raw_port_type="INPUT/OUTPUT/MASTER",
                    ),
                    _port(
                        "TIER",
                        "INPUT/OUTPUT",
                        "string",
                        precision=20,
                        raw_port_type="INPUT/OUTPUT/MASTER",
                        default_value="'STANDARD'",
                    ),
                ],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[
                    _port("CUST_ID", "INPUT", "integer"),
                    _port("ORDER_AMT", "INPUT", "integer"),
                    _port("TIER", "INPUT", "string", precision=20),
                ],
            ),
        ],
        connectors=[
            ConnectorIR(
                from_instance="SRC_D", from_field="CUST_ID", to_instance="SQ_D", to_field="CUST_ID"
            ),
            ConnectorIR(
                from_instance="SRC_D",
                from_field="ORDER_AMT",
                to_instance="SQ_D",
                to_field="ORDER_AMT",
            ),
            ConnectorIR(
                from_instance="SRC_M",
                from_field="M_CUST_ID",
                to_instance="SQ_M",
                to_field="M_CUST_ID",
            ),
            ConnectorIR(
                from_instance="SRC_M", from_field="TIER", to_instance="SQ_M", to_field="TIER"
            ),
            ConnectorIR(
                from_instance="SQ_D", from_field="CUST_ID", to_instance="JNR", to_field="CUST_ID"
            ),
            ConnectorIR(
                from_instance="SQ_D",
                from_field="ORDER_AMT",
                to_instance="JNR",
                to_field="ORDER_AMT",
            ),
            ConnectorIR(
                from_instance="SQ_M",
                from_field="M_CUST_ID",
                to_instance="JNR",
                to_field="M_CUST_ID",
            ),
            ConnectorIR(
                from_instance="SQ_M", from_field="TIER", to_instance="JNR", to_field="TIER"
            ),
            ConnectorIR(
                from_instance="JNR", from_field="CUST_ID", to_instance="TGT", to_field="CUST_ID"
            ),
            ConnectorIR(
                from_instance="JNR", from_field="ORDER_AMT", to_instance="TGT", to_field="ORDER_AMT"
            ),
            ConnectorIR(from_instance="JNR", from_field="TIER", to_instance="TGT", to_field="TIER"),
        ],
    )
    res, sql, _ = _convert_single(mapping)
    assert res.status == "CONVERTED", res.diagnostics

    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE src_d (cust_id INT, order_amt INT)")
    con.execute("INSERT INTO src_d VALUES (1, 100), (2, 200), (3, 300)")
    con.execute("CREATE TABLE src_m (m_cust_id INT, tier VARCHAR)")
    con.execute("INSERT INTO src_m VALUES (1, 'GOLD'), (2, NULL)")
    rendered = _render_dbt_sql(sql, table_map={"__src_d": "src_d", "__src_m": "src_m"})
    rows = con.execute(f"SELECT * FROM ({rendered}) ORDER BY cust_id").fetchall()
    con.close()

    assert rows == [
        (1, 100, "GOLD"),
        (2, 200, "STANDARD"),
        (3, 300, None),
    ]


@pytest.mark.parametrize("node_type", ("Aggregator", "Rank", "Union", "Lookup Procedure"))
def test_input_port_defaultvalue_on_unsupported_nodes_blocks_fail_closed(node_type: str) -> None:
    if node_type == "Aggregator":
        mid = NodeIR(
            instance_name="MID",
            transformation_name="MID",
            node_type="Aggregator",
            ports=[
                _port("GRP", "INPUT/OUTPUT", "string", precision=10, expression_type="GROUPBY"),
                _port("AMT", "INPUT", "integer", default_value="0"),
                _port("TOT", "OUTPUT", "integer", expression="SUM(AMT)"),
            ],
        )
        out_field = "TOT"
    elif node_type == "Rank":
        mid = NodeIR(
            instance_name="MID",
            transformation_name="MID",
            node_type="Rank",
            attributes={"Top/Bottom": "Top", "Number of Ranks": "1"},
            ports=[
                _port("GRP", "INPUT/OUTPUT", "string", precision=10, expression_type="GROUPBY"),
                _port("AMT", "INPUT/OUTPUT", "integer", default_value="0", expression="AMT"),
                _port("RANKINDEX", "OUTPUT", "integer"),
            ],
        )
        out_field = "AMT"
    elif node_type == "Union":
        mid = NodeIR(
            instance_name="MID",
            transformation_name="MID",
            node_type="Union",
            ports=[
                _port("GRP", "INPUT", "string", precision=10, group_name="G1"),
                _port("AMT", "INPUT", "integer", group_name="G1", default_value="0"),
                _port("GRP_OUT", "OUTPUT", "string", precision=10, group_name="OUTPUT"),
                _port("AMT_OUT", "OUTPUT", "integer", group_name="OUTPUT"),
            ],
        )
        out_field = "AMT_OUT"
    else:
        mid = NodeIR(
            instance_name="MID",
            transformation_name="MID",
            node_type="Lookup Procedure",
            attributes={
                "Lookup table name": "DIM_LKP",
                "Lookup condition": "LKP_KEY = IN_GRP",
            },
            ports=[
                _port("IN_GRP", "INPUT", "string", precision=10, default_value="'X'"),
                _port("LKP_KEY", "LOOKUP", "string", precision=10),
                _port("LKP_VAL", "LOOKUP", "integer"),
            ],
        )
        out_field = "LKP_VAL"

    if node_type == "Lookup Procedure":
        conns = [
            ConnectorIR(from_instance="SRC", from_field="GRP", to_instance="SQ", to_field="GRP"),
            ConnectorIR(from_instance="SRC", from_field="AMT", to_instance="SQ", to_field="AMT"),
            ConnectorIR(from_instance="SQ", from_field="GRP", to_instance="MID", to_field="IN_GRP"),
            ConnectorIR(
                from_instance="MID", from_field=out_field, to_instance="TGT", to_field="VAL"
            ),
        ]
    else:
        conns = [
            ConnectorIR(from_instance="SRC", from_field="GRP", to_instance="SQ", to_field="GRP"),
            ConnectorIR(from_instance="SRC", from_field="AMT", to_instance="SQ", to_field="AMT"),
            ConnectorIR(from_instance="SQ", from_field="GRP", to_instance="MID", to_field="GRP"),
            ConnectorIR(from_instance="SQ", from_field="AMT", to_instance="MID", to_field="AMT"),
            ConnectorIR(
                from_instance="MID", from_field=out_field, to_instance="TGT", to_field="VAL"
            ),
        ]

    mapping = MappingIR(
        source_file="blk_node.xml",
        source_sha256="8" * 64,
        folder_name="F",
        mapping_name=f"m_blk_{node_type.lower().replace(' ', '_')}",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[
                    _port("GRP", "OUTPUT", "string", precision=10),
                    _port("AMT", "OUTPUT", "integer"),
                ],
            ),
            NodeIR(
                instance_name="SQ",
                transformation_name="SQ",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                ports=[
                    _port("GRP", "INPUT/OUTPUT", "string", precision=10),
                    _port("AMT", "INPUT/OUTPUT", "integer"),
                ],
            ),
            mid,
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[_port("VAL", "INPUT", "integer")],
            ),
        ],
        connectors=conns,
    )
    res, sql, _ = _convert_single(mapping)
    assert res.status == "PARTIAL", (node_type, res.status, res.diagnostics)
    assert any(d.code == "INF-GEN-006" and "DEFAULTVALUE" in d.message for d in res.diagnostics), (
        node_type,
        res.diagnostics,
    )
    assert "TODO(inf2dbt)" in sql


def _single_source_filter_mapping(
    source_filter: str,
    *,
    source_db: str = "Oracle",
    variables: list[MappingVariableIR] | None = None,
) -> MappingIR:
    return MappingIR(
        source_file="sq_flt.xml",
        source_sha256="9" * 64,
        folder_name="HR",
        mapping_name="m_sq_flt",
        source_db_types=[source_db],
        variables=variables or [],
        nodes=[
            NodeIR(
                instance_name="SRC_EMP",
                transformation_name="SRC_EMP",
                node_type="Source Definition",
                attributes={"database_type": source_db},
                ports=[
                    _port("ID", "OUTPUT", "integer"),
                    _port("CITY", "OUTPUT", "string", precision=40),
                    _port("CODE", "OUTPUT", "string", precision=40),
                    _port("NOTE", "OUTPUT", "string", precision=60),
                    _port("HIRED_DATE", "OUTPUT", "date/time"),
                ],
            ),
            NodeIR(
                instance_name="SQ_EMP",
                transformation_name="SQ_EMP",
                node_type="Source Qualifier",
                associated_sources=["SRC_EMP"],
                attributes={"Source Filter": source_filter},
                ports=[
                    _port("ID", "INPUT/OUTPUT", "integer"),
                    _port("CITY", "INPUT/OUTPUT", "string", precision=40),
                    _port("CODE", "INPUT/OUTPUT", "string", precision=40),
                    _port("NOTE", "INPUT/OUTPUT", "string", precision=60),
                    _port("HIRED_DATE", "INPUT/OUTPUT", "date/time"),
                ],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[
                    _port("ID", "INPUT", "integer"),
                    _port("CITY", "INPUT", "string", precision=40),
                    _port("CODE", "INPUT", "string", precision=40),
                ],
            ),
        ],
        connectors=[
            *[
                ConnectorIR(from_instance="SRC_EMP", from_field=f, to_instance="SQ_EMP", to_field=f)
                for f in ("ID", "CITY", "CODE", "NOTE", "HIRED_DATE")
            ],
            *[
                ConnectorIR(from_instance="SQ_EMP", from_field=f, to_instance="TGT", to_field=f)
                for f in ("ID", "CITY", "CODE")
            ],
        ],
    )


def test_single_source_filter_native_sql_quoted_params_and_ast_qualifier_strip_in_duckdb() -> None:
    flt = (
        "SRC_EMP.CITY = '$$PRM_CITY' "
        "AND SRC_EMP.CODE LIKE '$$PREFIX%' "
        "AND NVL(SRC_EMP.NOTE, 'OK') <> 'SRC_EMP.literal' "
        "-- ignore $$COMMENTED_VAR\n"
    )
    mapping = _single_source_filter_mapping(
        flt,
        source_db="Oracle",
        variables=[
            MappingVariableIR(name="$$PRM_CITY", datatype="string", is_param=True),
            MappingVariableIR(name="$$PREFIX", datatype="string", is_param=True),
        ],
    )
    res, sql, _ = _convert_single(mapping, dialect="duckdb")
    assert res.status == "CONVERTED", res.diagnostics
    assert 'replace("\'", "\'\'")' in sql
    assert "'SRC_EMP.literal'" in sql
    assert "src_emp.city" not in sql.lower()
    assert "commented_var" not in sql.lower()
    assert "coalesce" in sql.lower()

    report = validate_emitted_files(res.files, mappings=[mapping], target_dialect="duckdb")
    assert report.passed, [d.message for d in report.diagnostics]

    con = duckdb.connect(":memory:")
    con.execute(
        "CREATE TABLE src_emp "
        "(id INT, city VARCHAR, code VARCHAR, note VARCHAR, hired_date TIMESTAMP)"
    )
    con.execute(
        "INSERT INTO src_emp VALUES "
        "(1, 'O''Brien', 'EMP_01', 'good', TIMESTAMP '2024-01-01 00:00:00'), "
        "(2, 'O''Brien', 'EMP_02', 'SRC_EMP.literal', TIMESTAMP '2024-01-01 00:00:00'), "
        "(3, 'O''Brien', 'OTHER_1', 'good', TIMESTAMP '2024-01-01 00:00:00'), "
        "(4, 'Istanbul', 'EMP_03', 'good', TIMESTAMP '2024-01-01 00:00:00')"
    )
    rendered = _render_dbt_sql(
        sql,
        table_map={"__src_emp": "src_emp"},
        vars_map={"prm_city": "O'Brien", "prefix": "EMP_"},
    )
    rows = con.execute(f"SELECT * FROM ({rendered}) ORDER BY id").fetchall()
    con.close()
    assert rows == [(1, "O'Brien", "EMP_01")]


@pytest.mark.parametrize(
    "bad_filter",
    [
        "SRC_EMP.CODE = ''",
        "SRC_EMP.CODE <> ''",
        "SRC_EMP.CODE IN ('A', '')",
        "SRC_EMP.CODE BETWEEN '' AND 'Z'",
    ],
)
def test_oracle_source_filter_empty_string_comparison_blocks_on_non_oracle_target(
    bad_filter: str,
) -> None:
    mapping = _single_source_filter_mapping(bad_filter, source_db="Oracle")
    res, sql, _ = _convert_single(mapping, dialect="duckdb")
    assert res.status == "PARTIAL"
    assert any(d.code == "INF-GEN-006" for d in res.diagnostics), res.diagnostics
    assert "TODO(inf2dbt)" in sql


def test_oracle_source_filter_replace_empty_and_oracle_target_allowed() -> None:
    m_repl = _single_source_filter_mapping(
        "REPLACE(SRC_EMP.CODE, ' ', '') = 'ABC'", source_db="Oracle"
    )
    res_repl, _, _ = _convert_single(m_repl, dialect="duckdb")
    assert res_repl.status == "CONVERTED", res_repl.diagnostics

    m_ora = _single_source_filter_mapping("SRC_EMP.CODE = ''", source_db="Oracle")
    res_ora, _, _ = _convert_single(m_ora, dialect="oracle")
    assert res_ora.status == "CONVERTED", res_ora.diagnostics


def test_oracle_bug_b_wf_m_employees_load_promotes_iso_date_and_passes_offline_explain(
    tmp_path: Path,
) -> None:
    xml_path = _FIXTURES / "wf_m_employees_load.XML"
    doc = load_powermart_xml(xml_path)
    bundle = split_powermart_xml(doc)
    corpus = normalize_bundles([bundle])
    mappings, workflows = corpus.mappings, corpus.workflows
    proposals = plan_corpus_hierarchies(mappings, workflows)

    cfg = ProjectConfig(target_dialect="oracle")
    engine = DeterministicConversionEngine()
    all_files = emit_project_scaffolding(
        proposals, mappings, target_dialect="oracle", project_config=cfg
    )
    emp_sqls: dict[str, str] = {}
    for prop in proposals:
        prop_mappings = {pm.source_mapping for pm in prop.models if pm.source_mapping}
        for m in mappings:
            if m.mapping_name in prop_mappings:
                res = engine.convert(m, prop, "oracle", cfg)
                all_files.extend(res.files)
                for f in res.files:
                    if f.file_kind == "sql_model":
                        emp_sqls[f.relative_path.name] = f.content

    enriched_sql = emp_sqls.get("int_employees_load__enriched.sql", "")
    assert enriched_sql, list(emp_sqls)
    assert "TO_DATE('2020-01-01', 'YYYY-MM-DD')" in enriched_sql, enriched_sql
    assert "> '2020-01-01'" not in enriched_sql
    assert "TODO(inf2dbt)" not in enriched_sql
    assert "TODO(inf2dbt)" not in emp_sqls.get("dim_party.sql", "")

    dbt_dir = tmp_path / "dbt_employees_ora"
    for ef in all_files:
        p = dbt_dir / ef.relative_path
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(ef.content, encoding="utf-8")
    explain_report = run_offline_duckdb_explain(dbt_dir, target_dialect="oracle")
    assert explain_report.passed, [d.message for d in explain_report.diagnostics]
    assert explain_report.models_explained >= 2

    clean_ora = _single_source_filter_mapping(
        "SRC_EMP.HIRED_DATE > '2020-01-01' AND SRC_EMP.HIRED_DATE <= '2024-12-31 23:59:59'",
        source_db="Oracle",
    )
    clean_res, clean_sql, _ = _convert_single(clean_ora, dialect="oracle")
    assert clean_res.status == "CONVERTED", clean_res.diagnostics
    assert "TO_DATE('2020-01-01', 'YYYY-MM-DD')" in clean_sql
    assert "TO_TIMESTAMP('2024-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS')" in clean_sql
    clean_report = validate_emitted_files(
        clean_res.files, mappings=[clean_ora], target_dialect="oracle"
    )
    assert clean_report.passed, [d.message for d in clean_report.diagnostics]


@pytest.mark.parametrize("target_dialect", _DIALECTS)
def test_sql_override_expands_quoted_params_and_escapes_quotes_all_dialects(
    target_dialect: str,
) -> None:
    sql_in = (
        "SELECT EMP_ID, CITY, CODE FROM SRC_EMP "
        "WHERE CITY = '$$PRM_CITY' "
        "AND CODE LIKE '$$PREFIX%' "
        "AND HIRED_DATE >= TO_DATE('$$START_DT', 'YYYY-MM-DD') "
        "AND NOTE = 'It''s $$STATUS' "
        "AND JOB = '$PMMappingName' "
        "AND AMT > $$MIN_AMT "
        "-- '$$IN_LINE_COMMENT'\n"
        "/* '$$IN_BLOCK_COMMENT' */"
    )
    res = transpile_sql_override(sql_in, source_dialect="oracle", target_dialect=target_dialect)
    assert res.diagnostics == [], (target_dialect, res.diagnostics)
    assert "TODO(inf2dbt)" not in res.sql
    assert "prm_city" in res.sql
    assert "prefix" in res.sql
    assert "start_dt" in res.sql
    assert "status" in res.sql
    assert "min_amt" in res.sql
    assert "in_line_comment" not in res.sql.lower()
    assert "in_block_comment" not in res.sql.lower()
    assert 'replace("\'", "\'\'")' in res.sql
    assert "$$" not in res.sql

    stripped = strip_jinja_for_sqlglot(res.sql)
    sqlglot.parse_one(stripped, read=target_dialect)


@pytest.mark.parametrize("source_dialect", ("postgres", "duckdb", "spark", "oracle"))
def test_sql_override_unquoted_and_quoted_params_work_in_deterministic_engine_and_duckdb(
    source_dialect: str,
) -> None:
    override_sql = (
        "SELECT ID, CITY, CODE FROM SRC_EMP "
        "WHERE CITY = '$$PRM_CITY' "
        "AND CODE LIKE '$$PREFIX%' "
        "AND ID >= $$MIN_ID"
    )
    mapping = MappingIR(
        source_file="sq_ovr.xml",
        source_sha256="a" * 64,
        folder_name="HR",
        mapping_name="m_sq_ovr",
        source_db_types=[source_dialect],
        variables=[
            MappingVariableIR(name="$$PRM_CITY", datatype="string", is_param=True),
            MappingVariableIR(name="$$PREFIX", datatype="string", is_param=True),
            MappingVariableIR(name="$$MIN_ID", datatype="integer", is_param=True),
        ],
        nodes=[
            NodeIR(
                instance_name="SRC_EMP",
                transformation_name="SRC_EMP",
                node_type="Source Definition",
                attributes={"database_type": source_dialect},
                ports=[
                    _port("ID", "OUTPUT", "integer"),
                    _port("CITY", "OUTPUT", "string", precision=40),
                    _port("CODE", "OUTPUT", "string", precision=40),
                ],
            ),
            NodeIR(
                instance_name="SQ_EMP",
                transformation_name="SQ_EMP",
                node_type="Source Qualifier",
                associated_sources=["SRC_EMP"],
                attributes={"Sql Query": override_sql},
                ports=[
                    _port("ID", "INPUT/OUTPUT", "integer"),
                    _port("CITY", "INPUT/OUTPUT", "string", precision=40),
                    _port("CODE", "INPUT/OUTPUT", "string", precision=40),
                ],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[
                    _port("ID", "INPUT", "integer"),
                    _port("CITY", "INPUT", "string", precision=40),
                    _port("CODE", "INPUT", "string", precision=40),
                ],
            ),
        ],
        connectors=[
            *[
                ConnectorIR(from_instance="SRC_EMP", from_field=f, to_instance="SQ_EMP", to_field=f)
                for f in ("ID", "CITY", "CODE")
            ],
            *[
                ConnectorIR(from_instance="SQ_EMP", from_field=f, to_instance="TGT", to_field=f)
                for f in ("ID", "CITY", "CODE")
            ],
        ],
    )
    res, sql, _ = _convert_single(mapping, dialect="duckdb")
    assert res.status == "CONVERTED", (source_dialect, res.diagnostics)
    assert "$$" not in sql

    report = validate_emitted_files(res.files, mappings=[mapping], target_dialect="duckdb")
    assert report.passed, [d.message for d in report.diagnostics]

    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE src_emp (id INT, city VARCHAR, code VARCHAR)")
    con.execute(
        "INSERT INTO src_emp VALUES "
        "(1, 'O''Brien', 'EMP_10'), "
        "(5, 'O''Brien', 'EMP_20'), "
        "(6, 'O''Brien', 'OTHER_1'), "
        "(7, 'Ankara', 'EMP_30')"
    )
    rendered = _render_dbt_sql(
        sql,
        table_map={"__src_emp": "src_emp"},
        vars_map={"prm_city": "O'Brien", "prefix": "EMP_", "min_id": 2},
    )
    rows = con.execute(f"SELECT * FROM ({rendered}) ORDER BY id").fetchall()
    con.close()
    assert rows == [(5, "O'Brien", "EMP_20")]


def test_quoted_dollar_param_stays_literal_in_powercenter_expressions() -> None:
    res = translate_expression("IIF(CITY = '$$PRM_CITY', 'MATCH', 'NO')", target_dialect="duckdb")
    assert res.diagnostics == []
    assert "'$$PRM_CITY'" in res.sql
    assert "var(" not in res.sql
