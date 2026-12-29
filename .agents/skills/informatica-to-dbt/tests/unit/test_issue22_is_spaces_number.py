from __future__ import annotations

import re
from pathlib import Path

import duckdb
import pytest
import sqlglot

from inf2dbt.convert.deterministic import (
    DeterministicConversionEngine,
    emit_project_scaffolding,
)
from inf2dbt.convert.expr_translator import strip_jinja_for_sqlglot, translate_expression
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.ir import ConnectorIR, MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies
from inf2dbt.validate.dbt_validator import run_offline_duckdb_explain

_DIALECTS = ("postgres", "duckdb", "oracle", "teradata", "spark", "trino", "tsql")


def _duck_eval(expr: str, value_sql: str) -> object:
    res = translate_expression(expr, target_dialect="duckdb")
    assert res.diagnostics == [], res.diagnostics
    return duckdb.sql(f"SELECT {res.sql} FROM (SELECT {value_sql} AS x) AS t").fetchall()[0][0]


@pytest.mark.parametrize(
    ("value_sql", "expected"),
    [
        ("NULL", None),
        ("CAST(NULL AS VARCHAR)", None),
        ("''", True),
        ("' '", True),
        ("'   '", True),
        ("CHR(9)", True),
        ("CHR(10)", True),
        ("CHR(11)", True),
        ("CHR(12)", True),
        ("CHR(13)", True),
        ("' ' || CHR(9) || CHR(10) || CHR(11) || CHR(12) || CHR(13)", True),
        ("'abc'", False),
        ("' a '", False),
        ("'0'", False),
        ("'a' || CHR(10)", False),
        ("CHR(10) || 'a'", False),
    ],
)
def test_is_spaces_duckdb_runtime_semantics(value_sql: str, expected: bool | None) -> None:
    assert _duck_eval("IS_SPACES(x)", value_sql) is expected
    neg_expected = None if expected is None else (not expected)
    assert _duck_eval("NOT IS_SPACES(x)", value_sql) is neg_expected


def test_is_spaces_duckdb_filter_and_iif_three_valued_logic() -> None:
    is_sp = translate_expression("IS_SPACES(x)", target_dialect="duckdb")
    not_sp = translate_expression("NOT IS_SPACES(x)", target_dialect="duckdb")
    iif_sp = translate_expression("IIF(IS_SPACES(x), 'BLANK', 'DATA')", target_dialect="duckdb")
    null_or_sp = translate_expression(
        "IIF(ISNULL(x) OR IS_SPACES(x), NULL, x)", target_dialect="duckdb"
    )
    for res in (is_sp, not_sp, iif_sp, null_or_sp):
        assert res.diagnostics == [], res.diagnostics

    rows_sql = (
        "(VALUES (1, CAST(NULL AS VARCHAR)), (2, ''), (3, '   '), (4, CHR(9)), (5, 'abc')) "
        "AS t(id, x)"
    )
    kept_spaces = [
        r[0]
        for r in duckdb.sql(
            f"SELECT id FROM {rows_sql} WHERE {is_sp.sql} ORDER BY id"
        ).fetchall()
    ]
    assert kept_spaces == [2, 3, 4]

    kept_not_spaces = [
        r[0]
        for r in duckdb.sql(
            f"SELECT id FROM {rows_sql} WHERE {not_sp.sql} ORDER BY id"
        ).fetchall()
    ]
    assert kept_not_spaces == [5]

    iif_rows = dict(
        duckdb.sql(f"SELECT id, {iif_sp.sql} FROM {rows_sql} ORDER BY id").fetchall()
    )
    assert iif_rows == {1: "DATA", 2: "BLANK", 3: "BLANK", 4: "BLANK", 5: "DATA"}

    norm_rows = dict(
        duckdb.sql(f"SELECT id, {null_or_sp.sql} FROM {rows_sql} ORDER BY id").fetchall()
    )
    assert norm_rows == {1: None, 2: None, 3: None, 4: None, 5: "abc"}


def test_deterministic_filter_with_is_spaces_drops_null_rows_in_duckdb() -> None:
    mapping = MappingIR(
        source_file="flt_spaces.xml",
        source_sha256="a" * 64,
        folder_name="HR",
        mapping_name="m_filter_spaces",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[
                    PortIR(name="ID", datatype="integer", port_type="OUTPUT"),
                    PortIR(name="NOTE", datatype="string", port_type="OUTPUT", precision=40),
                ],
            ),
            NodeIR(
                instance_name="SQ_SRC",
                transformation_name="SQ_SRC",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                ports=[
                    PortIR(name="ID", datatype="integer", port_type="INPUT/OUTPUT"),
                    PortIR(name="NOTE", datatype="string", port_type="INPUT/OUTPUT", precision=40),
                ],
            ),
            NodeIR(
                instance_name="FIL_BLANK",
                transformation_name="FIL_BLANK",
                node_type="Filter",
                attributes={"Filter Condition": "IS_SPACES(NOTE)"},
                ports=[
                    PortIR(name="ID", datatype="integer", port_type="INPUT/OUTPUT"),
                    PortIR(name="NOTE", datatype="string", port_type="INPUT/OUTPUT", precision=40),
                ],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[
                    PortIR(name="ID", datatype="integer", port_type="INPUT"),
                    PortIR(name="NOTE", datatype="string", port_type="INPUT", precision=40),
                ],
            ),
        ],
        connectors=[
            ConnectorIR(from_instance="SRC", from_field="ID", to_instance="SQ_SRC", to_field="ID"),
            ConnectorIR(
                from_instance="SRC", from_field="NOTE", to_instance="SQ_SRC", to_field="NOTE"
            ),
            ConnectorIR(
                from_instance="SQ_SRC", from_field="ID", to_instance="FIL_BLANK", to_field="ID"
            ),
            ConnectorIR(
                from_instance="SQ_SRC", from_field="NOTE", to_instance="FIL_BLANK", to_field="NOTE"
            ),
            ConnectorIR(
                from_instance="FIL_BLANK", from_field="ID", to_instance="TGT", to_field="ID"
            ),
            ConnectorIR(
                from_instance="FIL_BLANK", from_field="NOTE", to_instance="TGT", to_field="NOTE"
            ),
        ],
    )
    prop = plan_corpus_hierarchies([mapping], [])[0]
    res = DeterministicConversionEngine().convert(
        mapping, prop, "duckdb", ProjectConfig(target_dialect="duckdb")
    )
    assert res.status == "CONVERTED", res.diagnostics
    mart = next(f for f in res.files if f.relative_path.name == "tgt.sql")
    assert "COALESCE" not in mart.content.upper()

    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE SCHEMA hr")
        con.execute("CREATE TABLE hr.src (id INT, note VARCHAR)")
        con.execute(
            "INSERT INTO hr.src VALUES (1, NULL), (2, ''), (3, '   '), (4, 'hello')"
        )
        exec_sql = re.sub(
            r"\{\{\s*ref\s*\([^)]*\)\s*\}\}",
            "hr.src",
            re.sub(r"\{\{\s*config\s*\(.*?\)\s*\}\}", "", mart.content, flags=re.DOTALL),
        )
        out = con.execute(exec_sql).fetchall()
    finally:
        con.close()
    assert [row[0] for row in out] == [2, 3]


@pytest.mark.parametrize(
    ("value_sql", "expected"),
    [
        ("NULL", None),
        ("CAST(NULL AS VARCHAR)", None),
        ("''", False),
        ("' '", False),
        ("'   '", False),
        ("CHR(9) || ' '", False),
        ("'0'", True),
        ("'42'", True),
        ("'-42'", True),
        ("'+42'", True),
        ("'12.34'", True),
        ("'-0.5'", True),
        ("'.5'", True),
        ("'-.5'", True),
        ("'+.5'", True),
        ("'5.'", True),
        ("'-5.'", True),
        ("'+5.'", True),
        ("'1e5'", True),
        ("'+1e5'", True),
        ("'-1e5'", True),
        ("'-2.5E-3'", True),
        ("'+2.5e+3'", True),
        ("'.5e2'", True),
        ("'5.e-2'", True),
        ("'  42  '", True),
        ("'  -2.5E-3  '", True),
        ("CHR(9) || '.5' || CHR(9)", True),
        ("123.45", True),
        ("'1e'", False),
        ("'1E'", False),
        ("'1e+'", False),
        ("'1e-'", False),
        ("'e5'", False),
        ("'E'", False),
        ("'.'", False),
        ("'+.'", False),
        ("'-.'", False),
        ("'+'", False),
        ("'-'", False),
        ("'++1'", False),
        ("'--1'", False),
        ("'1.2.3'", False),
        ("'1e2.5'", False),
        ("'1e2e3'", False),
        ("'1 2'", False),
        ("'1,000'", False),
        ("'$100'", False),
        ("'12a'", False),
        ("'abc'", False),
        ("'NaN'", False),
        ("'Infinity'", False),
        ("'0x10'", False),
        ("'123' || CHR(10) || '456'", False),
    ],
)
def test_is_number_duckdb_runtime_semantics(value_sql: str, expected: bool | None) -> None:
    assert _duck_eval("IS_NUMBER(x)", value_sql) is expected
    neg_expected = None if expected is None else (not expected)
    assert _duck_eval("NOT IS_NUMBER(x)", value_sql) is neg_expected


def test_is_number_duckdb_guards_conversion_and_drops_null_in_filter() -> None:
    guard_expr = "IIF(IS_NUMBER(x), TO_FLOAT(x), NULL)"
    assert _duck_eval(guard_expr, "'.5'") == pytest.approx(0.5)
    assert _duck_eval(guard_expr, "'5.'") == pytest.approx(5.0)
    assert _duck_eval(guard_expr, "'+1e5'") == pytest.approx(100000.0)
    assert _duck_eval(guard_expr, "'-2.5E-3'") == pytest.approx(-0.0025)
    assert _duck_eval(guard_expr, "'  -2.5E-3  '") == pytest.approx(-0.0025)
    assert _duck_eval(guard_expr, "'1e'") is None
    assert _duck_eval(guard_expr, "'.'") is None
    assert _duck_eval(guard_expr, "'abc'") is None
    assert _duck_eval(guard_expr, "'   '") is None
    assert _duck_eval(guard_expr, "CAST(NULL AS VARCHAR)") is None

    is_num = translate_expression("IS_NUMBER(x)", target_dialect="duckdb")
    not_num = translate_expression("NOT IS_NUMBER(x)", target_dialect="duckdb")
    rows_sql = (
        "(VALUES (1, CAST(NULL AS VARCHAR)), (2, '   '), (3, '.5'), (4, '5.'), "
        "(5, '+1e5'), (6, '-2.5E-3'), (7, '1e'), (8, '.'), (9, 'abc')) AS t(id, x)"
    )
    kept_num = [
        r[0]
        for r in duckdb.sql(
            f"SELECT id FROM {rows_sql} WHERE {is_num.sql} ORDER BY id"
        ).fetchall()
    ]
    assert kept_num == [3, 4, 5, 6]

    kept_not_num = [
        r[0]
        for r in duckdb.sql(
            f"SELECT id FROM {rows_sql} WHERE {not_num.sql} ORDER BY id"
        ).fetchall()
    ]
    assert kept_not_num == [2, 7, 8, 9]


@pytest.mark.parametrize("dialect", _DIALECTS)
def test_is_spaces_and_is_number_parse_cleanly_in_every_dialect(dialect: str) -> None:
    for infa_expr in (
        "IS_SPACES(col1)",
        "NOT IS_SPACES(col1)",
        "IS_NUMBER(col1)",
        "NOT IS_NUMBER(col1)",
    ):
        res = translate_expression(infa_expr, target_dialect=dialect)
        assert res.diagnostics == [], (dialect, infa_expr, res.diagnostics)
        assert res.used_macros == []
        assert "IS_SPACES" not in res.sql.upper()
        assert "IS_NUMBER" not in res.sql.upper()
        sqlglot.parse_one(f"SELECT 1 FROM t WHERE {res.sql}", read=dialect)


@pytest.mark.parametrize("dialect", _DIALECTS)
def test_is_spaces_never_coalesces_null_to_empty_string(dialect: str) -> None:
    res = translate_expression("IS_SPACES(col1)", target_dialect=dialect)
    assert res.diagnostics == []
    assert "COALESCE" not in res.sql.upper(), (dialect, res.sql)
    assert "= ''" not in res.sql, (dialect, res.sql)


def test_is_spaces_and_is_number_dialect_specific_forms() -> None:
    pg_sp = translate_expression("IS_SPACES(x)", target_dialect="postgres").sql
    pg_num = translate_expression("IS_NUMBER(x)", target_dialect="postgres").sql
    assert "~ '^[[:space:]]*$'" in pg_sp
    assert "~ '^[[:space:]]*[+-]?" in pg_num

    ora_sp = translate_expression("IS_SPACES(x)", target_dialect="oracle").sql
    ora_num = translate_expression("IS_NUMBER(x)", target_dialect="oracle").sql
    assert "REGEXP_LIKE(CAST(x AS VARCHAR2(4000)), '^[[:space:]]*$')" in ora_sp
    assert "REGEXP_LIKE(CAST(x AS VARCHAR2(4000)), '^[[:space:]]*[+-]?" in ora_num
    assert "TRIM(" not in ora_num.upper()
    assert "AS VARCHAR2)" not in ora_sp.upper()
    assert "AS VARCHAR2)" not in ora_num.upper()

    td_sp = translate_expression("IS_SPACES(x)", target_dialect="teradata").sql
    td_num = translate_expression("IS_NUMBER(x)", target_dialect="teradata").sql
    assert "REGEXP_SIMILAR(" in td_sp.upper() and "= 1" in td_sp
    assert "REGEXP_SIMILAR(" in td_num.upper() and "= 1" in td_num
    assert "REGEXP_LIKE" not in td_sp.upper() and "REGEXP_LIKE" not in td_num.upper()

    sp_sp = translate_expression("IS_SPACES(x)", target_dialect="spark").sql
    sp_num = translate_expression("IS_NUMBER(x)", target_dialect="spark").sql
    assert "RLIKE '\\\\A\\\\s*\\\\z'" in sp_sp
    assert "RLIKE '\\\\A\\\\s*[+-]?" in sp_num
    assert "[[:space:]]" not in sp_sp and "[[:space:]]" not in sp_num

    tr_sp = translate_expression("IS_SPACES(x)", target_dialect="trino").sql
    tr_num = translate_expression("IS_NUMBER(x)", target_dialect="trino").sql
    assert r"REGEXP_LIKE(CAST(x AS VARCHAR), '\A\s*\z')" in tr_sp
    assert r"REGEXP_LIKE(CAST(x AS VARCHAR), '\A\s*[+-]?" in tr_num
    assert "[[:space:]]" not in tr_sp and "[[:space:]]" not in tr_num

    ts_sp = translate_expression("IS_SPACES(x)", target_dialect="tsql").sql
    ts_num = translate_expression("IS_NUMBER(x)", target_dialect="tsql").sql
    assert "PATINDEX(" in ts_sp.upper()
    assert "WHEN x IS NULL THEN NULL" in ts_sp
    assert "REGEXP_LIKE" not in ts_sp.upper()
    assert "PATINDEX(" in ts_num.upper()
    assert "TRY_CAST(" in ts_num.upper() and "AS FLOAT)" in ts_num.upper()
    assert "WHEN x IS NULL THEN NULL" in ts_num
    assert "REGEXP_LIKE" not in ts_num.upper()


@pytest.mark.parametrize("dialect", ("postgres", "oracle", "teradata", "spark", "trino"))
def test_is_number_emitted_regex_matches_powercenter_grammar(dialect: str) -> None:
    res = translate_expression("IS_NUMBER(x)", target_dialect=dialect, is_condition=True)
    assert res.diagnostics == []
    parsed = sqlglot.parse_one(res.sql, read=dialect)
    literals = [lit.this for lit in parsed.find_all(sqlglot.exp.Literal) if lit.is_string]
    assert len(literals) == 1, (dialect, res.sql)
    py_pat = literals[0].replace("[[:space:]]", r"\s").replace(r"\z", r"\Z")
    rx = re.compile(py_pat)
    for good in ("0", "42", "-42", "+42", ".5", "-.5", "5.", "+1e5", "-2.5E-3", "  12.3  "):
        assert rx.fullmatch(good) is not None, (dialect, good, literals[0])
    for bad in ("", "   ", "1e", "1e+", ".", "+.", "e5", "abc", "1,000", "12a", "123\n456"):
        assert rx.fullmatch(bad) is None, (dialect, bad, literals[0])


@pytest.mark.parametrize(
    ("expr", "dialect"),
    [
        ("IS_SPACES()", "postgres"),
        ("IS_SPACES(a, b)", "duckdb"),
        ("IS_NUMBER()", "oracle"),
        ("IS_NUMBER(a, b)", "tsql"),
        ("IS_SPACES(x)", "snowflake"),
        ("IS_NUMBER(x)", "snowflake"),
    ],
)
def test_is_spaces_and_is_number_invalid_arity_or_dialect_fail_closed(
    expr: str, dialect: str
) -> None:
    res = translate_expression(expr, target_dialect=dialect)
    assert any(d.code == "INF-PRS-002" for d in res.diagnostics), (expr, dialect, res.diagnostics)
    assert "TODO(inf2dbt): INF-PRS-002" in res.sql


def test_oracle_is_spaces_and_is_number_pass_offline_duckdb_explain(tmp_path: Path) -> None:
    dbt_dir = tmp_path / "dbt_ora"
    (dbt_dir / "models" / "staging" / "src").mkdir(parents=True)
    (dbt_dir / "models" / "marts" / "demo").mkdir(parents=True)
    (dbt_dir / "dbt_project.yml").write_text("name: demo\nversion: 1.0.0\n", encoding="utf-8")
    (dbt_dir / "models" / "staging" / "src" / "_src__sources.yml").write_text(
        "version: 2\nsources:\n  - name: src\n    tables:\n      - name: raw_vals\n"
        "        columns:\n          - name: code\n            data_type: varchar2(40)\n",
        encoding="utf-8",
    )
    expr_sql = translate_expression(
        "IIF(IS_SPACES(code), NULL, IIF(IS_NUMBER(code), TO_DECIMAL(code, 2), 0))",
        target_dialect="oracle",
    ).sql
    (dbt_dir / "models" / "marts" / "demo" / "fct_vals.sql").write_text(
        f"select {expr_sql} as amt from {{{{ source('src', 'raw_vals') }}}}\n",
        encoding="utf-8",
    )
    report = run_offline_duckdb_explain(dbt_dir, target_dialect="oracle")
    assert report.passed, [d.message for d in report.diagnostics]
    assert report.models_explained == 1


@pytest.mark.parametrize("dialect", _DIALECTS)
def test_scaffolding_does_not_emit_dead_postgres_infa_compat_macros(dialect: str) -> None:
    mapping = MappingIR(
        source_file="s.xml",
        source_sha256="b" * 64,
        folder_name="HR",
        mapping_name="m_simple",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[PortIR(name="ID", datatype="integer", port_type="OUTPUT")],
            ),
            NodeIR(
                instance_name="SQ",
                transformation_name="SQ",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                ports=[PortIR(name="ID", datatype="integer", port_type="INPUT/OUTPUT")],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[PortIR(name="ID", datatype="integer", port_type="INPUT")],
            ),
        ],
        connectors=[
            ConnectorIR(from_instance="SRC", from_field="ID", to_instance="SQ", to_field="ID"),
            ConnectorIR(from_instance="SQ", from_field="ID", to_instance="TGT", to_field="ID"),
        ],
    )
    prop = plan_corpus_hierarchies([mapping], [])[0]
    scaff = emit_project_scaffolding(
        [prop],
        [mapping],
        target_dialect=dialect,
        project_config=ProjectConfig(target_dialect=dialect),
    )
    rel_paths = [str(f.relative_path) for f in scaff]
    assert not any("infa_compat" in p for p in rel_paths), (dialect, rel_paths)
    assert not any(f.file_kind == "macro" for f in scaff), (dialect, rel_paths)

    res = translate_expression("IIF(IS_SPACES(col1), NULL, col1)", target_dialect=dialect)
    sqlglot.parse_one(strip_jinja_for_sqlglot(res.sql), read=dialect)
