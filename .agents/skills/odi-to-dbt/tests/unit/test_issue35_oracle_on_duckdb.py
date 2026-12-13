from __future__ import annotations

import datetime as dt
import re
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pytest

from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.expr_translator import TODO_MARKER, translate_odi_expression
from odi2dbt.models.config import OverridesConfig, ProjectConfig
from odi2dbt.models.ir import AttributeIR, ComponentIR, ConnectionIR, KnowledgeModuleIR, MappingIR
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal


def _eval_duckdb(
    oracle_expr: str,
    *,
    setup_sql: str = "",
    from_clause: str = "",
) -> Any:
    res = translate_odi_expression(
        oracle_expr, source_dialect="oracle", target_dialect="duckdb"
    )
    assert not res.blocked, f"Unexpectedly blocked: {oracle_expr} -> {res.diagnostics}"
    assert res.diagnostics == [], f"Unexpected diagnostics: {res.diagnostics}"
    con = duckdb.connect()
    try:
        if setup_sql:
            con.execute(setup_sql)
        query = f"SELECT {res.sql}" + (f" FROM {from_clause}" if from_clause else "")
        return con.execute(query).fetchall()[0][0]
    finally:
        con.close()


@pytest.mark.parametrize(
    ("expr", "a_s", "b_s", "expected"),
    [
        ("CONCAT(A.S, 'x')", "hi", "y", "hix"),
        ("CONCAT(A.S, 'x')", None, "y", "x"),
        ("CONCAT(A.S, 'x')", "", "y", "x"),
        ("CONCAT(A.S, B.S)", "a", "b", "ab"),
        ("CONCAT(A.S, B.S)", None, "b", "b"),
        ("CONCAT(A.S, B.S)", "a", None, "a"),
        ("CONCAT(A.S, B.S)", None, None, None),
        ("CONCAT(A.S, B.S)", "", "", None),
        ("CONCAT(NULL, 'x')", None, None, "x"),
        ("CONCAT(NULL, NULL)", None, None, None),
        ("CONCAT('', '')", None, None, None),
        ("CONCAT(CONCAT(A.S, '-'), B.S)", None, "z", "-z"),
        ("CONCAT(A.S, '-') || B.S", "a", None, "a-"),
        ("CONCAT(A.S, '')", "abc", None, "abc"),
        ("CONCAT(A.S, '')", None, None, None),
    ],
)
def test_oracle_concat_null_and_empty_semantics_on_duckdb(
    expr: str, a_s: str | None, b_s: str | None, expected: str | None
) -> None:
    con = duckdb.connect()
    try:
        con.execute("CREATE TABLE A (S VARCHAR); CREATE TABLE B (S VARCHAR);")
        con.execute("INSERT INTO A VALUES (?)", [a_s])
        con.execute("INSERT INTO B VALUES (?)", [b_s])
        res = translate_odi_expression(expr, source_dialect="oracle", target_dialect="duckdb")
        assert not res.blocked and res.diagnostics == []
        actual = con.execute(f"SELECT {res.sql} FROM A, B").fetchall()[0][0]
        assert actual == expected
    finally:
        con.close()


def test_oracle_concat_numeric_operand_on_duckdb() -> None:
    actual = _eval_duckdb(
        "CONCAT(A.N, 'kg')",
        setup_sql="CREATE TABLE A (N INTEGER); INSERT INTO A VALUES (7);",
        from_clause="A",
    )
    assert actual == "7kg"


@pytest.mark.parametrize(
    ("expr", "a_n", "b_n", "expected"),
    [
        ("GREATEST(A.N, NULL, 3)", 7, 2, None),
        ("GREATEST(A.N, B.N, 3)", 7, None, None),
        ("GREATEST(A.N, B.N, 3)", 7, 10, 10),
        ("GREATEST(A.N, B.N, 3)", 1, 2, 3),
        ("LEAST(A.N, NULL, 3)", 7, 2, None),
        ("LEAST(A.N, B.N, 3)", 7, None, None),
        ("LEAST(A.N, B.N, 3)", 7, 1, 1),
        ("LEAST(A.N, B.N, 3)", 7, 10, 3),
        ("GREATEST(LEAST(A.N, B.N), 1)", 7, None, None),
        ("GREATEST(LEAST(A.N, B.N), 1)", 7, 5, 5),
    ],
)
def test_oracle_greatest_least_propagate_null_on_duckdb(
    expr: str, a_n: int | None, b_n: int | None, expected: int | None
) -> None:
    con = duckdb.connect()
    try:
        con.execute("CREATE TABLE A (N INTEGER); CREATE TABLE B (N INTEGER);")
        con.execute("INSERT INTO A VALUES (?)", [a_n])
        con.execute("INSERT INTO B VALUES (?)", [b_n])
        res = translate_odi_expression(expr, source_dialect="oracle", target_dialect="duckdb")
        assert not res.blocked and res.diagnostics == []
        actual = con.execute(f"SELECT {res.sql} FROM A, B").fetchall()[0][0]
        assert actual == expected
    finally:
        con.close()


@pytest.mark.parametrize(
    ("expr", "expected"),
    [
        ("GREATEST('a', '', 'z')", None),
        ("GREATEST('a', 'm', 'z')", "z"),
        ("LEAST('a', '', 'z')", None),
        ("LEAST('a', 'm', 'z')", "a"),
        (
            "GREATEST(TO_DATE('2024-01-01', 'YYYY-MM-DD'), NULL, TO_DATE('2024-02-01', 'YYYY-MM-DD'))",
            None,
        ),
        (
            "GREATEST(TO_DATE('2024-01-01', 'YYYY-MM-DD'), TO_DATE('2024-02-01', 'YYYY-MM-DD'))",
            dt.datetime(2024, 2, 1, 0, 0),
        ),
        ("GREATEST(TRIM('   '), 'a')", None),
    ],
)
def test_oracle_greatest_least_string_and_date_variants_on_duckdb(
    expr: str, expected: Any
) -> None:
    assert _eval_duckdb(expr) == expected


@pytest.mark.parametrize(
    ("expr", "col_type", "expected"),
    [
        ("7 / 2", "INTEGER", 3.5),
        ("A.N / B.N", "INTEGER", 3.5),
        ("A.N / B.N", "BIGINT", 3.5),
        ("A.N / B.N", "DECIMAL(10, 0)", 3.5),
        ("CAST(7 AS INTEGER) / CAST(2 AS INTEGER)", "INTEGER", 3.5),
        ("CAST(A.N AS INT) / CAST(B.N AS INT)", "INTEGER", 3.5),
        ("CAST(-7 AS INT) / CAST(2 AS INT)", "INTEGER", -3.5),
        ("1 / 3", "INTEGER", pytest.approx(1 / 3)),
        ("NULL / 2", "INTEGER", None),
        ("7 / NULL", "INTEGER", None),
    ],
)
def test_oracle_division_is_non_truncating_on_duckdb(
    expr: str, col_type: str, expected: Any
) -> None:
    actual = _eval_duckdb(
        expr,
        setup_sql=(
            f"CREATE TABLE A (N {col_type}); INSERT INTO A VALUES (7);"
            f"CREATE TABLE B (N {col_type}); INSERT INTO B VALUES (2);"
        ),
        from_clause="A, B",
    )
    assert actual == expected


@pytest.mark.parametrize(
    ("expr", "expected"),
    [
        ("CAST(1.23456789 AS NUMBER)", Decimal("1.2345678900")),
        ("CAST('123.456789' AS NUMBER)", Decimal("123.4567890000")),
        ("CAST('0.1' AS NUMBER) + CAST('0.2' AS NUMBER)", Decimal("0.3000000000")),
        (
            "CAST(12345678901234567890 AS NUMBER)",
            Decimal("12345678901234567890.0000000000"),
        ),
        ("CAST(1.23456789 AS NUMBER(10, 2))", Decimal("1.23")),
        ("CAST(1.23456789 AS NUMBER(*, 2))", Decimal("1.23")),
        ("CAST(1.23456789 AS NUMBER(*))", Decimal("1.2345678900")),
        ("CAST(NULL AS NUMBER)", None),
    ],
)
def test_oracle_cast_as_number_preserves_precision_on_duckdb(
    expr: str, expected: Decimal | None
) -> None:
    actual = _eval_duckdb(expr)
    assert actual == expected


@pytest.mark.parametrize(
    ("expr", "val_s", "val_pat", "val_rep", "expected"),
    [
        ("NVL(TRIM(A.S), 'N')", "   ", None, None, "N"),
        ("COALESCE(TRIM(A.S), 'N')", "   ", None, None, "N"),
        ("NVL(TRIM(A.S), 'N')", None, None, None, "N"),
        ("NVL(TRIM(A.S), 'N')", "  ok  ", None, None, "ok"),
        ("NVL(LTRIM(A.S), 'N')", "   ", None, None, "N"),
        ("NVL(RTRIM(A.S), 'N')", "   ", None, None, "N"),
        ("NVL(TRIM('x' FROM A.S), 'N')", "xxx", None, None, "N"),
        ("TRIM(A.S)", "   ", None, None, None),
        ("DECODE(TRIM(A.S), NULL, 'EMPTY', 'OK')", "   ", None, None, "EMPTY"),
        ("NVL(SUBSTR(A.S, 10, 2), 'N')", "abc", None, None, "N"),
        ("NVL(SUBSTR(A.S, 1, 0), 'N')", "abc", None, None, "N"),
        ("NVL(SUBSTR(A.S, 10), 'N')", "abc", None, None, "N"),
        ("NVL(SUBSTR(A.S, 0, 2), 'N')", "abc", None, None, "ab"),
        ("SUBSTR(A.S, 10, 2)", "abc", None, None, None),
        ("NVL(REPLACE(A.S, 'a', ''), 'N')", "aaa", None, None, "N"),
        ("NVL(REPLACE(A.S, 'a', ''), 'N')", "aba", None, None, "b"),
        ("NVL(REPLACE(A.S, 'a', NULL), 'N')", "aba", None, None, "b"),
        ("NVL(REPLACE(A.S, 'a'), 'N')", "aba", None, None, "b"),
        ("NVL(REPLACE(A.S, 'a'), 'N')", "aaa", None, None, "N"),
        ("REPLACE(A.S, 'a', A.REP)", "aba", None, None, "b"),
        ("REPLACE(A.S, 'a', A.REP)", "aaa", None, None, None),
        ("REPLACE(A.S, '', 'z')", "aba", None, None, "aba"),
        ("REPLACE(A.S, A.PAT, 'z')", "aba", None, None, "aba"),
        ("REPLACE(A.S, A.PAT, '')", "aba", "a", None, "b"),
        ("NVL(LPAD(A.S, 0, 'x'), 'N')", "abc", None, None, "N"),
        ("NVL(RPAD(A.S, 0, 'x'), 'N')", "abc", None, None, "N"),
        ("NVL(LPAD(A.S, 5, '0'), 'N')", "ab", None, None, "000ab"),
        ("NVL(LPAD(A.S, 5), 'N')", "ab", None, None, "   ab"),
        ("NVL(RPAD(A.S, 5), 'N')", "ab", None, None, "ab   "),
        ("LPAD(A.S, 0, 'x')", "abc", None, None, None),
        ("NVL(REGEXP_REPLACE(A.S, '[0-9]+', ''), 'N')", "12345", None, None, "N"),
        ("NVL(REGEXP_REPLACE(A.S, '[0-9]+', ''), 'N')", "a12b3", None, None, "ab"),
        ("NVL(REGEXP_REPLACE(A.S, '[0-9]+', NULL), 'N')", "a12b3", None, None, "ab"),
        ("NVL(REGEXP_REPLACE(A.S, '[0-9]+'), 'N')", "a12b3", None, None, "ab"),
        ("REGEXP_REPLACE(A.S, '[0-9]+', A.REP)", "a12b3", None, None, "ab"),
        ("REGEXP_REPLACE(A.S, '[0-9]+', A.REP)", "12345", None, None, None),
        ("REGEXP_REPLACE(A.S, A.PAT, 'z')", "a12b3", None, None, "a12b3"),
        ("REGEXP_REPLACE(A.S, '', 'z')", "a12b3", None, None, "a12b3"),
        (
            "COALESCE(LPAD(A.S, 0, '0'), SUBSTR(A.S, 99, 2), REGEXP_REPLACE(A.S, '.*', ''), 'FALLBACK')",
            "hello",
            None,
            None,
            "FALLBACK",
        ),
    ],
)
def test_oracle_empty_string_producing_functions_return_null_on_duckdb(
    expr: str,
    val_s: str | None,
    val_pat: str | None,
    val_rep: str | None,
    expected: str | None,
) -> None:
    con = duckdb.connect()
    try:
        con.execute("CREATE TABLE A (S VARCHAR, PAT VARCHAR, REP VARCHAR);")
        con.execute("INSERT INTO A VALUES (?, ?, ?)", [val_s, val_pat, val_rep])
        res = translate_odi_expression(expr, source_dialect="oracle", target_dialect="duckdb")
        assert not res.blocked and res.diagnostics == []
        actual = con.execute(f"SELECT {res.sql} FROM A").fetchall()[0][0]
        assert actual == expected
    finally:
        con.close()


@pytest.mark.parametrize(
    ("expr", "expected"),
    [
        ("TO_DATE('2024-01-01', 'YYYY-MM-DD') + 5", dt.datetime(2024, 1, 6, 0, 0)),
        ("5 + TO_DATE('2024-01-01', 'YYYY-MM-DD')", dt.datetime(2024, 1, 6, 0, 0)),
        ("TO_DATE('2024-01-05', 'YYYY-MM-DD') - 2", dt.datetime(2024, 1, 3, 0, 0)),
        ("TO_DATE('2024-01-01', 'YYYY-MM-DD') + 0.5", dt.datetime(2024, 1, 1, 12, 0)),
        ("TO_DATE('2024-01-01', 'YYYY-MM-DD') + 1/24", dt.datetime(2024, 1, 1, 1, 0)),
        ("TO_DATE('2024-01-01', 'YYYY-MM-DD') - 1/24", dt.datetime(2023, 12, 31, 23, 0)),
        ("TO_DATE('2024-01-01', 'YYYY-MM-DD') + (-1)", dt.datetime(2023, 12, 31, 0, 0)),
        ("TO_DATE('2024-01-01', 'YYYY-MM-DD') + NULL", None),
        ("TO_DATE('2024-01-01', 'YYYY-MM-DD') - NULL", None),
        (
            "TO_DATE('2024-01-01', 'YYYY-MM-DD') + 2 - 0.5",
            dt.datetime(2024, 1, 2, 12, 0),
        ),
        (
            "TO_DATE('2024-01-05', 'YYYY-MM-DD') - TO_DATE('2024-01-01', 'YYYY-MM-DD')",
            4.0,
        ),
        (
            "TO_DATE('2024-01-01', 'YYYY-MM-DD') - TO_DATE('2024-01-05', 'YYYY-MM-DD')",
            -4.0,
        ),
        (
            "TO_DATE('2024-01-02 12:00:00', 'YYYY-MM-DD HH24:MI:SS')"
            " - TO_DATE('2024-01-01 00:00:00', 'YYYY-MM-DD HH24:MI:SS')",
            1.5,
        ),
        (
            "(TO_DATE('2024-01-01', 'YYYY-MM-DD') + 1.5)"
            " - TO_DATE('2024-01-01', 'YYYY-MM-DD')",
            1.5,
        ),
        (
            "DATE '2024-01-05' - DATE '2024-01-01'",
            4.0,
        ),
    ],
)
def test_oracle_date_arithmetic_literal_expressions_on_duckdb(
    expr: str, expected: Any
) -> None:
    assert _eval_duckdb(expr) == expected


@pytest.mark.parametrize(
    ("expr", "expected_delta_days"),
    [
        ("(SYSDATE + 1) - SYSDATE", 1.0),
        ("(SYSDATE - 1) - SYSDATE", -1.0),
        ("(SYSDATE + 0.5) - SYSDATE", 0.5),
        ("(SYSDATE + 1/24) - SYSDATE", pytest.approx(1 / 24, abs=1e-6)),
        ("(1 + SYSDATE) - SYSDATE", 1.0),
        ("(TRUNC(SYSDATE) + 1) - TRUNC(SYSDATE)", 1.0),
        ("(SYSDATE + INTERVAL '1' DAY) - SYSDATE", 1.0),
    ],
)
def test_oracle_sysdate_arithmetic_executes_on_duckdb(
    expr: str, expected_delta_days: Any
) -> None:
    actual = _eval_duckdb(expr)
    assert actual == expected_delta_days


def test_oracle_date_arithmetic_with_columns_on_duckdb() -> None:
    setup = (
        "CREATE TABLE A (N INTEGER, D1 TIMESTAMP, D2 TIMESTAMP); "
        "INSERT INTO A VALUES (7, TIMESTAMP '2024-01-05 12:00:00', TIMESTAMP '2024-01-01 00:00:00');"
    )
    assert _eval_duckdb(
        "TO_DATE('2024-01-01', 'YYYY-MM-DD') + A.N", setup_sql=setup, from_clause="A"
    ) == dt.datetime(2024, 1, 8, 0, 0)
    assert (
        _eval_duckdb("CAST(A.D1 AS DATE) - CAST(A.D2 AS DATE)", setup_sql=setup, from_clause="A")
        == 4.5
    )
    assert (
        _eval_duckdb(
            "A.D1 - TO_DATE('2024-01-01', 'YYYY-MM-DD')", setup_sql=setup, from_clause="A"
        )
        == 4.5
    )
    sys_diff = _eval_duckdb("SYSDATE - TO_DATE('2024-01-01', 'YYYY-MM-DD')")
    assert isinstance(sys_diff, float) and sys_diff > 0
    assert (
        _eval_duckdb(
            "A.X - A.Y",
            setup_sql="CREATE TABLE A (X INTEGER, Y INTEGER); INSERT INTO A VALUES (10, 3);",
            from_clause="A",
        )
        == 7
    )


@pytest.mark.parametrize(
    "expr",
    [
        "SYSDATE - A.X",
        "TO_DATE('2024-01-01', 'YYYY-MM-DD') - A.X",
        "SYSDATE - ROUND(A.X)",
        "SYSDATE + TO_DATE('2024-01-01', 'YYYY-MM-DD')",
        "1 - SYSDATE",
    ],
)
def test_ambiguous_or_invalid_oracle_date_arithmetic_blocks_with_odi_prs_002(expr: str) -> None:
    res = translate_odi_expression(expr, source_dialect="oracle", target_dialect="duckdb")
    assert res.blocked
    assert TODO_MARKER in res.sql
    assert [d.code for d in res.diagnostics] == ["ODI-PRS-002"]


@pytest.mark.parametrize(
    ("expr", "must_not_contain"),
    [
        ("CONCAT(A.S, 'x')", "NULLIF"),
        ("GREATEST(A.N, NULL, 3)", "CASE WHEN"),
        ("LEAST(A.N, NULL, 3)", "CASE WHEN"),
        ("7 / 2", "CAST"),
        ("CAST(A.N AS NUMBER)", "DECIMAL(38, 10)"),
        ("NVL(TRIM(A.S), 'N')", "NULLIF"),
        ("REPLACE(A.S, 'a', '')", "NULLIF"),
        ("SYSDATE + 1", "LOCALTIMESTAMP"),
        ("SYSDATE - A.D1", "DATE_DIFF"),
    ],
)
def test_oracle_exadata_19c_target_keeps_native_oracle_sql(
    expr: str, must_not_contain: str
) -> None:
    res = translate_odi_expression(expr, source_dialect="oracle", target_dialect="oracle")
    assert not res.blocked and res.diagnostics == []
    assert must_not_contain not in res.sql.upper()


def test_postgres_target_is_unaffected_by_duckdb_scoped_rewrites() -> None:
    cast_res = translate_odi_expression(
        "CAST(A.N AS NUMBER)", source_dialect="oracle", target_dialect="postgres"
    )
    assert not cast_res.blocked and "DECIMAL(38, 10)" not in cast_res.sql

    trim_res = translate_odi_expression(
        "NVL(TRIM(A.S), 'N')", source_dialect="oracle", target_dialect="postgres"
    )
    assert not trim_res.blocked and "NULLIF" not in trim_res.sql.upper()

    greatest_res = translate_odi_expression(
        "GREATEST(A.N, NULL, 3)", source_dialect="oracle", target_dialect="postgres"
    )
    assert not greatest_res.blocked and "CASE WHEN" not in greatest_res.sql.upper()


def test_deterministic_engine_end_to_end_oracle_semantics_on_duckdb() -> None:
    ikm = KnowledgeModuleIR(
        km_type="IKM",
        name="IKM Oracle Insert",
        options={"TRUNCATE_TARGET_TABLE": "true"},
    )
    src = ComponentIR(
        comp_id="SRC",
        name="SRC",
        comp_type="DATASTORE",
        role="SOURCE",
        model_name="RAW",
        table_name="SRC",
        attributes=[
            AttributeIR(attr_id="s1", name="S", datatype="VARCHAR2", length=50),
            AttributeIR(attr_id="s2", name="N", datatype="NUMBER", length=10),
            AttributeIR(attr_id="s3", name="M", datatype="NUMBER", length=10),
            AttributeIR(attr_id="s4", name="F", datatype="BINARY_DOUBLE"),
            AttributeIR(attr_id="s5", name="D1", datatype="DATE"),
        ],
    )
    tgt = ComponentIR(
        comp_id="TGT",
        name="TGT",
        comp_type="DATASTORE",
        role="TARGET",
        model_name="DW",
        table_name="TGT",
        knowledge_modules=[ikm],
        attributes=[
            AttributeIR(
                attr_id="t1", name="C_CONCAT", datatype="VARCHAR2", length=50,
                expression="CONCAT(SRC.S, 'x')",
            ),
            AttributeIR(
                attr_id="t2", name="C_GREATEST", datatype="NUMBER", length=10,
                expression="GREATEST(SRC.N, SRC.M, 3)",
            ),
            AttributeIR(
                attr_id="t3", name="C_DIV", datatype="NUMBER", length=10, scale=2,
                expression="CAST(SRC.N AS INTEGER) / CAST(2 AS INTEGER)",
            ),
            AttributeIR(
                attr_id="t4", name="C_NUM", datatype="NUMBER",
                expression="CAST(SRC.F AS NUMBER)",
            ),
            AttributeIR(
                attr_id="t5", name="C_TRIM", datatype="VARCHAR2", length=20,
                expression="NVL(TRIM(SRC.S), 'N')",
            ),
            AttributeIR(
                attr_id="t6", name="C_DT_PLUS", datatype="DATE",
                expression="TO_DATE('2024-01-01', 'YYYY-MM-DD') + 5",
            ),
            AttributeIR(
                attr_id="t7", name="C_DT_DIFF", datatype="NUMBER", length=10, scale=2,
                expression="SRC.D1 - TO_DATE('2024-01-01', 'YYYY-MM-DD')",
            ),
        ],
    )
    mapping = MappingIR(
        source_file="issue35.xml",
        source_sha256="a" * 64,
        folder_name="FLD",
        mapping_name="MAP_ISSUE35",
        source_technologies=["oracle"],
        components=[src, tgt],
        connections=[ConnectionIR(from_comp="SRC", from_cp="OUTPUT1", to_comp="TGT", to_cp="INPUT1")],
    )
    overrides = OverridesConfig(type_overrides={"TGT": {"C_NUM": "decimal(38, 10)"}})
    prop = build_hierarchy_proposal(mapping, target_dialect="duckdb", overrides=overrides)
    res = DeterministicOdiEngine().convert(
        mapping, prop, ProjectConfig(target_dialect="duckdb", overrides=overrides)
    )
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]

    def _compile(sql: str) -> str:
        sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.S)
        sql = re.sub(r"\{\{\s*ref\('([^']+)'\)\s*\}\}", r"\1", sql)
        sql = re.sub(r"\{\{\s*source\([\"']([^\"']+)[\"'],\s*[\"']([^\"']+)[\"']\)\s*\}\}", r"\1__\2", sql)
        return sql

    con = duckdb.connect()
    try:
        con.execute(
            "CREATE TABLE raw__src (S VARCHAR, N INTEGER, M INTEGER, F DOUBLE, D1 TIMESTAMP);"
            "INSERT INTO raw__src VALUES "
            "(NULL, 7, NULL, 1.23456789, TIMESTAMP '2024-01-05 12:00:00'),"
            "('   ', 7, 10, 2.5, TIMESTAMP '2024-01-02 00:00:00');"
        )
        sql_files = {Path(f.relative_path).stem: f for f in res.files if f.file_kind == "sql_model"}
        for name in sorted(
            sql_files,
            key=lambda n: (0 if n.startswith("stg_") else 1 if n.startswith("int_") else 2),
        ):
            con.execute(f"CREATE VIEW {name} AS {_compile(sql_files[name].content)}")
        rows = con.execute("SELECT * FROM tgt ORDER BY C_DT_DIFF").fetchall()
        assert rows == [
            (
                "   x",
                Decimal("10"),
                Decimal("3.50"),
                Decimal("2.5000000000"),
                "N",
                dt.datetime(2024, 1, 6, 0, 0),
                Decimal("1.00"),
            ),
            (
                "x",
                None,
                Decimal("3.50"),
                Decimal("1.2345678900"),
                "N",
                dt.datetime(2024, 1, 6, 0, 0),
                Decimal("4.50"),
            ),
        ]
    finally:
        con.close()
