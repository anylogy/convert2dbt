from __future__ import annotations

import duckdb
import pytest
import sqlglot
from sqlglot import exp
from sqlglot.errors import ErrorLevel

from odi2dbt.convert.dialects import DuckDBLocal, OdiOracleDialect, OracleExadata19c
from odi2dbt.convert.expr_translator import translate_odi_expression


@pytest.mark.parametrize(
    "ora_type",
    ["LONG", "NCLOB", "ROWID", "UROWID", "XMLTYPE", "SDO_GEOMETRY", "ANYDATA"],
)
def test_odi_oracle_dialect_parses_legacy_oracle_types(ora_type: str) -> None:
    cast_tree = sqlglot.parse_one(f"CAST(x AS {ora_type})", read=OdiOracleDialect)
    assert isinstance(cast_tree, exp.Cast)
    if ora_type == "LONG":
        # Oracle LONG is a legacy character LOB, never BIGINT.
        assert cast_tree.to.this == exp.DataType.Type.TEXT

    ddl_tree = sqlglot.parse_one(f"CREATE TABLE t (c {ora_type})", read=OdiOracleDialect)
    assert isinstance(ddl_tree, exp.Create)


def test_odi_oracle_dialect_keeps_rowid_pseudo_column() -> None:
    col = sqlglot.parse_one("ROWID", read=OdiOracleDialect)
    assert isinstance(col, exp.Column) and col.name.upper() == "ROWID"


def test_odi_oracle_dialect_preserves_join_mark_through_resolution() -> None:
    parsed = sqlglot.parse_one("EMP.DEPT_ID = DEPT.DEPT_ID(+)", read=OdiOracleDialect)
    cols = list(parsed.find_all(exp.Column))
    marked = [c for c in cols if c.args.get("join_mark")]
    assert len(marked) == 1 and marked[0].table == "DEPT" and marked[0].name == "DEPT_ID"
    assert "(+)" in parsed.sql(dialect=OracleExadata19c, unsupported_level=ErrorLevel.RAISE)

    def _resolver(qual: str | None, name: str) -> tuple[str | None, str]:
        return (qual.lower() if qual else None, name.lower())

    for target in ("oracle", "duckdb"):
        res = translate_odi_expression(
            "EMP.DEPT_ID = DEPT.DEPT_ID(+)",
            source_dialect="oracle",
            target_dialect=target,
            resolver=_resolver,
        )
        assert res.blocked
        assert [d.code for d in res.diagnostics] == ["ODI-PRS-002"]


def test_oracle_exadata_19c_generator() -> None:
    md5_sql = exp.MD5(this=exp.column("k")).sql(
        dialect=OracleExadata19c, unsupported_level=ErrorLevel.RAISE
    )
    assert md5_sql == "LOWER(RAWTOHEX(STANDARD_HASH(k, 'MD5')))"

    unsized = exp.Cast(this=exp.column("x"), to=exp.DataType.build("VARCHAR")).sql(
        dialect=OracleExadata19c, unsupported_level=ErrorLevel.RAISE
    )
    assert unsized == "CAST(x AS VARCHAR2(4000))"

    sized = exp.Cast(this=exp.column("x"), to=exp.DataType.build("VARCHAR(30)")).sql(
        dialect=OracleExadata19c, unsupported_level=ErrorLevel.RAISE
    )
    assert sized == "CAST(x AS VARCHAR2(30))"

    for ora_type in ("XMLTYPE", "SDO_GEOMETRY", "ANYDATA"):
        parsed = sqlglot.parse_one(f"CAST(x AS {ora_type})", read=OdiOracleDialect)
        emitted = parsed.sql(dialect=OracleExadata19c, unsupported_level=ErrorLevel.RAISE)
        assert emitted == f"CAST(x AS {ora_type})"

    res = translate_odi_expression("MD5(CUST_ID)", source_dialect="oracle", target_dialect="oracle")
    assert not res.blocked
    assert res.sql == "LOWER(RAWTOHEX(STANDARD_HASH(CUST_ID, 'MD5')))"


def test_duckdb_local_generator() -> None:
    res = translate_odi_expression(
        "TO_NUMBER(AMT_STR)", source_dialect="oracle", target_dialect="duckdb"
    )
    assert not res.blocked and res.diagnostics == []
    assert res.sql == "CAST(AMT_STR AS DECIMAL(38, 10))"
    val = duckdb.sql(f"SELECT {res.sql} FROM (SELECT '123.456789' AS AMT_STR)").fetchall()[0][0]
    assert float(val) == pytest.approx(123.456789)

    direct = exp.ToNumber(this=exp.column("x")).sql(
        dialect=DuckDBLocal, unsupported_level=ErrorLevel.RAISE
    )
    assert direct == "CAST(x AS DECIMAL(38, 10))"
