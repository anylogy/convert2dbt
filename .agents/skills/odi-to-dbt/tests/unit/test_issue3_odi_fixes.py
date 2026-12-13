from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml

from odi2dbt.convert.dbt_emitter import render_template
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult
from odi2dbt.convert.expr_translator import TODO_MARKER
from odi2dbt.models.config import ProjectConfig
from odi2dbt.models.ir import AttributeIR, ComponentIR, ConnectionIR, KnowledgeModuleIR, MappingIR
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal

_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM", name="IKM Oracle Insert", options={"TRUNCATE_TARGET_TABLE": "true"}
)
_SESS = '<%=odiRef.getSession("SESS_NO")%>'


def _a(name: str, dt: str | None = "VARCHAR2", length: int | None = 50, **kw: Any) -> AttributeIR:
    return AttributeIR(attr_id=f"id_{name}", name=name, datatype=dt, length=length, **kw)


def _src(
    name: str,
    *cols: AttributeIR,
    comp_type: str = "DATASTORE",
    model_name: str = "SRCM",
    table_name: str | None = None,
    technology: str | None = None,
) -> ComponentIR:
    return ComponentIR(
        comp_id=name,
        name=name,
        comp_type=comp_type,
        role="SOURCE",
        model_name=model_name,
        table_name=table_name or name,
        technology=technology,
        attributes=list(cols),
    )


def _tgt(name: str, *cols: AttributeIR) -> ComponentIR:
    return ComponentIR(
        comp_id=name,
        name=name,
        comp_type="DATASTORE",
        role="TARGET",
        model_name="TGTM",
        table_name=name,
        attributes=list(cols),
        knowledge_modules=[_IKM_TRUNC],
    )


def _tx(name: str, ctype: str, *cols: AttributeIR, **kw: Any) -> ComponentIR:
    return ComponentIR(
        comp_id=name, name=name, comp_type=ctype, role="TRANSFORM", attributes=list(cols), **kw
    )


def _c(src: str, dst: str, to_cp: str = "INPUT1") -> ConnectionIR:
    return ConnectionIR(from_comp=src, from_cp="OUTPUT1", to_comp=dst, to_cp=to_cp)


def _convert(m: MappingIR, *, dialect: str = "duckdb") -> ConversionResult:
    prop = build_hierarchy_proposal(m, target_dialect=dialect)
    return DeterministicOdiEngine().convert(m, prop, ProjectConfig(target_dialect=dialect))


def _render_sources_yml(res: ConversionResult, schema: str) -> dict[str, Any]:
    sdata = res.shared["sources"][schema]
    return yaml.safe_load(render_template("sources.yml.j2", **sdata))


def _mart_sql(res: ConversionResult) -> str:
    return next(f.content for f in res.files if Path(f.relative_path).parts[:2] == ("models", "marts"))


def _compile_sql(sql: str) -> str:
    sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.S)
    sql = re.sub(r"\{\{\s*ref\('([^']+)'\)\s*\}\}", r"\1", sql)
    sql = re.sub(r"\{\{\s*source\([\"']([^\"']+)[\"'],\s*[\"']([^\"']+)[\"']\)\s*\}\}", r"\1.\2", sql)
    return sql


def test_file_source_dotted_identifier_matches_offload_manifest_table() -> None:
    m = MappingIR(
        source_file="bdc.xml",
        source_sha256="a" * 64,
        folder_name="FLD",
        mapping_name="LOAD_CUST",
        source_technologies=["FILE"],
        components=[
            _src(
                "CUS1",
                _a("CUSTOMER_ID", "NUMERIC", 38),
                _a("FIRST_NAME", "STRING", 50),
                comp_type="FILE",
                model_name="SOURCEFILES",
                table_name="CUSTOMER_SRC_FILE.csv",
                technology="FILE",
            ),
            _tgt(
                "CUSTOMER",
                _a("CUSTOMER_ID", "NUMBER", 10, expression="CUS1.CUSTOMER_ID"),
                _a("FIRST_NAME", "VARCHAR2", 55, expression="CUS1.FIRST_NAME"),
            ),
        ],
        connections=[_c("CUS1", "CUSTOMER")],
    )
    res = _convert(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]

    offload_file = next(f for f in res.files if f.file_kind == "offload_manifest")
    manifest = yaml.safe_load(offload_file.content)
    staged_table = manifest["target_staging_source"]["table"]
    assert staged_table == "customer_src_file_csv"

    sources_doc = _render_sources_yml(res, "sourcefiles")
    tbl = sources_doc["sources"][0]["tables"][0]
    assert tbl["name"] == staged_table
    assert tbl["identifier"] == staged_table
    assert tbl["quoting"]["identifier"] is False


def test_datastore_source_with_dotted_name_uses_sanitized_staged_identifier() -> None:
    m = MappingIR(
        source_file="ext.xml",
        source_sha256="b" * 64,
        folder_name="FLD",
        mapping_name="LOAD_EXT",
        components=[
            _src(
                "EXT_SRC",
                _a("ID", "NUMBER", 10),
                comp_type="DATASTORE",
                model_name="RAW_EXT",
                table_name="EXT_FEED.csv",
            ),
            _tgt("T_EXT", _a("ID", "NUMBER", 10, expression="EXT_SRC.ID")),
        ],
        connections=[_c("EXT_SRC", "T_EXT")],
    )
    res = _convert(m, dialect="duckdb")
    assert res.status == "CONVERTED"
    sources_doc = _render_sources_yml(res, "raw_ext")
    tbl = sources_doc["sources"][0]["tables"][0]
    assert tbl["name"] == "ext_feed_csv"
    assert tbl["identifier"] == "ext_feed_csv"
    assert tbl["quoting"]["identifier"] is False


def test_ordinary_datastore_keeps_physical_identifier_and_quotes_reserved_or_special_names() -> None:
    m = MappingIR(
        source_file="db.xml",
        source_sha256="c" * 64,
        folder_name="FLD",
        mapping_name="LOAD_DB",
        components=[
            _src("DATE_DIM", _a("YR_NUM", "NUMBER", 4), model_name="ADWC_ODI", table_name="DATE_DIM"),
            _src("ORD", _a("ID", "NUMBER", 10), model_name="ADWC_ODI", table_name="ORDER"),
            _src("SP", _a("ID", "NUMBER", 10), model_name="ADWC_ODI", table_name="Sales Data"),
            _src(
                "DIG",
                _a("ID", "NUMBER", 10),
                comp_type="FILE",
                model_name="ADWC_ODI",
                table_name="2026_sales.csv",
                technology="FILE",
            ),
            _tx("JN1", "JOIN", properties={"JOIN_CONDITION": "DATE_DIM.YR_NUM = ORD.ID"}),
            _tx("JN2", "JOIN", properties={"JOIN_CONDITION": "ORD.ID = SP.ID"}),
            _tx("JN3", "JOIN", properties={"JOIN_CONDITION": "SP.ID = DIG.ID"}),
            _tgt("T_OUT", _a("ID", "NUMBER", 10, expression="ORD.ID")),
        ],
        connections=[
            _c("DATE_DIM", "JN1", "INPUT1"),
            _c("ORD", "JN1", "INPUT2"),
            _c("JN1", "JN2", "INPUT1"),
            _c("SP", "JN2", "INPUT2"),
            _c("JN2", "JN3", "INPUT1"),
            _c("DIG", "JN3", "INPUT2"),
            _c("JN3", "T_OUT"),
        ],
    )
    res = _convert(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    sources_doc = _render_sources_yml(res, "adwc_odi")
    by_name = {t["name"]: t for t in sources_doc["sources"][0]["tables"]}

    assert by_name["date_dim"]["identifier"] == "DATE_DIM"
    assert by_name["date_dim"]["quoting"]["identifier"] is False

    assert by_name["order"]["identifier"] == "ORDER"
    assert by_name["order"]["quoting"]["identifier"] is True

    assert by_name["sales_data"]["identifier"] == "Sales Data"
    assert by_name["sales_data"]["quoting"]["identifier"] is True

    assert by_name["2026_sales_csv"]["identifier"] == "2026_sales_csv"
    assert by_name["2026_sales_csv"]["quoting"]["identifier"] is True


@pytest.mark.parametrize(
    ("dialect", "expected_cast"),
    [
        ("duckdb", "cast(agg__yr_num as varchar(10)) as SALES_YEAR"),
        ("oracle", "cast(agg__yr_num as varchar2(10)) as SALES_YEAR"),
        ("spark", "cast(agg__yr_num as string) as SALES_YEAR"),
    ],
)
def test_numeric_into_string_target_emits_explicit_cast_across_dialects(
    dialect: str, expected_cast: str
) -> None:
    m = MappingIR(
        source_file="sales.xml",
        source_sha256="d" * 64,
        folder_name="FLD",
        mapping_name="SALES_ANALYSIS",
        components=[
            _src(
                "DATE_DIM",
                _a("YR_NUM", "NUMBER", None),
                _a("REGION", "VARCHAR2", 50),
                model_name="DW",
                table_name="DATE_DIM",
            ),
            _tx(
                "AGG",
                "AGGREGATE",
                _a("YR_NUM", "NUMERIC", None, expression="DATE_DIM.YR_NUM"),
                _a("REGION", "VARCHAR2", 50, expression="DATE_DIM.REGION"),
                _a("CNT", "NUMBER", 10, expression="COUNT(DATE_DIM.YR_NUM)"),
            ),
            _tgt(
                "SALES_FACT_ANALYSIS",
                _a("SALES_YEAR", "VARCHAR2", 10, expression="AGG.YR_NUM"),
                _a("SALES_REGION", "VARCHAR2", 50, expression="AGG.REGION"),
                _a("ROW_CNT_STR", "VARCHAR2", 20, expression="AGG.CNT + 1"),
                _a("OPT_TEXT", "VARCHAR2", 20, expression="NULL"),
            ),
        ],
        connections=[_c("DATE_DIM", "AGG"), _c("AGG", "SALES_FACT_ANALYSIS")],
    )
    res = _convert(m, dialect=dialect)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    mart = _mart_sql(res)
    assert expected_cast in mart
    assert "agg__region as SALES_REGION" in mart
    assert "cast(agg__region" not in mart
    assert "cast(NULL as " in mart

    if dialect == "duckdb":
        con = duckdb.connect()
        con.execute("CREATE SCHEMA dw;")
        con.execute(
            "CREATE TABLE dw.date_dim AS SELECT CAST(2001 AS DECIMAL(38, 0)) AS YR_NUM, "
            "'AFRICA' AS REGION"
        )
        sql_files = {Path(f.relative_path).stem: f.content for f in res.files if f.file_kind == "sql_model"}
        for name in sorted(sql_files, key=lambda n: (0 if n.startswith("stg_") else 1 if n.startswith("int_") else 2)):
            con.execute(f"CREATE VIEW {name} AS {_compile_sql(sql_files[name])}")
        desc = con.execute("DESCRIBE sales_fact_analysis").fetchall()
        assert [(r[0], r[1]) for r in desc] == [
            ("SALES_YEAR", "VARCHAR"),
            ("SALES_REGION", "VARCHAR"),
            ("ROW_CNT_STR", "VARCHAR"),
            ("OPT_TEXT", "VARCHAR"),
        ]
        assert con.execute("SELECT * FROM sales_fact_analysis").fetchall() == [
            ("2001", "AFRICA", "2", None)
        ]


def test_explicit_to_char_or_varchar_cast_is_not_double_cast() -> None:
    m = MappingIR(
        source_file="explicit.xml",
        source_sha256="e" * 64,
        folder_name="FLD",
        mapping_name="EXP_STR",
        components=[
            _src("SRC", _a("YR_NUM", "NUMBER", 4), _a("NAME", "VARCHAR2", 50)),
            _tgt(
                "T",
                _a("YR_CAST", "VARCHAR2", 10, expression="CAST(SRC.YR_NUM AS VARCHAR(10))"),
                _a("NAME_OUT", "VARCHAR2", 20, expression="SRC.NAME"),
            ),
        ],
        connections=[_c("SRC", "T")],
    )
    res = _convert(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    mart = _mart_sql(res)
    assert "cast(CAST(" not in mart
    assert "src_src.src__name as NAME_OUT" in mart


def test_oracle_unsized_varchar2_and_clob_use_valid_oracle_conversions() -> None:
    m = MappingIR(
        source_file="ora.xml",
        source_sha256="f" * 64,
        folder_name="FLD",
        mapping_name="ORA_STR",
        components=[
            _src("SRC", _a("YR_NUM", "NUMBER", 4)),
            _tgt(
                "T",
                _a("UNSIZED_V", "VARCHAR2", None, expression="SRC.YR_NUM"),
                _a("BIG_C", "CLOB", None, expression="SRC.YR_NUM"),
            ),
        ],
        connections=[_c("SRC", "T")],
    )
    res = _convert(m, dialect="oracle")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    mart = _mart_sql(res)
    assert "to_char(src_src.src__yr_num) as UNSIZED_V" in mart
    assert "to_clob(to_char(src_src.src__yr_num)) as BIG_C" in mart


def test_temporal_and_blocked_expressions_keep_fail_closed_semantics() -> None:
    m_date = MappingIR(
        source_file="dt.xml",
        source_sha256="1" * 64,
        folder_name="FLD",
        mapping_name="DT_STR",
        components=[
            _src("SRC", _a("HIRE_DT", "DATE", None)),
            _tgt("T", _a("DT_TEXT", "VARCHAR2", 30, expression="SRC.HIRE_DT")),
        ],
        connections=[_c("SRC", "T")],
    )
    res_date = _convert(m_date, dialect="duckdb")
    assert "cast(src_src.src__hire_dt as varchar" not in _mart_sql(res_date)

    m_bad = MappingIR(
        source_file="bad.xml",
        source_sha256="2" * 64,
        folder_name="FLD",
        mapping_name="BAD_NUM",
        components=[
            _src("SRC", _a("CODE", "VARCHAR2", 20)),
            _tgt(
                "T",
                _a("ID", "NUMBER", 10, expression="SRC.CODE"),
                _a("RUN", "VARCHAR2", 60, expression=f"'r' || ({_SESS} * 2)"),
            ),
        ],
        connections=[_c("SRC", "T")],
    )
    res_bad = _convert(m_bad, dialect="duckdb")
    assert res_bad.status == "PARTIAL"
    mart_bad = _mart_sql(res_bad)
    assert f"{TODO_MARKER}: ODI-GEN-007 string into numeric ID" in mart_bad
    assert f"{TODO_MARKER}: ODI-GEN-007 session number as number in T.RUN" in mart_bad
    assert "cast(" not in mart_bad
