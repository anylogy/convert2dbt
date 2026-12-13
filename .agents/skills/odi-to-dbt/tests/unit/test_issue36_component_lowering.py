from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import duckdb
import pytest
import sqlglot

from odi2dbt.convert.dbt_emitter import (
    build_dbt_project_scaffold_files,
    emit_files,
    render_template,
)
from odi2dbt.convert.dbt_packages import install_vendored_packages
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult, GeneratedFile
from odi2dbt.convert.expr_translator import TODO_MARKER
from odi2dbt.ingest.normalizer import normalize_document
from odi2dbt.ingest.xml_loader import load_odi_xml
from odi2dbt.models.config import OverridesConfig, ProjectConfig
from odi2dbt.models.ir import AttributeIR, ComponentIR, ConnectionIR, KnowledgeModuleIR, MappingIR
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal
from odi2dbt.validate.static_validator import validate_dbt_project_static

_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM", name="IKM Oracle Insert", options={"TRUNCATE_TARGET_TABLE": "true"}
)


def _a(name: str, dt: str | None = "VARCHAR2", length: int | None = 50, **kw: Any) -> AttributeIR:
    return AttributeIR(attr_id=f"id_{name}", name=name, datatype=dt, length=length, **kw)


def _src(name: str, *cols: AttributeIR) -> ComponentIR:
    return ComponentIR(
        comp_id=name,
        name=name,
        comp_type="DATASTORE",
        role="SOURCE",
        model_name="SRCM",
        table_name=name,
        attributes=list(cols),
    )


def _tgt(name: str, *cols: AttributeIR, **kw: Any) -> ComponentIR:
    return ComponentIR(
        comp_id=name,
        name=name,
        comp_type="DATASTORE",
        role="TARGET",
        model_name="TGTM",
        table_name=name,
        attributes=list(cols),
        knowledge_modules=[_IKM_TRUNC],
        **kw,
    )


def _tx(name: str, ctype: str, *cols: AttributeIR, **kw: Any) -> ComponentIR:
    return ComponentIR(
        comp_id=name, name=name, comp_type=ctype, role="TRANSFORM", attributes=list(cols), **kw
    )


def _c(a: str, b: str, to_cp: str = "INPUT1") -> ConnectionIR:
    return ConnectionIR(from_comp=a, from_cp="OUTPUT1", to_comp=b, to_cp=to_cp)


def _mapping(
    components: list[ComponentIR],
    connections: list[ConnectionIR],
    *,
    source_technologies: list[str] | None = None,
) -> MappingIR:
    return MappingIR(
        source_file="issue36.xml",
        source_sha256="a" * 64,
        folder_name="FLD",
        mapping_name="MAP_T",
        source_technologies=source_technologies if source_technologies is not None else ["oracle"],
        components=components,
        connections=connections,
    )


def _convert(
    m: MappingIR,
    *,
    dialect: str = "duckdb",
    overrides: OverridesConfig | None = None,
) -> ConversionResult:
    ov = overrides or OverridesConfig()
    prop = build_hierarchy_proposal(m, target_dialect=dialect, overrides=ov)
    return DeterministicOdiEngine().convert(m, prop, ProjectConfig(target_dialect=dialect, overrides=ov))


def _codes(res: ConversionResult) -> set[str]:
    return {d.code for d in res.diagnostics}


def _all_sql(res: ConversionResult) -> str:
    return "\n".join(f.content for f in res.files if f.file_kind == "sql_model")


def _sql(res: ConversionResult, stem: str) -> str:
    return next(f.content for f in res.files if Path(f.relative_path).stem == stem)


def _compile(sql: str) -> str:
    sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.S)
    sql = re.sub(r"\{\{\s*ref\('([^']+)'\)\s*\}\}", r"\1", sql)
    sql = re.sub(r"\{\{\s*source\([\"']([^\"']+)[\"'],\s*[\"']([^\"']+)[\"']\)\s*\}\}", r"\1__\2", sql)
    sql = re.sub(r"\{\{\s*var\('([^']+)'\)\s*\}\}", r"'\1'", sql)
    assert "{{" not in sql and "{%" not in sql, sql
    return sql


def _run(
    res: ConversionResult,
    data: dict[str, tuple[str, list[tuple[Any, ...]]]],
    model: str,
) -> list[tuple[Any, ...]]:
    con = duckdb.connect()
    try:
        for table, (ddl, rows) in data.items():
            con.execute(f"create table srcm__{table.lower()} ({ddl})")
            if rows:
                ph = ", ".join("?" for _ in rows[0])
                con.executemany(f"insert into srcm__{table.lower()} values ({ph})", rows)
        sql_files = {Path(f.relative_path).stem: f for f in res.files if f.file_kind == "sql_model"}
        order = sorted(
            sql_files,
            key=lambda n: (0 if n.startswith("stg_") else 1 if n.startswith("int_") else 2),
        )
        for name in order:
            con.execute(f"create view {name} as {_compile(sql_files[name].content)}")
        return sorted(con.execute(f"select * from {model}").fetchall(), key=repr)
    finally:
        con.close()


def _validate_emitted(
    tmp_path: Path,
    m: MappingIR,
    *,
    dialect: str,
    overrides: OverridesConfig | None = None,
    explain: bool = True,
) -> None:
    ov = overrides or OverridesConfig()
    cfg = ProjectConfig(target_dialect=dialect, overrides=ov)
    prop = build_hierarchy_proposal(m, target_dialect=dialect, overrides=ov)
    res = DeterministicOdiEngine().convert(m, prop, cfg)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    dbt_dir = tmp_path / f"dbt_{dialect}"
    extra: list[GeneratedFile] = build_dbt_project_scaffold_files(prop)
    for schema, sdata in (res.shared.get("sources") or {}).items():
        extra.append(
            GeneratedFile(
                relative_path=Path(f"models/staging/{schema}/_sources.yml"),
                content=render_template("sources.yml.j2", **sdata),
                file_kind="schema_yml",
            )
        )
    for folder_slug, models_meta in (res.shared.get("models") or {}).items():
        extra.append(
            GeneratedFile(
                relative_path=Path(f"models/marts/{folder_slug}/_models.yml"),
                content=render_template("models.yml.j2", models=models_meta),
                file_kind="schema_yml",
            )
        )
    emit_files(dbt_dir, [*extra, *res.files], force=True, source_artifact=m.artifact_id)
    install_vendored_packages(dbt_dir)
    rep = validate_dbt_project_static(
        dbt_dir, target_dialect=dialect, mappings=[m], schema_freeze=explain, explain=explain
    )
    assert rep.passed, [d.message for d in rep.diagnostics]


def _agg_mapping(
    *,
    properties: dict[str, str] | None = None,
    property_expressions: dict[str, dict[str, Any]] | None = None,
) -> MappingIR:
    return _mapping(
        [
            _src("TXN", _a("DEPT"), _a("NOTE"), _a("AMT", "NUMBER", 10)),
            _tx(
                "AGG",
                "AGGREGATE",
                _a("DEPT", expression="TXN.DEPT"),
                _a("TOTAL", "NUMBER", 12, expression="SUM(TXN.AMT)"),
                properties=properties or {},
                property_expressions=property_expressions or {},
            ),
            _tgt(
                "T",
                _a("DEPT", expression="AGG.DEPT"),
                _a("TOTAL", "NUMBER", 12, expression="AGG.TOTAL"),
            ),
        ],
        [_c("TXN", "AGG"), _c("AGG", "T")],
    )


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
@pytest.mark.parametrize(
    "prop_name,prop_val",
    [
        ("MANUAL GROUP BY CLAUSE", "TXN.DEPT, TXN.NOTE"),
        ("MANUAL GROUP BY CLAUSE", "ROLLUP(TXN.DEPT, TXN.NOTE)"),
        ("manual group by clause", "TXN.DEPT"),
        ("MANUAL_GROUP_BY_CLAUSE", "TXN.DEPT, TXN.NOTE"),
        ("GROUP BY", "TXN.DEPT, TXN.NOTE"),
        ("GROUP_BY", "TXN.DEPT"),
        ("USE_MANUAL_GROUP_BY", "true"),
    ],
)
def test_manual_group_by_property_blocks_instead_of_falling_back_to_auto(
    dialect: str, prop_name: str, prop_val: str
) -> None:
    res = _convert(_agg_mapping(properties={prop_name: prop_val}), dialect=dialect)
    assert res.status == "PARTIAL"
    assert "ODI-GEN-007" in _codes(res)
    assert any("manual group-by" in d.message for d in res.diagnostics)
    assert TODO_MARKER in _all_sql(res)
    sql_no_comments = re.sub(r"/\*.*?\*/", "", _all_sql(res), flags=re.S)
    assert "blocked_agg as (" in sql_no_comments
    assert "group by" not in sql_no_comments.lower()


def test_manual_group_by_in_property_expressions_only_also_blocks() -> None:
    m = _agg_mapping(
        property_expressions={
            "MANUAL GROUP BY CLAUSE": {
                "text": None,
                "parsed": "@{R0}, @{R1}",
                "refs": {"R0": "TXN.DEPT", "R1": "TXN.NOTE"},
            }
        }
    )
    res = _convert(m)
    assert res.status == "PARTIAL"
    assert "ODI-GEN-007" in _codes(res)
    assert TODO_MARKER in _all_sql(res)


@pytest.mark.parametrize(
    "props",
    [
        {"MANUAL GROUP BY CLAUSE": ""},
        {"MANUAL GROUP BY CLAUSE": "   "},
        {"USE_MANUAL_GROUP_BY": "false"},
        {"IS_MANUAL_GROUP_BY": "0"},
    ],
)
def test_empty_or_disabled_manual_group_by_keeps_auto_grouping(props: dict[str, str]) -> None:
    res = _convert(_agg_mapping(properties=props))
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    data = {"TXN": ("DEPT varchar, NOTE varchar, AMT integer", [("a", "x", 1), ("a", "y", 2), ("b", "z", 5)])}
    assert [(d, int(t)) for d, t in _run(res, data, "t")] == [("a", 3), ("b", 5)]


def test_real_adwc_fixture_manual_group_by_clause_empty_vs_populated(
    odi_fixtures_dir: Path, tmp_path: Path
) -> None:
    src_xml = odi_fixtures_dir / "odi_adwc_sample.xml"

    doc_orig = load_odi_xml(src_xml)
    maps_orig, _, _, _, _ = normalize_document(doc_orig, enforce_package_guard=False)
    m_orig = next(m for m in maps_orig if m.mapping_name == "MAP Load SALES FACT ANALYSIS")
    res_orig = _convert(m_orig, dialect="oracle")
    assert not any("manual group-by" in d.message for d in res_orig.diagnostics)

    raw_xml = src_xml.read_text(encoding="utf-8")
    target_block = (
        '<Field name="IOwnerMapProp" type="com.sunopsis.sql.DbInt"><![CDATA[302]]></Field>'
    )
    assert target_block in raw_xml
    idx = raw_xml.index(target_block)
    txt_null = '<Field name="Txt" type="java.lang.String">null</Field>'
    txt_pos = raw_xml.index(txt_null, idx)
    patched = (
        raw_xml[:txt_pos]
        + '<Field name="Txt" type="java.lang.String"><![CDATA[PRODUCT_DIM.PRODUCT_FAMILY, CUST_DIM.CUST_REGION]]></Field>'
        + raw_xml[txt_pos + len(txt_null) :]
    )
    patched_xml = tmp_path / "adwc_manual_gb.xml"
    patched_xml.write_text(patched, encoding="utf-8")

    doc_mod = load_odi_xml(patched_xml)
    maps_mod, _, _, _, _ = normalize_document(doc_mod, enforce_package_guard=False)
    m_mod = next(m for m in maps_mod if m.mapping_name == "MAP Load SALES FACT ANALYSIS")
    agg = next(c for c in m_mod.components if c.name == "AGGREGATE")
    assert agg.properties.get("MANUAL GROUP BY CLAUSE") == "PRODUCT_DIM.PRODUCT_FAMILY, CUST_DIM.CUST_REGION"

    res_mod = _convert(m_mod, dialect="duckdb")
    assert res_mod.status == "PARTIAL"
    assert any(
        d.code == "ODI-GEN-007" and d.component_name == "AGGREGATE" and "MANUAL GROUP BY CLAUSE" in d.message
        for d in res_mod.diagnostics
    )
    assert TODO_MARKER in _all_sql(res_mod)


def test_real_bdc_offload_fixture_manual_group_by_clause_blocks_when_set(
    odi_fixtures_dir: Path, tmp_path: Path
) -> None:
    src_xml = odi_fixtures_dir / "odi_etl_offload_bdc.xml"
    raw_xml = src_xml.read_text(encoding="utf-8")

    prop_marker = '<Field name="Name" type="java.lang.String"><![CDATA[MANUAL GROUP BY CLAUSE]]></Field>'
    assert prop_marker in raw_xml
    p_pos = raw_xml.index(prop_marker)
    txt_empty = '<Field name="Txt" type="java.lang.String"><![CDATA[]]></Field>'
    txt_pos = raw_xml.index(txt_empty, p_pos)
    patched = (
        raw_xml[:txt_pos]
        + '<Field name="Txt" type="java.lang.String"><![CDATA[CUS_HIVE.REGION]]></Field>'
        + raw_xml[txt_pos + len(txt_empty) :]
    )
    patched_xml = tmp_path / "bdc_manual_gb.xml"
    patched_xml.write_text(patched, encoding="utf-8")

    doc = load_odi_xml(patched_xml)
    maps, _, _, _, _ = normalize_document(doc, enforce_package_guard=False)
    m = next(x for x in maps if x.mapping_name == "MAP Spark & HiveQL ETL Offload")
    agg = next(c for c in m.components if c.name == "AGGREGATE")
    assert agg.properties.get("MANUAL GROUP BY CLAUSE") == "CUS_HIVE.REGION"

    res = _convert(m, dialect="duckdb")
    assert res.status == "PARTIAL"
    assert any(
        d.code == "ODI-GEN-007" and d.component_name == "AGGREGATE" and "MANUAL GROUP BY CLAUSE" in d.message
        for d in res.diagnostics
    )


def _set_chain_mapping(
    branch_names: list[str],
    cp_ops: list[tuple[str, str]],
    *,
    source_technologies: list[str] | None = None,
    op_prop_name: str = "SET_OPERATOR",
) -> MappingIR:
    sources = [_src(name, _a("K", "NUMBER", 5)) for name in branch_names]
    input_exprs = {f"INPUT{i + 1}": {"expression": f"{name}.K"} for i, name in enumerate(branch_names)}
    cp_props = {cp: {op_prop_name: op} for cp, op in cp_ops}
    set_comp = _tx(
        "SETC",
        "SET",
        AttributeIR(attr_id="s_k", name="K", datatype="NUMBER", length=5, input_expressions=input_exprs),
        cp_properties=cp_props,
    )
    tgt = _tgt("T", _a("K", "NUMBER", 5, expression="SETC.K"))
    conns = [_c(name, "SETC", f"INPUT{i + 1}") for i, name in enumerate(branch_names)]
    conns.append(_c("SETC", "T"))
    return _mapping([*sources, set_comp, tgt], conns, source_technologies=source_technologies)


def test_set_oracle_union_then_intersect_evaluates_left_to_right(tmp_path: Path) -> None:
    m = _set_chain_mapping(["A", "B", "C"], [("INPUT2", "UNION"), ("INPUT3", "INTERSECT")])
    res = _convert(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    data = {
        "A": ("K integer", [(1,)]),
        "B": ("K integer", [(2,)]),
        "C": ("K integer", [(2,)]),
    }
    assert [int(r[0]) for r in _run(res, data, "t")] == [2]

    for dialect in ("duckdb", "oracle", "postgres"):
        d_res = _convert(m, dialect=dialect)
        assert d_res.status == "CONVERTED", [d.message for d in d_res.diagnostics]
        sqlglot.parse_one(_compile(_sql(d_res, "int_fld__map_t")), read=dialect)
    _validate_emitted(tmp_path, m, dialect="duckdb")
    _validate_emitted(tmp_path, m, dialect="oracle")


def test_set_oracle_minus_then_intersect_evaluates_left_to_right() -> None:
    m = _set_chain_mapping(
        ["A", "B", "C"],
        [("INPUT2", "MINUS"), ("INPUT3", "INTERSECT")],
        op_prop_name="SET OPERATION TYPE",
    )
    res = _convert(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    data = {
        "A": ("K integer", [(1,), (2,)]),
        "B": ("K integer", [(2,)]),
        "C": ("K integer", [(2,)]),
    }
    assert _run(res, data, "t") == []


def test_set_oracle_four_way_mixed_chain_left_to_right() -> None:
    m = _set_chain_mapping(
        ["A", "B", "C", "D"],
        [("INPUT2", "UNION"), ("INPUT3", "INTERSECT"), ("INPUT4", "MINUS")],
    )
    res = _convert(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    data = {
        "A": ("K integer", [(1,)]),
        "B": ("K integer", [(2,), (3,)]),
        "C": ("K integer", [(2,), (3,)]),
        "D": ("K integer", [(3,)]),
    }
    assert [int(r[0]) for r in _run(res, data, "t")] == [2]


def test_set_oracle_union_then_union_all_preserves_left_dedup() -> None:
    m = _set_chain_mapping(["A", "B", "C"], [("INPUT2", "UNION"), ("INPUT3", "UNION ALL")])
    res = _convert(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    data = {
        "A": ("K integer", [(1,), (1,)]),
        "B": ("K integer", [(1,), (2,)]),
        "C": ("K integer", [(2,), (2,)]),
    }
    assert [int(r[0]) for r in _run(res, data, "t")] == [1, 2, 2, 2]


def test_set_postgres_source_keeps_ansi_intersect_precedence_even_on_oracle_target() -> None:
    m = _set_chain_mapping(
        ["A", "B", "C"],
        [("INPUT2", "UNION"), ("INPUT3", "INTERSECT")],
        source_technologies=["postgres"],
    )
    res_duck = _convert(m, dialect="duckdb")
    assert res_duck.status == "CONVERTED", [d.message for d in res_duck.diagnostics]
    data = {
        "A": ("K integer", [(1,)]),
        "B": ("K integer", [(2,)]),
        "C": ("K integer", [(2,)]),
    }
    assert [int(r[0]) for r in _run(res_duck, data, "t")] == [1, 2]

    res_ora = _convert(m, dialect="oracle")
    assert res_ora.status == "CONVERTED"
    ora_sql = _sql(res_ora, "int_fld__map_t")
    assert "union\n    (\n" in ora_sql


def _lookup_mapping(
    props: dict[str, str],
    *,
    cp_properties: dict[str, dict[str, str]] | None = None,
    conns: list[ConnectionIR] | None = None,
) -> MappingIR:
    return _mapping(
        [
            _src("ORD", _a("ORD_ID", "NUMBER", 10), _a("CUST_ID", "NUMBER", 10)),
            _src(
                "CUST",
                _a("CUST_ID", "NUMBER", 10),
                _a("CNAME"),
                _a("GRP", "NUMBER", 5),
                _a("VER", "NUMBER", 5),
            ),
            _tx("LKP", "LOOKUP", properties=props, cp_properties=cp_properties or {}),
            _tgt(
                "T",
                _a("ORD_ID", "NUMBER", 10, expression="ORD.ORD_ID"),
                _a("CNAME", expression="CUST.CNAME"),
            ),
        ],
        conns
        or [_c("ORD", "LKP", "DRIVER_INPUT"), _c("CUST", "LKP", "LOOKUP_INPUT"), _c("LKP", "T")],
    )


_LKP_MULTI_DATA = {
    "ORD": ("ORD_ID integer, CUST_ID integer", [(1, 7), (2, 8), (3, 9)]),
    "CUST": (
        "CUST_ID integer, CNAME varchar, GRP integer, VER integer",
        [
            (7, "v1", 1, 1),
            (7, "v2", 1, 2),
            (7, "v3", 2, 3),
            (9, "only", 1, 1),
        ],
    ),
}


@pytest.mark.parametrize("policy", ["FIRST", "SELECT_FIRST", "FIRST_SINGLE_ROW"])
def test_lookup_first_keeps_first_row_in_order(policy: str) -> None:
    ov = OverridesConfig(lookup_tiebreakers={"LKP": "CUST.VER ASC"})
    m = _lookup_mapping({"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": policy})
    res = _convert(m, overrides=ov)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert _run(res, _LKP_MULTI_DATA, "t") == [(1, "v1"), (2, None), (3, "only")]


@pytest.mark.parametrize("policy", ["LAST", "SELECT_LAST", "LAST_SINGLE_ROW", "LAST_ROW"])
def test_lookup_last_reverses_tiebreaker_order(policy: str) -> None:
    ov = OverridesConfig(lookup_tiebreakers={"LKP": "CUST.VER ASC"})
    m = _lookup_mapping({"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": policy})
    res = _convert(m, overrides=ov)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert _run(res, _LKP_MULTI_DATA, "t") == [(1, "v3"), (2, None), (3, "only")]


@pytest.mark.parametrize(
    ("tiebreak", "expected_cname"),
    [
        ("CUST.VER ASC", "vnull"),
        ("CUST.VER ASC NULLS FIRST", "v2"),
        ("CUST.VER DESC", "v1"),
        ("CUST.VER DESC NULLS LAST", "vnull"),
    ],
)
def test_lookup_last_reverses_null_ordering_exactly_like_oracle(
    tiebreak: str, expected_cname: str
) -> None:
    data = {
        "ORD": ("ORD_ID integer, CUST_ID integer", [(1, 7), (2, 8)]),
        "CUST": (
            "CUST_ID integer, CNAME varchar, GRP integer, VER integer",
            [(7, "v1", 1, 1), (7, "v2", 1, 2), (7, "vnull", 1, None)],
        ),
    }
    ov = OverridesConfig(lookup_tiebreakers={"LKP": tiebreak})
    m = _lookup_mapping({"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": "LAST"})
    res = _convert(m, overrides=ov)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert _run(res, data, "t") == [(1, expected_cname), (2, None)]


def test_lookup_last_reverses_multi_column_tiebreaker() -> None:
    data = {
        "ORD": ("ORD_ID integer, CUST_ID integer", [(1, 7)]),
        "CUST": (
            "CUST_ID integer, CNAME varchar, GRP integer, VER integer",
            [(7, "v1", 1, 1), (7, "v2", 1, 2), (7, "v3", 2, 3), (7, "v4", 2, 1)],
        ),
    }
    ov = OverridesConfig(lookup_tiebreakers={"LKP": "CUST.GRP ASC, CUST.VER DESC"})
    m = _lookup_mapping(
        {"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": "LAST_SINGLE_ROW"}
    )
    res = _convert(m, overrides=ov)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert _run(res, data, "t") == [(1, "v4")]


@pytest.mark.parametrize(
    ("policy", "idx_prop", "n_val", "expected"),
    [
        ("NTH", "NTH_ROW_NUMBER", "1", [(1, "v1"), (2, None), (3, "only")]),
        ("NTH", "NTH_ROW_NUMBER", "2", [(1, "v2"), (2, None), (3, None)]),
        ("SELECT_NTH", "NTH_ROW", "3", [(1, "v3"), (2, None), (3, None)]),
        ("NTH_SINGLE_ROW", "MATCH_ROW_NUMBER", "2", [(1, "v2"), (2, None), (3, None)]),
        ("NTH_ROW", "NTH ROW NUMBER", "2", [(1, "v2"), (2, None), (3, None)]),
        ("NTH", "NTH_ROW_NUMBER", "4", [(1, None), (2, None), (3, None)]),
    ],
)
def test_lookup_nth_selects_nth_match_and_preserves_left_join_unmatched_rows(
    policy: str,
    idx_prop: str,
    n_val: str,
    expected: list[tuple[Any, ...]],
) -> None:
    ov = OverridesConfig(lookup_tiebreakers={"LKP": "CUST.VER ASC"})
    m = _lookup_mapping(
        {
            "LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID",
            "MULTIPLE_MATCH_ROWS": policy,
            idx_prop: n_val,
        }
    )
    res = _convert(m, overrides=ov)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert _run(res, _LKP_MULTI_DATA, "t") == expected


def test_lookup_nth_with_no_row_inner_join_drops_unmatched_and_short_groups(tmp_path: Path) -> None:
    ov = OverridesConfig(lookup_tiebreakers={"LKP": "CUST.VER ASC"})
    m = _lookup_mapping(
        {
            "LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID",
            "MULTIPLE_MATCH_ROWS": "NTH_SINGLE_ROW",
            "NTH_ROW_NUMBER": "2",
            "NO_MATCH_ROWS": "NO_ROW",
        }
    )
    res = _convert(m, overrides=ov)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert _run(res, _LKP_MULTI_DATA, "t") == [(1, "v2")]

    _validate_emitted(tmp_path, m, dialect="duckdb", overrides=ov, explain=True)
    _validate_emitted(tmp_path, m, dialect="oracle", overrides=ov, explain=False)

    m_left = _lookup_mapping(
        {
            "LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID",
            "MULTIPLE_MATCH_ROWS": "NTH_SINGLE_ROW",
            "NTH_ROW_NUMBER": "2",
        }
    )
    _validate_emitted(tmp_path / "left", m_left, dialect="duckdb", overrides=ov, explain=True)
    _validate_emitted(tmp_path / "left", m_left, dialect="oracle", overrides=ov, explain=False)


@pytest.mark.parametrize(
    "props",
    [
        {"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": "NTH"},
        {"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": "NTH", "NTH_ROW_NUMBER": ""},
        {"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": "NTH", "NTH_ROW_NUMBER": "0"},
        {"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": "NTH", "NTH_ROW_NUMBER": "-1"},
        {"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": "NTH", "NTH_ROW_NUMBER": "abc"},
        {"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": "NTH", "NTH_ROW_NUMBER": "1.5"},
        {
            "LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID",
            "MULTIPLE_MATCH_ROWS": "NTH",
            "NTH_ROW_NUMBER": "2",
            "NTH_ROW": "3",
        },
        {"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": "MEDIAN"},
        {"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": "FIRST_LAST"},
    ],
)
def test_lookup_invalid_nth_index_or_unknown_policy_blocks_fail_closed(props: dict[str, str]) -> None:
    ov = OverridesConfig(lookup_tiebreakers={"LKP": "CUST.VER ASC"})
    res = _convert(_lookup_mapping(props), overrides=ov)
    assert res.status == "PARTIAL"
    assert "ODI-GEN-007" in _codes(res)
    assert TODO_MARKER in _all_sql(res)


@pytest.mark.parametrize("policy", ["LAST", "NTH"])
def test_lookup_last_and_nth_without_tiebreaker_block_with_gen004_and_gen007(policy: str) -> None:
    props = {"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": policy}
    if policy == "NTH":
        props["NTH_ROW_NUMBER"] = "2"
    res = _convert(_lookup_mapping(props))
    assert res.status == "PARTIAL"
    assert {"ODI-GEN-004", "ODI-GEN-007"} <= _codes(res)
    assert TODO_MARKER in _all_sql(res)


def test_lookup_honors_join_input_role_when_inputs_reversed() -> None:
    ov = OverridesConfig(lookup_tiebreakers={"LKP": "CUST.VER ASC"})
    m = _lookup_mapping(
        {"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": "LAST"},
        cp_properties={"INPUT1": {"JOIN_INPUT_ROLE": "RIGHT"}},
        conns=[_c("CUST", "LKP", "INPUT1"), _c("ORD", "LKP", "INPUT2"), _c("LKP", "T")],
    )
    res = _convert(m, overrides=ov)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert _run(res, _LKP_MULTI_DATA, "t") == [(1, "v3"), (2, None), (3, "only")]


_EMP_DATA = {
    "EMP": ("EMP_ID integer, DEPT_ID integer, NAME varchar", [(1, 10, "ann"), (2, 20, "bob"), (3, None, None)]),
    "DEPT": ("DEPT_ID integer, DNAME varchar", [(10, "sales"), (30, "hr")]),
}


def _join_role_mapping(
    *,
    join_props: dict[str, str],
    cp_properties: dict[str, dict[str, str]],
    conns: list[ConnectionIR],
) -> MappingIR:
    return _mapping(
        [
            _src("EMP", _a("EMP_ID", "NUMBER", 10), _a("DEPT_ID", "NUMBER", 10), _a("NAME")),
            _src("DEPT", _a("DEPT_ID", "NUMBER", 10), _a("DNAME")),
            _tx("JN", "JOIN", properties=join_props, cp_properties=cp_properties),
            _tgt(
                "T_EMP",
                _a("EMP_ID", "NUMBER", 10, expression="EMP.EMP_ID"),
                _a("DNAME", expression="DEPT.DNAME"),
                _a("LABEL", expression="EMP.NAME || '-' || DEPT.DNAME"),
            ),
        ],
        [*conns, _c("JN", "T_EMP")],
    )


@pytest.mark.parametrize(
    "cp_props",
    [
        {"INPUT1": {"JOIN_INPUT_ROLE": "RIGHT"}},
        {"INPUT1": {"JOIN_INPUT_ROLE": "RIGHT"}, "INPUT2": {"JOIN_INPUT_ROLE": "LEFT"}},
        {"INPUT2": {"JOIN_INPUT_ROLE": "LEFT"}},
    ],
)
def test_join_left_outer_honors_join_input_role_when_input1_is_right(
    cp_props: dict[str, dict[str, str]],
) -> None:
    m = _join_role_mapping(
        join_props={"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID", "JOIN_TYPE": "LEFT_OUTER"},
        cp_properties=cp_props,
        conns=[_c("DEPT", "JN", "INPUT1"), _c("EMP", "JN", "INPUT2")],
    )
    res = _convert(m)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    sql = _sql(res, "int_fld__map_t")
    assert "from src_emp\n    left join src_dept" in sql
    assert _run(res, _EMP_DATA, "t_emp") == [(1, "sales", "ann-sales"), (2, None, "bob-"), (3, None, "-")]


def test_join_right_outer_honors_join_input_role_when_input1_is_right() -> None:
    m = _join_role_mapping(
        join_props={"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID", "JOIN_TYPE": "RIGHT_OUTER"},
        cp_properties={"INPUT1": {"JOIN_INPUT_ROLE": "RIGHT"}},
        conns=[_c("DEPT", "JN", "INPUT1"), _c("EMP", "JN", "INPUT2")],
    )
    res = _convert(m)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    sql = _sql(res, "int_fld__map_t")
    assert "from src_emp\n    right join src_dept" in sql
    assert _run(res, _EMP_DATA, "t_emp") == [(1, "sales", "ann-sales"), (None, "hr", "-hr")]


def test_join_oracle_plus_mark_respects_join_input_role() -> None:
    m = _join_role_mapping(
        join_props={"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+)", "JOIN_TYPE": "LEFT_OUTER"},
        cp_properties={"INPUT1": {"JOIN_INPUT_ROLE": "RIGHT"}},
        conns=[_c("DEPT", "JN", "INPUT1"), _c("EMP", "JN", "INPUT2")],
    )
    res = _convert(m)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert _run(res, _EMP_DATA, "t_emp") == [(1, "sales", "ann-sales"), (2, None, "bob-"), (3, None, "-")]


@pytest.mark.parametrize(
    "bad_cp_props",
    [
        {"INPUT1": {"JOIN_INPUT_ROLE": "RIGHT"}, "INPUT2": {"JOIN_INPUT_ROLE": "RIGHT"}},
        {"INPUT1": {"JOIN_INPUT_ROLE": "LEFT"}, "INPUT2": {"JOIN_INPUT_ROLE": "LEFT"}},
        {"INPUT2": {"JOIN_INPUT_ROLE": "OUTER"}},
    ],
)
def test_join_conflicting_or_unknown_input_role_blocks_fail_closed(
    bad_cp_props: dict[str, dict[str, str]],
) -> None:
    m = _join_role_mapping(
        join_props={"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID", "JOIN_TYPE": "LEFT_OUTER"},
        cp_properties=bad_cp_props,
        conns=[_c("EMP", "JN", "INPUT1"), _c("DEPT", "JN", "INPUT2")],
    )
    res = _convert(m)
    assert res.status == "PARTIAL"
    assert "ODI-GEN-007" in _codes(res)
    assert TODO_MARKER in _all_sql(res)


def test_three_input_inner_join_accepts_multiple_right_roles_and_blocks_conflicts() -> None:
    base_comps = [
        _src("A", _a("K", "NUMBER", 5)),
        _src("B", _a("K", "NUMBER", 5)),
        _src("C", _a("K", "NUMBER", 5)),
        _tgt("T", _a("K", "NUMBER", 5, expression="A.K")),
    ]
    conns = [_c("A", "JN", "INPUT1"), _c("B", "JN", "INPUT2"), _c("C", "JN", "INPUT3"), _c("JN", "T")]
    cond = {"JOIN_CONDITION": "A.K = B.K AND B.K = C.K"}

    m_ok = _mapping(
        [
            *base_comps,
            _tx(
                "JN",
                "JOIN",
                properties=cond,
                cp_properties={"INPUT2": {"JOIN_INPUT_ROLE": "RIGHT"}, "INPUT3": {"JOIN_INPUT_ROLE": "RIGHT"}},
            ),
        ],
        conns,
    )
    res_ok = _convert(m_ok)
    assert res_ok.status == "CONVERTED", [d.message for d in res_ok.diagnostics]
    data = {"A": ("K integer", [(1,), (2,)]), "B": ("K integer", [(2,)]), "C": ("K integer", [(2,)])}
    assert [int(r[0]) for r in _run(res_ok, data, "t")] == [2]

    m_bad = _mapping(
        [
            *base_comps,
            _tx(
                "JN",
                "JOIN",
                properties=cond,
                cp_properties={
                    "INPUT1": {"JOIN_INPUT_ROLE": "RIGHT"},
                    "INPUT2": {"JOIN_INPUT_ROLE": "RIGHT"},
                    "INPUT3": {"JOIN_INPUT_ROLE": "RIGHT"},
                },
            ),
        ],
        conns,
    )
    res_bad = _convert(m_bad)
    assert res_bad.status == "PARTIAL"
    assert "ODI-GEN-007" in _codes(res_bad)


def test_real_single_mapping_join_fixture_respects_swapped_join_input_role(
    odi_fixtures_dir: Path, tmp_path: Path
) -> None:
    src_xml = odi_fixtures_dir / "odi_single_mapping_join.xml"

    doc_orig = load_odi_xml(src_xml)
    maps_orig, _, _, _, _ = normalize_document(doc_orig, enforce_package_guard=False)
    m_orig = maps_orig[0]
    jn_orig = next(c for c in m_orig.components if c.comp_type == "JOIN")
    assert jn_orig.cp_properties == {"INPUT2": {"JOIN_INPUT_ROLE": "RIGHT"}}
    res_orig = _convert(m_orig, dialect="oracle")
    sql_orig = _sql(res_orig, "int_copy_of_first_folder__new_mapping")
    assert "from src_ogg_deployment_history\n    inner join src_ogg_metadata" in sql_orig

    raw_xml = src_xml.read_text(encoding="utf-8")
    old_prop = (
        '<Field name="IMapCp" type="com.sunopsis.sql.DbInt"><![CDATA[330]]></Field>\n'
        '\t<Field name="IMapProp" type="com.sunopsis.sql.DbInt"><![CDATA[391]]></Field>'
    )
    assert old_prop in raw_xml
    new_prop = old_prop.replace("<![CDATA[330]]>", "<![CDATA[329]]>")
    patched = raw_xml.replace(old_prop, new_prop, 1)
    patched_xml = tmp_path / "join_swapped_role.xml"
    patched_xml.write_text(patched, encoding="utf-8")

    doc_mod = load_odi_xml(patched_xml)
    maps_mod, _, _, _, _ = normalize_document(doc_mod, enforce_package_guard=False)
    m_mod = maps_mod[0]
    jn_mod = next(c for c in m_mod.components if c.comp_type == "JOIN")
    assert jn_mod.cp_properties == {"INPUT1": {"JOIN_INPUT_ROLE": "RIGHT"}}
    jn_mod.properties["JOIN_TYPE"] = "LEFT_OUTER"
    assert "JOIN_SOURCE_ORDER" in jn_mod.properties
    blocked = _convert(m_mod.model_copy(deep=True), dialect="oracle")
    assert blocked.status == "PARTIAL"
    assert any("JOIN_SOURCE_ORDER" in d.message for d in blocked.diagnostics)
    jn_mod.properties.pop("JOIN_SOURCE_ORDER")
    jn_mod.property_expressions.pop("JOIN_SOURCE_ORDER", None)

    res_mod = _convert(m_mod, dialect="oracle")
    sql_mod = _sql(res_mod, "int_copy_of_first_folder__new_mapping")
    assert "from src_ogg_metadata\n    left join src_ogg_deployment_history" in sql_mod
