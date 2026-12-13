from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from signing_helpers import cli_approve

from odi2dbt.cli import main
from odi2dbt.convert.dbt_emitter import render_template
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult
from odi2dbt.ingest.normalizer import normalize_document
from odi2dbt.ingest.xml_loader import load_odi_xml
from odi2dbt.models.config import OverridesConfig, ProjectConfig
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    KnowledgeModuleIR,
    MappingIR,
)
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal
from odi2dbt.validate.dbt_validator import find_dbt_executable, subprocess_env
from odi2dbt.validate.static_validator import validate_dbt_project_static

_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Insert",
    options={"TRUNCATE_TARGET_TABLE": "true", "FLOW_CONTROL": "false"},
)
_CKM_STATIC = KnowledgeModuleIR(
    km_type="CKM",
    name="CKM Oracle",
    options={"STATIC_CONTROL": "true", "FLOW_CONTROL": "false"},
)


def _attr(
    name: str,
    datatype: str | None = "NUMBER",
    length: int | None = 10,
    **kw: Any,
) -> AttributeIR:
    return AttributeIR(attr_id=f"id_{name}", name=name, datatype=datatype, length=length, **kw)


def _convert(
    m: MappingIR,
    *,
    dialect: str = "duckdb",
    schema_freeze: bool = True,
    overrides: OverridesConfig | None = None,
) -> ConversionResult:
    cfg = ProjectConfig(
        target_dialect=dialect,
        schema_freeze=schema_freeze,
        overrides=overrides or OverridesConfig(),
    )
    prop = build_hierarchy_proposal(m, target_dialect=dialect, schema_freeze=schema_freeze, overrides=cfg.overrides)
    return DeterministicOdiEngine().convert(m, prop, cfg)


def _render_models_yml(res: ConversionResult, folder: str = "dw") -> dict[str, Any]:
    return yaml.safe_load(render_template("models.yml.j2", models=res.shared["models"][folder]))


def _render_sources_yml(res: ConversionResult, schema: str = "raw") -> dict[str, Any]:
    return yaml.safe_load(render_template("sources.yml.j2", **res.shared["sources"][schema]))


def _col_map(entry: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {c["name"]: c for c in entry.get("columns") or []}


def _xml_obj(cls: str, fields: dict[str, str]) -> str:
    parts = [f'<Object class="com.sunopsis.dwg.dbobj.{cls}">']
    for name, val in fields.items():
        parts.append(f'<Field name="{name}" type="java.lang.String"><![CDATA[{val}]]></Field>')
    parts.append("</Object>")
    return "".join(parts)


def _build_legacy_constraints_xml() -> str:
    objs: list[str] = [
        _xml_obj("SnpProject", {"IProject": "1", "ProjectCode": "PRJ", "ProjectName": "PRJ"}),
        _xml_obj("SnpFolder", {"IFolder": "10", "IProject": "1", "FolderName": "SALES"}),
        _xml_obj("SnpModel", {"IMod": "100", "CodMod": "RAW_SRC", "TechIntName": "ORACLE"}),
        _xml_obj("SnpModel", {"IMod": "200", "CodMod": "DW_TGT", "TechIntName": "ORACLE"}),
        _xml_obj("SnpTable", {"ITable": "1", "IMod": "100", "TableName": "CUSTOMERS", "ResName": "CUSTOMERS"}),
        _xml_obj("SnpTable", {"ITable": "2", "IMod": "100", "TableName": "ORDERS", "ResName": "ORDERS"}),
        _xml_obj("SnpTable", {"ITable": "3", "IMod": "200", "TableName": "DIM_CUSTOMER", "ResName": "DIM_CUSTOMER"}),
        _xml_obj("SnpTable", {"ITable": "4", "IMod": "200", "TableName": "FCT_ORDERS", "ResName": "FCT_ORDERS"}),
        _xml_obj("SnpCol", {"ICol": "101", "ITable": "1", "ColName": "CUST_ID", "SourceDt": "NUMBER", "Longc": "10", "ColMandatory": "1", "Pos": "1"}),
        _xml_obj("SnpCol", {"ICol": "102", "ITable": "1", "ColName": "TENANT_ID", "SourceDt": "NUMBER", "Longc": "10", "ColMandatory": "1", "Pos": "2"}),
        _xml_obj("SnpCol", {"ICol": "103", "ITable": "1", "ColName": "EMAIL", "SourceDt": "VARCHAR2", "Longc": "100", "ColMandatory": "0", "Pos": "3"}),
        _xml_obj("SnpCol", {"ICol": "104", "ITable": "1", "ColName": "CREDIT_LIMIT", "SourceDt": "NUMBER", "Longc": "12", "Scalec": "2", "ColMandatory": "0", "Pos": "4"}),
        _xml_obj("SnpCol", {"ICol": "201", "ITable": "2", "ColName": "ORD_ID", "SourceDt": "NUMBER", "Longc": "10", "ColMandatory": "1", "Pos": "1"}),
        _xml_obj("SnpCol", {"ICol": "202", "ITable": "2", "ColName": "TENANT_ID", "SourceDt": "NUMBER", "Longc": "10", "ColMandatory": "1", "Pos": "2"}),
        _xml_obj("SnpCol", {"ICol": "203", "ITable": "2", "ColName": "CUST_ID", "SourceDt": "NUMBER", "Longc": "10", "ColMandatory": "1", "Pos": "3"}),
        _xml_obj("SnpCol", {"ICol": "204", "ITable": "2", "ColName": "ORD_CODE", "SourceDt": "VARCHAR2", "Longc": "30", "ColMandatory": "1", "Pos": "4"}),
        _xml_obj("SnpCol", {"ICol": "205", "ITable": "2", "ColName": "AMOUNT", "SourceDt": "NUMBER", "Longc": "12", "Scalec": "2", "ColMandatory": "1", "Pos": "5"}),
        _xml_obj("SnpCol", {"ICol": "206", "ITable": "2", "ColName": "DISCOUNT", "SourceDt": "NUMBER", "Longc": "12", "Scalec": "2", "ColMandatory": "0", "Pos": "6"}),
        _xml_obj("SnpCol", {"ICol": "207", "ITable": "2", "ColName": "STATUS", "SourceDt": "VARCHAR2", "Longc": "20", "ColMandatory": "1", "Pos": "7"}),
        _xml_obj("SnpCol", {"ICol": "301", "ITable": "3", "ColName": "CUST_ID", "SourceDt": "NUMBER", "Longc": "10", "ColMandatory": "1", "Pos": "1"}),
        _xml_obj("SnpCol", {"ICol": "302", "ITable": "3", "ColName": "TENANT_ID", "SourceDt": "NUMBER", "Longc": "10", "ColMandatory": "1", "Pos": "2"}),
        _xml_obj("SnpCol", {"ICol": "303", "ITable": "3", "ColName": "EMAIL", "SourceDt": "VARCHAR2", "Longc": "100", "ColMandatory": "0", "Pos": "3"}),
        _xml_obj("SnpCol", {"ICol": "304", "ITable": "3", "ColName": "CREDIT_LIMIT", "SourceDt": "NUMBER", "Longc": "12", "Scalec": "2", "ColMandatory": "0", "Pos": "4"}),
        _xml_obj("SnpCol", {"ICol": "401", "ITable": "4", "ColName": "ORD_ID", "SourceDt": "NUMBER", "Longc": "10", "ColMandatory": "1", "Pos": "1"}),
        _xml_obj("SnpCol", {"ICol": "402", "ITable": "4", "ColName": "TENANT_ID", "SourceDt": "NUMBER", "Longc": "10", "ColMandatory": "1", "Pos": "2"}),
        _xml_obj("SnpCol", {"ICol": "403", "ITable": "4", "ColName": "CUST_ID", "SourceDt": "NUMBER", "Longc": "10", "ColMandatory": "1", "Pos": "3"}),
        _xml_obj("SnpCol", {"ICol": "404", "ITable": "4", "ColName": "ORD_CODE", "SourceDt": "VARCHAR2", "Longc": "30", "ColMandatory": "1", "Pos": "4"}),
        _xml_obj("SnpCol", {"ICol": "405", "ITable": "4", "ColName": "AMOUNT", "SourceDt": "NUMBER", "Longc": "12", "Scalec": "2", "ColMandatory": "1", "Pos": "5"}),
        _xml_obj("SnpCol", {"ICol": "406", "ITable": "4", "ColName": "DISCOUNT", "SourceDt": "NUMBER", "Longc": "12", "Scalec": "2", "ColMandatory": "0", "Pos": "6"}),
        _xml_obj("SnpCol", {"ICol": "407", "ITable": "4", "ColName": "STATUS", "SourceDt": "VARCHAR2", "Longc": "20", "ColMandatory": "1", "Pos": "7"}),
        _xml_obj("SnpKey", {"IKey": "1", "ITable": "1", "ConsType": "PK", "KeyName": "PK_SRC_CUST", "IndActive": "1", "CheckFlow": "1", "CheckStat": "1"}),
        _xml_obj("SnpKeyCol", {"IKey": "1", "ICol": "101", "Pos": "1"}),
        _xml_obj("SnpKey", {"IKey": "2", "ITable": "1", "ConsType": "AK", "KeyName": "AK_SRC_CUST_EMAIL", "IndActive": "0", "IndDb": "0", "CheckFlow": "1", "CheckStat": "1"}),
        _xml_obj("SnpKeyCol", {"IKey": "2", "ICol": "103", "Pos": "1"}),
        _xml_obj("SnpKey", {"IKey": "3", "ITable": "1", "ConsType": "AK", "KeyName": "AK_DISABLED", "IndActive": "0", "IndDb": "0", "CheckFlow": "0", "CheckStat": "0"}),
        _xml_obj("SnpKeyCol", {"IKey": "3", "ICol": "104", "Pos": "1"}),
        _xml_obj("SnpKey", {"IKey": "4", "ITable": "2", "ConsType": "PK", "KeyName": "PK_SRC_ORD", "IndActive": "1"}),
        _xml_obj("SnpKeyCol", {"IKey": "4", "ICol": "201", "Pos": "1"}),
        _xml_obj("SnpKey", {"IKey": "5", "ITable": "2", "ConsType": "AK", "KeyName": "AK_SRC_ORD_TENANT_CODE", "IndActive": "1"}),
        _xml_obj("SnpKeyCol", {"IKey": "5", "ICol": "202", "Pos": "1"}),
        _xml_obj("SnpKeyCol", {"IKey": "5", "ICol": "204", "Pos": "2"}),
        _xml_obj("SnpKey", {"IKey": "6", "ITable": "3", "ConsType": "PK", "KeyName": "PK_DIM_CUST", "IndActive": "1"}),
        _xml_obj("SnpKeyCol", {"IKey": "6", "ICol": "301", "Pos": "1"}),
        _xml_obj("SnpKey", {"IKey": "7", "ITable": "3", "ConsType": "AK", "KeyName": "AK_DIM_CUST_EMAIL", "CheckFlow": "1", "CheckStat": "1", "IndActive": "0", "IndDb": "0"}),
        _xml_obj("SnpKeyCol", {"IKey": "7", "ICol": "303", "Pos": "1"}),
        _xml_obj("SnpKey", {"IKey": "8", "ITable": "4", "ConsType": "PK", "KeyName": "PK_FCT_ORD", "IndActive": "1"}),
        _xml_obj("SnpKeyCol", {"IKey": "8", "ICol": "401", "Pos": "1"}),
        _xml_obj("SnpKey", {"IKey": "9", "ITable": "4", "ConsType": "AK", "KeyName": "AK_FCT_ORD_TENANT_CODE", "IndActive": "1"}),
        _xml_obj("SnpKeyCol", {"IKey": "9", "ICol": "402", "Pos": "1"}),
        _xml_obj("SnpKeyCol", {"IKey": "9", "ICol": "404", "Pos": "2"}),
        _xml_obj("SnpJoin", {"IJoin": "1", "ITableFk": "2", "ITablePk": "1", "FkName": "FK_SRC_ORD_CUST", "IndActive": "1", "CheckStat": "1"}),
        _xml_obj("SnpJoinCol", {"IJoin": "1", "IColFk": "203", "IColPk": "101", "PkColName": "CUST_ID", "Pos": "1"}),
        _xml_obj("SnpJoin", {"IJoin": "2", "ITableFk": "4", "ITablePk": "3", "FkName": "FK_FCT_ORD_CUST", "IndActive": "1", "CheckFlow": "1"}),
        _xml_obj("SnpJoinCol", {"IJoin": "2", "IColFk": "403", "IColPk": "301", "PkColName": "CUST_ID", "Pos": "1"}),
        _xml_obj("SnpJoin", {"IJoin": "3", "ITableFk": "4", "ITablePk": "3", "FkName": "FK_FCT_ORD_TENANT_CUST", "IndActive": "1"}),
        _xml_obj("SnpJoinCol", {"IJoin": "3", "IColFk": "402", "IColPk": "302", "PkColName": "TENANT_ID", "Pos": "1"}),
        _xml_obj("SnpJoinCol", {"IJoin": "3", "IColFk": "403", "IColPk": "301", "PkColName": "CUST_ID", "Pos": "2"}),
        _xml_obj("SnpJoin", {"IJoin": "4", "ITableFk": "4", "ITablePk": "3", "FkName": "FK_DISABLED", "IndActive": "0", "IndDb": "0", "CheckFlow": "0", "CheckStat": "0"}),
        _xml_obj("SnpJoinCol", {"IJoin": "4", "IColFk": "401", "IColPk": "301", "PkColName": "CUST_ID", "Pos": "1"}),
        _xml_obj("SnpTxtHeader", {"ITxt": "9001", "Txt": "CUSTOMERS.CREDIT_LIMIT >= 0"}),
        _xml_obj("SnpCond", {"ICond": "1", "ITable": "1", "CondName": "CK_SRC_CREDIT_NONNEG", "CondType": "C", "ITxtCondSql": "9001", "CheckStat": "1"}),
        _xml_obj("SnpTxtHeader", {"ITxt": "9002", "Txt": "CREDIT_LIMIT < 1000000"}),
        _xml_obj("SnpCond", {"ICond": "2", "ITable": "1", "CondName": "FIL_SMALL_ACCTS", "CondType": "F", "ITxtCondSql": "9002", "IndActive": "1"}),
        _xml_obj("SnpTxtHeader", {"ITxt": "9003", "Txt": "FCT_ORDERS.AMOUNT > 0"}),
        _xml_obj("SnpCond", {"ICond": "3", "ITable": "4", "CondName": "CK_FCT_AMOUNT_POS", "CondType": "C", "ITxtCondSql": "9003", "CheckFlow": "1", "CheckStat": "1"}),
        _xml_obj("SnpTxt", {"ITxt": "9004", "TxtOrd": "1", "Txt": "NVL(DISCOUNT, 0) >= 0 "}),
        _xml_obj("SnpTxt", {"ITxt": "9004", "TxtOrd": "2", "Txt": "AND NVL(DISCOUNT, 0) <= AMOUNT"}),
        _xml_obj("SnpCond", {"ICond": "4", "ITable": "4", "CondName": "CK_FCT_DISCOUNT_BOUNDS", "CondType": "C", "ITxtCondSql": "9004", "CheckFlow": "1"}),
        _xml_obj("SnpTxtHeader", {"ITxt": "9005", "Txt": "AMOUNT = 999999"}),
        _xml_obj("SnpCond", {"ICond": "5", "ITable": "4", "CondName": "CK_DISABLED", "CondType": "C", "ITxtCondSql": "9005", "CheckFlow": "0", "CheckStat": "0", "IndActive": "0", "IndDb": "0"}),
        _xml_obj("SnpTrt", {"ITrt": "501", "TrtName": "IKM Oracle Insert", "TrtType": "KI", "KmTechno": "ORACLE"}),
        _xml_obj("SnpUserExit", {"ITrt": "501", "UeName": "TRUNCATE_TARGET_TABLE", "ShortValue": "1", "UeType": "C"}),
        _xml_obj("SnpUserExit", {"ITrt": "501", "UeName": "FLOW_CONTROL", "ShortValue": "0", "UeType": "C"}),
        _xml_obj("SnpTrt", {"ITrt": "502", "TrtName": "CKM Oracle", "TrtType": "KC", "KmTechno": "ORACLE"}),
        _xml_obj("SnpUserExit", {"ITrt": "502", "UeName": "STATIC_CONTROL", "ShortValue": "1", "UeType": "C"}),
        _xml_obj("SnpUserExit", {"ITrt": "502", "UeName": "FLOW_CONTROL", "ShortValue": "0", "UeType": "C"}),
        _xml_obj("SnpMapping", {"IMapping": "50", "IFolder": "10", "IProject": "1", "Name": "MAP_LOAD_SALES", "IsReusable": "N"}),
        _xml_obj("SnpDeploySpec", {"IDeploySpec": "60", "IOwnerMapping": "50", "Name": "Physical"}),
        _xml_obj("SnpMapRef", {"IMapRef": "701", "IOwnerMapping": "50", "IRefId": "1", "QualifiedName": "RAW_SRC.CUSTOMERS"}),
        _xml_obj("SnpMapRef", {"IMapRef": "702", "IOwnerMapping": "50", "IRefId": "2", "QualifiedName": "RAW_SRC.ORDERS"}),
        _xml_obj("SnpMapRef", {"IMapRef": "703", "IOwnerMapping": "50", "IRefId": "3", "QualifiedName": "DW_TGT.DIM_CUSTOMER"}),
        _xml_obj("SnpMapRef", {"IMapRef": "704", "IOwnerMapping": "50", "IRefId": "4", "QualifiedName": "DW_TGT.FCT_ORDERS"}),
        _xml_obj("SnpMapRef", {"IMapRef": "705", "IOwnerMapping": "50", "IRefId": "501", "QualifiedName": "IKM Oracle Insert"}),
        _xml_obj("SnpMapRef", {"IMapRef": "706", "IOwnerMapping": "50", "IRefId": "502", "QualifiedName": "CKM Oracle"}),
        _xml_obj("SnpMapComp", {"IMapComp": "801", "IOwnerMapping": "50", "Name": "SRC_CUST", "TypeName": "DATASTORE", "IMapRef": "701", "SortPos": "1"}),
        _xml_obj("SnpMapComp", {"IMapComp": "802", "IOwnerMapping": "50", "Name": "SRC_ORD", "TypeName": "DATASTORE", "IMapRef": "702", "SortPos": "2"}),
        _xml_obj("SnpMapComp", {"IMapComp": "803", "IOwnerMapping": "50", "Name": "DIM_CUSTOMER", "TypeName": "DATASTORE", "IMapRef": "703", "SortPos": "3"}),
        _xml_obj("SnpMapComp", {"IMapComp": "804", "IOwnerMapping": "50", "Name": "FCT_ORDERS", "TypeName": "DATASTORE", "IMapRef": "704", "SortPos": "4"}),
        _xml_obj("SnpMapCp", {"IMapCp": "901", "IOwnerMapComp": "801", "Name": "OUT", "Direction": "O", "CpOrder": "1"}),
        _xml_obj("SnpMapCp", {"IMapCp": "902", "IOwnerMapComp": "802", "Name": "OUT", "Direction": "O", "CpOrder": "1"}),
        _xml_obj("SnpMapCp", {"IMapCp": "903", "IOwnerMapComp": "803", "Name": "IN", "Direction": "I", "CpOrder": "1"}),
        _xml_obj("SnpMapCp", {"IMapCp": "904", "IOwnerMapComp": "804", "Name": "IN", "Direction": "I", "CpOrder": "1"}),
        _xml_obj("SnpMapConn", {"IMapConn": "951", "IOwnerMapping": "50", "IStartMapCp": "901", "IEndMapCp": "903"}),
        _xml_obj("SnpMapConn", {"IMapConn": "952", "IOwnerMapping": "50", "IStartMapCp": "902", "IEndMapCp": "904"}),
        _xml_obj("SnpPhyNode", {"IPhyNode": "961", "IOwnerDs": "60", "IMapComp": "803", "Name": "DIM_CUSTOMER", "ITgtCompKm": "705", "ICheckKm": "706"}),
        _xml_obj("SnpPhyNode", {"IPhyNode": "962", "IOwnerDs": "60", "IMapComp": "804", "Name": "FCT_ORDERS", "ITgtCompKm": "705", "ICheckKm": "706"}),
    ]

    dim_cols = [("CUST_ID", 1), ("TENANT_ID", 2), ("EMAIL", 3), ("CREDIT_LIMIT", 4)]
    for col, pos in dim_cols:
        s_aid = f"110{pos}"
        t_aid = f"130{pos}"
        objs.append(_xml_obj("SnpMapAttr", {"IMapAttr": s_aid, "IOwnerMapCp": "901", "Name": col, "SortPos": str(pos)}))
        objs.append(_xml_obj("SnpMapAttr", {"IMapAttr": t_aid, "IOwnerMapCp": "903", "Name": col, "SortPos": str(pos)}))
        objs.append(_xml_obj("SnpMapExpr", {"IMapExpr": f"230{pos}", "IOwnerMapAttr": t_aid, "Txt": f"SRC_CUST.{col}"}))

    fct_cols = [
        ("ORD_ID", 1),
        ("TENANT_ID", 2),
        ("CUST_ID", 3),
        ("ORD_CODE", 4),
        ("AMOUNT", 5),
        ("DISCOUNT", 6),
        ("STATUS", 7),
    ]
    for col, pos in fct_cols:
        s_aid = f"120{pos}"
        t_aid = f"140{pos}"
        objs.append(_xml_obj("SnpMapAttr", {"IMapAttr": s_aid, "IOwnerMapCp": "902", "Name": col, "SortPos": str(pos)}))
        objs.append(_xml_obj("SnpMapAttr", {"IMapAttr": t_aid, "IOwnerMapCp": "904", "Name": col, "SortPos": str(pos)}))
        objs.append(_xml_obj("SnpMapExpr", {"IMapExpr": f"240{pos}", "IOwnerMapAttr": t_aid, "Txt": f"SRC_ORD.{col}"}))

    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<SunopsisExport><Admin RepositoryVersion="05.02.02.07"/>'
        + "".join(objs)
        + "</SunopsisExport>"
    )


def test_normalizer_parses_real_adwc_ak_and_join_fk_fixtures(odi_fixtures_dir: Path) -> None:
    adwc_doc = load_odi_xml(odi_fixtures_dir / "odi_adwc_sample.xml")
    adwc_maps, _, _, _, _ = normalize_document(adwc_doc, enforce_package_guard=False)
    sales_agg = next(m for m in adwc_maps if m.mapping_name == "MAP Load SALES FACT ANALYSIS")
    res = _convert(sales_agg, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    sources_doc = _render_sources_yml(res, "adwc_odi")
    by_tbl = {t["name"]: t for t in sources_doc["sources"][0]["tables"]}
    cust_cols = _col_map(by_tbl["cust_dim"])
    assert cust_cols["CUST_DIM_ID"]["data_tests"] == ["unique", "not_null"]
    assert cust_cols["SRC_CUST_ID"]["data_tests"] == ["unique", "not_null"]
    prod_cols = _col_map(by_tbl["product_dim"])
    assert prod_cols["SRC_PRODUCT_CODE"]["data_tests"] == ["unique", "not_null"]

    join_doc = load_odi_xml(odi_fixtures_dir / "odi_single_mapping_join.xml")
    join_maps, _, _, _, accepted = normalize_document(join_doc)
    assert accepted is True
    hist = next(c for c in join_maps[0].source_components if c.name == "OGG_DEPLOYMENT_HISTORY")
    fks = [con for con in hist.constraints if con.get("type") == "FK"]
    fk_names = {con["name"] for con in fks}
    assert {"FK_OGG_DPL_HIST1", "FK_OGG_DPL_HIST2"} <= fk_names
    fk1 = next(con for con in fks if con["name"] == "FK_OGG_DPL_HIST1")
    assert fk1["columns"] == ["I_OWNER_DEPLOYMENT_PROFILE"]
    assert fk1["ref_table"] == "OGG_DEPLOYMENT_PROFILE"
    assert fk1["ref_columns"] == ["I_DEPLOYMENT_PROFILE"]

    res_j = _convert(join_maps[0], dialect="oracle")
    src_j = _render_sources_yml(res_j, "testmodel")
    hist_tbl = next(t for t in src_j["sources"][0]["tables"] if t["name"] == "ogg_deployment_history")
    hist_cols = _col_map(hist_tbl)
    assert hist_cols["I_DEPLOYMENT_HISTORY"]["data_tests"] == ["unique", "not_null"]
    assert not any(
        isinstance(t, dict) and "relationships" in t
        for c in hist_tbl["columns"]
        for t in (c.get("data_tests") or [])
    )


def test_normalizer_parses_xml_uk_fk_and_snpcond_constraints(tmp_path: Path) -> None:
    xml_file = tmp_path / "legacy_constraints.xml"
    xml_file.write_text(_build_legacy_constraints_xml(), encoding="utf-8")
    doc = load_odi_xml(xml_file)
    maps, _, _, diags, accepted = normalize_document(doc)
    assert accepted is True
    assert not [d for d in diags if d.severity.value == "ERROR"], diags
    m = maps[0]

    src_cust = next(c for c in m.source_components if c.name == "SRC_CUST")
    assert [a.name for a in src_cust.attributes if a.is_uk] == ["EMAIL"]
    assert any(
        con["type"] == "CHECK" and con["name"] == "CK_SRC_CREDIT_NONNEG"
        for con in src_cust.constraints
    )
    assert not any(con["name"] == "FIL_SMALL_ACCTS" for con in src_cust.constraints)

    fct_ord = next(c for c in m.target_components if c.name == "FCT_ORDERS")
    assert {con["name"] for con in fct_ord.constraints if con["type"] == "FK"} == {
        "FK_FCT_ORD_CUST",
        "FK_FCT_ORD_TENANT_CUST",
    }
    assert {con["name"] for con in fct_ord.constraints if con["type"] == "CHECK"} == {
        "CK_FCT_AMOUNT_POS",
        "CK_FCT_DISCOUNT_BOUNDS",
    }
    chunked = next(con for con in fct_ord.constraints if con["name"] == "CK_FCT_DISCOUNT_BOUNDS")
    assert chunked["expression"] == "NVL(DISCOUNT, 0) >= 0 AND NVL(DISCOUNT, 0) <= AMOUNT"


def test_target_is_uk_single_and_multiple_unique_keys_emit_unique_without_spurious_not_null() -> None:
    m = MappingIR(
        source_file="uk.xml",
        source_sha256="a" * 64,
        folder_name="DW",
        mapping_name="MAP_CUST_UK",
        components=[
            ComponentIR(
                comp_id="1",
                name="SRC_CUST",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="CUSTOMERS",
                attributes=[
                    _attr("CUST_ID", "NUMBER", 10, is_pk=True, nullable=False),
                    _attr("EMAIL", "VARCHAR2", 100, is_uk=True, nullable=True),
                    _attr("TAX_ID", "VARCHAR2", 30, is_uk=True, nullable=False),
                ],
            ),
            ComponentIR(
                comp_id="2",
                name="DIM_CUST",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="DIM_CUST",
                attributes=[
                    _attr("CUST_ID", "NUMBER", 10, is_pk=True, is_uk=True, nullable=False, expression="SRC_CUST.CUST_ID"),
                    _attr("EMAIL", "VARCHAR2", 100, is_uk=True, nullable=True, expression="SRC_CUST.EMAIL"),
                    _attr("TAX_ID", "VARCHAR2", 30, is_uk=True, nullable=False, expression="SRC_CUST.TAX_ID"),
                ],
                knowledge_modules=[_IKM_TRUNC],
            ),
        ],
        connections=[ConnectionIR(from_comp="SRC_CUST", from_cp="O", to_comp="DIM_CUST", to_cp="I")],
    )
    res = _convert(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    models_doc = _render_models_yml(res, "dw")
    mdl = models_doc["models"][0]
    assert mdl["config"]["contract"]["enforced"] is True
    cols = _col_map(mdl)
    assert cols["CUST_ID"]["data_tests"] == ["unique", "not_null"]
    assert cols["EMAIL"]["data_tests"] == ["unique"]
    assert cols["TAX_ID"]["data_tests"] == ["unique", "not_null"]


def test_target_composite_pk_and_composite_uk_emit_unique_combination_and_deduplicate() -> None:
    m = MappingIR(
        source_file="comp_uk.xml",
        source_sha256="b" * 64,
        folder_name="DW",
        mapping_name="MAP_COMP_UK",
        components=[
            ComponentIR(
                comp_id="1",
                name="SRC",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="SRC",
                attributes=[
                    _attr("TENANT_ID", "NUMBER", 10),
                    _attr("ORD_ID", "NUMBER", 10),
                    _attr("ORDER", "VARCHAR2", 20),
                ],
            ),
            ComponentIR(
                comp_id="2",
                name="FCT_ORD",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="FCT_ORD",
                attributes=[
                    _attr("TENANT_ID", "NUMBER", 10, is_pk=True, is_uk=True, nullable=False, expression="SRC.TENANT_ID"),
                    _attr("ORD_ID", "NUMBER", 10, is_pk=True, is_uk=True, nullable=False, expression="SRC.ORD_ID"),
                    _attr("ORDER", "VARCHAR2", 20, is_uk=True, nullable=False, expression='SRC."ORDER"'),
                ],
                constraints=[
                    {"type": "PK", "name": "PK_ORD", "columns": ["TENANT_ID", "ORD_ID"]},
                    {"type": "AK", "name": "AK_DUP_PK", "columns": ["TENANT_ID", "ORD_ID"]},
                    {"type": "AK", "name": "AK_TENANT_ORDER", "columns": ["TENANT_ID", "ORDER"]},
                ],
                knowledge_modules=[_IKM_TRUNC],
            ),
        ],
        connections=[ConnectionIR(from_comp="SRC", from_cp="O", to_comp="FCT_ORD", to_cp="I")],
    )
    res = _convert(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    mdl = _render_models_yml(res, "dw")["models"][0]
    assert mdl["data_tests"] == [
        {"dbt_utils.unique_combination_of_columns": {"combination_of_columns": ["TENANT_ID", "ORD_ID"]}},
        {
            "dbt_utils.unique_combination_of_columns": {
                "combination_of_columns": ["TENANT_ID", "ORDER"],
                "quote_columns": True,
            }
        },
    ]
    cols = _col_map(mdl)
    assert cols["TENANT_ID"]["data_tests"] == ["not_null"]
    assert cols["ORD_ID"]["data_tests"] == ["not_null"]
    assert cols["ORDER"]["data_tests"] == ["not_null"]
    assert cols["ORDER"]["quote"] is True


def test_target_fk_resolves_ref_self_ref_source_fallback_and_skips_unresolvable() -> None:
    m = MappingIR(
        source_file="fk.xml",
        source_sha256="c" * 64,
        folder_name="DW",
        mapping_name="MAP_FK",
        components=[
            ComponentIR(
                comp_id="1",
                name="SRC_COUNTRY",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="REF_COUNTRY",
                attributes=[_attr("COUNTRY_CODE", "VARCHAR2", 2, is_pk=True, nullable=False)],
            ),
            ComponentIR(
                comp_id="2",
                name="SRC_CUST",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="CUSTOMERS",
                attributes=[
                    _attr("CUST_ID", "NUMBER", 10, is_pk=True, nullable=False),
                    _attr("PARENT_ID", "NUMBER", 10),
                    _attr("COUNTRY_CODE", "VARCHAR2", 2),
                ],
            ),
            ComponentIR(
                comp_id="3",
                name="JN",
                comp_type="JOIN",
                role="TRANSFORM",
                properties={"JOIN_CONDITION": "SRC_CUST.COUNTRY_CODE = SRC_COUNTRY.COUNTRY_CODE"},
            ),
            ComponentIR(
                comp_id="4",
                name="DIM_CUSTOMER",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="DIM_CUSTOMER",
                attributes=[
                    _attr("CUST_ID", "NUMBER", 10, is_pk=True, nullable=False, expression="SRC_CUST.CUST_ID"),
                    _attr("PARENT_ID", "NUMBER", 10, expression="SRC_CUST.PARENT_ID"),
                    _attr("COUNTRY_CODE", "VARCHAR2", 2, expression="SRC_COUNTRY.COUNTRY_CODE"),
                ],
                constraints=[
                    {"type": "FK", "name": "FK_SELF", "columns": ["PARENT_ID"], "ref_table": "DIM_CUSTOMER", "ref_columns": ["CUST_ID"]},
                    {"type": "FK", "name": "FK_COUNTRY", "columns": ["COUNTRY_CODE"], "ref_table": "REF_COUNTRY", "ref_model": "RAW", "ref_columns": ["COUNTRY_CODE"]},
                    {"type": "FK", "name": "FK_EXT", "columns": ["CUST_ID"], "ref_table": "EXT_LEDGER", "ref_columns": ["ID"]},
                    {"type": "FK", "name": "FK_UNMAPPED", "columns": ["MISSING_COL"], "ref_table": "DIM_CUSTOMER", "ref_columns": ["CUST_ID"]},
                ],
                knowledge_modules=[_IKM_TRUNC],
            ),
        ],
        connections=[
            ConnectionIR(from_comp="SRC_CUST", from_cp="O", to_comp="JN", to_cp="INPUT1"),
            ConnectionIR(from_comp="SRC_COUNTRY", from_cp="O", to_comp="JN", to_cp="INPUT2"),
            ConnectionIR(from_comp="JN", from_cp="O", to_comp="DIM_CUSTOMER", to_cp="I"),
        ],
    )
    res = _convert(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    mdl = _render_models_yml(res, "dw")["models"][0]
    cols = _col_map(mdl)
    assert cols["PARENT_ID"]["data_tests"] == [
        {"relationships": {"to": "ref('dim_customer')", "field": "CUST_ID"}}
    ]
    assert cols["COUNTRY_CODE"]["data_tests"] == [
        {"relationships": {"to": "source('raw', 'ref_country')", "field": "COUNTRY_CODE"}}
    ]
    assert cols["CUST_ID"]["data_tests"] == ["unique", "not_null"]


def test_cross_mapping_fk_resolves_in_batch_and_incremental_convert(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    m_parent = MappingIR(
        source_file="parent.xml",
        source_sha256="1" * 64,
        folder_name="DW",
        mapping_name="MAP_DIM_CUST",
        components=[
            ComponentIR(
                comp_id="1",
                name="SRC_C",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="CUSTOMERS",
                attributes=[
                    _attr("CUST_ID", "NUMBER", 10, is_pk=True, nullable=False),
                    _attr("TENANT_ID", "NUMBER", 10, nullable=False),
                ],
            ),
            ComponentIR(
                comp_id="2",
                name="DIM_CUSTOMER",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="DIM_CUSTOMER",
                attributes=[
                    _attr("CUST_ID", "NUMBER", 10, is_pk=True, nullable=False, expression="SRC_C.CUST_ID"),
                    _attr("TENANT_ID", "NUMBER", 10, nullable=False, expression="SRC_C.TENANT_ID"),
                ],
                knowledge_modules=[_IKM_TRUNC],
            ),
        ],
        connections=[ConnectionIR(from_comp="SRC_C", from_cp="O", to_comp="DIM_CUSTOMER", to_cp="I")],
    )
    m_child = MappingIR(
        source_file="child.xml",
        source_sha256="2" * 64,
        folder_name="DW",
        mapping_name="MAP_FCT_ORD",
        components=[
            ComponentIR(
                comp_id="1",
                name="SRC_O",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="ORDERS",
                attributes=[
                    _attr("ORD_ID", "NUMBER", 10, is_pk=True, nullable=False),
                    _attr("CUST_ID", "NUMBER", 10, nullable=False),
                    _attr("TENANT_ID", "NUMBER", 10, nullable=False),
                ],
                constraints=[
                    {
                        "type": "FK",
                        "name": "FK_SRC_ORD_CUST",
                        "columns": ["CUST_ID"],
                        "ref_table": "CUSTOMERS",
                        "ref_model": "RAW",
                        "ref_columns": ["CUST_ID"],
                    }
                ],
            ),
            ComponentIR(
                comp_id="2",
                name="FCT_ORDERS",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="FCT_ORDERS",
                attributes=[
                    _attr("ORD_ID", "NUMBER", 10, is_pk=True, nullable=False, expression="SRC_O.ORD_ID"),
                    _attr("CUST_ID", "NUMBER", 10, nullable=False, expression="SRC_O.CUST_ID"),
                    _attr("TENANT_ID", "NUMBER", 10, nullable=False, expression="SRC_O.TENANT_ID"),
                ],
                constraints=[
                    {
                        "type": "FK",
                        "name": "FK_FCT_CUST",
                        "columns": ["CUST_ID"],
                        "ref_table": "DIM_CUSTOMER",
                        "ref_model": "DW",
                        "ref_columns": ["CUST_ID"],
                    },
                    {
                        "type": "FK",
                        "name": "FK_FCT_TENANT_CUST",
                        "columns": ["TENANT_ID", "CUST_ID"],
                        "ref_table": "DIM_CUSTOMER",
                        "ref_model": "DW",
                        "ref_columns": ["TENANT_ID", "CUST_ID"],
                    },
                ],
                knowledge_modules=[_IKM_TRUNC],
            ),
        ],
        connections=[ConnectionIR(from_comp="SRC_O", from_cp="O", to_comp="FCT_ORDERS", to_cp="I")],
    )

    ir_dir = tmp_path / "ir"
    (ir_dir / "mappings").mkdir(parents=True)
    (ir_dir / "packages").mkdir(parents=True)
    prop_dir = tmp_path / "proposals"
    prop_dir.mkdir()
    prop_paths: dict[str, Path] = {}
    from signing_helpers import sign_proposal

    for idx, m in enumerate((m_parent, m_child)):
        (ir_dir / "mappings" / f"m_{idx}.json").write_text(m.model_dump_json(indent=2), encoding="utf-8")
        prop = sign_proposal(build_hierarchy_proposal(m, target_dialect="duckdb"), mapping=m)
        pf = prop_dir / f"{m.mapping_name.lower()}.yml"
        pf.write_text(prop.to_yaml(), encoding="utf-8")
        prop_paths[m.mapping_name] = pf
    (ir_dir / "manifest.json").write_text(
        CorpusManifest(run_id="r", files_parsed=2, mappings=["m_0.json", "m_1.json"]).model_dump_json(),
        encoding="utf-8",
    )

    dbt_batch = tmp_path / "dbt_batch"
    rc = main([
        "convert", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir),
        "--dbt-dir", str(dbt_batch), "--target-dialect", "duckdb",
        "--packages-mode", "local", "--state-db", str(tmp_path / "batch.db"), "--format", "json",
    ])
    capsys.readouterr()
    assert rc == 0
    batch_models = yaml.safe_load((dbt_batch / "models/marts/dw/_dw__models.yml").read_text(encoding="utf-8"))
    fct = next(x for x in batch_models["models"] if x["name"] == "fct_orders")
    assert _col_map(fct)["CUST_ID"]["data_tests"] == [
        "not_null",
        {"relationships": {"to": "ref('dim_customer')", "field": "CUST_ID"}},
    ]
    batch_sources = yaml.safe_load((dbt_batch / "models/staging/raw/_raw__sources.yml").read_text(encoding="utf-8"))
    src_ord = next(t for t in batch_sources["sources"][0]["tables"] if t["name"] == "orders")
    assert _col_map(src_ord)["CUST_ID"]["data_tests"] == [
        "not_null",
        {"relationships": {"to": "source('raw', 'customers')", "field": "CUST_ID"}},
    ]
    comp_fk = dbt_batch / "tests/fk_fct_orders_fk_fct_tenant_cust.sql"
    assert comp_fk.is_file()
    comp_sql = comp_fk.read_text(encoding="utf-8")
    assert "{{ ref('fct_orders') }}" in comp_sql and "{{ ref('dim_customer') }}" in comp_sql

    dbt_inc = tmp_path / "dbt_inc"
    for name in ("MAP_DIM_CUST", "MAP_FCT_ORD"):
        rc_i = main([
            "convert", "--proposal", str(prop_paths[name]), "--ir-dir", str(ir_dir),
            "--dbt-dir", str(dbt_inc), "--target-dialect", "duckdb",
            "--packages-mode", "local", "--state-db", str(tmp_path / "inc.db"), "--format", "json",
        ])
        capsys.readouterr()
        assert rc_i == 0
    assert (dbt_inc / "models/marts/dw/_dw__models.yml").read_bytes() == (
        dbt_batch / "models/marts/dw/_dw__models.yml"
    ).read_bytes()
    assert (dbt_inc / "models/staging/raw/_raw__sources.yml").read_bytes() == (
        dbt_batch / "models/staging/raw/_raw__sources.yml"
    ).read_bytes()
    assert (dbt_inc / "tests/fk_fct_orders_fk_fct_tenant_cust.sql").read_bytes() == comp_fk.read_bytes()


@pytest.mark.parametrize(
    ("dialect", "expected_discount_expr"),
    [
        ("duckdb", "COALESCE(DISCOUNT, 0) >= 0 AND DISCOUNT <= AMOUNT"),
        ("oracle", "NVL(DISCOUNT, 0) >= 0 AND DISCOUNT <= AMOUNT"),
    ],
)
def test_ckm_check_constraints_translate_dialects_strip_qualifiers_and_preserve_contract(
    dialect: str, expected_discount_expr: str
) -> None:
    ckm_with_opt = KnowledgeModuleIR(
        km_type="CKM",
        name="CKM Oracle",
        options={
            "STATIC_CONTROL": "true",
            "FLOW_CONTROL": "false",
            "CHECK_CONDITION": "QTY >= 1",
        },
    )
    m = MappingIR(
        source_file="ckm.xml",
        source_sha256="d" * 64,
        project_name="PRJ",
        folder_name="DW",
        mapping_name="MAP_CKM",
        source_technologies=["ORACLE"],
        resolved_vars={"#PRJ.MIN_AMT": "0"},
        components=[
            ComponentIR(
                comp_id="1",
                name="SRC",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="ORDERS",
                attributes=[
                    _attr("ORD_ID", "NUMBER", 10, is_pk=True, nullable=False),
                    _attr("AMOUNT", "NUMBER", 12, scale=2),
                    _attr("DISCOUNT", "NUMBER", 12, scale=2),
                    _attr("QTY", "NUMBER", 10),
                    _attr("ORDER", "NUMBER", 10),
                ],
            ),
            ComponentIR(
                comp_id="2",
                name="FCT_ORDERS",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="FCT_ORDERS",
                attributes=[
                    _attr("ORD_ID", "NUMBER", 10, is_pk=True, nullable=False, expression="SRC.ORD_ID"),
                    _attr("AMOUNT", "NUMBER", 12, scale=2, expression="SRC.AMOUNT"),
                    _attr("DISCOUNT", "NUMBER", 12, scale=2, expression="SRC.DISCOUNT"),
                    _attr("QTY", "NUMBER", 10, expression="SRC.QTY"),
                    _attr("ORDER", "NUMBER", 10, expression='SRC."ORDER"'),
                ],
                constraints=[
                    {"type": "CHECK", "name": "CK_AMT", "expression": "FCT_ORDERS.AMOUNT > #PRJ.MIN_AMT"},
                    {"type": "CHECK", "name": "CK_DISC", "expression": "NVL(DISCOUNT, 0) >= 0 AND DISCOUNT <= AMOUNT"},
                    {"type": "CHECK", "name": "CK_RESERVED", "expression": '"ORDER" > 0'},
                ],
                knowledge_modules=[_IKM_TRUNC, ckm_with_opt],
            ),
        ],
        connections=[ConnectionIR(from_comp="SRC", from_cp="O", to_comp="FCT_ORDERS", to_cp="I")],
    )
    res = _convert(m, dialect=dialect, schema_freeze=False)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    mdl = _render_models_yml(res, "dw")["models"][0]
    assert mdl["config"]["contract"]["enforced"] is True
    exprs = [
        t["dbt_utils.expression_is_true"]["expression"]
        for t in mdl["data_tests"]
        if isinstance(t, dict) and "dbt_utils.expression_is_true" in t
    ]
    assert "AMOUNT > {{ var('prj_min_amt') }}" in exprs
    assert expected_discount_expr in exprs
    assert '"ORDER" > 0' in exprs
    assert "QTY >= 1" in exprs


def test_untranslatable_check_constraint_fails_closed() -> None:
    m = MappingIR(
        source_file="bad_ck.xml",
        source_sha256="e" * 64,
        folder_name="DW",
        mapping_name="MAP_BAD_CK",
        components=[
            ComponentIR(
                comp_id="1",
                name="SRC",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="ORDERS",
                attributes=[_attr("ID", "NUMBER", 10, is_pk=True)],
            ),
            ComponentIR(
                comp_id="2",
                name="TGT",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="TGT",
                attributes=[_attr("ID", "NUMBER", 10, is_pk=True, expression="SRC.ID")],
                constraints=[
                    {"type": "CHECK", "name": "CK_ODIREF", "expression": "<%=odiRef.getOption('X')%> = 1"},
                    {"type": "CHECK", "name": "CK_UNKNOWN", "expression": "MISSING_COL > 0"},
                ],
                knowledge_modules=[_IKM_TRUNC, _CKM_STATIC],
            ),
        ],
        connections=[ConnectionIR(from_comp="SRC", from_cp="O", to_comp="TGT", to_cp="I")],
    )
    res = _convert(m, dialect="duckdb")
    assert res.status == "PARTIAL"
    err_codes = {d.code for d in res.diagnostics if d.severity.value == "ERROR"}
    assert {"ODI-PRS-003", "ODI-GEN-007"} <= err_codes
    mdl = _render_models_yml(res, "dw")["models"][0]
    assert "data_tests" not in mdl


def test_shared_source_table_across_mappings_merges_cleanly_without_false_conflict(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    ord_src = ComponentIR(
        comp_id="1",
        name="SRC_ORD",
        comp_type="DATASTORE",
        role="SOURCE",
        model_name="RAW",
        table_name="ORDERS",
        attributes=[
            _attr("ORD_ID", "NUMBER", 10, is_pk=True, nullable=False),
            _attr("CUST_ID", "NUMBER", 10, nullable=False),
            _attr("AMOUNT", "NUMBER", 12, scale=2),
        ],
        constraints=[
            {"type": "FK", "name": "FK_ORD_CUST", "columns": ["CUST_ID"], "ref_table": "CUSTOMERS", "ref_model": "RAW", "ref_columns": ["CUST_ID"]},
            {"type": "CHECK", "name": "CK_AMT", "expression": "ORDERS.AMOUNT > 0"},
        ],
    )
    cust_src = ComponentIR(
        comp_id="2",
        name="SRC_CUST",
        comp_type="DATASTORE",
        role="SOURCE",
        model_name="RAW",
        table_name="CUSTOMERS",
        attributes=[
            _attr("CUST_ID", "NUMBER", 10, is_pk=True, nullable=False),
            _attr("EMAIL", "VARCHAR2", 100, is_uk=True, nullable=True),
        ],
    )
    m_a = MappingIR(
        source_file="a.xml",
        source_sha256="a" * 64,
        folder_name="DW",
        mapping_name="MAP_A",
        components=[
            ord_src,
            cust_src,
            ComponentIR(comp_id="3", name="JN", comp_type="JOIN", role="TRANSFORM", properties={"JOIN_CONDITION": "SRC_ORD.CUST_ID = SRC_CUST.CUST_ID"}),
            ComponentIR(
                comp_id="4",
                name="FCT_A",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="FCT_A",
                attributes=[
                    _attr("ORD_ID", "NUMBER", 10, is_pk=True, nullable=False, expression="SRC_ORD.ORD_ID"),
                    _attr("EMAIL", "VARCHAR2", 100, expression="SRC_CUST.EMAIL"),
                ],
                knowledge_modules=[_IKM_TRUNC],
            ),
        ],
        connections=[
            ConnectionIR(from_comp="SRC_ORD", from_cp="O", to_comp="JN", to_cp="INPUT1"),
            ConnectionIR(from_comp="SRC_CUST", from_cp="O", to_comp="JN", to_cp="INPUT2"),
            ConnectionIR(from_comp="JN", from_cp="O", to_comp="FCT_A", to_cp="I"),
        ],
    )
    m_b = MappingIR(
        source_file="b.xml",
        source_sha256="b" * 64,
        folder_name="DW",
        mapping_name="MAP_B",
        components=[
            ord_src,
            ComponentIR(
                comp_id="4",
                name="FCT_B",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="FCT_B",
                attributes=[_attr("ORD_ID", "NUMBER", 10, is_pk=True, nullable=False, expression="SRC_ORD.ORD_ID")],
                knowledge_modules=[_IKM_TRUNC],
            ),
        ],
        connections=[ConnectionIR(from_comp="SRC_ORD", from_cp="O", to_comp="FCT_B", to_cp="I")],
    )

    ir_dir = tmp_path / "ir"
    (ir_dir / "mappings").mkdir(parents=True)
    (ir_dir / "packages").mkdir(parents=True)
    prop_dir = tmp_path / "props"
    prop_dir.mkdir()
    from signing_helpers import sign_proposal

    for idx, m in enumerate((m_a, m_b)):
        (ir_dir / "mappings" / f"m_{idx}.json").write_text(m.model_dump_json(indent=2), encoding="utf-8")
        p = sign_proposal(build_hierarchy_proposal(m, target_dialect="duckdb"), mapping=m)
        (prop_dir / f"{m.mapping_name.lower()}.yml").write_text(p.to_yaml(), encoding="utf-8")
    (ir_dir / "manifest.json").write_text(
        CorpusManifest(run_id="r", files_parsed=2, mappings=["m_0.json", "m_1.json"]).model_dump_json(),
        encoding="utf-8",
    )

    dbt_dir = tmp_path / "dbt_out"
    rc = main([
        "convert", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir),
        "--dbt-dir", str(dbt_dir), "--target-dialect", "duckdb",
        "--packages-mode", "local", "--state-db", str(tmp_path / "s.db"), "--format", "json",
    ])
    payload = json.loads(capsys.readouterr().out)
    assert rc == 0, payload
    assert not any(d["code"] == "ODI-GEN-008" for d in payload.get("diagnostics", []))

    src_doc = yaml.safe_load((dbt_dir / "models/staging/raw/_raw__sources.yml").read_text(encoding="utf-8"))
    by_tbl = {t["name"]: t for t in src_doc["sources"][0]["tables"]}
    assert _col_map(by_tbl["customers"])["EMAIL"]["data_tests"] == ["unique"]
    assert by_tbl["orders"]["data_tests"] == [{"dbt_utils.expression_is_true": {"expression": "AMOUNT > 0"}}]
    assert _col_map(by_tbl["orders"])["CUST_ID"]["data_tests"] == [
        "not_null",
        {"relationships": {"to": "source('raw', 'customers')", "field": "CUST_ID"}},
    ]


def test_e2e_xml_cli_validate_dbt_compile_and_live_duckdb_dbt_build_catches_violations(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert find_dbt_executable() is not None, "dbt-core v1 executable required"

    xml_path = tmp_path / "sales_legacy.xml"
    xml_path.write_text(_build_legacy_constraints_xml(), encoding="utf-8")
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"

    assert main(["ingest", "--input", str(xml_path), "--out-ir", str(ir_dir), "--state-db", str(state_db), "--format", "json"]) == 0
    capsys.readouterr()
    assert main(["propose", "--ir-dir", str(ir_dir), "--out-proposal", str(prop_dir), "--target-dialect", "duckdb", "--state-db", str(state_db), "--format", "json"]) == 0
    capsys.readouterr()
    assert cli_approve(main,["approve", "--ir-dir", str(ir_dir), "--proposal", str(prop_dir), "--state-db", str(state_db), "--format", "json"], principal="reviewer") == 0
    capsys.readouterr()
    rc_conv = main([
        "convert", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir),
        "--dbt-dir", str(dbt_dir), "--target-dialect", "duckdb",
        "--packages-mode", "local", "--state-db", str(state_db), "--format", "json",
    ])
    conv_out = json.loads(capsys.readouterr().out)
    assert rc_conv == 0, conv_out

    models_doc = yaml.safe_load((dbt_dir / "models/marts/sales/_sales__models.yml").read_text(encoding="utf-8"))
    by_mod = {m["name"]: m for m in models_doc["models"]}
    assert _col_map(by_mod["dim_customer"])["CUST_ID"]["data_tests"] == ["unique", "not_null"]
    assert _col_map(by_mod["dim_customer"])["EMAIL"]["data_tests"] == ["unique"]
    assert _col_map(by_mod["fct_orders"])["CUST_ID"]["data_tests"] == [
        "not_null",
        {"relationships": {"to": "ref('dim_customer')", "field": "CUST_ID"}},
    ]
    assert by_mod["fct_orders"]["data_tests"] == [
        {"dbt_utils.unique_combination_of_columns": {"combination_of_columns": ["TENANT_ID", "ORD_CODE"]}},
        {"dbt_utils.expression_is_true": {"expression": "AMOUNT > 0"}},
        {"dbt_utils.expression_is_true": {"expression": "COALESCE(DISCOUNT, 0) >= 0 AND COALESCE(DISCOUNT, 0) <= AMOUNT"}},
    ]
    assert (dbt_dir / "tests/fk_fct_orders_fk_fct_ord_tenant_cust.sql").is_file()

    sources_doc = yaml.safe_load((dbt_dir / "models/staging/raw_src/_raw_src__sources.yml").read_text(encoding="utf-8"))
    by_src = {t["name"]: t for t in sources_doc["sources"][0]["tables"]}
    assert by_src["customers"]["data_tests"] == [{"dbt_utils.expression_is_true": {"expression": "CREDIT_LIMIT >= 0"}}]
    assert _col_map(by_src["customers"])["EMAIL"]["data_tests"] == ["unique"]
    assert by_src["orders"]["data_tests"] == [
        {"dbt_utils.unique_combination_of_columns": {"combination_of_columns": ["TENANT_ID", "ORD_CODE"]}}
    ]
    assert _col_map(by_src["orders"])["CUST_ID"]["data_tests"] == [
        "not_null",
        {"relationships": {"to": "source('raw_src', 'customers')", "field": "CUST_ID"}},
    ]

    rc_val = main([
        "validate", "--dbt-dir", str(dbt_dir), "--ir-dir", str(ir_dir),
        "--target-dialect", "duckdb", "--offline-stubs", "--dbt-compile",
        "--state-db", str(state_db), "--format", "json",
    ])
    val_out = json.loads(capsys.readouterr().out)
    assert rc_val == 0, val_out
    assert val_out["static_status"] == "PASS"
    assert val_out["schema_freeze_status"] == "PASS"
    assert val_out["dbt_parse_status"] == "PASS"
    assert val_out["dbt_compile_status"] == "PASS"

    srep = validate_dbt_project_static(dbt_dir, target_dialect="duckdb", schema_freeze=False)
    assert srep.passed, [d.message for d in srep.diagnostics]

    db_file = tmp_path / "live.duckdb"
    prof_dir = tmp_path / "profiles"
    prof_dir.mkdir()
    (prof_dir / "profiles.yml").write_text(
        yaml.safe_dump({
            "corporate_dwh": {
                "target": "dev",
                "outputs": {"dev": {"type": "duckdb", "path": str(db_file), "threads": 1}},
            }
        }),
        encoding="utf-8",
    )

    def _seed(cust_rows: list[tuple[Any, ...]], ord_rows: list[tuple[Any, ...]]) -> None:
        con = duckdb.connect(str(db_file))
        try:
            con.execute("CREATE SCHEMA IF NOT EXISTS raw_src")
            con.execute("DROP TABLE IF EXISTS raw_src.CUSTOMERS")
            con.execute("DROP TABLE IF EXISTS raw_src.ORDERS")
            con.execute(
                "CREATE TABLE raw_src.CUSTOMERS ("
                "CUST_ID DECIMAL(10,0), TENANT_ID DECIMAL(10,0), EMAIL VARCHAR, CREDIT_LIMIT DECIMAL(12,2))"
            )
            con.execute(
                "CREATE TABLE raw_src.ORDERS ("
                "ORD_ID DECIMAL(10,0), TENANT_ID DECIMAL(10,0), CUST_ID DECIMAL(10,0), "
                "ORD_CODE VARCHAR, AMOUNT DECIMAL(12,2), DISCOUNT DECIMAL(12,2), STATUS VARCHAR)"
            )
            con.executemany("INSERT INTO raw_src.CUSTOMERS VALUES (?, ?, ?, ?)", cust_rows)
            con.executemany("INSERT INTO raw_src.ORDERS VALUES (?, ?, ?, ?, ?, ?, ?)", ord_rows)
        finally:
            con.close()

    dbt_exe = find_dbt_executable()
    assert dbt_exe is not None

    def _run_dbt(*args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [dbt_exe, *args, "--project-dir", str(dbt_dir), "--profiles-dir", str(prof_dir)],
            capture_output=True,
            text=True,
            check=False,
            env=subprocess_env(),
        )

    def _failed_tests() -> set[str]:
        results = json.loads((dbt_dir / "target" / "run_results.json").read_text(encoding="utf-8"))
        return {
            r["unique_id"].split(".")[2]
            for r in results["results"]
            if r["unique_id"].startswith("test.") and r["status"] != "pass"
        }

    valid_custs = [
        (1, 10, "alice@example.com", 500.00),
        (2, 10, None, 0.00),
    ]
    valid_ords = [
        (100, 10, 1, "ORD-001", 120.00, 20.00, "OPEN"),
        (101, 10, 2, "ORD-002", 45.00, None, "CLOSED"),
    ]
    _seed(valid_custs, valid_ords)
    build_ok = _run_dbt("build")
    assert build_ok.returncode == 0, build_ok.stdout + "\n" + build_ok.stderr
    assert _failed_tests() == set()

    _seed(
        [(1, 10, "dup@example.com", 100.00), (2, 10, "dup@example.com", -5.00)],
        [(100, 99, 1, "ORD-001", 120.00, 10.00, "OPEN")],
    )
    assert _run_dbt("run").returncode == 0
    bad_set1 = _run_dbt("test")
    assert bad_set1.returncode != 0
    assert _failed_tests() == {
        "unique_dim_customer_EMAIL",
        "source_unique_raw_src_customers_EMAIL",
        "fk_fct_orders_fk_fct_ord_tenant_cust",
        "dbt_utils_source_expression_is_true_raw_src_customers_CREDIT_LIMIT_0",
    }, bad_set1.stdout

    _seed(
        valid_custs,
        [(100, 10, 999, "ORD-001", 120.00, 10.00, "OPEN"), (101, 10, 1, "ORD-002", 50.00, 75.00, "OPEN")],
    )
    assert _run_dbt("run").returncode == 0
    bad_set2 = _run_dbt("test")
    assert bad_set2.returncode != 0
    assert _failed_tests() == {
        "relationships_fct_orders_CUST_ID__CUST_ID__ref_dim_customer_",
        "source_relationships_raw_src_orders_CUST_ID__CUST_ID__source_raw_src_customers_",
        "fk_fct_orders_fk_fct_ord_tenant_cust",
        "dbt_utils_expression_is_true_fct_orders_COALESCE_DISCOUNT_0_0_AND_COALESCE_DISCOUNT_0_AMOUNT",
    }, bad_set2.stdout


def test_e2e_xml_oracle_dialect_passes_validate_and_dbt_compile(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    xml_path = tmp_path / "sales_oracle.xml"
    xml_path.write_text(_build_legacy_constraints_xml(), encoding="utf-8")
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_oracle"
    state_db = tmp_path / "state.db"

    assert main(["ingest", "--input", str(xml_path), "--out-ir", str(ir_dir), "--state-db", str(state_db), "--format", "json"]) == 0
    capsys.readouterr()
    assert main(["propose", "--ir-dir", str(ir_dir), "--out-proposal", str(prop_dir), "--target-dialect", "oracle", "--state-db", str(state_db), "--format", "json"]) == 0
    capsys.readouterr()
    assert cli_approve(main,["approve", "--ir-dir", str(ir_dir), "--proposal", str(prop_dir), "--state-db", str(state_db), "--format", "json"], principal="reviewer") == 0
    capsys.readouterr()
    rc_conv = main([
        "convert", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir),
        "--dbt-dir", str(dbt_dir), "--target-dialect", "oracle",
        "--packages-mode", "local", "--state-db", str(state_db), "--format", "json",
    ])
    conv_out = json.loads(capsys.readouterr().out)
    assert rc_conv == 0, conv_out

    models_doc = yaml.safe_load((dbt_dir / "models/marts/sales/_sales__models.yml").read_text(encoding="utf-8"))
    fct = next(m for m in models_doc["models"] if m["name"] == "fct_orders")
    assert {"dbt_utils.expression_is_true": {"expression": "NVL(DISCOUNT, 0) >= 0 AND NVL(DISCOUNT, 0) <= AMOUNT"}} in fct["data_tests"]

    rc_val = main([
        "validate", "--dbt-dir", str(dbt_dir), "--ir-dir", str(ir_dir),
        "--target-dialect", "oracle", "--offline-stubs", "--dbt-compile",
        "--state-db", str(state_db), "--format", "json",
    ])
    val_out = json.loads(capsys.readouterr().out)
    assert rc_val == 0, val_out
    assert val_out["static_status"] == "PASS"
    assert val_out["schema_freeze_status"] == "PASS"
    assert val_out["dbt_parse_status"] == "PASS"
    assert val_out["dbt_compile_status"] == "PASS"


