from __future__ import annotations

import json
import re
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from signing_helpers import cli_approve

from odi2dbt.analyze.complexity import assess_mapping
from odi2dbt.analyze.reusable import ReusableMappingIndex, count_reusable_callers
from odi2dbt.cli import main
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult, GeneratedFile
from odi2dbt.convert.expr_translator import TODO_MARKER
from odi2dbt.ingest.normalizer import ingest_odi_corpus, normalize_document
from odi2dbt.ingest.xml_loader import load_odi_xml
from odi2dbt.models.config import OverridesConfig, ProjectConfig
from odi2dbt.models.ir import AttributeIR, ComponentIR, ConnectionIR, KnowledgeModuleIR, MappingIR
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal
from odi2dbt.validate.dbt_validator import find_dbt_executable, subprocess_env

_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Insert",
    options={"TRUNCATE_TARGET_TABLE": "true", "FLOW_CONTROL": "false"},
)
_REF_RE = re.compile(r"\{\{\s*ref\('([^']+)'\)\s*\}\}")


def _a(name: str, dt: str | None = "VARCHAR2", length: int | None = 50, **kw: Any) -> AttributeIR:
    return AttributeIR(attr_id=f"id_{name}", name=name, datatype=dt, length=length, **kw)


def _src(name: str, *cols: AttributeIR, model: str = "SRCM", table: str | None = None, **kw: Any) -> ComponentIR:
    return ComponentIR(
        comp_id=f"c_{name}",
        name=name,
        comp_type="DATASTORE",
        role="SOURCE",
        model_name=model,
        table_name=table or name,
        attributes=list(cols),
        **kw,
    )


def _tgt(name: str, *cols: AttributeIR, kms: list[KnowledgeModuleIR] | None = None, **kw: Any) -> ComponentIR:
    return ComponentIR(
        comp_id=f"c_{name}",
        name=name,
        comp_type="DATASTORE",
        role="TARGET",
        model_name="DW",
        table_name=name,
        attributes=list(cols),
        knowledge_modules=kms if kms is not None else [_IKM_TRUNC],
        **kw,
    )


def _tx(name: str, ctype: str, *cols: AttributeIR, **kw: Any) -> ComponentIR:
    return ComponentIR(
        comp_id=f"c_{name}",
        name=name,
        comp_type=ctype,
        role="TRANSFORM",
        attributes=list(cols),
        **kw,
    )


def _sig(name: str, ctype: str, *cols: AttributeIR, **kw: Any) -> ComponentIR:
    return ComponentIR(
        comp_id=f"c_{name}",
        name=name,
        comp_type=ctype,
        role="SIGNATURE",
        attributes=list(cols),
        **kw,
    )


def _c(a: str, b: str, to_cp: str = "INPUT1", from_cp: str = "OUTPUT1") -> ConnectionIR:
    return ConnectionIR(from_comp=a, from_cp=from_cp, to_comp=b, to_cp=to_cp)


def _mapping(
    name: str,
    components: list[ComponentIR],
    connections: list[ConnectionIR],
    *,
    is_reusable: bool = False,
    folder: str = "DW",
    global_id: str | None = None,
    variables: list[dict[str, str]] | None = None,
    resolved_vars: dict[str, str] | None = None,
) -> MappingIR:
    return MappingIR(
        source_file=f"{name}.xml",
        source_sha256="a" * 64,
        project_name="PRJ",
        folder_name=folder,
        mapping_name=name,
        global_id=global_id or f"gid-{name.lower()}",
        is_reusable=is_reusable,
        source_technologies=["oracle"],
        components=components,
        connections=connections,
        variables=variables or [],
        resolved_vars=resolved_vars or {},
    )


def _convert_all(
    callers: Sequence[MappingIR],
    reusables: Sequence[MappingIR],
    *,
    dialect: str = "duckdb",
    overrides: OverridesConfig | None = None,
) -> tuple[dict[str, ConversionResult], dict[str, Any]]:
    ov = overrides or OverridesConfig()
    idx = ReusableMappingIndex(reusables)
    usage = count_reusable_callers(callers, idx)
    results: dict[str, ConversionResult] = {}
    proposals: dict[str, Any] = {}
    for m in callers:
        prop = build_hierarchy_proposal(
            m,
            target_dialect=dialect,
            overrides=ov,
            reusable_mappings=reusables,
            reusable_usage_counts=usage,
        )
        proposals[m.mapping_name] = prop
        results[m.mapping_name] = DeterministicOdiEngine().convert(
            m,
            prop,
            ProjectConfig(target_dialect=dialect, overrides=ov),
            reusable_mappings=reusables,
        )
    return results, proposals


def _compile_sql(sql: str, vars_map: Mapping[str, str] | None = None) -> str:
    sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.S)
    sql = re.sub(r"\{\{\s*ref\('([^']+)'\)\s*\}\}", r"\1", sql)
    sql = re.sub(r"\{\{\s*source\(\"([^\"]+)\",\s*\"([^\"]+)\"\)\s*\}\}", r"\1__\2", sql)
    sql = re.sub(r"\{\{\s*source\('([^']+)',\s*'([^']+)'\)\s*\}\}", r"\1__\2", sql)
    vmap = vars_map or {}
    sql = re.sub(
        r"\{\{\s*var\('([^']+)'\)\s*\}\}",
        lambda m: vmap.get(m.group(1), f"'{m.group(1)}'"),
        sql,
    )
    assert "{{" not in sql and "{%" not in sql, sql
    return sql


def _run_duckdb(
    files: Sequence[GeneratedFile],
    data: dict[str, tuple[str, list[tuple[Any, ...]]]],
    model: str,
    *,
    schema_prefix: str = "srcm",
    vars_map: Mapping[str, str] | None = None,
) -> list[tuple[Any, ...]]:
    con = duckdb.connect()
    try:
        for table, (ddl, rows) in data.items():
            tbl_name = table.lower() if "__" in table else f"{schema_prefix}__{table.lower()}"
            con.execute(f"create table {tbl_name} ({ddl})")
            if rows:
                ph = ", ".join("?" for _ in rows[0])
                con.executemany(f"insert into {tbl_name} values ({ph})", rows)

        sql_by_stem: dict[str, str] = {}
        for f in files:
            if f.file_kind == "sql_model":
                sql_by_stem[Path(f.relative_path).stem] = f.content

        deps = {
            stem: {r for r in _REF_RE.findall(content) if r in sql_by_stem and r != stem}
            for stem, content in sql_by_stem.items()
        }
        order: list[str] = []
        done: set[str] = set()
        while len(order) < len(sql_by_stem):
            ready = sorted(n for n, ds in deps.items() if n not in done and ds <= done)
            assert ready, f"Dependency cycle or missing ref among {set(sql_by_stem) - done}"
            for n in ready:
                done.add(n)
                order.append(n)

        for stem in order:
            con.execute(f"create view {stem} as {_compile_sql(sql_by_stem[stem], vars_map)}")
        return sorted(con.execute(f"select * from {model}").fetchall(), key=repr)
    finally:
        con.close()


def _sql(res: ConversionResult, stem: str) -> str:
    return next(f.content for f in res.files if Path(f.relative_path).stem == stem)


def _codes(res: ConversionResult) -> set[str]:
    return {d.code for d in res.diagnostics}


def _xml_obj(cls: str, fields: dict[str, str]) -> str:
    parts = [f'<Object class="com.sunopsis.dwg.dbobj.{cls}">']
    for k, v in fields.items():
        parts.append(f'<Field name="{k}" type="java.lang.String"><![CDATA[{v}]]></Field>')
    parts.append("</Object>")
    return "\n".join(parts)


def _wrap_export(body: str) -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        "<SunopsisExport>\n"
        '<Admin IsSmartExportFile="true" OdiVersion="12.2.1"/>\n'
        f"{body}\n"
        "</SunopsisExport>\n"
    )


def _build_source_backed_rm_xml_objects(
    *,
    rm_id: str = "900",
    rm_name: str = "RM_ACTIVE_CUST",
    rm_guid: str = "gid-rm-active-cust",
    filter_expr: str = "SRC_CUST.STATUS = 'ACTIVE'",
) -> list[str]:
    return [
        _xml_obj(
            "SnpMapping",
            {
                "IMapping": rm_id,
                "IFolder": "10",
                "IProject": "1",
                "Name": rm_name,
                "IsReusable": "Y",
                "GlobalId": rm_guid,
            },
        ),
        _xml_obj("SnpModel", {"IMod": "20", "CodMod": "SRCM", "ModName": "SRCM", "TechIntName": "ORACLE"}),
        _xml_obj("SnpTable", {"ITable": "201", "IMod": "20", "TableName": "SRC_CUST", "ResName": "SRC_CUST", "GlobalId": "gid-tbl-cust"}),
        _xml_obj("SnpCol", {"ICol": "2011", "ITable": "201", "ColName": "CUST_ID", "SourceDt": "NUMBER", "Longc": "10", "Pos": "1", "ColMandatory": "1"}),
        _xml_obj("SnpCol", {"ICol": "2012", "ITable": "201", "ColName": "CUST_NAME", "SourceDt": "VARCHAR2", "Longc": "50", "Pos": "2"}),
        _xml_obj("SnpCol", {"ICol": "2013", "ITable": "201", "ColName": "STATUS", "SourceDt": "VARCHAR2", "Longc": "20", "Pos": "3"}),
        _xml_obj("SnpMapRef", {"IMapRef": "901", "IOwnerMapping": rm_id, "IRefId": "201", "RefGuid": "gid-tbl-cust", "QualifiedName": "SRCM.SRC_CUST"}),
        _xml_obj("SnpMapComp", {"IMapComp": "910", "IOwnerMapping": rm_id, "IMapRef": "901", "Name": "SRC_CUST", "TypeName": "DATASTORE", "SortPos": "0"}),
        _xml_obj("SnpMapCp", {"IMapCp": "911", "IOwnerMapComp": "910", "Name": "OUTPUT1", "Direction": "O", "CpOrder": "1"}),
        _xml_obj("SnpMapAttr", {"IMapAttr": "912", "IOwnerMapCp": "911", "Name": "CUST_ID", "SourceDt": "NUMBER", "Length": "10", "SortPos": "0"}),
        _xml_obj("SnpMapAttr", {"IMapAttr": "913", "IOwnerMapCp": "911", "Name": "CUST_NAME", "SourceDt": "VARCHAR2", "Length": "50", "SortPos": "1"}),
        _xml_obj("SnpMapAttr", {"IMapAttr": "914", "IOwnerMapCp": "911", "Name": "STATUS", "SourceDt": "VARCHAR2", "Length": "20", "SortPos": "2"}),
        _xml_obj("SnpMapComp", {"IMapComp": "920", "IOwnerMapping": rm_id, "Name": "FIL_ACTIVE", "TypeName": "FILTER", "SortPos": "1"}),
        _xml_obj("SnpMapCp", {"IMapCp": "921", "IOwnerMapComp": "920", "Name": "INPUT1", "Direction": "I", "CpOrder": "1"}),
        _xml_obj("SnpMapCp", {"IMapCp": "922", "IOwnerMapComp": "920", "Name": "OUTPUT1", "Direction": "O", "CpOrder": "2"}),
        _xml_obj("SnpMapProp", {"IMapProp": "923", "IOwnerMapping": rm_id, "IMapComp": "920", "Name": "FILTER_CONDITION", "PropType": "E"}),
        _xml_obj("SnpMapExpr", {"IMapExpr": "924", "IOwnerMapProp": "923", "Txt": filter_expr}),
        _xml_obj("SnpMapComp", {"IMapComp": "930", "IOwnerMapping": rm_id, "Name": "OUTPUTSIGNATURE", "TypeName": "OUTPUTSIGNATURE", "SortPos": "2"}),
        _xml_obj("SnpMapCp", {"IMapCp": "931", "IOwnerMapComp": "930", "Name": "INPUT1", "Direction": "I", "CpOrder": "1"}),
        _xml_obj("SnpMapAttr", {"IMapAttr": "932", "IOwnerMapCp": "931", "Name": "CUST_ID", "SourceDt": "NUMBER", "Length": "10", "SortPos": "0"}),
        _xml_obj("SnpMapExpr", {"IMapExpr": "933", "IOwnerMapAttr": "932", "Txt": "SRC_CUST.CUST_ID", "ParsedTxt": "@{R0}"}),
        _xml_obj("SnpMapExprRef", {"IMapExprRef": "934", "IOwnerMapExpr": "933", "IRefMapAttr": "912", "RefKey": "R0", "RefText": "SRC_CUST.CUST_ID"}),
        _xml_obj("SnpMapAttr", {"IMapAttr": "935", "IOwnerMapCp": "931", "Name": "CLEAN_NAME", "SourceDt": "VARCHAR2", "Length": "50", "SortPos": "1"}),
        _xml_obj("SnpMapExpr", {"IMapExpr": "936", "IOwnerMapAttr": "935", "Txt": "UPPER(TRIM(SRC_CUST.CUST_NAME))", "ParsedTxt": "UPPER(TRIM(@{R0}))"}),
        _xml_obj("SnpMapExprRef", {"IMapExprRef": "937", "IOwnerMapExpr": "936", "IRefMapAttr": "913", "RefKey": "R0", "RefText": "SRC_CUST.CUST_NAME"}),
        _xml_obj("SnpMapConn", {"IMapConn": "940", "IOwnerMapping": rm_id, "IStartMapCp": "911", "IEndMapCp": "921"}),
        _xml_obj("SnpMapConn", {"IMapConn": "941", "IOwnerMapping": rm_id, "IStartMapCp": "922", "IEndMapCp": "931"}),
    ]


def _build_caller_xml_with_shared_rm(
    *,
    map_id: str,
    map_name: str,
    map_guid: str,
    fact_table: str,
    fact_src_table: str,
    fact_id_col: str,
    rm_id: str = "900",
    rm_name: str = "RM_ACTIVE_CUST",
    rm_guid: str = "gid-rm-active-cust",
    include_rm_definition: bool = True,
    is_flatten: str | None = None,
    use_snpreumap: bool = False,
) -> str:
    objs: list[str] = [
        _xml_obj("SnpProject", {"IProject": "1", "ProjectCode": "PRJ", "ProjectName": "PRJ"}),
        _xml_obj("SnpFolder", {"IFolder": "10", "IProject": "1", "FolderName": "DW"}),
        _xml_obj("SnpModel", {"IMod": "20", "CodMod": "SRCM", "ModName": "SRCM", "TechIntName": "ORACLE"}),
        _xml_obj("SnpModel", {"IMod": "30", "CodMod": "DW", "ModName": "DW", "TechIntName": "ORACLE"}),
        _xml_obj("SnpTable", {"ITable": "202", "IMod": "20", "TableName": fact_src_table, "ResName": fact_src_table, "GlobalId": f"gid-src-{fact_src_table}"}),
        _xml_obj("SnpCol", {"ICol": "2021", "ITable": "202", "ColName": fact_id_col, "SourceDt": "NUMBER", "Longc": "10", "Pos": "1", "ColMandatory": "1"}),
        _xml_obj("SnpCol", {"ICol": "2022", "ITable": "202", "ColName": "CUST_ID", "SourceDt": "NUMBER", "Longc": "10", "Pos": "2"}),
        _xml_obj("SnpCol", {"ICol": "2023", "ITable": "202", "ColName": "AMOUNT", "SourceDt": "NUMBER", "Longc": "12", "Scalec": "2", "Pos": "3"}),
        _xml_obj("SnpTable", {"ITable": "301", "IMod": "30", "TableName": fact_table, "ResName": fact_table, "GlobalId": f"gid-tgt-{fact_table}"}),
        _xml_obj("SnpCol", {"ICol": "3011", "ITable": "301", "ColName": fact_id_col, "SourceDt": "NUMBER", "Longc": "10", "Pos": "1", "ColMandatory": "1"}),
        _xml_obj("SnpCol", {"ICol": "3012", "ITable": "301", "ColName": "CLEAN_NAME", "SourceDt": "VARCHAR2", "Longc": "50", "Pos": "2"}),
        _xml_obj("SnpCol", {"ICol": "3013", "ITable": "301", "ColName": "AMOUNT", "SourceDt": "NUMBER", "Longc": "12", "Scalec": "2", "Pos": "3"}),
        _xml_obj("SnpTrt", {"ITrt": "50", "TrtName": "IKM Oracle Insert", "TrtType": "KI", "GlobalId": "gid-ikm"}),
        _xml_obj("SnpUserExit", {"ITrt": "50", "UeName": "TRUNCATE_TARGET_TABLE", "UeType": "C", "ShortValue": "1"}),
        _xml_obj("SnpUserExit", {"ITrt": "50", "UeName": "FLOW_CONTROL", "UeType": "C", "ShortValue": "0"}),
        _xml_obj("SnpMapping", {"IMapping": map_id, "IFolder": "10", "IProject": "1", "Name": map_name, "IsReusable": "N", "GlobalId": map_guid}),
        _xml_obj("SnpDeploySpec", {"IDeploySpec": "1", "IOwnerMapping": map_id, "Name": "Physical"}),
        _xml_obj("SnpMapRef", {"IMapRef": "1", "IOwnerMapping": map_id, "IRefId": "202", "RefGuid": f"gid-src-{fact_src_table}", "QualifiedName": f"SRCM.{fact_src_table}"}),
        _xml_obj("SnpMapRef", {"IMapRef": "2", "IOwnerMapping": map_id, "IRefId": "301", "RefGuid": f"gid-tgt-{fact_table}", "QualifiedName": f"DW.{fact_table}"}),
        _xml_obj("SnpMapRef", {"IMapRef": "3", "IOwnerMapping": map_id, "IRefId": "50", "RefGuid": "gid-ikm", "QualifiedName": "IKM Oracle Insert"}),
        _xml_obj("SnpMapComp", {"IMapComp": "10", "IOwnerMapping": map_id, "IMapRef": "1", "Name": fact_src_table, "TypeName": "DATASTORE", "SortPos": "0"}),
        _xml_obj("SnpMapCp", {"IMapCp": "11", "IOwnerMapComp": "10", "Name": "OUTPUT1", "Direction": "O", "CpOrder": "1"}),
        _xml_obj("SnpMapAttr", {"IMapAttr": "12", "IOwnerMapCp": "11", "Name": fact_id_col, "SourceDt": "NUMBER", "Length": "10", "SortPos": "0"}),
        _xml_obj("SnpMapAttr", {"IMapAttr": "13", "IOwnerMapCp": "11", "Name": "CUST_ID", "SourceDt": "NUMBER", "Length": "10", "SortPos": "1"}),
        _xml_obj("SnpMapAttr", {"IMapAttr": "14", "IOwnerMapCp": "11", "Name": "AMOUNT", "SourceDt": "NUMBER", "Length": "12", "Scale": "2", "SortPos": "2"}),
    ]
    if not use_snpreumap:
        objs.append(
            _xml_obj(
                "SnpMapRef",
                {
                    "IMapRef": "4",
                    "IOwnerMapping": map_id,
                    "AdapterIntfType": "IMapping",
                    "IRefId": rm_id,
                    "RefGuid": rm_guid,
                    "QualifiedName": f"PRJ.DW.{rm_name}",
                },
            )
        )
        objs.append(
            _xml_obj(
                "SnpMapComp",
                {
                    "IMapComp": "20",
                    "IOwnerMapping": map_id,
                    "IMapRef": "4",
                    "Name": "RM_CUST",
                    "TypeName": "REUSABLEMAPPING",
                    "SortPos": "1",
                },
            )
        )
    else:
        objs.append(
            _xml_obj(
                "SnpMapComp",
                {
                    "IMapComp": "20",
                    "IOwnerMapping": map_id,
                    "Name": "RM_CUST",
                    "TypeName": "REUSABLEMAPPING",
                    "SortPos": "1",
                },
            )
        )
        rm_fields = {
            "IMapComp": "20",
            "IReuMap": rm_id,
            "ReuMapName": rm_name,
            "RefGuid": rm_guid,
        }
        if is_flatten is not None:
            rm_fields["IsFlatten"] = is_flatten
        objs.append(_xml_obj("SnpReuMap", rm_fields))

    if is_flatten is not None and not use_snpreumap:
        objs.append(
            _xml_obj(
                "SnpMapProp",
                {
                    "IMapProp": "25",
                    "IOwnerMapping": map_id,
                    "IMapComp": "20",
                    "Name": "IS_FLATTEN",
                    "PropValue": is_flatten,
                },
            )
        )

    objs.extend(
        [
            _xml_obj("SnpMapCp", {"IMapCp": "21", "IOwnerMapComp": "20", "Name": "OUTPUTSIGNATURE", "Direction": "O", "CpOrder": "1"}),
            _xml_obj("SnpMapAttr", {"IMapAttr": "22", "IOwnerMapCp": "21", "Name": "CUST_ID", "SourceDt": "NUMBER", "Length": "10", "SortPos": "0"}),
            _xml_obj("SnpMapAttr", {"IMapAttr": "23", "IOwnerMapCp": "21", "Name": "CLEAN_NAME", "SourceDt": "VARCHAR2", "Length": "50", "SortPos": "1"}),
            _xml_obj("SnpMapComp", {"IMapComp": "30", "IOwnerMapping": map_id, "Name": "JN_FACT_CUST", "TypeName": "JOIN", "SortPos": "2"}),
            _xml_obj("SnpMapCp", {"IMapCp": "31", "IOwnerMapComp": "30", "Name": "INPUT1", "Direction": "I", "CpOrder": "1"}),
            _xml_obj("SnpMapCp", {"IMapCp": "32", "IOwnerMapComp": "30", "Name": "INPUT2", "Direction": "I", "CpOrder": "2"}),
            _xml_obj("SnpMapCp", {"IMapCp": "33", "IOwnerMapComp": "30", "Name": "OUTPUT1", "Direction": "O", "CpOrder": "3"}),
            _xml_obj("SnpMapProp", {"IMapProp": "34", "IOwnerMapping": map_id, "IMapComp": "30", "Name": "JOIN_CONDITION", "PropType": "E"}),
            _xml_obj("SnpMapExpr", {"IMapExpr": "35", "IOwnerMapProp": "34", "Txt": f"{fact_src_table}.CUST_ID = RM_CUST.CUST_ID"}),
            _xml_obj("SnpMapComp", {"IMapComp": "40", "IOwnerMapping": map_id, "IMapRef": "2", "Name": fact_table, "TypeName": "DATASTORE", "SortPos": "3"}),
            _xml_obj("SnpMapCp", {"IMapCp": "41", "IOwnerMapComp": "40", "Name": "INPUT1", "Direction": "I", "CpOrder": "1"}),
            _xml_obj("SnpMapAttr", {"IMapAttr": "42", "IOwnerMapCp": "41", "Name": fact_id_col, "SourceDt": "NUMBER", "Length": "10", "SortPos": "0"}),
            _xml_obj("SnpMapExpr", {"IMapExpr": "43", "IOwnerMapAttr": "42", "Txt": f"{fact_src_table}.{fact_id_col}"}),
            _xml_obj("SnpMapAttr", {"IMapAttr": "44", "IOwnerMapCp": "41", "Name": "CLEAN_NAME", "SourceDt": "VARCHAR2", "Length": "50", "SortPos": "1"}),
            _xml_obj("SnpMapExpr", {"IMapExpr": "45", "IOwnerMapAttr": "44", "Txt": "RM_CUST.CLEAN_NAME"}),
            _xml_obj("SnpMapAttr", {"IMapAttr": "46", "IOwnerMapCp": "41", "Name": "AMOUNT", "SourceDt": "NUMBER", "Length": "12", "Scale": "2", "SortPos": "2"}),
            _xml_obj("SnpMapExpr", {"IMapExpr": "47", "IOwnerMapAttr": "46", "Txt": f"{fact_src_table}.AMOUNT"}),
            _xml_obj("SnpPhyNode", {"IPhyNode": "48", "IOwnerDs": "1", "IMapComp": "40", "ITgtCompKm": "3", "Name": fact_table}),
            _xml_obj("SnpMapConn", {"IMapConn": "51", "IOwnerMapping": map_id, "IStartMapCp": "11", "IEndMapCp": "31"}),
            _xml_obj("SnpMapConn", {"IMapConn": "52", "IOwnerMapping": map_id, "IStartMapCp": "21", "IEndMapCp": "32"}),
            _xml_obj("SnpMapConn", {"IMapConn": "53", "IOwnerMapping": map_id, "IStartMapCp": "33", "IEndMapCp": "41"}),
        ]
    )
    if include_rm_definition:
        objs.extend(_build_source_backed_rm_xml_objects(rm_id=rm_id, rm_name=rm_name, rm_guid=rm_guid))
    return _wrap_export("\n".join(objs))


def test_single_caller_parameterized_reusable_mapping_inlines_and_executes_duckdb() -> None:
    rm = _mapping(
        "RM_CLEAN_ORDER",
        [
            _sig(
                "IN_ORD",
                "INPUTSIGNATURE",
                _a("ORD_ID", "NUMBER", 10, direction="OUTPUT"),
                _a("RAW_NAME", "VARCHAR2", 50, direction="OUTPUT"),
                _a("AMT", "NUMBER", 12, scale=2, direction="OUTPUT"),
            ),
            _tx("FIL", "FILTER", properties={"FILTER_CONDITION": "IN_ORD.AMT > 0"}),
            _tx(
                "EXP",
                "EXPRESSION",
                _a("ORD_ID", "NUMBER", 10, expression="IN_ORD.ORD_ID"),
                _a("CLEAN_NAME", "VARCHAR2", 50, expression="UPPER(TRIM(IN_ORD.RAW_NAME))"),
                _a("NET_AMT", "NUMBER", 12, scale=2, expression="IN_ORD.AMT * 1.1"),
            ),
            _sig(
                "OUT_ORD",
                "OUTPUTSIGNATURE",
                _a("ORD_ID", "NUMBER", 10, direction="INPUT", expression="EXP.ORD_ID"),
                _a("CLEAN_NAME", "VARCHAR2", 50, direction="INPUT", expression="EXP.CLEAN_NAME"),
                _a("NET_AMT", "NUMBER", 12, scale=2, direction="INPUT", expression="EXP.NET_AMT"),
            ),
        ],
        [_c("IN_ORD", "FIL"), _c("FIL", "EXP"), _c("EXP", "OUT_ORD")],
        is_reusable=True,
    )

    caller = _mapping(
        "MAP_LOAD_ORDERS",
        [
            _src(
                "SRC_ORDERS",
                _a("ID", "NUMBER", 10),
                _a("CUST_NM", "VARCHAR2", 50),
                _a("GROSS_AMT", "NUMBER", 12, scale=2),
            ),
            _tx(
                "RM_CLEAN",
                "REUSABLEMAPPING",
                _a("ORD_ID", "NUMBER", 10, direction="INPUT", expression="SRC_ORDERS.ID", properties={"__cp__": "IN_ORD"}),
                _a("RAW_NAME", "VARCHAR2", 50, direction="INPUT", expression="SRC_ORDERS.CUST_NM", properties={"__cp__": "IN_ORD"}),
                _a("AMT", "NUMBER", 12, scale=2, direction="INPUT", expression="SRC_ORDERS.GROSS_AMT", properties={"__cp__": "IN_ORD"}),
                _a("ORD_ID", "NUMBER", 10, direction="OUTPUT", properties={"__cp__": "OUT_ORD"}),
                _a("CLEAN_NAME", "VARCHAR2", 50, direction="OUTPUT", properties={"__cp__": "OUT_ORD"}),
                _a("NET_AMT", "NUMBER", 12, scale=2, direction="OUTPUT", properties={"__cp__": "OUT_ORD"}),
                reusable_mapping_name="RM_CLEAN_ORDER",
            ),
            _tgt(
                "FCT_ORDERS",
                _a("ORD_ID", "NUMBER", 10, expression="RM_CLEAN.ORD_ID"),
                _a("CLEAN_NAME", "VARCHAR2", 50, expression="RM_CLEAN.CLEAN_NAME"),
                _a("NET_AMT", "NUMBER", 12, scale=2, expression="RM_CLEAN.NET_AMT"),
            ),
        ],
        [_c("SRC_ORDERS", "RM_CLEAN", to_cp="IN_ORD"), _c("RM_CLEAN", "FCT_ORDERS")],
    )

    rec = assess_mapping(caller, reusable_mappings=[rm])
    assert rec.route == "DETERMINISTIC"
    assert rec.complexity_tier == "MEDIUM"
    assert rec.error_count == 0
    assert "REUSABLE_MAPPING" in rec.triggers

    results, proposals = _convert_all([caller], [rm])
    res = results["MAP_LOAD_ORDERS"]
    prop = proposals["MAP_LOAD_ORDERS"]
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert not any(pm.reusable_mapping for pm in prop.models)
    assert not any(TODO_MARKER in f.content for f in res.files)

    data = {
        "SRC_ORDERS": (
            "ID integer, CUST_NM varchar, GROSS_AMT decimal(12,2)",
            [(1, "  alice ", 100.00), (2, "bob", -5.00), (3, " carol", 200.00)],
        )
    }
    rows = _run_duckdb(res.files, data, "fct_orders")
    assert [(int(r[0]), r[1], float(r[2])) for r in rows] == [
        (1, "ALICE", 110.0),
        (3, "CAROL", 220.0),
    ]


def test_multi_caller_source_backed_reusable_mapping_emits_one_shared_int_model_and_runs_duckdb(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    xml_dir = tmp_path / "xml"
    xml_dir.mkdir()
    (xml_dir / "map_sales.xml").write_text(
        _build_caller_xml_with_shared_rm(
            map_id="100",
            map_name="MAP_LOAD_SALES",
            map_guid="gid-map-sales",
            fact_table="FCT_SALES",
            fact_src_table="SRC_ORDERS",
            fact_id_col="ORD_ID",
            include_rm_definition=True,
        ),
        encoding="utf-8",
    )
    (xml_dir / "map_support.xml").write_text(
        _build_caller_xml_with_shared_rm(
            map_id="200",
            map_name="MAP_LOAD_SUPPORT",
            map_guid="gid-map-support",
            fact_table="FCT_SUPPORT",
            fact_src_table="SRC_TICKETS",
            fact_id_col="TICKET_ID",
            include_rm_definition=True,
        ),
        encoding="utf-8",
    )

    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_batch = tmp_path / "dbt_batch"
    dbt_inc = tmp_path / "dbt_inc"
    state_db = tmp_path / "state.db"

    rc = main(["ingest", "--input", str(xml_dir), "--out-ir", str(ir_dir), "--state-db", str(state_db), "--format", "json"])
    assert rc == 0
    ing = json.loads(capsys.readouterr().out)
    assert ing["mappings_count"] == 2
    assert ing["reusable_mappings_count"] == 1
    assert ing["errors_count"] == 0

    rc = main(["assess", "--ir-dir", str(ir_dir), "--state-db", str(state_db), "--format", "json"])
    assert rc == 0
    ass = json.loads(capsys.readouterr().out)
    assert ass["errors_count"] == 0
    assert ass["route_summary"] == {"DETERMINISTIC": 2}

    rc = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--target-dialect",
            "duckdb",
            "--schema-freeze",
            "true",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc == 0
    capsys.readouterr()

    rc = cli_approve(main,["approve", "--ir-dir", str(ir_dir), "--proposal", str(prop_dir), "--state-db", str(state_db), "--format", "json"], principal="qa-reviewer")
    assert rc == 0
    capsys.readouterr()

    rc = main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--dbt-dir",
            str(dbt_batch),
            "--mode",
            "deterministic",
            "--schema-freeze",
            "true",
            "--packages-mode",
            "local",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc == 0
    conv = json.loads(capsys.readouterr().out)
    assert conv["result"] == "OK", conv["diagnostics"]
    assert all(c["status"] == "CONVERTED" for c in conv["conversions"])
    assert not any(d["code"] == "ODI-GEN-008" for d in conv["diagnostics"])

    shared_rm_path = dbt_batch / "models/intermediate/shared/int_rm_dw__rm_active_cust.sql"
    assert shared_rm_path.is_file()
    shared_rm_sql = shared_rm_path.read_text(encoding="utf-8")
    assert "stg_srcm__src_cust" in shared_rm_sql
    assert "src_cust__status = 'ACTIVE'" in shared_rm_sql

    sales_int = (dbt_batch / "models/intermediate/dw/int_dw__map_load_sales.sql").read_text(encoding="utf-8")
    support_int = (dbt_batch / "models/intermediate/dw/int_dw__map_load_support.sql").read_text(encoding="utf-8")
    assert "ref('int_rm_dw__rm_active_cust')" in sales_int
    assert "ref('int_rm_dw__rm_active_cust')" in support_int

    for pf in sorted(prop_dir.glob("*.yml")):
        rc_i = main(
            [
                "convert",
                "--proposal",
                str(pf),
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--dbt-dir",
                str(dbt_inc),
                "--mode",
                "deterministic",
                "--schema-freeze",
                "true",
                "--packages-mode",
                "local",
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        assert rc_i == 0
        capsys.readouterr()

    for rel_sql in sorted(p.relative_to(dbt_batch) for p in (dbt_batch / "models").rglob("*.sql")):
        assert (dbt_inc / rel_sql).read_text(encoding="utf-8") == (dbt_batch / rel_sql).read_text(encoding="utf-8")

    val_args = [
        "validate",
        "--dbt-dir",
        str(dbt_batch),
        "--ir-dir",
        str(ir_dir),
        "--target-dialect",
        "duckdb",
        "--schema-freeze",
        "true",
        "--offline-stubs",
        "--state-db",
        str(state_db),
        "--format",
        "json",
    ]
    rc_v = main(val_args)
    val = json.loads(capsys.readouterr().out)
    assert rc_v == 0, val
    assert val["overall"] == "PASS"
    assert val["dbt_parse_status"] == "PASS"

    gen_files = [
        GeneratedFile(relative_path=p.relative_to(dbt_batch), content=p.read_text(encoding="utf-8"), file_kind="sql_model")
        for p in sorted((dbt_batch / "models").rglob("*.sql"))
    ]
    data = {
        "SRC_CUST": (
            "CUST_ID integer, CUST_NAME varchar, STATUS varchar",
            [(10, "  alice ", "ACTIVE"), (20, "bob", "INACTIVE"), (30, "carol ", "ACTIVE")],
        ),
        "SRC_ORDERS": (
            "ORD_ID integer, CUST_ID integer, AMOUNT decimal(12,2)",
            [(101, 10, 50.00), (102, 20, 99.00), (103, 30, 75.50)],
        ),
        "SRC_TICKETS": (
            "TICKET_ID integer, CUST_ID integer, AMOUNT decimal(12,2)",
            [(501, 10, 12.00), (502, 20, 40.00)],
        ),
    }
    sales_rows = _run_duckdb(gen_files, data, "fct_sales")
    support_rows = _run_duckdb(gen_files, data, "fct_support")
    assert [(int(r[0]), r[1], float(r[2])) for r in sales_rows] == [
        (101, "ALICE", 50.0),
        (103, "CAROL", 75.5),
    ]
    assert [(int(r[0]), r[1], float(r[2])) for r in support_rows] == [
        (501, "ALICE", 12.0),
    ]

    dbt_bin = find_dbt_executable()
    assert dbt_bin is not None, "dbt-core v1 executable required"
    if dbt_bin is not None:
        db_file = tmp_path / "live.duckdb"
        con = duckdb.connect(str(db_file))
        try:
            con.execute("CREATE SCHEMA IF NOT EXISTS srcm")
            con.execute("CREATE TABLE srcm.SRC_CUST (CUST_ID INTEGER, CUST_NAME VARCHAR, STATUS VARCHAR)")
            con.executemany(
                "INSERT INTO srcm.SRC_CUST VALUES (?, ?, ?)",
                [(10, "  alice ", "ACTIVE"), (20, "bob", "INACTIVE"), (30, "carol ", "ACTIVE")],
            )
            con.execute("CREATE TABLE srcm.SRC_ORDERS (ORD_ID INTEGER, CUST_ID INTEGER, AMOUNT DECIMAL(12,2))")
            con.executemany(
                "INSERT INTO srcm.SRC_ORDERS VALUES (?, ?, ?)",
                [(101, 10, 50.00), (102, 20, 99.00), (103, 30, 75.50)],
            )
            con.execute("CREATE TABLE srcm.SRC_TICKETS (TICKET_ID INTEGER, CUST_ID INTEGER, AMOUNT DECIMAL(12,2))")
            con.executemany(
                "INSERT INTO srcm.SRC_TICKETS VALUES (?, ?, ?)",
                [(501, 10, 12.00), (502, 20, 40.00)],
            )
        finally:
            con.close()

        profiles_dir = tmp_path / "profiles"
        profiles_dir.mkdir()
        (profiles_dir / "profiles.yml").write_text(
            yaml.safe_dump(
                {
                    "corporate_dwh": {
                        "target": "dev",
                        "outputs": {
                            "dev": {
                                "type": "duckdb",
                                "path": str(db_file),
                                "schema": "main",
                                "threads": 1,
                            }
                        },
                    }
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        proc = subprocess.run(
            [
                dbt_bin,
                "build",
                "--project-dir",
                str(dbt_batch),
                "--profiles-dir",
                str(profiles_dir),
                "--no-partial-parse",
                "--no-send-anonymous-usage-stats",
            ],
            capture_output=True,
            text=True,
            env=subprocess_env(),
            check=False,
        )
        assert proc.returncode == 0, f"dbt build failed:\n{proc.stdout}\n{proc.stderr}"
        con = duckdb.connect(str(db_file), read_only=True)
        try:
            live_sales = sorted(con.execute("SELECT * FROM main.fct_sales").fetchall(), key=repr)
            live_support = sorted(con.execute("SELECT * FROM main.fct_support").fetchall(), key=repr)
        finally:
            con.close()
        assert [(int(r[0]), r[1], float(r[2])) for r in live_sales] == [
            (101, "ALICE", 50.0),
            (103, "CAROL", 75.5),
        ]
        assert [(int(r[0]), r[1], float(r[2])) for r in live_support] == [
            (501, "ALICE", 12.0),
        ]


def test_is_flatten_flag_controls_inlining_vs_shared_model_and_preserves_duckdb_parity() -> None:
    rm = _mapping(
        "RM_ACTIVE_CUST",
        [
            _src("SRC_CUST", _a("CUST_ID", "NUMBER", 10), _a("NAME"), _a("ACTIVE_FLG")),
            _tx("FIL", "FILTER", properties={"FILTER_CONDITION": "SRC_CUST.ACTIVE_FLG = 'Y'"}),
            _sig(
                "OUT_SIG",
                "OUTPUTSIGNATURE",
                _a("CUST_ID", "NUMBER", 10, direction="INPUT", expression="SRC_CUST.CUST_ID"),
                _a("NAME", direction="INPUT", expression="UPPER(SRC_CUST.NAME)"),
            ),
        ],
        [_c("SRC_CUST", "FIL"), _c("FIL", "OUT_SIG")],
        is_reusable=True,
    )

    def _caller(name: str, tgt: str, flatten: str | None) -> MappingIR:
        props = {"IS_FLATTEN": flatten} if flatten is not None else {}
        return _mapping(
            name,
            [
                _tx(
                    "RM_C",
                    "REUSABLEMAPPING",
                    _a("CUST_ID", "NUMBER", 10, direction="OUTPUT"),
                    _a("NAME", direction="OUTPUT"),
                    reusable_mapping_name="RM_ACTIVE_CUST",
                    properties=props,
                ),
                _tgt(
                    tgt,
                    _a("CUST_ID", "NUMBER", 10, expression="RM_C.CUST_ID"),
                    _a("NAME", expression="RM_C.NAME"),
                ),
            ],
            [_c("RM_C", tgt)],
        )

    data = {
        "SRC_CUST": (
            "CUST_ID integer, NAME varchar, ACTIVE_FLG varchar",
            [(1, "ann", "Y"), (2, "bob", "N")],
        )
    }

    res_nf, prop_nf = _convert_all([_caller("MAP_SINGLE_NF", "DIM_C1", "false")], [rm])
    r1 = res_nf["MAP_SINGLE_NF"]
    assert r1.status == "CONVERTED", [d.message for d in r1.diagnostics]
    assert any(pm.model_name == "int_rm_dw__rm_active_cust" for pm in prop_nf["MAP_SINGLE_NF"].models)
    assert "ref('int_rm_dw__rm_active_cust')" in _sql(r1, "dim_c1")
    assert _run_duckdb(r1.files, data, "dim_c1") == [(1, "ANN")]

    m_shared = _caller("MAP_MULTI_SHARED", "DIM_SHARED", None)
    m_flat = _caller("MAP_MULTI_FLAT", "DIM_FLAT", "true")
    res_m, prop_m = _convert_all([m_shared, m_flat], [rm])
    assert res_m["MAP_MULTI_SHARED"].status == "CONVERTED"
    assert res_m["MAP_MULTI_FLAT"].status == "CONVERTED"
    assert "ref('int_rm_dw__rm_active_cust')" in _sql(res_m["MAP_MULTI_SHARED"], "dim_shared")
    assert "int_rm_dw__rm_active_cust" not in _sql(res_m["MAP_MULTI_FLAT"], "dim_flat")
    assert not any(pm.reusable_mapping and pm.layer == "intermediate" for pm in prop_m["MAP_MULTI_FLAT"].models)
    assert _run_duckdb(res_m["MAP_MULTI_SHARED"].files, data, "dim_shared") == [(1, "ANN")]
    assert _run_duckdb(res_m["MAP_MULTI_FLAT"].files, data, "dim_flat") == [(1, "ANN")]

    m_bad = _caller("MAP_BAD_FLATTEN", "DIM_BAD", "MAYBE")
    assert assess_mapping(m_bad, reusable_mappings=[rm]).route == "HYBRID_LLM"
    res_bad, _ = _convert_all([m_bad], [rm])
    assert res_bad["MAP_BAD_FLATTEN"].status == "PARTIAL"
    assert "ODI-GEN-007" in _codes(res_bad["MAP_BAD_FLATTEN"])
    assert any(TODO_MARKER in f.content for f in res_bad["MAP_BAD_FLATTEN"].files)


def test_snpreumap_xml_metadata_and_oracle_dialect_validation(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    xml_path = tmp_path / "caller_snpreumap.xml"
    xml_path.write_text(
        _build_caller_xml_with_shared_rm(
            map_id="300",
            map_name="MAP_SNPREUMAP",
            map_guid="gid-map-snpreumap",
            fact_table="FCT_SNPREUMAP",
            fact_src_table="SRC_ORDERS",
            fact_id_col="ORD_ID",
            include_rm_definition=True,
            is_flatten="0",
            use_snpreumap=True,
        ),
        encoding="utf-8",
    )
    doc = load_odi_xml(xml_path)
    maps, reusables, _pkg, diags, accepted = normalize_document(doc)
    assert accepted is True
    assert len(maps) == 1 and len(reusables) == 1
    rm_comp = next(c for c in maps[0].components if c.comp_type == "REUSABLEMAPPING")
    assert rm_comp.reusable_mapping_name == "RM_ACTIVE_CUST"
    assert rm_comp.reusable_mapping_global_id == "gid-rm-active-cust"
    assert rm_comp.properties.get("IS_FLATTEN") == "0"

    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "prop"
    dbt_dir = tmp_path / "dbt_oracle"
    state_db = tmp_path / "state.db"
    assert main(["ingest", "--input", str(xml_path), "--out-ir", str(ir_dir), "--state-db", str(state_db), "--format", "json"]) == 0
    capsys.readouterr()
    assert main(["propose", "--ir-dir", str(ir_dir), "--out-proposal", str(prop_dir), "--target-dialect", "oracle", "--state-db", str(state_db), "--format", "json"]) == 0
    capsys.readouterr()
    assert cli_approve(main,["approve", "--ir-dir", str(ir_dir), "--proposal", str(prop_dir), "--state-db", str(state_db), "--format", "json"], principal="reviewer") == 0
    capsys.readouterr()
    assert main(["convert", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir), "--target-dialect", "oracle", "--dbt-dir", str(dbt_dir), "--state-db", str(state_db), "--format", "json"]) == 0
    conv = json.loads(capsys.readouterr().out)
    assert conv["result"] == "OK", conv["diagnostics"]
    assert (dbt_dir / "models/intermediate/shared/int_rm_dw__rm_active_cust.sql").is_file()

    val_args = ["validate", "--dbt-dir", str(dbt_dir), "--ir-dir", str(ir_dir), "--target-dialect", "oracle", "--offline-stubs", "--state-db", str(state_db), "--format", "json"]
    if find_dbt_executable() is not None:
        val_args.append("--dbt-compile")
    rc_v = main(val_args)
    val = json.loads(capsys.readouterr().out)
    assert rc_v == 0, val
    assert val["overall"] == "PASS"


def test_multi_caller_parameterized_reusable_mapping_with_distinct_inputs() -> None:
    rm_tax = _mapping(
        "RM_TAX_CALC",
        [
            _sig(
                "IN_SIG",
                "INPUTSIGNATURE",
                _a("DOC_ID", "NUMBER", 10, direction="OUTPUT"),
                _a("BASE_AMT", "NUMBER", 12, scale=2, direction="OUTPUT"),
            ),
            _tx(
                "EXP",
                "EXPRESSION",
                _a("DOC_ID", "NUMBER", 10, expression="IN_SIG.DOC_ID"),
                _a("GROSS_AMT", "NUMBER", 12, scale=2, expression="IN_SIG.BASE_AMT * (1 + #PRJ.TAX_RATE)"),
            ),
            _sig(
                "OUT_SIG",
                "OUTPUTSIGNATURE",
                _a("DOC_ID", "NUMBER", 10, direction="INPUT", expression="EXP.DOC_ID"),
                _a("GROSS_AMT", "NUMBER", 12, scale=2, direction="INPUT", expression="EXP.GROSS_AMT"),
            ),
        ],
        [_c("IN_SIG", "EXP"), _c("EXP", "OUT_SIG")],
        is_reusable=True,
        variables=[{"name": "TAX_RATE", "scope": "PRJ", "datatype": "NUMBER", "default": "0.20", "refresh_query": ""}],
        resolved_vars={"#PRJ.TAX_RATE": "0.20"},
    )

    m_us = _mapping(
        "MAP_US_INV",
        [
            _src("US_ORDERS", _a("US_ID", "NUMBER", 10), _a("USD_AMT", "NUMBER", 12, scale=2)),
            _tx(
                "RM_T",
                "REUSABLEMAPPING",
                _a("DOC_ID", "NUMBER", 10, direction="INPUT", expression="US_ORDERS.US_ID"),
                _a("BASE_AMT", "NUMBER", 12, scale=2, direction="INPUT", expression="US_ORDERS.USD_AMT"),
                reusable_mapping_name="RM_TAX_CALC",
            ),
            _tgt("FCT_US", _a("DOC_ID", "NUMBER", 10, expression="RM_T.DOC_ID"), _a("GROSS_AMT", "NUMBER", 12, scale=2, expression="RM_T.GROSS_AMT")),
        ],
        [_c("US_ORDERS", "RM_T"), _c("RM_T", "FCT_US")],
    )
    m_eu = _mapping(
        "MAP_EU_INV",
        [
            _src("EU_ORDERS", _a("EU_ID", "NUMBER", 10), _a("EUR_AMT", "NUMBER", 12, scale=2)),
            _tx(
                "RM_T",
                "REUSABLEMAPPING",
                _a("DOC_ID", "NUMBER", 10, direction="INPUT", expression="EU_ORDERS.EU_ID"),
                _a("BASE_AMT", "NUMBER", 12, scale=2, direction="INPUT", expression="EU_ORDERS.EUR_AMT"),
                reusable_mapping_name="RM_TAX_CALC",
            ),
            _tgt("FCT_EU", _a("DOC_ID", "NUMBER", 10, expression="RM_T.DOC_ID"), _a("GROSS_AMT", "NUMBER", 12, scale=2, expression="RM_T.GROSS_AMT")),
        ],
        [_c("EU_ORDERS", "RM_T"), _c("RM_T", "FCT_EU")],
    )

    results, _ = _convert_all([m_us, m_eu], [rm_tax])
    assert results["MAP_US_INV"].status == "CONVERTED", [d.message for d in results["MAP_US_INV"].diagnostics]
    assert results["MAP_EU_INV"].status == "CONVERTED", [d.message for d in results["MAP_EU_INV"].diagnostics]
    assert results["MAP_US_INV"].shared["extra_vars"] == {"#PRJ.TAX_RATE": "0.20"}

    us_rows = _run_duckdb(
        results["MAP_US_INV"].files,
        {"US_ORDERS": ("US_ID integer, USD_AMT decimal(12,2)", [(1, 100.00)])},
        "fct_us",
        vars_map={"prj_tax_rate": "0.20"},
    )
    eu_rows = _run_duckdb(
        results["MAP_EU_INV"].files,
        {"EU_ORDERS": ("EU_ID integer, EUR_AMT decimal(12,2)", [(9, 50.00)])},
        "fct_eu",
        vars_map={"prj_tax_rate": "0.20"},
    )
    assert [(int(r[0]), float(r[1])) for r in us_rows] == [(1, 120.0)]
    assert [(int(r[0]), float(r[1])) for r in eu_rows] == [(9, 60.0)]


def test_multiple_invocations_and_same_internal_component_names_do_not_collide() -> None:
    rm_norm = _mapping(
        "RM_NORM",
        [
            _sig("IN_S", "INPUTSIGNATURE", _a("ID", "NUMBER", 10, direction="OUTPUT"), _a("TXT", direction="OUTPUT")),
            _tx("FIL", "FILTER", properties={"FILTER_CONDITION": "IN_S.TXT IS NOT NULL"}),
            _tx("EXP", "EXPRESSION", _a("ID", "NUMBER", 10, expression="IN_S.ID"), _a("TXT_NORM", expression="UPPER(TRIM(IN_S.TXT))")),
            _sig("OUT_S", "OUTPUTSIGNATURE", _a("ID", "NUMBER", 10, direction="INPUT", expression="EXP.ID"), _a("TXT_NORM", direction="INPUT", expression="EXP.TXT_NORM")),
        ],
        [_c("IN_S", "FIL"), _c("FIL", "EXP"), _c("EXP", "OUT_S")],
        is_reusable=True,
    )
    caller = _mapping(
        "MAP_DUAL_RM",
        [
            _src("BILL", _a("ID", "NUMBER", 10), _a("CITY")),
            _src("SHIP", _a("ID", "NUMBER", 10), _a("CITY")),
            _tx("FIL", "FILTER", properties={"FILTER_CONDITION": "BILL.ID > 0"}),
            _tx("RM_BILL", "REUSABLEMAPPING", _a("ID", "NUMBER", 10, direction="INPUT", expression="BILL.ID"), _a("TXT", direction="INPUT", expression="BILL.CITY"), reusable_mapping_name="RM_NORM"),
            _tx("RM_SHIP", "REUSABLEMAPPING", _a("ID", "NUMBER", 10, direction="INPUT", expression="SHIP.ID"), _a("TXT", direction="INPUT", expression="SHIP.CITY"), reusable_mapping_name="RM_NORM"),
            _tx("JN", "JOIN", properties={"JOIN_CONDITION": "RM_BILL.ID = RM_SHIP.ID"}),
            _tx("EXP", "EXPRESSION", _a("ID", "NUMBER", 10, expression="RM_BILL.ID"), _a("PAIR", expression="RM_BILL.TXT_NORM || '->' || RM_SHIP.TXT_NORM")),
            _tgt("T_PAIR", _a("ID", "NUMBER", 10, expression="EXP.ID"), _a("PAIR", expression="EXP.PAIR")),
        ],
        [
            _c("BILL", "FIL"),
            _c("FIL", "RM_BILL"),
            _c("SHIP", "RM_SHIP"),
            _c("RM_BILL", "JN", "INPUT1"),
            _c("RM_SHIP", "JN", "INPUT2"),
            _c("JN", "EXP"),
            _c("EXP", "T_PAIR"),
        ],
    )

    results, _ = _convert_all([caller], [rm_norm])
    res = results["MAP_DUAL_RM"]
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    data = {
        "BILL": ("ID integer, CITY varchar", [(1, " nyc "), (2, None), (-1, "la")]),
        "SHIP": ("ID integer, CITY varchar", [(1, " boston"), (2, "miami")]),
    }
    assert _run_duckdb(res.files, data, "t_pair") == [(1, "NYC->BOSTON")]


def test_hybrid_reusable_mapping_and_multi_input_signature_and_nesting() -> None:
    rm_inner = _mapping(
        "RM_ROUND",
        [
            _sig("IN_R", "INPUTSIGNATURE", _a("ID", "NUMBER", 10, direction="OUTPUT"), _a("VAL", "NUMBER", 12, scale=2, direction="OUTPUT")),
            _sig("OUT_R", "OUTPUTSIGNATURE", _a("ID", "NUMBER", 10, direction="INPUT", expression="IN_R.ID"), _a("RVAL", "NUMBER", 12, scale=0, direction="INPUT", expression="ROUND(IN_R.VAL, 0)")),
        ],
        [_c("IN_R", "OUT_R")],
        is_reusable=True,
    )
    rm_outer = _mapping(
        "RM_ENRICH_FX",
        [
            _sig("IN_ORD", "INPUTSIGNATURE", _a("ORD_ID", "NUMBER", 10, direction="OUTPUT"), _a("CCY", direction="OUTPUT"), _a("AMT", "NUMBER", 12, scale=2, direction="OUTPUT")),
            _sig("IN_DISC", "INPUTSIGNATURE", _a("ORD_ID", "NUMBER", 10, direction="OUTPUT"), _a("DISC", "NUMBER", 12, scale=2, direction="OUTPUT")),
            _src("REF_FX", _a("CCY"), _a("RATE", "NUMBER", 10, scale=2)),
            _tx("JN1", "JOIN", properties={"JOIN_CONDITION": "IN_ORD.ORD_ID = IN_DISC.ORD_ID"}),
            _tx("JN2", "JOIN", properties={"JOIN_CONDITION": "IN_ORD.CCY = REF_FX.CCY"}),
            _tx(
                "RM_RND",
                "REUSABLEMAPPING",
                _a("ID", "NUMBER", 10, direction="INPUT", expression="IN_ORD.ORD_ID"),
                _a("VAL", "NUMBER", 12, scale=2, direction="INPUT", expression="(IN_ORD.AMT - IN_DISC.DISC) * REF_FX.RATE"),
                reusable_mapping_name="RM_ROUND",
            ),
            _sig(
                "OUT_FX",
                "OUTPUTSIGNATURE",
                _a("ORD_ID", "NUMBER", 10, direction="INPUT", expression="RM_RND.ID"),
                _a("USD_AMT", "NUMBER", 12, scale=0, direction="INPUT", expression="RM_RND.RVAL"),
            ),
        ],
        [
            _c("IN_ORD", "JN1", "INPUT1"),
            _c("IN_DISC", "JN1", "INPUT2"),
            _c("JN1", "JN2", "INPUT1"),
            _c("REF_FX", "JN2", "INPUT2"),
            _c("JN2", "RM_RND"),
            _c("RM_RND", "OUT_FX"),
        ],
        is_reusable=True,
    )
    caller = _mapping(
        "MAP_FX_LOAD",
        [
            _src("ORDERS", _a("ORD_ID", "NUMBER", 10), _a("CCY"), _a("AMT", "NUMBER", 12, scale=2)),
            _src("DISCOUNTS", _a("ORD_ID", "NUMBER", 10), _a("DISC", "NUMBER", 12, scale=2)),
            _tx(
                "RM_FX",
                "REUSABLEMAPPING",
                _a("ORD_ID", "NUMBER", 10, direction="INPUT", expression="ORDERS.ORD_ID", properties={"__cp__": "IN_ORD"}),
                _a("CCY", direction="INPUT", expression="ORDERS.CCY", properties={"__cp__": "IN_ORD"}),
                _a("AMT", "NUMBER", 12, scale=2, direction="INPUT", expression="ORDERS.AMT", properties={"__cp__": "IN_ORD"}),
                _a("ORD_ID", "NUMBER", 10, direction="INPUT", expression="DISCOUNTS.ORD_ID", properties={"__cp__": "IN_DISC"}),
                _a("DISC", "NUMBER", 12, scale=2, direction="INPUT", expression="DISCOUNTS.DISC", properties={"__cp__": "IN_DISC"}),
                reusable_mapping_name="RM_ENRICH_FX",
            ),
            _tgt("FCT_FX", _a("ORD_ID", "NUMBER", 10, expression="RM_FX.ORD_ID"), _a("USD_AMT", "NUMBER", 12, scale=0, expression="RM_FX.USD_AMT")),
        ],
        [
            _c("ORDERS", "RM_FX", to_cp="IN_ORD"),
            _c("DISCOUNTS", "RM_FX", to_cp="IN_DISC"),
            _c("RM_FX", "FCT_FX"),
        ],
    )

    results, proposals = _convert_all([caller], [rm_outer, rm_inner])
    res = results["MAP_FX_LOAD"]
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert any(pm.model_name == "stg_srcm__ref_fx" for pm in proposals["MAP_FX_LOAD"].models)
    data = {
        "ORDERS": ("ORD_ID integer, CCY varchar, AMT decimal(12,2)", [(1, "EUR", 100.00), (2, "GBP", 50.00)]),
        "DISCOUNTS": ("ORD_ID integer, DISC decimal(12,2)", [(1, 10.00), (2, 5.00)]),
        "REF_FX": ("CCY varchar, RATE decimal(10,2)", [("EUR", 1.15), ("GBP", 1.30)]),
    }
    rows = _run_duckdb(res.files, data, "fct_fx")
    assert [(int(r[0]), int(r[1])) for r in rows] == [(1, 104), (2, 59)]


def test_real_odi_reusable_mapping_fixture_converts_when_referenced_by_caller(
    odi_fixtures_dir: Path,
) -> None:
    doc = load_odi_xml(odi_fixtures_dir / "odi_reusable_mapping.xml")
    _, reusables, _, _, accepted = normalize_document(doc)
    assert accepted and len(reusables) == 1
    rm = reusables[0]
    assert rm.mapping_name == "New_Reusable_Mapping"

    caller = _mapping(
        "MAP_USE_FIXTURE_RM",
        [
            _src("SRC_A", _a("RAW_VAL")),
            _tx(
                "RM_PASS",
                "REUSABLEMAPPING",
                _a("NEW_ATTR", direction="INPUT", expression="SRC_A.RAW_VAL"),
                reusable_mapping_global_id=rm.global_id,
            ),
            _tgt("TGT_A", _a("OUT_VAL", expression="RM_PASS.NEW_ATTR")),
        ],
        [_c("SRC_A", "RM_PASS"), _c("RM_PASS", "TGT_A")],
    )
    results, _ = _convert_all([caller], reusables)
    res = results["MAP_USE_FIXTURE_RM"]
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert _run_duckdb(res.files, {"SRC_A": ("RAW_VAL varchar", [("hello",)])}, "tgt_a") == [("hello",)]


def test_unsupported_construct_inside_inlined_and_shared_reusable_mapping_fails_closed() -> None:
    rm_pivot_param = _mapping(
        "RM_PIVOT_PARAM",
        [
            _sig("IN_S", "INPUTSIGNATURE", _a("K", "NUMBER", 10, direction="OUTPUT")),
            _tx("PVT", "PIVOT", _a("K", "NUMBER", 10)),
            _sig("OUT_S", "OUTPUTSIGNATURE", _a("K", "NUMBER", 10, direction="INPUT", expression="PVT.K")),
        ],
        [_c("IN_S", "PVT"), _c("PVT", "OUT_S")],
        is_reusable=True,
    )
    caller_inlined = _mapping(
        "MAP_BAD_INLINED",
        [
            _src("S", _a("K", "NUMBER", 10)),
            _tx("RM_P", "REUSABLEMAPPING", _a("K", "NUMBER", 10, direction="INPUT", expression="S.K"), reusable_mapping_name="RM_PIVOT_PARAM"),
            _tgt("T", _a("K", "NUMBER", 10, expression="RM_P.K")),
        ],
        [_c("S", "RM_P"), _c("RM_P", "T")],
    )
    rec = assess_mapping(caller_inlined, reusable_mappings=[rm_pivot_param])
    assert rec.route == "HYBRID_LLM"
    assert any(d.code == "ODI-ANA-005" for d in rec.diagnostics)
    res_map, _ = _convert_all([caller_inlined], [rm_pivot_param])
    res_in = res_map["MAP_BAD_INLINED"]
    assert res_in.status == "PARTIAL"
    assert "ODI-GEN-007" in _codes(res_in)
    assert any(TODO_MARKER in f.content for f in res_in.files)

    rm_pivot_shared = _mapping(
        "RM_PIVOT_SHARED",
        [
            _src("S_INT", _a("K", "NUMBER", 10)),
            _tx("PVT", "PIVOT", _a("K", "NUMBER", 10)),
            _sig("OUT_S", "OUTPUTSIGNATURE", _a("K", "NUMBER", 10, direction="INPUT", expression="PVT.K")),
        ],
        [_c("S_INT", "PVT"), _c("PVT", "OUT_S")],
        is_reusable=True,
    )
    c1 = _mapping("MAP_S1", [_tx("R1", "REUSABLEMAPPING", reusable_mapping_name="RM_PIVOT_SHARED"), _tgt("T1", _a("K", "NUMBER", 10, expression="R1.K"))], [_c("R1", "T1")])
    c2 = _mapping("MAP_S2", [_tx("R2", "REUSABLEMAPPING", reusable_mapping_name="RM_PIVOT_SHARED"), _tgt("T2", _a("K", "NUMBER", 10, expression="R2.K"))], [_c("R2", "T2")])
    res_shared, _ = _convert_all([c1, c2], [rm_pivot_shared])
    for mname in ("MAP_S1", "MAP_S2"):
        r = res_shared[mname]
        assert r.status == "PARTIAL"
        assert "ODI-GEN-007" in _codes(r)
        assert TODO_MARKER in _sql(r, "int_rm_dw__rm_pivot_shared")


def test_cdc_source_lookup_refreshed_var_cycle_and_typeflow_inside_reusable_fail_closed() -> None:
    rm_cdc = _mapping(
        "RM_CDC",
        [
            _src(
                "SRC_JRN",
                _a("ID", "NUMBER", 10),
                knowledge_modules=[KnowledgeModuleIR(km_type="JKM", name="JKM Oracle Simple")],
            ),
            _sig("OUT_S", "OUTPUTSIGNATURE", _a("ID", "NUMBER", 10, direction="INPUT", expression="SRC_JRN.ID")),
        ],
        [_c("SRC_JRN", "OUT_S")],
        is_reusable=True,
    )
    c_cdc = _mapping("MAP_CDC_RM", [_tx("R", "REUSABLEMAPPING", reusable_mapping_name="RM_CDC"), _tgt("T", _a("ID", "NUMBER", 10, expression="R.ID"))], [_c("R", "T")])
    res_cdc = _convert_all([c_cdc], [rm_cdc])[0]["MAP_CDC_RM"]
    assert res_cdc.status == "PARTIAL"
    assert "ODI-GEN-006" in _codes(res_cdc)
    assert any(TODO_MARKER in f.content for f in res_cdc.files)

    rm_lkp = _mapping(
        "RM_LKP",
        [
            _sig("IN_D", "INPUTSIGNATURE", _a("ID", "NUMBER", 10, direction="OUTPUT")),
            _src("REF_L", _a("ID", "NUMBER", 10), _a("VAL")),
            _tx("LKP", "LOOKUP", properties={"LOOKUP_CONDITION": "IN_D.ID = REF_L.ID", "MULTIPLE_MATCH_ROWS": "SELECT_ANY"}),
            _sig("OUT_S", "OUTPUTSIGNATURE", _a("ID", "NUMBER", 10, direction="INPUT", expression="IN_D.ID"), _a("VAL", direction="INPUT", expression="REF_L.VAL")),
        ],
        [_c("IN_D", "LKP", "DRIVER_INPUT"), _c("REF_L", "LKP", "LOOKUP_INPUT"), _c("LKP", "OUT_S")],
        is_reusable=True,
    )
    c_lkp = _mapping(
        "MAP_LKP_RM",
        [
            _src("S", _a("ID", "NUMBER", 10)),
            _tx("R", "REUSABLEMAPPING", _a("ID", "NUMBER", 10, direction="INPUT", expression="S.ID"), reusable_mapping_name="RM_LKP"),
            _tgt("T", _a("ID", "NUMBER", 10, expression="R.ID"), _a("VAL", expression="R.VAL")),
        ],
        [_c("S", "R"), _c("R", "T")],
    )
    res_lkp = _convert_all([c_lkp], [rm_lkp])[0]["MAP_LKP_RM"]
    assert res_lkp.status == "PARTIAL"
    assert {"ODI-GEN-004", "ODI-GEN-007"} <= _codes(res_lkp)
    assert any(TODO_MARKER in f.content for f in res_lkp.files)

    rm_refvar = _mapping(
        "RM_REFVAR",
        [
            _sig("IN_S", "INPUTSIGNATURE", _a("ID", "NUMBER", 10, direction="OUTPUT")),
            _tx("FIL", "FILTER", properties={"FILTER_CONDITION": "IN_S.ID > #PRJ.DYN_CUTOFF"}),
            _sig("OUT_S", "OUTPUTSIGNATURE", _a("ID", "NUMBER", 10, direction="INPUT", expression="IN_S.ID")),
        ],
        [_c("IN_S", "FIL"), _c("FIL", "OUT_S")],
        is_reusable=True,
        variables=[{"name": "DYN_CUTOFF", "scope": "PRJ", "datatype": "N", "default": "0", "refresh_query": "SELECT MAX(ID) FROM CTRL"}],
    )
    c_rv = _mapping(
        "MAP_RV",
        [
            _src("S", _a("ID", "NUMBER", 10)),
            _tx("R", "REUSABLEMAPPING", _a("ID", "NUMBER", 10, direction="INPUT", expression="S.ID"), reusable_mapping_name="RM_REFVAR"),
            _tgt("T", _a("ID", "NUMBER", 10, expression="R.ID")),
        ],
        [_c("S", "R"), _c("R", "T")],
    )
    res_rv = _convert_all([c_rv], [rm_refvar])[0]["MAP_RV"]
    assert res_rv.status == "PARTIAL"
    assert "ODI-GEN-007" in _codes(res_rv)
    assert any(TODO_MARKER in f.content for f in res_rv.files)

    rm_a = _mapping("RM_A", [_tx("CALL_B", "REUSABLEMAPPING", reusable_mapping_name="RM_B"), _sig("OUT_A", "OUTPUTSIGNATURE", _a("K", "NUMBER", 10, direction="INPUT", expression="CALL_B.K"))], [_c("CALL_B", "OUT_A")], is_reusable=True)
    rm_b = _mapping("RM_B", [_tx("CALL_A", "REUSABLEMAPPING", reusable_mapping_name="RM_A"), _sig("OUT_B", "OUTPUTSIGNATURE", _a("K", "NUMBER", 10, direction="INPUT", expression="CALL_A.K"))], [_c("CALL_A", "OUT_B")], is_reusable=True)
    c_cyc = _mapping("MAP_CYC", [_tx("R", "REUSABLEMAPPING", reusable_mapping_name="RM_A"), _tgt("T", _a("K", "NUMBER", 10, expression="R.K"))], [_c("R", "T")])
    assert "ODI-ANA-006" in {d.code for d in assess_mapping(c_cyc, reusable_mappings=[rm_a, rm_b]).diagnostics}
    res_cyc = _convert_all([c_cyc], [rm_a, rm_b])[0]["MAP_CYC"]
    assert res_cyc.status == "PARTIAL"
    assert "ODI-GEN-007" in _codes(res_cyc)
    assert any(TODO_MARKER in f.content for f in res_cyc.files)

    rm_str = _mapping(
        "RM_STR",
        [
            _src("S_STR", _a("CODE", "VARCHAR2", 20)),
            _sig("OUT_S", "OUTPUTSIGNATURE", _a("CODE", "VARCHAR2", 20, direction="INPUT", expression="S_STR.CODE")),
        ],
        [_c("S_STR", "OUT_S")],
        is_reusable=True,
    )
    c_type = _mapping("MAP_TYPE", [_tx("R", "REUSABLEMAPPING", reusable_mapping_name="RM_STR"), _tgt("T", _a("NUM_ID", "NUMBER", 10, expression="R.CODE"))], [_c("R", "T")])
    res_type = _convert_all([c_type], [rm_str])[0]["MAP_TYPE"]
    assert res_type.status == "PARTIAL"
    assert "ODI-GEN-007" in _codes(res_type)
    assert any(TODO_MARKER in f.content for f in res_type.files)

    c_missing = _mapping("MAP_MISS", [_src("S", _a("K", "NUMBER", 10)), _tx("R", "REUSABLEMAPPING", reusable_mapping_name="RM_DOES_NOT_EXIST"), _tgt("T", _a("K", "NUMBER", 10, expression="R.K"))], [_c("S", "R"), _c("R", "T")])
    res_miss = _convert_all([c_missing], [])[0]["MAP_MISS"]
    assert res_miss.status == "PARTIAL"
    assert "ODI-GEN-007" in _codes(res_miss)
    assert any(TODO_MARKER in f.content for f in res_miss.files)


def test_conflicting_bundled_reusable_mappings_still_raise_odi_ing_015(tmp_path: Path) -> None:
    xml_dir = tmp_path / "conflict"
    xml_dir.mkdir()
    rm1 = _wrap_export(
        "\n".join(
            [
                _xml_obj("SnpProject", {"IProject": "1", "ProjectCode": "PRJ", "ProjectName": "PRJ"}),
                _xml_obj("SnpFolder", {"IFolder": "10", "IProject": "1", "FolderName": "DW"}),
                *_build_source_backed_rm_xml_objects(filter_expr="SRC_CUST.STATUS = 'ACTIVE'"),
            ]
        )
    )
    rm2 = _wrap_export(
        "\n".join(
            [
                _xml_obj("SnpProject", {"IProject": "1", "ProjectCode": "PRJ", "ProjectName": "PRJ"}),
                _xml_obj("SnpFolder", {"IFolder": "10", "IProject": "1", "FolderName": "DW"}),
                *_build_source_backed_rm_xml_objects(filter_expr="SRC_CUST.STATUS = 'PENDING'"),
            ]
        )
    )
    (xml_dir / "rm_v1.xml").write_text(rm1, encoding="utf-8")
    (xml_dir / "rm_v2.xml").write_text(rm2, encoding="utf-8")
    corpus = ingest_odi_corpus([xml_dir])
    assert any(d.code == "ODI-ING-015" for d in corpus.diagnostics)


def test_separate_standalone_reusable_mapping_xml_and_snpreumap_definition(tmp_path: Path) -> None:
    xml_dir = tmp_path / "sep"
    xml_dir.mkdir()
    rm_objs = [
        _xml_obj("SnpProject", {"IProject": "1", "ProjectCode": "PRJ", "ProjectName": "PRJ"}),
        _xml_obj("SnpFolder", {"IFolder": "10", "IProject": "1", "FolderName": "DW"}),
        _xml_obj(
            "SnpReuMap",
            {
                "IReuMap": "900",
                "IFolder": "10",
                "IProject": "1",
                "ReuMapName": "RM_ACTIVE_CUST",
                "GlobalId": "gid-rm-active-cust",
            },
        ),
        *_build_source_backed_rm_xml_objects()[1:],
    ]
    (xml_dir / "rm_only.xml").write_text(_wrap_export("\n".join(rm_objs)), encoding="utf-8")
    (xml_dir / "caller1.xml").write_text(
        _build_caller_xml_with_shared_rm(
            map_id="100",
            map_name="MAP_C1",
            map_guid="gid-map-c1",
            fact_table="FCT_C1",
            fact_src_table="SRC_ORDERS",
            fact_id_col="ORD_ID",
            include_rm_definition=False,
        ),
        encoding="utf-8",
    )
    (xml_dir / "caller2.xml").write_text(
        _build_caller_xml_with_shared_rm(
            map_id="200",
            map_name="MAP_C2",
            map_guid="gid-map-c2",
            fact_table="FCT_C2",
            fact_src_table="SRC_TICKETS",
            fact_id_col="TICKET_ID",
            include_rm_definition=False,
        ),
        encoding="utf-8",
    )
    corpus = ingest_odi_corpus([xml_dir])
    assert corpus.files_rejected == 0
    assert len(corpus.reusable_mappings) == 1
    assert corpus.reusable_mappings[0].mapping_name == "RM_ACTIVE_CUST"
    assert len(corpus.mappings) == 2
    results, _ = _convert_all(corpus.mappings, corpus.reusable_mappings)
    assert results["MAP_C1"].status == "CONVERTED"
    assert results["MAP_C2"].status == "CONVERTED"
    assert "ref('int_rm_dw__rm_active_cust')" in _sql(results["MAP_C1"], "int_dw__map_c1")
    assert "ref('int_rm_dw__rm_active_cust')" in _sql(results["MAP_C2"], "int_dw__map_c2")

