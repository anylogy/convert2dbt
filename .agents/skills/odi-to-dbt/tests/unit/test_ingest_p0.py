from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from odi2dbt.analyze.complexity import assess_mapping
from odi2dbt.analyze.graph import build_component_graph
from odi2dbt.cli import _safe_filename
from odi2dbt.ingest.exec_log_loader import OdiExecutionLogIndex, normalize_scenario_name
from odi2dbt.ingest.normalizer import ingest_odi_corpus, normalize_document
from odi2dbt.ingest.package_guard import validate_odi_document
from odi2dbt.ingest.var_parser import VariableStore, extract_referenced_vars, resolve_mapping_vars
from odi2dbt.ingest.xml_loader import OdiXmlLoadError, load_odi_xml
from odi2dbt.models.ir import AttributeIR, ComponentIR, ConnectionIR, KnowledgeModuleIR, MappingIR


def _obj(cls: str, **fields: str) -> str:
    body = "".join(
        f'<Field name="{k}" type="{"com.sunopsis.sql.DbInt" if k.startswith("I") else "java.lang.String"}">'
        f"<![CDATA[{v}]]></Field>"
        for k, v in fields.items()
    )
    return f'<Object class="com.sunopsis.dwg.dbobj.{cls}">{body}</Object>'


def _doc(objs: list[str], enc: str = "ISO-8859-1") -> str:
    return (
        f'<?xml version="1.0" encoding="{enc}"?>\n<SunopsisExport><Admin RepositoryVersion="05.02.02.07"/>'
        + "".join(objs)
        + "</SunopsisExport>"
    )


def _base(extra: list[str], *, project: bool = True) -> list[str]:
    objs = []
    if project:
        objs.append(_obj("SnpProject", IProject="1", ProjectCode="HR", ProjectName="HR"))
    objs += [
        _obj("SnpFolder", IFolder="1", FolderName="F", IProject="1"),
        _obj("SnpMapping", IMapping="1", Name="M1", IFolder="1", IsReusable="N", GlobalId="g-m1"),
    ]
    return objs + extra


def _src_tgt() -> list[str]:
    return [
        _obj("SnpMapComp", IMapComp="10", IOwnerMapping="1", Name="S", TypeName="DATASTORE"),
        _obj("SnpMapComp", IMapComp="13", IOwnerMapping="1", Name="T", TypeName="DATASTORE"),
        _obj("SnpMapCp", IMapCp="100", IOwnerMapComp="10", Name="OUTPUT1", Direction="O"),
        _obj("SnpMapCp", IMapCp="105", IOwnerMapComp="13", Name="INPUT1", Direction="I"),
        _obj("SnpMapAttr", IMapAttr="1000", IOwnerMapCp="100", Name="ID"),
        _obj("SnpMapAttr", IMapAttr="1003", IOwnerMapCp="105", Name="ID"),
        _obj("SnpMapConn", IMapConn="1", IOwnerMapping="1", IStartMapCp="100", IEndMapCp="105"),
    ]


def _write(tmp_path: Path, objs: list[str], name: str = "m.xml", enc: str = "ISO-8859-1") -> Path:
    p = tmp_path / name
    p.write_bytes(_doc(objs, enc).encode("latin-1" if enc.upper().startswith("ISO") else enc))
    return p


def _normalize(tmp_path: Path, objs: list[str], **kw: object):
    return normalize_document(load_odi_xml(_write(tmp_path, objs)), **kw)


def _codes(diags: list) -> set[str]:
    return {d.code for d in diags}


def _target(m: MappingIR) -> ComponentIR:
    return next(c for c in m.components if c.name == "T")


def _two_specs() -> list[str]:
    return [
        _obj("SnpDeploySpec", IDeploySpec="51", IOwnerMapping="1", Name="SpecA"),
        _obj("SnpDeploySpec", IDeploySpec="52", IOwnerMapping="1", Name="SpecB"),
        _obj("SnpTrt", ITrt="900", TrtName="IKM Oracle Insert", TrtType="KI"),
        _obj("SnpTrt", ITrt="901", TrtName="IKM Oracle Merge", TrtType="KI"),
        _obj("SnpPhyNode", IPhyNode="61", IOwnerDs="51", IMapComp="13", ITgtCompKm="900", Name="T"),
        _obj("SnpPhyNode", IPhyNode="62", IOwnerDs="52", IMapComp="13", ITgtCompKm="901", Name="T"),
        _obj(
            "SnpMapProp",
            IMapProp="70",
            IOwnerMapping="1",
            IDeploySpec="52",
            Name="BEGIN_MAPPING_CMD",
            PropType="E",
        ),
        _obj(
            "SnpMapExpr", IMapExpr="71", IOwnerMapProp="70", Txt="ALTER SESSION ENABLE PARALLEL DML"
        ),
        _obj(
            "SnpMapProp",
            IMapProp="72",
            IOwnerMapping="1",
            IDeploySpec="51",
            Name="BEGIN_MAPPING_CMD",
            PropType="E",
        ),
        _obj("SnpMapExpr", IMapExpr="73", IOwnerMapProp="72", Txt="SPEC A ONLY"),
    ]


def test_deploy_spec_selected_by_package_step_and_not_merged(tmp_path: Path) -> None:
    pkg = [
        _obj("SnpPackage", IPackage="7", PackName="PKG", IFolder="1"),
        _obj(
            "SnpStep",
            IStep="1",
            IPackage="7",
            Nno="0",
            StepName="MAP",
            StepType="M",
            IMapping="1",
            IDeploySpec="52",
        ),
    ]
    maps, _, _, diags, ok = _normalize(tmp_path, _base(_src_tgt() + _two_specs() + pkg))
    assert ok
    m = maps[0]
    assert m.deployment_spec == "SpecB"
    assert [k.name for k in _target(m).knowledge_modules] == ["IKM Oracle Merge"]
    assert m.deploy_props == {"BEGIN_MAPPING_CMD": "ALTER SESSION ENABLE PARALLEL DML"}
    assert "ODI-ANA-002" not in _codes(diags)


def test_several_deploy_specs_without_binding_is_error_and_blocks_deterministic(
    tmp_path: Path,
) -> None:
    maps, _, _, diags, _ = _normalize(tmp_path, _base(_src_tgt() + _two_specs()))
    m = maps[0]
    ana = [d for d in diags if d.code == "ODI-ANA-002"]
    assert ana and ana[0].severity.value == "ERROR"
    assert m.deployment_spec is None
    assert _target(m).knowledge_modules == []
    assert m.deploy_props == {}
    rec = assess_mapping(m)
    assert rec.route != "DETERMINISTIC"
    assert "ODI-ANA-009" in _codes(rec.diagnostics)


def test_step_bound_to_missing_spec_is_error(tmp_path: Path) -> None:
    pkg = [
        _obj("SnpPackage", IPackage="7", PackName="PKG", IFolder="1"),
        _obj(
            "SnpStep",
            IStep="1",
            IPackage="7",
            StepName="MAP",
            StepType="M",
            IMapping="1",
            IDeploySpec="99",
        ),
    ]
    maps, _, _, diags, _ = _normalize(tmp_path, _base(_src_tgt() + _two_specs() + pkg))
    assert "ODI-ING-019" in _codes(diags)
    assert _target(maps[0]).knowledge_modules == []


def test_attribute_cp_and_expression_properties_are_captured(tmp_path: Path) -> None:
    extra = _src_tgt() + [
        _obj(
            "SnpMapProp",
            IMapProp="80",
            IOwnerMapping="1",
            IMapAttr="1003",
            Name="KEY_INDICATOR",
            PropValue="true",
        ),
        _obj(
            "SnpMapProp",
            IMapProp="81",
            IOwnerMapping="1",
            IMapAttr="1003",
            Name="UPDATE_INDICATOR",
            PropValue="false",
        ),
        _obj(
            "SnpMapProp",
            IMapProp="82",
            IOwnerMapping="1",
            IMapCp="105",
            Name="JOIN_INPUT_ROLE",
            PropValue="RIGHT",
        ),
        _obj(
            "SnpMapProp",
            IMapProp="83",
            IOwnerMapping="1",
            IMapComp="13",
            Name="FILTER_CONDITION",
            PropType="E",
        ),
        _obj(
            "SnpMapExpr", IMapExpr="84", IOwnerMapProp="83", Txt="S.ID > 0", ParsedTxt="@{R0} > 0"
        ),
        _obj(
            "SnpMapExprRef",
            IMapExprRef="85",
            IOwnerMapExpr="84",
            RefKey="R0",
            IRefMapAttr="1000",
            RefText="S.ID",
        ),
    ]
    maps, *_ = _normalize(tmp_path, _base(extra))
    t = _target(maps[0])
    attr = t.attributes[0]
    assert attr.properties["KEY_INDICATOR"] == "true"
    assert attr.properties["UPDATE_INDICATOR"] == "false"
    assert attr.properties["__cp__"] == "INPUT1"
    assert t.cp_properties == {"INPUT1": {"JOIN_INPUT_ROLE": "RIGHT"}}
    assert t.properties["FILTER_CONDITION"] == "S.ID > 0"
    assert t.property_expressions["FILTER_CONDITION"] == {
        "text": "S.ID > 0",
        "parsed": "@{R0} > 0",
        "refs": {"R0": "S.ID"},
    }


def _set_mapping(exprs: list[str]) -> list[str]:
    return [
        _obj("SnpMapComp", IMapComp="10", IOwnerMapping="1", Name="SRC_A", TypeName="DATASTORE"),
        _obj("SnpMapComp", IMapComp="11", IOwnerMapping="1", Name="SRC_B", TypeName="DATASTORE"),
        _obj("SnpMapComp", IMapComp="12", IOwnerMapping="1", Name="SET_", TypeName="SET"),
        _obj("SnpMapComp", IMapComp="13", IOwnerMapping="1", Name="T", TypeName="DATASTORE"),
        _obj("SnpMapCp", IMapCp="100", IOwnerMapComp="10", Name="OUTPUT1", Direction="O"),
        _obj("SnpMapCp", IMapCp="101", IOwnerMapComp="11", Name="OUTPUT1", Direction="O"),
        _obj(
            "SnpMapCp", IMapCp="102", IOwnerMapComp="12", Name="INPUT1", Direction="I", CpOrder="1"
        ),
        _obj(
            "SnpMapCp", IMapCp="103", IOwnerMapComp="12", Name="INPUT2", Direction="I", CpOrder="2"
        ),
        _obj(
            "SnpMapCp", IMapCp="104", IOwnerMapComp="12", Name="OUTPUT1", Direction="O", CpOrder="3"
        ),
        _obj("SnpMapCp", IMapCp="105", IOwnerMapComp="13", Name="INPUT1", Direction="I"),
        _obj("SnpMapAttr", IMapAttr="1000", IOwnerMapCp="100", Name="AMT"),
        _obj("SnpMapAttr", IMapAttr="1001", IOwnerMapCp="101", Name="AMOUNT_EUR"),
        _obj("SnpMapAttr", IMapAttr="1002", IOwnerMapCp="104", Name="AMT"),
        _obj("SnpMapAttr", IMapAttr="1003", IOwnerMapCp="105", Name="AMT"),
        _obj("SnpMapConn", IMapConn="1", IOwnerMapping="1", IStartMapCp="100", IEndMapCp="102"),
        _obj("SnpMapConn", IMapConn="2", IOwnerMapping="1", IStartMapCp="101", IEndMapCp="103"),
        _obj("SnpMapConn", IMapConn="3", IOwnerMapping="1", IStartMapCp="104", IEndMapCp="105"),
        *exprs,
    ]


def test_set_component_keeps_one_expression_per_input(tmp_path: Path) -> None:
    objs = _set_mapping(
        [
            _obj(
                "SnpMapExpr",
                IMapExpr="1",
                IOwnerMapAttr="1002",
                IMapCp="102",
                Txt="SRC_A.AMT",
                ParsedTxt="@{R0}",
            ),
            _obj(
                "SnpMapExprRef", IMapExprRef="9", IOwnerMapExpr="1", RefKey="R0", IRefMapAttr="1000"
            ),
            _obj(
                "SnpMapExpr",
                IMapExpr="2",
                IOwnerMapAttr="1002",
                IMapCp="103",
                Txt="SRC_B.AMOUNT_EUR * 1.1",
            ),
            _obj("SnpMapExpr", IMapExpr="3", IOwnerMapAttr="1003", Txt="SET_.AMT"),
        ]
    )
    maps, _, _, diags, _ = _normalize(tmp_path, _base(objs))
    set_attr = next(c for c in maps[0].components if c.name == "SET_").attributes[0]
    assert set_attr.expression is None
    assert set_attr.input_expressions["INPUT1"] == {
        "expression": "SRC_A.AMT",
        "parsed_expression": "@{R0}",
        "expr_refs": {"R0": "SRC_A.AMT"},
    }
    assert set_attr.input_expressions["INPUT2"]["expression"] == "SRC_B.AMOUNT_EUR * 1.1"
    assert "ODI-ING-013" not in _codes(diags)


def test_set_missing_input_expression_is_error(tmp_path: Path) -> None:
    objs = _set_mapping(
        [_obj("SnpMapExpr", IMapExpr="1", IOwnerMapAttr="1002", IMapCp="102", Txt="SRC_A.AMT")]
    )
    _, _, _, diags, _ = _normalize(tmp_path, _base(objs))
    assert any(d.code == "ODI-ING-013" and "INPUT2" in d.message for d in diags)


def test_several_expressions_on_non_set_component_is_error(tmp_path: Path) -> None:
    extra = _src_tgt() + [
        _obj("SnpMapExpr", IMapExpr="1", IOwnerMapAttr="1003", Txt="S.ID"),
        _obj("SnpMapExpr", IMapExpr="2", IOwnerMapAttr="1003", Txt="S.ID + 1"),
    ]
    maps, _, _, diags, _ = _normalize(tmp_path, _base(extra))
    attr = _target(maps[0]).attributes[0]
    assert attr.expression is None
    assert len(attr.input_expressions) == 2
    assert "ODI-ING-013" in _codes(diags)


def test_same_named_attributes_are_kept_and_clash_reported(tmp_path: Path) -> None:
    extra = _src_tgt() + [_obj("SnpMapAttr", IMapAttr="1004", IOwnerMapCp="105", Name="ID")]
    maps, _, _, diags, _ = _normalize(tmp_path, _base(extra))
    assert [a.attr_id for a in _target(maps[0]).attributes] == ["1003", "1004"]
    assert "ODI-ING-014" in _codes(diags)


def test_cdata_null_expression_survives_and_bare_null_is_missing(tmp_path: Path) -> None:
    extra = _src_tgt() + [_obj("SnpMapExpr", IMapExpr="3", IOwnerMapAttr="1003", Txt="null")]
    objs = _base(extra)
    objs.append(
        '<Object class="com.sunopsis.dwg.dbobj.SnpMapExpr"><Field name="IMapExpr" type="com.sunopsis.sql.DbInt">'
        '<![CDATA[4]]></Field><Field name="IOwnerMapAttr" type="com.sunopsis.sql.DbInt"><![CDATA[1000]]></Field>'
        '<Field name="Txt" type="java.lang.String">null</Field>'
        '<Field name="IMapCp" type="com.sunopsis.sql.DbInt"><![CDATA[null]]></Field></Object>'
    )
    maps, *_ = _normalize(tmp_path, objs)
    assert _target(maps[0]).attributes[0].expression == "null"
    src = next(c for c in maps[0].components if c.name == "S")
    assert src.attributes[0].expression is None


def test_datatype_from_idatamapref_and_unknown_is_none(tmp_path: Path) -> None:
    objs = [o for o in _src_tgt() if 'IMapAttr"' not in o or "1003" not in o]
    objs += [
        _obj("SnpMapAttr", IMapAttr="1003", IOwnerMapCp="105", Name="ID", IDataMapRef="500"),
        _obj(
            "SnpMapRef",
            IMapRef="500",
            IOwnerMapping="1",
            QualifiedName="ORACLE.NUMBER",
            AdapterIntfType="IDataType",
        ),
    ]
    maps, *_ = _normalize(tmp_path, _base(objs))
    assert _target(maps[0]).attributes[0].datatype == "NUMBER"
    assert next(c for c in maps[0].components if c.name == "S").attributes[0].datatype is None


def test_unresolved_expression_ref_and_connection_are_errors(tmp_path: Path) -> None:
    extra = _src_tgt() + [
        _obj("SnpMapExpr", IMapExpr="3", IOwnerMapAttr="1003", Txt="S.ID", ParsedTxt="@{R0}"),
        _obj("SnpMapExprRef", IMapExprRef="9", IOwnerMapExpr="3", RefKey="R0", IRefMapAttr="4242"),
        _obj("SnpMapConn", IMapConn="2", IOwnerMapping="1", IStartMapCp="100", IEndMapCp="777"),
    ]
    maps, _, _, diags, _ = _normalize(tmp_path, _base(extra))
    by_code = {d.code: d for d in diags}
    assert by_code["ODI-ING-003"].severity.value == "ERROR"
    assert by_code["ODI-ING-010"].severity.value == "ERROR"
    assert _target(maps[0]).attributes[0].expr_refs == {}
    assert assess_mapping(maps[0]).route != "DETERMINISTIC"


def test_unknown_component_type_is_preserved(tmp_path: Path) -> None:
    extra = _src_tgt() + [
        _obj("SnpMapComp", IMapComp="14", IOwnerMapping="1", Name="X", TypeName="Jagged")
    ]
    maps, *_ = _normalize(tmp_path, _base(extra))
    assert next(c for c in maps[0].components if c.name == "X").comp_type == "JAGGED"


def test_project_is_not_guessed(tmp_path: Path) -> None:
    objs = _base(_src_tgt(), project=False)
    objs.append(_obj("SnpProject", IProject="99", ProjectCode="OTHER"))
    maps, _, _, diags, _ = _normalize(tmp_path, objs)
    assert maps[0].project_name is None
    assert "ODI-ING-012" in _codes(diags)


def test_duplicate_object_keys_are_reported(tmp_path: Path) -> None:
    extra = _src_tgt() + [
        _obj("SnpTable", ITable="5", TableName="A"),
        _obj("SnpTable", ITable="5", TableName="B"),
    ]
    _, _, _, diags, _ = _normalize(tmp_path, _base(extra))
    assert "ODI-ING-011" in _codes(diags)


def _mapping(*comps: ComponentIR, conns: list[tuple[str, str]] | None = None) -> MappingIR:
    return MappingIR(
        source_file="x",
        source_sha256="0",
        mapping_name="m",
        components=list(comps),
        connections=[
            ConnectionIR(from_comp=a, from_cp="OUTPUT1", to_comp=b, to_cp="INPUT1")
            for a, b in conns or []
        ],
    )


_SRC = ComponentIR(comp_id="1", name="S", comp_type="DATASTORE", role="SOURCE")
_TGT = ComponentIR(
    comp_id="2",
    name="T",
    comp_type="DATASTORE",
    role="TARGET",
    knowledge_modules=[KnowledgeModuleIR(km_type="IKM", name="IKM Oracle Insert")],
)


@pytest.mark.parametrize(
    "comp_type",
    [
        "SPLITTER",
        "SUBQUERYFILTER",
        "TABLEFUNCTION",
        "PIVOT",
        "UNPIVOT",
        "JAGGED",
        "FLATTEN",
        "REUSABLEMAPPING",
        "UNKNOWN",
    ],
)
def test_unsupported_component_types_never_route_deterministic(comp_type: str) -> None:
    x = ComponentIR(comp_id="3", name="X", comp_type=comp_type)
    rec = assess_mapping(_mapping(_SRC, x, _TGT, conns=[("S", "X"), ("X", "T")]))
    assert rec.route == "HYBRID_LLM"
    assert any(d.code == "ODI-ANA-005" and d.severity.value == "ERROR" for d in rec.diagnostics)


@pytest.mark.parametrize("comp_type", ["FILTER", "EXPRESSION", "DISTINCT", "SORTER", "SORT"])
def test_supported_component_types_stay_deterministic(comp_type: str) -> None:
    x = ComponentIR(comp_id="3", name="X", comp_type=comp_type)
    rec = assess_mapping(_mapping(_SRC, x, _TGT, conns=[("S", "X"), ("X", "T")]))
    assert rec.route == "DETERMINISTIC"
    assert not [d for d in rec.diagnostics if d.severity.value == "ERROR"]


def test_zero_targets_is_error() -> None:
    rec = assess_mapping(_mapping(_SRC))
    assert rec.route == "HYBRID_LLM"
    assert "ODI-ANA-007" in _codes(rec.diagnostics)


def test_dataset_members_feed_dataset_and_defects_are_reported() -> None:
    ds = ComponentIR(comp_id="3", name="DS", comp_type="DATASET")
    a = ComponentIR(
        comp_id="4", name="A", comp_type="DATASTORE", role="SOURCE", owner_component="DS"
    )
    b = ComponentIR(
        comp_id="5", name="B", comp_type="DATASTORE", role="SOURCE", owner_component="DS"
    )
    j = ComponentIR(comp_id="6", name="J", comp_type="JOIN", owner_component="DS")
    g = build_component_graph(
        _mapping(a, b, j, ds, _TGT, conns=[("A", "J"), ("B", "J"), ("DS", "T")])
    )
    assert g.implicit_edges == [("J", "DS")]
    assert g.topo_order.index("J") < g.topo_order.index("DS") < g.topo_order.index("T")
    assert not g.defects

    orphan = ComponentIR(comp_id="7", name="F", comp_type="FILTER")
    g2 = build_component_graph(_mapping(_SRC, orphan, _TGT, conns=[("S", "T")]))
    assert g2.orphan_transforms == ["F"] and g2.dangling_sinks == ["F"]
    rec = assess_mapping(_mapping(_SRC, orphan, _TGT, conns=[("S", "T")]))
    assert "ODI-ANA-006" in _codes(rec.diagnostics) and rec.route == "HYBRID_LLM"


def test_cycle_is_reported() -> None:
    f1 = ComponentIR(comp_id="3", name="F1", comp_type="FILTER")
    f2 = ComponentIR(comp_id="4", name="F2", comp_type="FILTER")
    g = build_component_graph(
        _mapping(_SRC, f1, f2, _TGT, conns=[("S", "F1"), ("F1", "F2"), ("F2", "F1"), ("F2", "T")])
    )
    assert g.has_cycle and set(g.cycle_components) == {"F1", "F2", "T"}


def _log_index(tmp_path: Path, rows: str) -> OdiExecutionLogIndex:
    p = tmp_path / "log.csv"
    p.write_text("SESS_NAME,SESS_STATUS,SESS_BEG\n" + rows, encoding="utf-8")
    idx = OdiExecutionLogIndex(
        lookback_days=365, as_of=datetime(2026, 12, 5, tzinfo=UTC), naive_tz=UTC
    )
    idx.load_paths([p])
    return idx


def _m(name: str, package: str | None = None) -> MappingIR:
    return MappingIR(source_file="x", source_sha256="0", mapping_name=name, package_name=package)


def test_exec_log_matching_statuses_and_timestamps(tmp_path: Path) -> None:
    idx = _log_index(
        tmp_path,
        "MAP_LOAD_CUSTOMER_DIM Version 001,D,2026-11-01 10:00:00\n"
        "LOAD_PAYROLL,M,2026-11-02 10:00:00\n"
        "LOAD_GL,D,05-NOV-26 02:00:00.000000123\n"
        "LOAD_WAITING,W,2026-11-02 10:00:00\n"
        "LOAD_RUNNING,R,2026-11-02 10:00:00\n"
        "PKG_FX,D,2026-11-03T01:00:00Z\n",
    )
    assert normalize_scenario_name("MAP Load Customer Dim") == "MAP_LOAD_CUSTOMER_DIM"
    for name in ("MAP Load Customer Dim", "LOAD_PAYROLL", "LOAD_GL"):
        m, diag = idx.apply_to_mapping(_m(name))
        assert m.activity_status == "ACTIVE" and diag is None, name
    m_gl, _ = idx.apply_to_mapping(_m("LOAD_GL"))
    assert m_gl.last_executed_at == "2026-11-05T02:00:00+00:00"
    m_pkg, _ = idx.apply_to_mapping(_m("MAP_FX", package="PKG FX"))
    assert m_pkg.activity_status == "ACTIVE"
    for name in ("LOAD_WAITING", "LOAD_RUNNING"):
        m, diag = idx.apply_to_mapping(_m(name))
        assert m.activity_status == "DORMANT"
        assert diag is not None and diag.code == "ODI-ING-004" and diag.severity.value == "WARNING"


def test_exec_log_ambiguous_timestamp_and_missing_name_are_unknown(tmp_path: Path) -> None:
    idx = _log_index(tmp_path, "LOAD_FX,D,03/11/2026 02:00:00\nLOAD_N,D,1700000000\n")
    assert [d.code for d in idx.diagnostics] == ["ODI-ING-018"]
    assert idx.diagnostics[0].severity.value == "ERROR"
    m, diag = idx.apply_to_mapping(_m("LOAD_FX"))
    assert m.activity_status == "UNKNOWN" and diag is not None and diag.code == "ODI-ING-017"
    m2, diag2 = idx.apply_to_mapping(_m("NEVER_LOGGED"))
    assert m2.activity_status == "UNKNOWN" and diag2 is not None and diag2.code == "ODI-ING-017"


def test_dormant_assessment_needs_approval_and_still_reports_errors() -> None:
    m = _mapping(_SRC).model_copy(update={"activity_status": "DORMANT"})
    rec = assess_mapping(m)
    assert rec.route == "SKIP_DORMANT"
    assert rec.approval_required is True
    assert rec.active_route == "HYBRID_LLM"
    assert {"ODI-ANA-007", "ODI-ANA-008"} <= _codes(rec.diagnostics)


def _mapping_obj(name: str) -> str:
    return (
        '<Object class="com.sunopsis.dwg.dbobj.SnpMapping"><Field name="Name" type="java.lang.String">'
        f'<![CDATA[{name}]]></Field><Field name="IMapping" type="com.sunopsis.sql.DbInt">1</Field></Object>'
    )


def test_doctype_is_rejected(tmp_path: Path) -> None:
    p = tmp_path / "d.xml"
    p.write_bytes(
        b'<?xml version="1.0"?><!DOCTYPE r [<!ENTITY e "X">]><SunopsisExport>'
        + _mapping_obj("&e;").encode()
        + b"</SunopsisExport>"
    )
    with pytest.raises(OdiXmlLoadError, match="DOCTYPE"):
        load_odi_xml(p)


@pytest.mark.parametrize(
    ("declared", "codec"),
    [("ISO8859_9", "iso8859_9"), ("Cp1254", "cp1254"), ("ISO8859_15", "iso8859_15")],
)
def test_java_encoding_aliases(tmp_path: Path, declared: str, codec: str) -> None:
    p = tmp_path / "e.xml"
    p.write_bytes(
        f'<?xml version="1.0" encoding="{declared}"?><SunopsisExport>{_mapping_obj("MÜŞTERİ_Ç")}</SunopsisExport>'.encode(
            codec, errors="replace"
        )
    )
    doc = load_odi_xml(p)
    expected = "MÜŞTERİ_Ç".encode(codec, errors="replace").decode(codec)
    assert doc.get_objects("SnpMapping")[0]["Name"] == expected


def test_c1_controls_warn_and_bom_wins(tmp_path: Path) -> None:
    p = tmp_path / "c1.xml"
    p.write_bytes(
        (
            '<?xml version="1.0" encoding="ISO8859_1"?><SunopsisExport>'
            + _mapping_obj("€")
            + "</SunopsisExport>"
        ).encode("cp1252")
    )
    assert "ODI-ING-009" in _codes(load_odi_xml(p).diagnostics)
    b = tmp_path / "bom.xml"
    b.write_bytes(
        b"\xef\xbb\xbf"
        + (
            '<?xml version="1.0" encoding="ISO8859_1"?><SunopsisExport>'
            + _mapping_obj("Ş")
            + "</SunopsisExport>"
        ).encode()
    )
    doc = load_odi_xml(b)
    assert doc.encoding == "UTF-8" and doc.get_objects("SnpMapping")[0]["Name"] == "Ş"


def test_size_cap_and_field_child_nodes_reject(tmp_path: Path) -> None:
    p = tmp_path / "s.xml"
    p.write_bytes(b"<SunopsisExport>" + _mapping_obj("A").encode() + b"</SunopsisExport>")
    with pytest.raises(OdiXmlLoadError, match="cap"):
        load_odi_xml(p, max_bytes=10)
    c = tmp_path / "c.xml"
    c.write_bytes(
        b'<SunopsisExport><Object class="x.SnpMapping"><Field name="Name">A<b>X</b></Field></Object></SunopsisExport>'
    )
    with pytest.raises(OdiXmlLoadError, match="child nodes"):
        load_odi_xml(c)


def test_corpus_rejects_bad_file_and_continues(tmp_path: Path) -> None:
    good = _write(tmp_path, _base(_src_tgt()), "good.xml")
    bad = tmp_path / "bad.xml"
    bad.write_bytes(b'<?xml version="1.0" encoding="NOPE_42"?><SunopsisExport/>')
    corpus = ingest_odi_corpus([good, bad])
    assert corpus.files_parsed == 2 and corpus.files_rejected == 1
    assert len(corpus.mappings) == 1
    assert any(
        d.code == "ODI-ING-007" and d.source_artifact == "bad.xml" for d in corpus.diagnostics
    )


def test_duplicate_artifact_ids_are_errors(tmp_path: Path) -> None:
    a = _write(tmp_path, _base(_src_tgt()), "a.xml")
    other = _obj("SnpMapAttr", IMapAttr="1004", IOwnerMapCp="105", Name="NAME")
    b = _write(tmp_path, _base([*_src_tgt(), other]), "b.xml")
    corpus = ingest_odi_corpus([a, b])
    assert "ODI-ING-015" in _codes(corpus.diagnostics)
    assert all("ODI-ING-015" in _codes(m.ingest_diagnostics) for m in corpus.mappings)


def test_safe_filename_transliterates_and_does_not_collide() -> None:
    assert _safe_filename("İŞ", "ÇALIŞAN").startswith("IS__CALISAN__")
    assert _safe_filename("F", "Load-1") != _safe_filename("F", "Load 1")
    assert _safe_filename("F", "X", "gid-1") != _safe_filename("F", "X", "gid-2")


def _var_mapping(expr: str, variables: list[dict[str, str]] | None = None) -> MappingIR:
    return MappingIR(
        source_file="x",
        source_sha256="0",
        project_name="HR",
        mapping_name="M",
        variables=variables or [],
        components=[
            ComponentIR(
                comp_id="1",
                name="F",
                comp_type="FILTER",
                attributes=[AttributeIR(attr_id="1", name="A", expression=expr)],
            )
        ],
    )


def test_variable_qualifiers_binds_and_comments() -> None:
    s = VariableStore()
    s.load_text("[global]\nLOAD_DATE=2020-01-01\n[HR]\nLOAD_DATE=2026-12-01\n#OTHER.X=commented\n")
    r, d = resolve_mapping_vars(_var_mapping("#GLOBAL.LOAD_DATE"), s)
    assert r == {"#GLOBAL.LOAD_DATE": "2020-01-01"} and not d
    r, d = resolve_mapping_vars(_var_mapping(":HR.LOAD_DATE"), s)
    assert r == {":HR.LOAD_DATE": "2026-12-01"}
    r, d = resolve_mapping_vars(_var_mapping("#OTHER.LOAD_DATE"), s)
    assert r == {} and [x.code for x in d] == ["ODI-ING-002"] and d[0].severity.value == "ERROR"
    r, d = resolve_mapping_vars(_var_mapping("#OTHER.X"), s)
    assert r == {}
    assert (
        extract_referenced_vars(
            _var_mapping("CASE WHEN X = '#N/A' THEN TO_CHAR(D, 'HH24:MI:SS') END")
        )
        == []
    )
    assert extract_referenced_vars(_var_mapping("TO_DATE('#HR.LOAD_DATE', 'YYYYMMDD')")) == [
        "#HR.LOAD_DATE"
    ]
    assert extract_referenced_vars(_var_mapping(":HR.SEQ_CUST_NEXTVAL")) == []


def test_unqualified_reference_does_not_fall_back_to_global() -> None:
    s = VariableStore()
    s.load_text("[global]\nV=1\n")
    r, d = resolve_mapping_vars(_var_mapping("#V"), s)
    assert r == {} and [x.code for x in d] == ["ODI-ING-002"]


def test_snpvar_project_scope_defaults_and_refresh_query(tmp_path: Path) -> None:
    extra = _src_tgt() + [
        _obj("SnpMapExpr", IMapExpr="3", IOwnerMapAttr="1003", Txt="#HR.CUTOFF + #GLOBAL.N"),
        _obj(
            "SnpVar",
            IVar="1",
            VarName="CUTOFF",
            IProject="1",
            VarDatatype="D",
            DefDate="2026-01-01",
            ITxtVarIn="77",
        ),
        _obj("SnpTxtHeader", ITxt="77", Txt="SELECT MAX(D) FROM T"),
        _obj("SnpVar", IVar="2", VarName="N", VarDatatype="N", DefN="5"),
        _obj("SnpVar", IVar="3", VarName="FOREIGN", IProject="99", VarDatatype="A", DefV="x"),
    ]
    maps, *_ = _normalize(tmp_path, _base(extra))
    m = maps[0]
    names = {v["name"]: v for v in m.variables}
    assert set(names) == {"CUTOFF", "N"}
    assert (
        names["CUTOFF"]["scope"] == "HR"
        and names["CUTOFF"]["refresh_query"] == "SELECT MAX(D) FROM T"
    )
    assert m.resolved_vars == {"#HR.CUTOFF": "2026-01-01", "#GLOBAL.N": "5"}


@pytest.mark.parametrize(
    "steps",
    [
        [("1", "T", "2"), ("2", "M", None)],
        [("1", "M", "2"), ("2", "SE", None)],
        [("1", "M", "2"), ("2", "VE", "1")],
        [("1", "M", "9")],
    ],
)
def test_package_guard_rejects_non_variable_steps_and_loops(
    tmp_path: Path, steps: list[tuple[str, str, str | None]]
) -> None:
    objs = [_obj("SnpPackage", IPackage="7", PackName="PKG", IFolder="1")]
    for sid, stype, nxt in steps:
        fields = {"IStep": sid, "IPackage": "7", "StepName": f"S{sid}", "StepType": stype}
        if stype == "M":
            fields["IMapping"] = "1"
        if nxt:
            fields["OkNextStep"] = nxt
        objs.append(_obj("SnpStep", **fields))
    guard = validate_odi_document(load_odi_xml(_write(tmp_path, _base(_src_tgt() + objs))))
    assert not guard.accepted
    assert [d.code for d in guard.diagnostics] == ["ODI-ING-016"]


def test_package_guard_requires_mapping_step_imapping(tmp_path: Path) -> None:
    objs = [
        _obj("SnpPackage", IPackage="7", PackName="PKG", IFolder="1"),
        _obj("SnpStep", IStep="1", IPackage="7", StepName="MAP", StepType="M"),
    ]
    guard = validate_odi_document(load_odi_xml(_write(tmp_path, _base(_src_tgt() + objs))))
    assert not guard.accepted and [d.code for d in guard.diagnostics] == ["ODI-ING-005"]


def test_package_guard_accepts_variable_steps(tmp_path: Path) -> None:
    objs = [
        _obj("SnpPackage", IPackage="7", PackName="PKG", IFolder="1"),
        _obj("SnpStep", IStep="1", IPackage="7", StepName="REFRESH", StepType="VR", OkNextStep="2"),
        _obj("SnpStep", IStep="2", IPackage="7", StepName="MAP", StepType="M", IMapping="1"),
    ]
    guard = validate_odi_document(load_odi_xml(_write(tmp_path, _base(_src_tgt() + objs))))
    assert guard.accepted
