from __future__ import annotations

import io
import json
import re
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any
from xml.sax.saxutils import escape

import duckdb
import pytest
import yaml
from pydantic import ValidationError
from signing_helpers import presigned_approve

from odi2dbt.cli import main
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult
from odi2dbt.convert.expr_translator import TODO_MARKER
from odi2dbt.ingest.var_parser import find_referenced_refreshed_vars, resolve_mapping_vars
from odi2dbt.models.config import OverridesConfig, ProjectConfig
from odi2dbt.models.diagnostics import ErrorSeverity
from odi2dbt.models.ir import AttributeIR, ComponentIR, ConnectionIR, KnowledgeModuleIR, MappingIR
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal
from odi2dbt.validate.static_validator import validate_dbt_project_static

_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Insert",
    options={"TRUNCATE_TARGET_TABLE": "true"},
)


def _attr(
    name: str,
    datatype: str | None = "NUMBER",
    length: int | None = 10,
    **kw: Any,
) -> AttributeIR:
    return AttributeIR(attr_id=f"id_{name}", name=name, datatype=datatype, length=length, **kw)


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


def _tgt(
    name: str,
    *cols: AttributeIR,
    kms: list[KnowledgeModuleIR] | None = None,
) -> ComponentIR:
    return ComponentIR(
        comp_id=name,
        name=name,
        comp_type="DATASTORE",
        role="TARGET",
        model_name="TGTM",
        table_name=name,
        attributes=list(cols),
        knowledge_modules=kms if kms is not None else [_IKM_TRUNC],
    )


def _tx(name: str, ctype: str, *cols: AttributeIR, **kw: Any) -> ComponentIR:
    return ComponentIR(
        comp_id=name,
        name=name,
        comp_type=ctype,
        role="TRANSFORM",
        attributes=list(cols),
        **kw,
    )


def _conn(src: str, dst: str, to_cp: str = "INPUT1") -> ConnectionIR:
    return ConnectionIR(from_comp=src, from_cp="OUTPUT1", to_comp=dst, to_cp=to_cp)


def _filter_mapping(
    filter_expr: str,
    *,
    variables: list[dict[str, str]],
    project_name: str | None = "HR",
    resolved_vars: dict[str, str] | None = None,
) -> MappingIR:
    return MappingIR(
        source_file="issue20.xml",
        source_sha256="b" * 64,
        project_name=project_name,
        folder_name="HR_FLD",
        mapping_name="MAP_REFRESH",
        source_technologies=["oracle"],
        variables=variables,
        resolved_vars=resolved_vars or {},
        components=[
            _src("EMP", _attr("EMP_ID"), _attr("SAL")),
            _tx("FIL", "FILTER", properties={"FILTER_CONDITION": filter_expr}),
            _tgt(
                "T_EMP",
                _attr("EMP_ID", expression="EMP.EMP_ID"),
                _attr("SAL", expression="EMP.SAL"),
            ),
        ],
        connections=[_conn("EMP", "FIL"), _conn("FIL", "T_EMP")],
    )


def _convert(
    mapping: MappingIR,
    *,
    overrides: OverridesConfig | None = None,
    dialect: str = "duckdb",
) -> ConversionResult:
    ov = overrides or OverridesConfig()
    proposal = build_hierarchy_proposal(mapping, target_dialect=dialect, overrides=ov)
    return DeterministicOdiEngine().convert(
        mapping,
        proposal,
        ProjectConfig(target_dialect=dialect, overrides=ov),
    )


def _sql(res: ConversionResult, stem: str) -> str:
    return next(f.content for f in res.files if Path(f.relative_path).stem == stem)


def _run_with_vars(
    res: ConversionResult,
    rows: list[tuple[int, int]],
    runtime_vars: dict[str, str],
) -> list[tuple[Any, ...]]:
    con = duckdb.connect()
    con.execute("create table srcm__emp (EMP_ID integer, SAL integer)")
    con.executemany("insert into srcm__emp values (?, ?)", rows)
    sql_files = {Path(f.relative_path).stem: f for f in res.files if f.file_kind == "sql_model"}
    order = sorted(
        sql_files,
        key=lambda n: (0 if n.startswith("stg_") else 1 if n.startswith("int_") else 2),
    )
    for name in order:
        sql = sql_files[name].content
        sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.S)
        sql = re.sub(r"\{\{\s*ref\('([^']+)'\)\s*\}\}", r"\1", sql)
        sql = re.sub(r"""\{\{\s*source\(["']([^"']+)["'],\s*["']([^"']+)["']\)\s*\}\}""", r"\1__\2", sql)
        sql = re.sub(
            r"\{\{\s*var\('([^']+)'\)\s*\}\}",
            lambda m: runtime_vars[m.group(1)],
            sql,
        )
        assert "{{" not in sql and "{%" not in sql, sql
        con.execute(f"create view {name} as {sql}")
    return sorted(con.execute("select * from t_emp").fetchall())


def test_static_variable_converts_without_override() -> None:
    mapping = _filter_mapping(
        "EMP.SAL >= #HR.MIN_SAL",
        variables=[
            {
                "name": "MIN_SAL",
                "scope": "HR",
                "datatype": "N",
                "default": "100",
                "refresh_query": "",
            }
        ],
        resolved_vars={"#HR.MIN_SAL": "100"},
    )
    res = _convert(mapping)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert not any(d.severity == ErrorSeverity.ERROR for d in res.diagnostics)
    mart_sql = _sql(res, "t_emp")
    assert "{{ var('hr_min_sal') }}" in mart_sql
    assert TODO_MARKER not in mart_sql
    assert _run_with_vars(res, [(1, 50), (2, 150)], {"hr_min_sal": "100"}) == [(2, 150)]


def test_whitespace_only_refresh_query_is_treated_as_static() -> None:
    mapping = _filter_mapping(
        "EMP.SAL >= #HR.MIN_SAL",
        variables=[
            {
                "name": "MIN_SAL",
                "scope": "HR",
                "datatype": "N",
                "default": "100",
                "refresh_query": "   \n\t  ",
            }
        ],
        resolved_vars={"#HR.MIN_SAL": "100"},
    )
    assert find_referenced_refreshed_vars(mapping) == {}
    res = _convert(mapping)
    assert res.status == "CONVERTED"
    assert "{{ var('hr_min_sal') }}" in _sql(res, "t_emp")


def test_refreshed_variable_without_override_is_blocked_even_with_var_defaults() -> None:
    mapping = _filter_mapping(
        "EMP.SAL >= #HR.CUTOFF_SAL",
        variables=[
            {
                "name": "CUTOFF_SAL",
                "scope": "HR",
                "datatype": "N",
                "default": "100",
                "refresh_query": "SELECT AVG(SAL) FROM HR.EMP",
            }
        ],
        resolved_vars={"#HR.CUTOFF_SAL": "100"},
    )
    for ov in (None, OverridesConfig(var_defaults={"HR.CUTOFF_SAL": "100"})):
        res = _convert(mapping, overrides=ov)
        assert res.status == "PARTIAL"
        errors = [d for d in res.diagnostics if d.severity == ErrorSeverity.ERROR]
        assert any(
            d.code == "ODI-GEN-007"
            and "#HR.CUTOFF_SAL" in d.message
            and "SELECT AVG(SAL) FROM HR.EMP" in d.message
            and "refreshed_var_overrides" in d.message
            for d in errors
        ), [d.message for d in errors]
        mart_sql = _sql(res, "t_emp")
        assert TODO_MARKER in mart_sql
        assert "{{ var('hr_cutoff_sal') }}" not in mart_sql


def test_refreshed_variable_with_override_converts_and_uses_declared_dbt_var() -> None:
    mapping = _filter_mapping(
        "EMP.SAL >= #HR.CUTOFF_SAL",
        variables=[
            {
                "name": "CUTOFF_SAL",
                "scope": "HR",
                "datatype": "N",
                "default": "100",
                "refresh_query": "SELECT AVG(SAL) FROM HR.EMP",
            }
        ],
        resolved_vars={"#HR.CUTOFF_SAL": "100"},
    )
    ov = OverridesConfig(refreshed_var_overrides={"HR.CUTOFF_SAL": "runtime_cutoff_sal"})
    res = _convert(mapping, overrides=ov)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert not any(d.severity == ErrorSeverity.ERROR for d in res.diagnostics)
    mart_sql = _sql(res, "t_emp")
    assert "{{ var('runtime_cutoff_sal') }}" in mart_sql
    assert "{{ var('hr_cutoff_sal') }}" not in mart_sql
    assert TODO_MARKER not in mart_sql
    assert _run_with_vars(res, [(1, 80), (2, 200)], {"runtime_cutoff_sal": "120"}) == [(2, 200)]


def test_refreshed_variable_override_accepts_hash_prefix_and_same_var_name() -> None:
    mapping = _filter_mapping(
        "EMP.SAL >= #HR.CUTOFF_SAL",
        variables=[
            {
                "name": "CUTOFF_SAL",
                "scope": "HR",
                "datatype": "N",
                "default": "100",
                "refresh_query": "SELECT MAX(SAL) FROM HR.EMP",
            }
        ],
    )
    ov = OverridesConfig(refreshed_var_overrides={"#HR.CUTOFF_SAL": "hr_cutoff_sal"})
    res = _convert(mapping, overrides=ov)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "{{ var('hr_cutoff_sal') }}" in _sql(res, "t_emp")


def test_declared_but_unused_refreshed_variable_does_not_block() -> None:
    mapping = _filter_mapping(
        "EMP.SAL >= #HR.STATIC_MIN",
        variables=[
            {
                "name": "STATIC_MIN",
                "scope": "HR",
                "datatype": "N",
                "default": "100",
                "refresh_query": "",
            },
            {
                "name": "UNUSED_REFRESH",
                "scope": "HR",
                "datatype": "D",
                "default": "2026-01-01",
                "refresh_query": "SELECT SYSDATE FROM DUAL",
            },
        ],
        resolved_vars={"#HR.STATIC_MIN": "100"},
    )
    assert find_referenced_refreshed_vars(mapping) == {}
    res = _convert(mapping)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "{{ var('hr_static_min') }}" in _sql(res, "t_emp")


def test_refreshed_variable_scope_isolation_between_project_and_global() -> None:
    variables = [
        {
            "name": "CUTOFF",
            "scope": "GLOBAL",
            "datatype": "N",
            "default": "10",
            "refresh_query": "SELECT MAX(N) FROM G",
        },
        {
            "name": "CUTOFF",
            "scope": "HR",
            "datatype": "N",
            "default": "20",
            "refresh_query": "",
        },
    ]
    for expr in ("EMP.SAL >= #HR.CUTOFF", "EMP.SAL >= #CUTOFF"):
        res = _convert(_filter_mapping(expr, variables=variables, project_name="HR"))
        assert res.status == "CONVERTED", [d.message for d in res.diagnostics]

    global_map = _filter_mapping("EMP.SAL >= #GLOBAL.CUTOFF", variables=variables, project_name="HR")
    wrong_ov = OverridesConfig(refreshed_var_overrides={"HR.CUTOFF": "runtime_cutoff"})
    res_blocked = _convert(global_map, overrides=wrong_ov)
    assert res_blocked.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-007" for d in res_blocked.diagnostics)

    right_ov = OverridesConfig(refreshed_var_overrides={"GLOBAL.CUTOFF": "global_runtime_cutoff"})
    res_ok = _convert(global_map, overrides=right_ov)
    assert res_ok.status == "CONVERTED", [d.message for d in res_ok.diagnostics]
    assert "{{ var('global_runtime_cutoff') }}" in _sql(res_ok, "t_emp")


def test_unqualified_refreshed_var_matches_project_override() -> None:
    mapping = _filter_mapping(
        "EMP.SAL >= #CUTOFF",
        project_name="HR",
        variables=[
            {
                "name": "CUTOFF",
                "scope": "HR",
                "datatype": "N",
                "default": "50",
                "refresh_query": "SELECT MIN(SAL) FROM HR.EMP",
            }
        ],
    )
    res_blocked = _convert(mapping)
    assert res_blocked.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-007" for d in res_blocked.diagnostics)

    ov = OverridesConfig(refreshed_var_overrides={"HR.CUTOFF": "hr_runtime_cutoff"})
    res_ok = _convert(mapping, overrides=ov)
    assert res_ok.status == "CONVERTED", [d.message for d in res_ok.diagnostics]
    assert "{{ var('hr_runtime_cutoff') }}" in _sql(res_ok, "t_emp")


def test_refreshed_var_rewrite_does_not_corrupt_prefix_sharing_static_var() -> None:
    mapping = MappingIR(
        source_file="prefix.xml",
        source_sha256="c" * 64,
        project_name="HR",
        folder_name="HR_FLD",
        mapping_name="MAP_PREFIX",
        source_technologies=["oracle"],
        variables=[
            {
                "name": "CUTOFF",
                "scope": "HR",
                "datatype": "N",
                "default": "10",
                "refresh_query": "SELECT MAX(X) FROM T",
            },
            {
                "name": "CUTOFF_2",
                "scope": "HR",
                "datatype": "N",
                "default": "5",
                "refresh_query": "",
            },
        ],
        components=[
            _src("EMP", _attr("EMP_ID"), _attr("SAL")),
            _tgt(
                "T_EMP",
                _attr("EMP_ID", expression="EMP.EMP_ID"),
                _attr("SAL", expression="EMP.SAL + #HR.CUTOFF + #HR.CUTOFF_2"),
            ),
        ],
        connections=[_conn("EMP", "T_EMP")],
    )
    ov = OverridesConfig(refreshed_var_overrides={"HR.CUTOFF": "dag_cutoff"})
    res = _convert(mapping, overrides=ov)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    mart_sql = _sql(res, "t_emp")
    assert "{{ var('dag_cutoff') }}" in mart_sql
    assert "{{ var('hr_cutoff_2') }}" in mart_sql


def test_refreshed_var_in_km_option_blocks_without_override() -> None:
    km_with_var = KnowledgeModuleIR(
        km_type="IKM",
        name="IKM Oracle Insert",
        options={"TRUNCATE_TARGET_TABLE": "true", "CUSTOM_FILTER": "DT >= #HR.CUTOFF"},
    )
    mapping = MappingIR(
        source_file="km_var.xml",
        source_sha256="d" * 64,
        project_name="HR",
        folder_name="HR_FLD",
        mapping_name="MAP_KM_VAR",
        source_technologies=["oracle"],
        variables=[
            {
                "name": "CUTOFF",
                "scope": "HR",
                "datatype": "D",
                "default": "2026-01-01",
                "refresh_query": "SELECT MAX(D) FROM T",
            }
        ],
        components=[
            _src("EMP", _attr("EMP_ID")),
            _tgt("T_EMP", _attr("EMP_ID", expression="EMP.EMP_ID"), kms=[km_with_var]),
        ],
        connections=[_conn("EMP", "T_EMP")],
    )
    res_blocked = _convert(mapping)
    assert res_blocked.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-007" and "#HR.CUTOFF" in d.message for d in res_blocked.diagnostics)

    ov = OverridesConfig(refreshed_var_overrides={"HR.CUTOFF": "runtime_cutoff"})
    res_ok = _convert(mapping, overrides=ov)
    assert res_ok.status == "CONVERTED", [d.message for d in res_ok.diagnostics]


def test_resolve_mapping_vars_does_not_require_static_default_for_refreshed_var() -> None:
    mapping = _filter_mapping(
        "EMP.SAL >= #HR.CUTOFF AND EMP.EMP_ID > #HR.UNBOUND_STATIC",
        variables=[
            {
                "name": "CUTOFF",
                "scope": "HR",
                "datatype": "N",
                "default": "",
                "refresh_query": "SELECT MAX(SAL) FROM HR.EMP",
            },
            {
                "name": "UNBOUND_STATIC",
                "scope": "HR",
                "datatype": "N",
                "default": "",
                "refresh_query": "",
            },
        ],
    )
    resolved, diags = resolve_mapping_vars(mapping, store=None)
    assert resolved == {}
    assert [d.code for d in diags] == ["ODI-ING-002"]
    assert "#HR.UNBOUND_STATIC" in diags[0].message


@pytest.mark.parametrize(
    "bad_overrides",
    [
        {"HR.CUTOFF": ""},
        {"HR.CUTOFF": "   "},
        {"HR.CUTOFF": "123_bad"},
        {"HR.CUTOFF": "bad') or ('1'=='1"},
        {"": "valid_var"},
        {"#": "valid_var"},
        {"HR.CUTOFF": "var_a", "#hr.cutoff": "var_b"},
    ],
)
def test_overrides_config_rejects_invalid_refreshed_var_overrides(
    bad_overrides: dict[str, str],
) -> None:
    with pytest.raises(ValidationError):
        OverridesConfig(refreshed_var_overrides=bad_overrides)


def _xml_obj(cls: str, **fields: str) -> str:
    body = "".join(
        f'<Field name="{escape(k)}" type="java.lang.String"><![CDATA[{v}]]></Field>'
        for k, v in fields.items()
    )
    return f'<Object class="com.sunopsis.dwg.dbobj.{cls}">{body}</Object>'


def _run_cli_json(argv: list[str]) -> tuple[int, dict[str, Any]]:
    out = io.StringIO()
    err = io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        rc = main(argv)
    raw = out.getvalue().strip()
    return rc, (json.loads(raw) if raw else {})


def test_end_to_end_cli_refreshed_variable_blocked_then_allowed_with_override(
    tmp_path: Path,
) -> None:
    xml_objs = [
        _xml_obj("SnpProject", IProject="1", ProjectCode="HR", ProjectName="HR"),
        _xml_obj("SnpFolder", IFolder="1", FolderName="HR_FLD", IProject="1"),
        _xml_obj("SnpMapping", IMapping="1", Name="M_REFRESH", IFolder="1", IsReusable="N"),
        _xml_obj("SnpModel", IMod="10", ModName="HR_SRC", CodMod="HR_SRC"),
        _xml_obj("SnpTable", ITable="10", TableName="EMP", IMod="10"),
        _xml_obj("SnpTable", ITable="20", TableName="TGT_EMP", IMod="10"),
        _xml_obj("SnpCol", ICol="101", ColName="EMP_ID", ITable="10", SourceDt="NUMBER", Longc="10"),
        _xml_obj("SnpCol", ICol="102", ColName="SAL", ITable="10", SourceDt="NUMBER", Longc="10"),
        _xml_obj("SnpCol", ICol="201", ColName="EMP_ID", ITable="20", SourceDt="NUMBER", Longc="10"),
        _xml_obj("SnpCol", ICol="202", ColName="SAL", ITable="20", SourceDt="NUMBER", Longc="10"),
        _xml_obj(
            "SnpMapComp",
            IMapComp="100",
            IOwnerMapping="1",
            Name="EMP",
            TypeName="DATASTORE",
            IMapRef="10",
        ),
        _xml_obj("SnpMapComp", IMapComp="200", IOwnerMapping="1", Name="FIL", TypeName="FILTER"),
        _xml_obj(
            "SnpMapComp",
            IMapComp="300",
            IOwnerMapping="1",
            Name="TGT_EMP",
            TypeName="DATASTORE",
            IMapRef="20",
        ),
        _xml_obj("SnpMapRef", IMapRef="10", IRefId="10", RefType="SnpTable"),
        _xml_obj("SnpMapRef", IMapRef="20", IRefId="20", RefType="SnpTable"),
        _xml_obj("SnpMapCp", IMapCp="1001", IOwnerMapComp="100", Name="OUTPUT1", Direction="O"),
        _xml_obj("SnpMapCp", IMapCp="2001", IOwnerMapComp="200", Name="INPUT1", Direction="I"),
        _xml_obj("SnpMapCp", IMapCp="2002", IOwnerMapComp="200", Name="OUTPUT1", Direction="O"),
        _xml_obj("SnpMapCp", IMapCp="3001", IOwnerMapComp="300", Name="INPUT1", Direction="I"),
        _xml_obj(
            "SnpMapConn",
            IMapConn="1",
            IOwnerMapping="1",
            IStartMapCp="1001",
            IEndMapCp="2001",
        ),
        _xml_obj(
            "SnpMapConn",
            IMapConn="2",
            IOwnerMapping="1",
            IStartMapCp="2002",
            IEndMapCp="3001",
        ),
        _xml_obj("SnpMapAttr", IMapAttr="1010", IOwnerMapCp="1001", Name="EMP_ID", SourceDt="NUMBER", Length="10"),
        _xml_obj("SnpMapAttr", IMapAttr="1011", IOwnerMapCp="1001", Name="SAL", SourceDt="NUMBER", Length="10"),
        _xml_obj("SnpMapAttr", IMapAttr="3010", IOwnerMapCp="3001", Name="EMP_ID", SourceDt="NUMBER", Length="10"),
        _xml_obj("SnpMapAttr", IMapAttr="3011", IOwnerMapCp="3001", Name="SAL", SourceDt="NUMBER", Length="10"),
        _xml_obj("SnpMapExpr", IMapExpr="1", IOwnerMapAttr="3010", Txt="EMP.EMP_ID"),
        _xml_obj("SnpMapExpr", IMapExpr="2", IOwnerMapAttr="3011", Txt="EMP.SAL"),
        _xml_obj(
            "SnpMapProp",
            IMapProp="1",
            IOwnerMapping="1",
            IMapComp="200",
            Name="FILTER_CONDITION",
            PropValue="EMP.SAL >= #HR.CUTOFF",
        ),
        _xml_obj("SnpDeploySpec", IDeploySpec="1", IOwnerMapping="1", Name="Default"),
        _xml_obj(
            "SnpTrt",
            ITrt="50",
            TrtName="IKM Oracle Insert",
            TrtType="KI",
        ),
        _xml_obj("SnpUserExit", IUe="1", ITrt="50", UeName="TRUNCATE_TARGET_TABLE", ShortValue="true"),
        _xml_obj("SnpPhyNode", IPhyNode="1", IOwnerDs="1", Name="TGT_EMP", IMapComp="300", ITgtCompKm="50"),
        _xml_obj(
            "SnpVar",
            IVar="1",
            VarName="CUTOFF",
            IProject="1",
            VarDatatype="N",
            ITxtVarIn="77",
        ),
        _xml_obj("SnpTxtHeader", ITxt="77", Txt="SELECT AVG(SAL) FROM HR.EMP"),
    ]
    xml_path = tmp_path / "export.xml"
    xml_path.write_text(
        '<?xml version="1.0" encoding="UTF-8"?><SunopsisExport>'
        + "".join(xml_objs)
        + "</SunopsisExport>",
        encoding="utf-8",
    )

    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    db_path = tmp_path / "state.db"

    rc_ing, ing = _run_cli_json(
        [
            "ingest",
            "--input",
            str(xml_path),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(db_path),
            "--format",
            "json",
        ]
    )
    assert rc_ing == 0, ing
    assert ing["mappings_count"] == 1
    assert not [d for d in ing["diagnostics"] if d["severity"] == "ERROR"]

    rc_prop, prop_out = _run_cli_json(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(db_path),
            "--format",
            "json",
        ]
    )
    assert rc_prop == 0, prop_out
    rc_app1, _ = _run_cli_json(
        presigned_approve([
            "approve", "--ir-dir", str(ir_dir),
            "--proposal",
            str(prop_dir),
            "--state-db",
            str(db_path),
            "--format",
            "json",
        ], principal="reviewer")
    )
    assert rc_app1 == 0

    dbt_blocked = tmp_path / "dbt_blocked"
    rc_conv1, conv1 = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--dbt-dir",
            str(dbt_blocked),
            "--mode",
            "deterministic",
            "--state-db",
            str(db_path),
            "--format",
            "json",
        ]
    )
    assert rc_conv1 == 1, conv1
    assert conv1["result"] == "FAILED"
    assert conv1["conversions"][0]["status"] == "PARTIAL"
    assert any(d["code"] == "ODI-GEN-007" for d in conv1["diagnostics"])

    val_blocked = validate_dbt_project_static(dbt_blocked, target_dialect="duckdb", schema_freeze=False)
    assert not val_blocked.passed
    assert any(d.code == "ODI-VAL-004" for d in val_blocked.diagnostics)

    overrides_path = tmp_path / "overrides.yml"
    overrides_path.write_text(
        yaml.safe_dump({"refreshed_var_overrides": {"HR.CUTOFF": "dag_cutoff_sal"}}),
        encoding="utf-8",
    )
    rc_app2, _ = _run_cli_json(
        presigned_approve([
            "approve", "--ir-dir", str(ir_dir),
            "--proposal",
            str(prop_dir),
            "--overrides",
            str(overrides_path),
            "--state-db",
            str(db_path),
            "--format",
            "json",
        ], principal="reviewer")
    )
    assert rc_app2 == 0
    dbt_ok = tmp_path / "dbt_ok"
    rc_conv2, conv2 = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--dbt-dir",
            str(dbt_ok),
            "--overrides",
            str(overrides_path),
            "--mode",
            "deterministic",
            "--state-db",
            str(db_path),
            "--format",
            "json",
        ]
    )
    assert rc_conv2 == 0, conv2
    assert conv2["result"] == "OK"
    assert conv2["conversions"][0]["status"] == "CONVERTED"
    mart_file = next((dbt_ok / "models" / "marts").rglob("*.sql"))
    mart_text = mart_file.read_text(encoding="utf-8")
    assert "{{ var('dag_cutoff_sal') }}" in mart_text
    assert TODO_MARKER not in mart_text

    val_ok = validate_dbt_project_static(dbt_ok, target_dialect="duckdb", schema_freeze=False)
    assert val_ok.passed, [d.message for d in val_ok.diagnostics]
