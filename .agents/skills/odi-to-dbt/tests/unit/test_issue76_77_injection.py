from __future__ import annotations

import ast
import io
import json
import subprocess
import sys
from collections.abc import Iterator
from contextlib import redirect_stderr, redirect_stdout
from html import escape
from pathlib import Path
from typing import Any

import jinja2.sandbox
import pytest
import yaml
from dag_slice_stubs import with_test_slices
from signing_helpers import sign_approval_requests

from odi2dbt.cli import main
from odi2dbt.convert.cosmos_emitter import build_cosmos_dag_file
from odi2dbt.convert.dbt_emitter import (
    UnsafeTemplateValueError,
    escaped_jinja_diagnostics,
    get_template_env,
    merge_with_existing_project_files,
    provenance_name,
    render_template,
)
from odi2dbt.convert.deterministic import (
    _provenance_sql_header,
    _reusable_header,
    _staging_header,
    quote_ident,
)
from odi2dbt.convert.engine import GeneratedFile
from odi2dbt.convert.expr_translator import escape_with_placeholders, translate_odi_expression
from odi2dbt.core import escaping
from odi2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    KnowledgeModuleIR,
    MappingIR,
    PackageIR,
    PackageStepIR,
)
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal
from odi2dbt.validate.dbt_jinja import DbtJinjaRenderer
from odi2dbt.validate.dbt_validator import find_dbt_executable, validate_dbt_compile
from odi2dbt.validate.jinja_allowlist import find_forbidden_constructs

_STUB_IMPORTER = r'''
import json, runpy, sys, types

CALLS = []


class _Any:
    def __init__(self, *args, **kwargs):
        self.args, self.kwargs = args, kwargs

    def __call__(self, *args, **kwargs):
        return _Any(*args, **kwargs)

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return _Any()

    def __rshift__(self, other):
        return other

    def __rrshift__(self, other):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _Operator(_Any):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        CALLS.append({k: v for k, v in kwargs.items() if k in ("task_id", "op_args", "op_kwargs")})


def _mod(name, **attrs):
    module = types.ModuleType(name)
    module.__dict__.update(attrs)
    sys.modules[name] = module


_mod("airflow")
_mod("airflow.providers")
_mod("airflow.providers.standard")
_mod("airflow.sdk", DAG=_Any())
_mod("airflow.sdk.exceptions", AirflowFailException=Exception, AirflowSkipException=Exception)
setattr(sys.modules["airflow.sdk"], "Variable", _Any())
_mod("airflow.providers.standard.operators")
_mod("airflow.providers.standard.operators.python", PythonOperator=_Operator)
_mod("airflow.providers.standard.operators.bash", BashOperator=_Operator)
_mod("airflow.providers.standard.operators.empty", EmptyOperator=_Operator)
_mod("airflow.providers.standard.sensors")
_mod("airflow.providers.standard.sensors.filesystem", FileSensor=_Operator)
_mod("airflow.providers.standard.sensors.python", PythonSensor=_Operator)
setattr(sys.modules["airflow.sdk"], "TriggerRule", _Any())
_cosmos = ("DbtDag", "DbtTaskGroup", "ExecutionConfig", "ExecutionMode", "LoadMode",
           "ProfileConfig", "ProjectConfig", "RenderConfig", "TestBehavior")
_mod("cosmos", **{name: _Any() for name in _cosmos})
for path in sys.argv[1:]:
    runpy.run_path(path, run_name="generated_dag")
print(json.dumps(CALLS, default=repr))
'''


def _import_dags(tmp_path: Path, dag_files: list[Path]) -> list[dict[str, Any]]:
    script = tmp_path / "stub_importer" / "import_dags.py"
    script.parent.mkdir(parents=True, exist_ok=True)
    script.write_text(_STUB_IMPORTER, encoding="utf-8")
    run_dir = tmp_path / "import_cwd"
    run_dir.mkdir(exist_ok=True)
    copies: list[Path] = []
    for idx, dag_file in enumerate(dag_files):
        copy = tmp_path / "stub_import_copies" / f"{idx}_{dag_file.name}"
        copy.parent.mkdir(parents=True, exist_ok=True)
        copy.write_bytes(with_test_slices(dag_file.read_text(encoding="utf-8")).encode("utf-8"))
        copies.append(copy)
    proc = subprocess.run(
        [sys.executable, "-I", str(script), *map(str, copies)],
        cwd=run_dir,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr[-2000:]
    return json.loads(proc.stdout.strip().splitlines()[-1])


def _airflow_render(text: str) -> str:
    return jinja2.sandbox.SandboxedEnvironment(keep_trailing_newline=True).from_string(text).render()


def _dbt_render_yaml_value(text: str) -> str:
    env = jinja2.sandbox.ImmutableSandboxedEnvironment(keep_trailing_newline=True)
    return env.from_string(text).render()


def _strings(value: Any) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for k, v in value.items():
            yield from _strings(k)
            yield from _strings(v)
    elif isinstance(value, list):
        for v in value:
            yield from _strings(v)


def _run_cli_json(argv: list[str]) -> tuple[int, dict[str, Any]]:
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        rc = main(argv)
    raw = out.getvalue().strip()
    return rc, (json.loads(raw) if raw else {})


def _xml_obj(cls: str, **fields: str) -> str:
    body = "".join(
        f'<Field name="{escape(k)}" type="java.lang.String"><![CDATA[{v}]]></Field>'
        for k, v in fields.items()
    )
    return f'<Object class="com.sunopsis.dwg.dbobj.{cls}">{body}</Object>'


def _export_xml(path: Path, *, mapping_name: str, flag_literal: str, filter_literal: str) -> Path:
    objs = [
        _xml_obj("SnpProject", IProject="1", ProjectCode="FIN", ProjectName="FIN"),
        _xml_obj("SnpFolder", IFolder="1", FolderName="FIN_FLD", IProject="1"),
        _xml_obj("SnpMapping", IMapping="1", Name=mapping_name, IFolder="1", IsReusable="N"),
        _xml_obj("SnpModel", IMod="10", ModName="FIN_SRC", CodMod="FIN_SRC"),
        _xml_obj("SnpTable", ITable="10", TableName="EMP", IMod="10"),
        _xml_obj("SnpTable", ITable="20", TableName="TGT_EMP", IMod="10"),
        _xml_obj("SnpCol", ICol="101", ColName="EMP_ID", ITable="10", SourceDt="NUMBER", Longc="10"),
        _xml_obj("SnpCol", ICol="102", ColName="EMP_NAME", ITable="10", SourceDt="VARCHAR2", Longc="60"),
        _xml_obj("SnpCol", ICol="201", ColName="EMP_ID", ITable="20", SourceDt="NUMBER", Longc="10"),
        _xml_obj("SnpCol", ICol="202", ColName="FLAG_TXT", ITable="20", SourceDt="VARCHAR2", Longc="200"),
        _xml_obj("SnpMapComp", IMapComp="100", IOwnerMapping="1", Name="EMP", TypeName="DATASTORE", IMapRef="10"),
        _xml_obj("SnpMapComp", IMapComp="150", IOwnerMapping="1", Name="EXP1", TypeName="EXPRESSION"),
        _xml_obj("SnpMapComp", IMapComp="200", IOwnerMapping="1", Name="FIL", TypeName="FILTER"),
        _xml_obj("SnpMapComp", IMapComp="300", IOwnerMapping="1", Name="TGT_EMP", TypeName="DATASTORE", IMapRef="20"),
        _xml_obj("SnpMapRef", IMapRef="10", IRefId="10", RefType="SnpTable"),
        _xml_obj("SnpMapRef", IMapRef="20", IRefId="20", RefType="SnpTable"),
        _xml_obj("SnpMapCp", IMapCp="1001", IOwnerMapComp="100", Name="OUTPUT1", Direction="O"),
        _xml_obj("SnpMapCp", IMapCp="1501", IOwnerMapComp="150", Name="INPUT1", Direction="I"),
        _xml_obj("SnpMapCp", IMapCp="1502", IOwnerMapComp="150", Name="OUTPUT1", Direction="O"),
        _xml_obj("SnpMapCp", IMapCp="2001", IOwnerMapComp="200", Name="INPUT1", Direction="I"),
        _xml_obj("SnpMapCp", IMapCp="2002", IOwnerMapComp="200", Name="OUTPUT1", Direction="O"),
        _xml_obj("SnpMapCp", IMapCp="3001", IOwnerMapComp="300", Name="INPUT1", Direction="I"),
        _xml_obj("SnpMapConn", IMapConn="1", IOwnerMapping="1", IStartMapCp="1001", IEndMapCp="1501"),
        _xml_obj("SnpMapConn", IMapConn="2", IOwnerMapping="1", IStartMapCp="1502", IEndMapCp="2001"),
        _xml_obj("SnpMapConn", IMapConn="3", IOwnerMapping="1", IStartMapCp="2002", IEndMapCp="3001"),
        _xml_obj("SnpMapAttr", IMapAttr="1010", IOwnerMapCp="1001", Name="EMP_ID", SourceDt="NUMBER", Length="10"),
        _xml_obj("SnpMapAttr", IMapAttr="1011", IOwnerMapCp="1001", Name="EMP_NAME", SourceDt="VARCHAR2", Length="60"),
        _xml_obj("SnpMapAttr", IMapAttr="1510", IOwnerMapCp="1502", Name="EMP_ID", SourceDt="NUMBER", Length="10"),
        _xml_obj("SnpMapAttr", IMapAttr="1511", IOwnerMapCp="1502", Name="EMP_NAME", SourceDt="VARCHAR2", Length="60"),
        _xml_obj("SnpMapAttr", IMapAttr="1512", IOwnerMapCp="1502", Name="FLAG_TXT", SourceDt="VARCHAR2", Length="200"),
        _xml_obj("SnpMapAttr", IMapAttr="3010", IOwnerMapCp="3001", Name="EMP_ID", SourceDt="NUMBER", Length="10"),
        _xml_obj("SnpMapAttr", IMapAttr="3011", IOwnerMapCp="3001", Name="FLAG_TXT", SourceDt="VARCHAR2", Length="200"),
        _xml_obj("SnpMapExpr", IMapExpr="1", IOwnerMapAttr="1510", Txt="EMP.EMP_ID"),
        _xml_obj("SnpMapExpr", IMapExpr="2", IOwnerMapAttr="1511", Txt="EMP.EMP_NAME"),
        _xml_obj("SnpMapExpr", IMapExpr="3", IOwnerMapAttr="1512", Txt=flag_literal),
        _xml_obj("SnpMapExpr", IMapExpr="4", IOwnerMapAttr="3010", Txt="EXP1.EMP_ID"),
        _xml_obj("SnpMapExpr", IMapExpr="5", IOwnerMapAttr="3011", Txt="EXP1.FLAG_TXT"),
        _xml_obj(
            "SnpMapProp",
            IMapProp="1",
            IOwnerMapping="1",
            IMapComp="200",
            Name="FILTER_CONDITION",
            PropValue=f"EXP1.EMP_NAME <> {filter_literal}",
        ),
        _xml_obj("SnpDeploySpec", IDeploySpec="1", IOwnerMapping="1", Name="Default"),
        _xml_obj("SnpTrt", ITrt="50", TrtName="IKM Oracle Insert", TrtType="KI"),
        _xml_obj("SnpUserExit", IUe="1", ITrt="50", UeName="TRUNCATE_TARGET_TABLE", ShortValue="true"),
        _xml_obj("SnpPhyNode", IPhyNode="1", IOwnerDs="1", Name="TGT_EMP", IMapComp="300", ITgtCompKm="50"),
    ]
    path.write_text(
        '<?xml version="1.0" encoding="UTF-8"?><SunopsisExport>' + "".join(objs) + "</SunopsisExport>",
        encoding="utf-8",
    )
    return path


def _pipeline(work: Path, xml: Path) -> tuple[int, dict[str, Any], Path]:
    ir_dir, prop_dir, db = work / "ir", work / "proposals", work / "state.db"
    dbt_dir = work / "dbt"
    rc, out = _run_cli_json(
        ["ingest", "--input", str(xml), "--out-ir", str(ir_dir), "--state-db", str(db), "--format", "json"]
    )
    assert rc == 0, out
    rc, out = _run_cli_json(
        [
            "propose", "--ir-dir", str(ir_dir), "--out-proposal", str(prop_dir),
            "--target-dialect", "duckdb", "--state-db", str(db), "--format", "json",
        ]
    )
    assert rc == 0, out
    approve = [
        "approve", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir),
        "--state-db", str(db), "--format", "json",
    ]
    rc, out = _run_cli_json(approve)
    assert rc == 1, out
    assert sign_approval_requests(prop_dir)
    rc, out = _run_cli_json(approve)
    assert rc == 0, out
    rc, out = _run_cli_json(
        [
            "convert", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir),
            "--target-dialect", "duckdb", "--dbt-dir", str(dbt_dir), "--mode", "deterministic",
            "--packages-mode", "local", "--state-db", str(db), "--format", "json",
        ]
    )
    return rc, out, dbt_dir


def _markers(*dirs: Path) -> list[Path]:
    return [p for d in dirs if d.exists() for p in d.rglob("MARKER*")]


def test_cli_export_jinja_in_name_literal_and_filter_is_blocked_and_never_runs(tmp_path: Path) -> None:
    assert find_dbt_executable() is not None, "dbt-core v1 must be installed (#4)"

    base_rc, base_out, _ = _pipeline(
        tmp_path / "base",
        _export_xml(
            tmp_path / "base.xml", mapping_name="M_EMP", flag_literal="'Y'", filter_literal="'X'"
        ),
    )
    assert base_rc == 0, base_out["diagnostics"]
    assert base_out["conversions"][0]["status"] == "CONVERTED"

    marker = tmp_path / "MARKER"
    name = 'M_EMP{{ cycler.__init__.__globals__.os.system("touch ' + str(marker) + '_NAME") }}'
    flag = "'Y{{ cycler.__init__.__globals__.os.system(\"touch " + str(marker) + "_LIT\") }}'"
    filt = "'{{ run_query(\"delete from hr.audit\") }}'"
    work = tmp_path / "evil"
    rc, out, dbt_dir = _pipeline(
        work, _export_xml(tmp_path / "evil.xml", mapping_name=name, flag_literal=flag, filter_literal=filt)
    )

    assert rc == 1, out
    assert out["conversions"][0]["status"] == "PARTIAL"
    errors = {d["code"] for d in out["diagnostics"] if d["severity"] == "ERROR"}
    assert errors == {"ODI-SEC-008"}, out["diagnostics"]
    blocked_paths = {d["target_path"] for d in out["diagnostics"] if d["code"] == "ODI-SEC-008"}
    assert any(str(p).startswith("models/marts/") for p in blocked_paths), blocked_paths
    assert _markers(tmp_path, Path.cwd()) == []

    sql_text = "\n".join(p.read_text(encoding="utf-8") for p in (dbt_dir / "models").rglob("*.sql"))
    assert escaping.jinja_text(flag) in sql_text
    assert escaping.jinja_text(filt) in sql_text
    assert "{{ cycler" not in sql_text and "{{ run_query" not in sql_text
    for path in (dbt_dir / "models").rglob("*.sql"):
        assert find_forbidden_constructs(path.read_text(encoding="utf-8")) == [], path

    dags = sorted((dbt_dir / "airflow" / "dags").glob("dag_*.py"))
    assert len(dags) == 1
    dag_text = dags[0].read_text(encoding="utf-8")
    ast.parse(dag_text)
    assert "odi_fail_closed_guard" in dag_text
    calls = _import_dags(tmp_path, dags)
    guard = next(c for c in calls if c.get("task_id") == "odi_fail_closed_guard")
    assert "ODI-SEC-008" in _airflow_render(guard["op_kwargs"]["message"])
    assert _markers(tmp_path, Path.cwd()) == []

    _run_cli_json(
        [
            "validate", "--dbt-dir", str(dbt_dir), "--ir-dir", str(work / "ir"),
            "--target-dialect", "duckdb", "--offline-stubs", "--packages-mode", "local",
            "--state-db", str(work / "state.db"), "--format", "json",
        ]
    )
    assert _markers(tmp_path, Path.cwd(), dbt_dir) == []

    comp = validate_dbt_compile(dbt_dir, offline_stubs=True, command="compile", timeout_s=600)
    assert comp.status == "PASS", (comp.diagnostics, comp.stdout[-2000:])
    compiled = "\n".join(
        p.read_text(encoding="utf-8") for p in (dbt_dir / "target" / "compiled").rglob("*.sql")
    )
    assert flag in compiled
    assert filt in compiled
    manifest = json.loads((dbt_dir / "target" / "manifest.json").read_text(encoding="utf-8"))
    descriptions = [n.get("description", "") for n in manifest["nodes"].values()]
    assert any(name in d for d in descriptions), descriptions
    assert _markers(tmp_path, Path.cwd(), dbt_dir) == []


def _hostile(marker: Path) -> list[str]:
    m = str(marker)
    return [
        f"em_evil\n**(__import__('os').system('touch {m}_PY') and {{}} or {{}})#",
        "a'b\"c\\d",
        "x # y -- z */ w /* v",
        "{{ cycler.__init__.__globals__.os.system('touch " + m + "_J1') }}",
        "{% do run_query('drop table t') %}{{ run_query('delete from hr.audit') }}",
        "{# c #} #} %} }} end {",
        f"x coding: utf-7 +AAo-import os+ADs-os.system(+ACI-touch {m}_U7+ACI-)",
        "line1\r\nline2\x0bline3 line4\x85line5",
        "tab\there | pipe ' {{ \"q\" }}",
    ]


def _mapping_ir(name: str, *, folder: str, package: str, attr: str = "ID") -> MappingIR:
    return MappingIR(
        source_file="export.xml",
        source_sha256="a" * 64,
        folder_name=folder,
        package_name=package,
        mapping_name=name,
        components=[
            ComponentIR(
                comp_id="1",
                name="SRC_A",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="SRC_A",
                attributes=[AttributeIR(attr_id="s1", name=attr, datatype="NUMBER", length=10)],
            ),
            ComponentIR(
                comp_id="2",
                name="DIM_A",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="DIM_A",
                attributes=[
                    AttributeIR(
                        attr_id="t1", name="ID", datatype="NUMBER", length=10, expression="SRC_A.ID"
                    )
                ],
                knowledge_modules=[
                    KnowledgeModuleIR(
                        km_type="IKM", name="IKM Oracle Insert", options={"TRUNCATE_TARGET_TABLE": "true"}
                    )
                ],
            ),
        ],
        connections=[ConnectionIR(from_comp="SRC_A", from_cp="O", to_comp="DIM_A", to_cp="I")],
    )


def _package(mapping: MappingIR, step_name: str) -> PackageIR:
    steps = [
        PackageStepIR(step_id="1", name=step_name, step_type="VARIABLE", ok_next_step="2"),
        PackageStepIR(
            step_id="2",
            name=mapping.mapping_name,
            step_type="MAPPING",
            mapping_name=mapping.mapping_name,
            ok_next_step="3",
            ko_next_step="4",
        ),
        PackageStepIR(step_id="3", name=step_name + " ok", step_type="VARIABLE"),
        PackageStepIR(step_id="4", name=step_name + " ko", step_type="VARIABLE"),
    ]
    return PackageIR(
        source_file="export.xml",
        source_sha256="a" * 64,
        folder_name=mapping.folder_name,
        package_name=mapping.package_name or "PKG",
        mapping_name=mapping.mapping_name,
        steps=steps,
        aux_steps=[s for s in steps if s.step_type != "MAPPING"],
    )


def test_dag_names_cannot_inject_python_or_airflow_jinja(tmp_path: Path) -> None:
    marker = tmp_path / "MARKER"
    dag_files: list[Path] = []
    expected_messages: list[str] = []
    for idx, text in enumerate(_hostile(marker)):
        mapping = _mapping_ir(f"M{idx} {text}", folder=f"F {text}", package=f"P {text}")
        pkg = _package(mapping, f"S {text}")
        prop = build_hierarchy_proposal(mapping, package=pkg, target_dialect="duckdb")
        blocker = ConversionDiagnostic.from_code(
            "ODI-GEN-007", source_artifact=mapping.artifact_id, message=f"blocked {text}"
        )
        dag = build_cosmos_dag_file(
            mapping, prop, package=pkg, conversion_status="PARTIAL", diagnostics=[blocker]
        )
        lines = dag.content.splitlines()
        assert [ln[:1] for ln in lines[:3]] == ["#", "#", "#"], lines[:4]
        assert not any("coding:" in ln or "coding=" in ln for ln in lines[:2])
        ast.parse(dag.content)
        path = tmp_path / "dags" / f"dag_{idx}.py"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(dag.content.encode("utf-8"))
        dag_files.append(path)
        expected_messages.append(f"ODI package step {escaping.one_line('S ' + text)}")

    calls = _import_dags(tmp_path, dag_files)
    assert _markers(tmp_path, Path.cwd()) == []

    rendered_args = {
        _airflow_render(arg) for call in calls for arg in (call.get("op_args") or [])
    }
    for msg in expected_messages:
        assert msg in rendered_args, msg
    guard_messages = [
        _airflow_render(c["op_kwargs"]["message"])
        for c in calls
        if c.get("task_id") == "odi_fail_closed_guard"
    ]
    assert len(guard_messages) == len(dag_files)
    for text, msg in zip(_hostile(marker), guard_messages, strict=True):
        assert escaping.one_line(f"blocked {text}") in msg
    targets = [_airflow_render(c["op_kwargs"]["target"]) for c in calls if "target" in (c.get("op_kwargs") or {})]
    assert targets, "the KO branch must produce a step gate"
    assert _markers(tmp_path, Path.cwd()) == []


def test_python_templates_refuse_an_unescaped_multi_line_value() -> None:
    env = get_template_env(python=True)
    with pytest.raises(UnsafeTemplateValueError):
        env.from_string("x = {{ v }}").render(v="a\nimport os")
    assert env.from_string("x = {{ v | py_str }}").render(v="a\nimport os") == "x = 'a\\nimport os'"


def _render_sql_checked(sql: str, marker: Path) -> str:
    assert find_forbidden_constructs(sql) == [], sql
    rendered = DbtJinjaRenderer(target_type="duckdb").render(sql).sql
    assert _markers(marker.parent) == []
    return rendered


def _source_line(text: str) -> str:
    return next(ln for ln in text.splitlines() if ln.startswith(("-- Source:", "# Source:")))


@pytest.mark.parametrize("idx", range(len(_hostile(Path("/x")))))
def test_every_template_keeps_hostile_text_inert(tmp_path: Path, idx: int) -> None:
    marker = tmp_path / "MARKER"
    text = _hostile(marker)[idx]
    one = escaping.one_line(text)
    header_name = escaping.unescape_jinja_text(provenance_name(text))
    sql_literal = translate_odi_expression(
        "'" + text.replace("'", "''") + "'", source_dialect="oracle", target_dialect="duckdb"
    )
    assert not sql_literal.blocked, sql_literal.diagnostics
    mapping = _mapping_ir(text, folder=text, package=text, attr=text)
    header = _provenance_sql_header(mapping)
    comp = mapping.components[0]

    sql_files = {
        "staging": render_template(
            "model_staging.sql.j2",
            provenance_header=_staging_header(text, comp),
            columns=[quote_ident(text, "duckdb")],
            source_schema=text,
            source_table=text,
            where_clause=None,
        ),
        "intermediate": render_template(
            "model_intermediate.sql.j2",
            provenance_header=_reusable_header(mapping),
            materialization="ephemeral",
            body_sql=f"select {sql_literal.sql} as c",
        ),
        "mart": render_template(
            "model_mart.sql.j2",
            provenance_header=header,
            materialization_todo=None,
            materialization="incremental",
            incremental_strategy="merge",
            unique_key=[text],
            merge_exclude_columns=[text],
            body_sql=f"select {sql_literal.sql} as c, {quote_ident(text, 'duckdb')} as d",
        ),
        "mart_todo": render_template(
            "model_mart.sql.j2",
            provenance_header=header,
            materialization_todo=f"TODO(odi2dbt): ODI-GEN-011 {text}: materialization unresolved",
            body_sql="select 1 as c",
        ),
        "snapshot": render_template(
            "snapshot_scd2.sql.j2",
            provenance_header=header,
            todo=f"TODO(odi2dbt): ODI-GEN-003 review SCD layout of {text}",
            snapshot_name="snp_x",
            target_schema=text,
            unique_key=[text],
            strategy="check",
            check_cols=[text],
            updated_at=None,
            columns=[quote_ident(text, "duckdb")],
            upstream_ref=text,
        ),
        "recon": render_template(
            "recon_audit_helper.sql.j2",
            model_name=text,
            source_relation=text,
            source_schema=text,
            source_identifier=text,
            target_relation=text,
            join_columns=[text],
        ),
    }
    for kind, sql in sql_files.items():
        rendered = _render_sql_checked(sql, marker)
        if kind != "recon":
            assert [ln[:3] for ln in sql.splitlines()[:3]] == ["-- "] * 3, (kind, sql[:400])
            assert header_name in _source_line(rendered), (kind, _source_line(rendered))
        if kind in ("intermediate", "mart"):
            assert text.replace("\r\n", "\n").replace("\r", "\n").replace("'", "''") in rendered
    snapshot_todo = next(ln for ln in sql_files["snapshot"].splitlines() if "ODI-GEN-003" in ln)
    assert snapshot_todo.startswith("-- TODO(odi2dbt)")
    mart_todo = next(ln for ln in sql_files["mart_todo"].splitlines() if "ODI-GEN-011" in ln)
    assert mart_todo.startswith("-- TODO(odi2dbt)")

    env = jinja2.sandbox.ImmutableSandboxedEnvironment()
    assert env.from_string("{{ " + escaping.jinja_str(text) + " }}").render() == text

    expr = translate_odi_expression(
        "ID <> '" + text.replace("'", "''") + "'", source_dialect="oracle", target_dialect="duckdb"
    )
    tests = [
        text,
        {"relationships": {"to": "ref(" + escaping.jinja_str(text) + ")", "field": text}},
        {"dbt_utils.expression_is_true": {"expression": expr.sql}},
    ]
    yaml_files = {
        "models": render_template(
            "models.yml.j2",
            models=[
                {
                    "name": text,
                    "description": f"Migrated from ODI mapping {text}",
                    "contract_enforced": True,
                    "columns": [{"name": text, "quote": True, "data_type": text, "tests": tests}],
                    "data_tests": [{"dbt_utils.unique_combination_of_columns": {"combination_of_columns": [text]}}],
                    "unique_combination": [text],
                }
            ],
        ),
        "sources": render_template(
            "sources.yml.j2",
            source_schema=text,
            source_model_label=text,
            tables=[
                {
                    "name": text,
                    "identifier": text,
                    "quote_identifier": True,
                    "data_tests": [],
                    "columns": [{"name": text, "quote": True, "data_type": text, "tests": tests}],
                }
            ],
        ),
        "selectors": render_template(
            "selectors.yml.j2",
            selectors=[{"name": text, "description": f"Migrated ODI mapping {text}", "models": [text]}],
        ),
        "dbt_project": render_template(
            "dbt_project.yml.j2", project_name=text, profile_name=text, vars={text: text, "v2": [text, 1]}
        ),
    }
    for kind, content in yaml_files.items():
        doc = yaml.safe_load(content)
        rendered = {_dbt_render_yaml_value(s) for s in _strings(doc)}
        assert _markers(tmp_path) == []
        # Jinja (so dbt) reads CR LF and CR as LF, in YAML values as in SQL files.
        assert text.replace("\r\n", "\n").replace("\r", "\n") in rendered, (kind, content)
        assert all(ln.startswith("#") for ln in content.splitlines()[:2]), kind
        if kind in ("models", "sources"):
            assert expr.sql in set(_strings(doc))
            literal = "'" + text.replace("'", "''") + "'"
            assert any(literal.replace("\r\n", "\n").replace("\r", "\n") in r for r in rendered)

    manifest = render_template(
        "offload_manifest.yml.j2",
        folder_name=text,
        mapping_name=text,
        source_sha256=text,
        task_name=text,
        engine=text,
        source_component=text,
        reason=text,
        target_schema=text,
        target_table=text,
        columns=[{"name": text, "datatype": text, "nullable": True}],
    )
    doc = yaml.safe_load(manifest)
    assert doc["task_name"] == doc["reason"] == doc["columns"][0]["name"] == text
    assert [ln[:1] for ln in manifest.splitlines()[:3]] == ["#"] * 3
    assert one.replace("coding:", "coding :") in _source_line(manifest)
    assert _markers(tmp_path) == []


def test_escape_with_placeholders_never_joins_export_brace_to_generator_jinja() -> None:
    out = escape_with_placeholders("x{__odi_var_1__}", {"__odi_var_1__": "{{ var('v') }}"})
    assert out == "x" + escaping.ESCAPED_JINJA_OPEN + "{{ var('v') }}}"
    env = jinja2.sandbox.ImmutableSandboxedEnvironment()
    assert env.from_string(out).render(var=lambda name: f"<{name}>") == "x{<v>}"


def test_provenance_name_matches_static_validator_and_merge_round_trips(tmp_path: Path) -> None:
    text = "M {{ x }} | y\nz"
    assert provenance_name(text) == escaping.sql_comment("M {{ x }}   y\nz")
    first = render_template(
        "selectors.yml.j2",
        selectors=[{"name": "s1", "description": text, "models": ["a"]}],
    )
    (tmp_path / "selectors.yml").write_text(first, encoding="utf-8")
    second = GeneratedFile(
        relative_path=Path("selectors.yml"),
        content=render_template(
            "selectors.yml.j2",
            selectors=[{"name": "s2", "description": text, "models": ["b"]}],
        ),
        file_kind="schema_yml",
    )
    merged, _ = merge_with_existing_project_files(tmp_path, [second], force=True)
    doc = yaml.safe_load(merged[0].content)
    assert [_dbt_render_yaml_value(s["description"]) for s in doc["selectors"]] == [text, text]
    diags = escaped_jinja_diagnostics(merged, source_artifact="project")
    assert [d.code for d in diags] == ["ODI-SEC-008"]
    assert diags[0].severity == ErrorSeverity.ERROR
