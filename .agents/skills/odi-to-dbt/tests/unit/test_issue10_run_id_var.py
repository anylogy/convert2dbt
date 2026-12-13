from __future__ import annotations

import ast
import io
import json
import re
from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from xml.sax.saxutils import escape

import duckdb
import jinja2
import pytest
import yaml
from pydantic import ValidationError
from signing_helpers import presigned_approve

from odi2dbt.cli import main
from odi2dbt.convert.cosmos_emitter import (
    build_cosmos_dag_file,
    numeric_run_id_airflow_expr,
)
from odi2dbt.convert.expr_translator import (
    TODO_MARKER,
    get_run_id_var,
    run_id_var_sql,
    translate_odi_expression,
    use_run_id_var,
)
from odi2dbt.convert.typeflow import SESSION_NO_SQL
from odi2dbt.models.config import OverridesConfig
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
from odi2dbt.validate.dbt_validator import validate_dbt_compile
from odi2dbt.validate.static_validator import validate_dbt_project_static

_SESS = '<%=odiRef.getSession("SESS_NO")%>'


def test_overrides_config_run_id_var_defaults_to_none_and_accepts_valid_ident(
    tmp_path: Path,
) -> None:
    assert OverridesConfig().run_id_var is None
    assert OverridesConfig(run_id_var=None).run_id_var is None
    assert OverridesConfig(run_id_var="  odi_sess_no  ").run_id_var == "odi_sess_no"
    assert OverridesConfig(run_id_var="_SessNum_1").run_id_var == "_SessNum_1"

    ov_path = tmp_path / "overrides.yml"
    ov_path.write_text(yaml.safe_dump({"run_id_var": "odi_run_id"}), encoding="utf-8")
    loaded = OverridesConfig.load(ov_path, required=True)
    assert loaded.run_id_var == "odi_run_id"


@pytest.mark.parametrize(
    "bad_value",
    ["", "   ", "123_sess", "sess-no", "sess.no", "sess') or ('1'=='1", 99],
)
def test_overrides_config_rejects_invalid_run_id_var(bad_value: Any) -> None:
    with pytest.raises(ValidationError):
        OverridesConfig(run_id_var=bad_value)


def test_expr_translator_default_without_run_id_var_is_unchanged() -> None:
    assert get_run_id_var() is None
    res = translate_odi_expression(_SESS, source_dialect="oracle", target_dialect="duckdb")
    assert res.sql == SESSION_NO_SQL
    assert not res.diagnostics


@pytest.mark.parametrize(
    ("dialect", "expected_type"),
    [
        ("oracle", "NUMBER(19)"),
        ("duckdb", "BIGINT"),
        ("postgres", "BIGINT"),
        ("snowflake", "BIGINT"),
        ("spark", "BIGINT"),
        ("trino", "BIGINT"),
        ("tsql", "BIGINT"),
        ("teradata", "BIGINT"),
        ("bigquery", "INT64"),
    ],
)
def test_expr_translator_lowers_sess_no_to_numeric_cast_var(
    dialect: str,
    expected_type: str,
) -> None:
    expected = f"CAST({{{{ var('odi_sess_no') }}}} AS {expected_type})"
    assert run_id_var_sql("odi_sess_no", dialect) == expected

    res = translate_odi_expression(
        _SESS,
        source_dialect="oracle",
        target_dialect=dialect,
        run_id_var="odi_sess_no",
    )
    assert res.sql == expected
    assert not res.diagnostics
    assert TODO_MARKER not in res.sql
    assert "invocation_id" not in res.sql


def test_expr_translator_run_id_var_expressions_and_context_manager() -> None:
    with use_run_id_var("odi_sess_no"):
        assert get_run_id_var() == "odi_sess_no"
        arith = translate_odi_expression(
            f"{_SESS} + 1", source_dialect="oracle", target_dialect="duckdb"
        )
        assert "CAST({{ var('odi_sess_no') }} AS BIGINT) + 1" == arith.sql
        assert not arith.diagnostics

        concat_duck = translate_odi_expression(
            f"'run-' || {_SESS}", source_dialect="oracle", target_dialect="duckdb"
        )
        assert "CAST({{ var('odi_sess_no') }} AS BIGINT)" in concat_duck.sql
        assert not concat_duck.diagnostics

        concat_ora = translate_odi_expression(
            f"'run-' || {_SESS}", source_dialect="oracle", target_dialect="oracle"
        )
        assert "CAST({{ var('odi_sess_no') }} AS NUMBER(19))" in concat_ora.sql
        assert not concat_ora.diagnostics

        quoted = translate_odi_expression(
            f"'run_{_SESS}'", source_dialect="oracle", target_dialect="duckdb"
        )
        assert 'var("odi_sess_no")' in quoted.sql
        assert "CAST(" not in quoted.sql
        assert not quoted.diagnostics

        date_sub = translate_odi_expression(
            f"SYSDATE - {_SESS}", source_dialect="oracle", target_dialect="duckdb"
        )
        assert not date_sub.blocked
        assert "CAST({{ var('odi_sess_no') }} AS BIGINT)" in date_sub.sql

        with use_run_id_var(None):
            assert get_run_id_var() is None
            res_default = translate_odi_expression(
                _SESS, source_dialect="oracle", target_dialect="duckdb"
            )
            assert res_default.sql == SESSION_NO_SQL
        assert get_run_id_var() == "odi_sess_no"

    assert get_run_id_var() is None


def test_expr_translator_rejects_invalid_run_id_var() -> None:
    with pytest.raises(ValueError, match="run_id_var"):
        translate_odi_expression(_SESS, run_id_var="bad var")
    with pytest.raises(ValueError, match="run_id_var"):
        with use_run_id_var("9invalid"):
            pass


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


def _build_sess_no_export_xml(xml_path: Path) -> Path:
    objs = [
        _xml_obj("SnpProject", IProject="1", ProjectCode="FIN", ProjectName="FIN"),
        _xml_obj("SnpFolder", IFolder="1", FolderName="FIN_FLD", IProject="1"),
        _xml_obj("SnpMapping", IMapping="1", Name="M_SESS_RUN", IFolder="1", IsReusable="N"),
        _xml_obj("SnpModel", IMod="10", ModName="FIN_SRC", CodMod="FIN_SRC"),
        _xml_obj("SnpTable", ITable="10", TableName="EMP", IMod="10"),
        _xml_obj("SnpTable", ITable="20", TableName="TGT_EMP", IMod="10"),
        _xml_obj("SnpCol", ICol="101", ColName="EMP_ID", ITable="10", SourceDt="NUMBER", Longc="10"),
        _xml_obj("SnpCol", ICol="201", ColName="EMP_ID", ITable="20", SourceDt="NUMBER", Longc="10"),
        _xml_obj("SnpCol", ICol="202", ColName="RUN_ID", ITable="20", SourceDt="NUMBER", Longc="10"),
        _xml_obj("SnpCol", ICol="203", ColName="RUN_PLUS_1", ITable="20", SourceDt="NUMBER", Longc="10"),
        _xml_obj(
            "SnpMapComp",
            IMapComp="100",
            IOwnerMapping="1",
            Name="EMP",
            TypeName="DATASTORE",
            IMapRef="10",
        ),
        _xml_obj("SnpMapComp", IMapComp="150", IOwnerMapping="1", Name="EXP1", TypeName="EXPRESSION"),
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
        _xml_obj("SnpMapCp", IMapCp="1501", IOwnerMapComp="150", Name="INPUT1", Direction="I"),
        _xml_obj("SnpMapCp", IMapCp="1502", IOwnerMapComp="150", Name="OUTPUT1", Direction="O"),
        _xml_obj("SnpMapCp", IMapCp="2001", IOwnerMapComp="200", Name="INPUT1", Direction="I"),
        _xml_obj("SnpMapCp", IMapCp="2002", IOwnerMapComp="200", Name="OUTPUT1", Direction="O"),
        _xml_obj("SnpMapCp", IMapCp="3001", IOwnerMapComp="300", Name="INPUT1", Direction="I"),
        _xml_obj("SnpMapConn", IMapConn="1", IOwnerMapping="1", IStartMapCp="1001", IEndMapCp="1501"),
        _xml_obj("SnpMapConn", IMapConn="2", IOwnerMapping="1", IStartMapCp="1502", IEndMapCp="2001"),
        _xml_obj("SnpMapConn", IMapConn="3", IOwnerMapping="1", IStartMapCp="2002", IEndMapCp="3001"),
        _xml_obj("SnpMapAttr", IMapAttr="1010", IOwnerMapCp="1001", Name="EMP_ID", SourceDt="NUMBER", Length="10"),
        _xml_obj("SnpMapAttr", IMapAttr="1510", IOwnerMapCp="1502", Name="EMP_ID", SourceDt="NUMBER", Length="10"),
        _xml_obj("SnpMapAttr", IMapAttr="1511", IOwnerMapCp="1502", Name="V_RUN", SourceDt="VARCHAR2", Length="60"),
        _xml_obj("SnpMapAttr", IMapAttr="3010", IOwnerMapCp="3001", Name="EMP_ID", SourceDt="NUMBER", Length="10"),
        _xml_obj("SnpMapAttr", IMapAttr="3011", IOwnerMapCp="3001", Name="RUN_ID", SourceDt="NUMBER", Length="10"),
        _xml_obj("SnpMapAttr", IMapAttr="3012", IOwnerMapCp="3001", Name="RUN_PLUS_1", SourceDt="NUMBER", Length="10"),
        _xml_obj("SnpMapExpr", IMapExpr="1", IOwnerMapAttr="1510", Txt="EMP.EMP_ID"),
        _xml_obj("SnpMapExpr", IMapExpr="2", IOwnerMapAttr="1511", Txt=_SESS),
        _xml_obj("SnpMapExpr", IMapExpr="3", IOwnerMapAttr="3010", Txt="EXP1.EMP_ID"),
        _xml_obj("SnpMapExpr", IMapExpr="4", IOwnerMapAttr="3011", Txt="EXP1.V_RUN"),
        _xml_obj("SnpMapExpr", IMapExpr="5", IOwnerMapAttr="3012", Txt=f"{_SESS} + 1"),
        _xml_obj(
            "SnpMapProp",
            IMapProp="1",
            IOwnerMapping="1",
            IMapComp="200",
            Name="FILTER_CONDITION",
            PropValue=f"EXP1.EMP_ID != {_SESS}",
        ),
        _xml_obj("SnpDeploySpec", IDeploySpec="1", IOwnerMapping="1", Name="Default"),
        _xml_obj("SnpTrt", ITrt="50", TrtName="IKM Oracle Insert", TrtType="KI"),
        _xml_obj("SnpUserExit", IUe="1", ITrt="50", UeName="TRUNCATE_TARGET_TABLE", ShortValue="true"),
        _xml_obj("SnpPhyNode", IPhyNode="1", IOwnerDs="1", Name="TGT_EMP", IMapComp="300", ITgtCompKm="50"),
    ]
    xml_path.write_text(
        '<?xml version="1.0" encoding="UTF-8"?><SunopsisExport>'
        + "".join(objs)
        + "</SunopsisExport>",
        encoding="utf-8",
    )
    return xml_path


@pytest.mark.parametrize(("target_dialect", "expected_cast"), [("duckdb", "BIGINT"), ("oracle", "NUMBER(19)")])
def test_cli_sess_no_blocked_without_override_and_unblocked_with_run_id_var(
    tmp_path: Path,
    target_dialect: str,
    expected_cast: str,
) -> None:
    xml_path = _build_sess_no_export_xml(tmp_path / "export.xml")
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

    rc_prop, prop_out = _run_cli_json(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--target-dialect",
            target_dialect,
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
    rc_b, conv_b = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            target_dialect,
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
    assert rc_b == 1, conv_b
    assert conv_b["conversions"][0]["status"] == "PARTIAL"
    assert any(
        d["code"] == "ODI-GEN-007" and "invocation_id" in d["message"] and "run_id_var" in d["message"]
        for d in conv_b["diagnostics"]
    ), conv_b["diagnostics"]
    mart_blocked = next((dbt_blocked / "models" / "marts").rglob("*.sql")).read_text(encoding="utf-8")
    assert TODO_MARKER in mart_blocked
    dag_blocked = next((dbt_blocked / "airflow" / "dags").glob("dag_*.py")).read_text(encoding="utf-8")
    assert "odi_fail_closed_guard" in dag_blocked
    assert "dbt_vars=" not in dag_blocked

    ov_path = tmp_path / "overrides.yml"
    ov_path.write_text(yaml.safe_dump({"run_id_var": "odi_sess_no"}), encoding="utf-8")
    rc_app2, _ = _run_cli_json(
        presigned_approve([
            "approve", "--ir-dir", str(ir_dir),
            "--proposal",
            str(prop_dir),
            "--overrides",
            str(ov_path),
            "--state-db",
            str(db_path),
            "--format",
            "json",
        ], principal="reviewer")
    )
    assert rc_app2 == 0
    dbt_ok = tmp_path / "dbt_ok"
    rc_ok, conv_ok = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            target_dialect,
            "--dbt-dir",
            str(dbt_ok),
            "--overrides",
            str(ov_path),
            "--mode",
            "deterministic",
            "--state-db",
            str(db_path),
            "--format",
            "json",
        ]
    )
    assert rc_ok == 0, conv_ok
    assert conv_ok["conversions"][0]["status"] == "CONVERTED"
    assert not [d for d in conv_ok["diagnostics"] if d["code"] == "ODI-GEN-007"]

    mart_ok = next((dbt_ok / "models" / "marts").rglob("*.sql")).read_text(encoding="utf-8")
    assert f"CAST({{{{ var('odi_sess_no') }}}} AS {expected_cast})" in mart_ok
    assert TODO_MARKER not in mart_ok
    assert "invocation_id" not in mart_ok

    proj_doc = yaml.safe_load((dbt_ok / "dbt_project.yml").read_text(encoding="utf-8"))
    assert proj_doc["vars"]["odi_sess_no"] == 0

    dag_ok = next((dbt_ok / "airflow" / "dags").glob("dag_*.py")).read_text(encoding="utf-8")
    ast.parse(dag_ok)
    assert "odi_fail_closed_guard" not in dag_ok
    assert "dbt_vars={'odi_sess_no':" in dag_ok
    assert "dag_run.id" in dag_ok

    val_static = validate_dbt_project_static(dbt_ok, target_dialect=target_dialect, schema_freeze=False)
    assert val_static.passed, [d.message for d in val_static.diagnostics]
    if target_dialect == "oracle":
        val_compile = validate_dbt_compile(dbt_ok, offline_stubs=True, command="compile")
        assert val_compile.passed, [d.message for d in val_compile.diagnostics]

    if target_dialect == "duckdb":
        con = duckdb.connect()
        con.execute("create table fin__emp (EMP_ID integer)")
        con.executemany("insert into fin__emp values (?)", [(10,), (55001,)])
        stg_file = next((dbt_ok / "models" / "staging").rglob("*.sql"))
        mart_file = next((dbt_ok / "models" / "marts").rglob("*.sql"))

        def _render_sql(sql: str, sess_no: int) -> str:
            s = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.S)
            s = re.sub(r"""\{\{\s*source\(["']([^"']+)["'],\s*["']([^"']+)["']\)\s*\}\}""", r"\1__\2", s)
            s = re.sub(r"\{\{\s*ref\('([^']+)'\)\s*\}\}", r"\1", s)
            s = re.sub(r"\{\{\s*var\('odi_sess_no'\)\s*\}\}", str(sess_no), s)
            return s

        con.execute(f"create view {stg_file.stem} as {_render_sql(stg_file.read_text(encoding='utf-8'), 55001)}")
        int_dir = dbt_ok / "models" / "intermediate"
        if int_dir.is_dir():
            for int_file in sorted(int_dir.rglob("*.sql")):
                con.execute(
                    f"create view {int_file.stem} as "
                    f"{_render_sql(int_file.read_text(encoding='utf-8'), 55001)}"
                )
        rows = con.execute(_render_sql(mart_file.read_text(encoding="utf-8"), 55001)).fetchall()
        assert rows == [(10, 55001, 55002)]


def _render_airflow_jinja(template_str: str, **ctx: Any) -> str:
    env = jinja2.Environment()
    return env.from_string(template_str).render(**ctx)


def test_numeric_run_id_airflow_expr_renders_integers_across_contexts() -> None:
    expr = numeric_run_id_airflow_expr("odi_sess_no")

    assert (
        _render_airflow_jinja(
            expr,
            dag_run=SimpleNamespace(id=19, conf={"odi_sess_no": 88001}),
            logical_date=datetime(2026, 4, 1, 12, 0, tzinfo=UTC),
        )
        == "88001"
    )
    assert (
        _render_airflow_jinja(
            expr,
            dag_run=SimpleNamespace(id=19, conf={"odi_sess_no": 0}),
            logical_date=datetime(2026, 4, 1, 12, 0, tzinfo=UTC),
        )
        == "0"
    )
    assert (
        _render_airflow_jinja(
            expr,
            dag_run=SimpleNamespace(id=19, conf={}),
            logical_date=datetime(2026, 4, 1, 12, 0, tzinfo=UTC),
        )
        == "19"
    )
    rendered_ts = _render_airflow_jinja(
        expr,
        dag_run=SimpleNamespace(id=None, conf={}),
        logical_date=datetime(2026, 4, 1, 12, 0, tzinfo=UTC),
    )
    assert rendered_ts == str(int(datetime(2026, 4, 1, 12, 0, tzinfo=UTC).timestamp()))
    assert _render_airflow_jinja(expr, dag_run=None, logical_date=None) == "0"


def test_build_cosmos_dag_file_wires_run_id_var_for_dbtdag_and_dbttaskgroup() -> None:
    ikm_trunc = KnowledgeModuleIR(
        km_type="IKM", name="IKM Oracle Insert", options={"TRUNCATE_TARGET_TABLE": "true"}
    )
    mapping = MappingIR(
        source_file="m.xml",
        source_sha256="c" * 64,
        project_name="FIN",
        folder_name="FIN_FLD",
        mapping_name="M_DAG_RUN_ID",
        source_technologies=["oracle"],
        components=[
            ComponentIR(
                comp_id="S",
                name="SRC",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="SRCM",
                table_name="SRC",
                attributes=[AttributeIR(attr_id="a1", name="ID", datatype="NUMBER", length=10)],
            ),
            ComponentIR(
                comp_id="T",
                name="TGT",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="TGTM",
                table_name="TGT",
                attributes=[
                    AttributeIR(attr_id="a2", name="ID", datatype="NUMBER", length=10, expression="SRC.ID")
                ],
                knowledge_modules=[ikm_trunc],
            ),
        ],
        connections=[ConnectionIR(from_comp="S", from_cp="OUTPUT1", to_comp="T", to_cp="INPUT1")],
    )
    proposal = build_hierarchy_proposal(mapping, target_dialect="oracle")

    dag_default = build_cosmos_dag_file(mapping, proposal, conversion_status="CONVERTED")
    assert "DbtDag(" in dag_default.content
    assert "dbt_vars=" not in dag_default.content

    dag_pure = build_cosmos_dag_file(
        mapping, proposal, conversion_status="CONVERTED", run_id_var="odi_sess_no"
    )
    ast.parse(dag_pure.content)
    assert "DbtDag(" in dag_pure.content
    assert "dbt_vars={'odi_sess_no':" in dag_pure.content

    pkg = PackageIR(
        source_file="p.xml",
        source_sha256="c" * 64,
        folder_name="FIN_FLD",
        package_name="PKG_RUN",
        mapping_name="M_DAG_RUN_ID",
        steps=[
            PackageStepIR(step_id="1", name="SET_VAR", step_type="VARIABLE", ok_next_step="2"),
            PackageStepIR(
                step_id="2",
                name="RUN_MAP",
                step_type="MAPPING",
                mapping_name="M_DAG_RUN_ID",
            ),
        ],
    )
    dag_pkg = build_cosmos_dag_file(
        mapping, proposal, package=pkg, conversion_status="CONVERTED", run_id_var="odi_sess_no"
    )
    ast.parse(dag_pkg.content)
    assert "DbtTaskGroup(" in dag_pkg.content
    assert "dbt_vars={'odi_sess_no':" in dag_pkg.content

    dag_explicit = build_cosmos_dag_file(
        mapping,
        proposal,
        conversion_status="CONVERTED",
        dbt_vars={"odi_sess_no": "{{ params.custom_id }}"},
        run_id_var="odi_sess_no",
    )
    assert "dbt_vars={'odi_sess_no': '{{ params.custom_id }}'}" in dag_explicit.content

    with pytest.raises(ValueError, match="run_id_var"):
        build_cosmos_dag_file(mapping, proposal, run_id_var="invalid-name")
