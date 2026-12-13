from __future__ import annotations

import ast
import re
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import duckdb
import jinja2
import pytest
import toon_format
import yaml
from pydantic import ValidationError
from signing_helpers import approve_proposal_file

from inf2dbt.cli import main
from inf2dbt.convert.cosmos_emitter import (
    emit_cosmos_dag,
    numeric_run_id_airflow_expr,
)
from inf2dbt.convert.dbt_emitter import is_generator_owned
from inf2dbt.convert.expr_translator import (
    RUN_ID_SQL,
    TODO_MARKER,
    get_run_id_var,
    run_id_var_sql,
    translate_expression,
    transpile_sql_override,
    use_run_id_var,
)
from inf2dbt.models.config import OverridesConfig
from inf2dbt.models.ir import WorkflowIR, WorkflowLinkIR, WorkflowTaskIR
from inf2dbt.models.proposal import HierarchyProposal, ProposedModel
from inf2dbt.propose.hierarchy_planner import load_overrides
from inf2dbt.validate.dbt_validator import run_dbt_compile, run_offline_duckdb_explain
from inf2dbt.validate.static_validator import validate_project_directory

REPO_ROOT = Path(__file__).resolve().parents[5]
FIXTURE = REPO_ROOT / "tests" / "fixtures" / "informatica" / "wf_m_employees_load.XML"
MD5_PORT = (
    'DATATYPE ="integer" DEFAULTVALUE ="ERROR(&apos;transformation error&apos;)" '
    'DESCRIPTION ="" EXPRESSION ="MD5(department_nm)"'
)
MD5_EXPR = 'EXPRESSION ="MD5(department_nm)"'
LENGTH_EXPR = 'EXPRESSION ="LENGTH(department_nm)"'
AGG_COUNT_EXPR = 'EXPRESSION ="count(dpt_nm)"'


def test_overrides_config_run_id_var_defaults_to_none_and_accepts_valid_ident(
    tmp_path: Path,
) -> None:
    assert OverridesConfig().run_id_var is None
    assert OverridesConfig(run_id_var=None).run_id_var is None
    assert OverridesConfig(run_id_var="  workflow_run_id  ").run_id_var == "workflow_run_id"
    assert OverridesConfig(run_id_var="_BatchRun_2").run_id_var == "_BatchRun_2"

    ov_path = tmp_path / "overrides.yml"
    ov_path.write_text(yaml.safe_dump({"run_id_var": "wf_run_num"}), encoding="utf-8")
    loaded = load_overrides(ov_path)
    assert loaded.run_id_var == "wf_run_num"


@pytest.mark.parametrize(
    "bad_value",
    ["", "   ", "123_run", "run-id", "run.id", "run') or ('1'=='1", 42],
)
def test_overrides_config_rejects_invalid_run_id_var(bad_value: Any) -> None:
    with pytest.raises(ValidationError):
        OverridesConfig(run_id_var=bad_value)


def test_expr_translator_default_without_run_id_var_is_unchanged() -> None:
    assert get_run_id_var() is None
    res = translate_expression("$PMWorkflowRunId", target_dialect="postgres")
    assert res.sql == RUN_ID_SQL
    assert not res.diagnostics


@pytest.mark.parametrize(
    ("dialect", "expected_type"),
    [
        ("postgres", "BIGINT"),
        ("duckdb", "BIGINT"),
        ("spark", "BIGINT"),
        ("trino", "BIGINT"),
        ("teradata", "BIGINT"),
        ("tsql", "BIGINT"),
        ("oracle", "NUMBER(19)"),
    ],
)
def test_expr_translator_lowers_pmworkflowrunid_to_numeric_cast_var(
    dialect: str,
    expected_type: str,
) -> None:
    expected = f"CAST({{{{ var('workflow_run_id') }}}} AS {expected_type})"
    assert run_id_var_sql("workflow_run_id", dialect) == expected

    res = translate_expression(
        "$PMWorkflowRunId",
        target_dialect=dialect,
        run_id_var="workflow_run_id",
    )
    assert res.sql == expected
    assert not res.diagnostics
    assert TODO_MARKER not in res.sql
    assert "invocation_id" not in res.sql


def test_expr_translator_run_id_var_expressions_and_context_manager() -> None:
    with use_run_id_var("batch_run_id"):
        assert get_run_id_var() == "batch_run_id"
        arith = translate_expression("$PMWorkflowRunId + 1", target_dialect="postgres")
        assert "CAST({{ var('batch_run_id') }} AS BIGINT) + 1" == arith.sql
        assert not arith.diagnostics

        iif = translate_expression("IIF(flag = 1, $PMWorkflowRunId)", target_dialect="postgres")
        assert "ELSE 0 END" in iif.sql
        assert "CAST({{ var('batch_run_id') }} AS BIGINT)" in iif.sql
        assert not iif.diagnostics

        concat = translate_expression("'run-' || $PMWorkflowRunId", target_dialect="duckdb")
        assert "CAST({{ var('batch_run_id') }} AS BIGINT)" in concat.sql
        assert not concat.diagnostics

        with use_run_id_var(None):
            assert get_run_id_var() is None
            res_default = translate_expression("$PMWorkflowRunId", target_dialect="postgres")
            assert res_default.sql == RUN_ID_SQL
        assert get_run_id_var() == "batch_run_id"

    assert get_run_id_var() is None


def test_expr_translator_transpile_sql_override_with_run_id_var() -> None:
    res = transpile_sql_override(
        "SELECT a, 'run_$PMWorkflowRunId' AS lbl FROM src_t WHERE run_id = $PMWorkflowRunId",
        source_dialect="oracle",
        target_dialect="postgres",
        run_id_var="workflow_run_id",
    )
    assert not res.diagnostics
    assert TODO_MARKER not in res.sql
    assert "CAST({{ var('workflow_run_id') }} AS BIGINT)" in res.sql
    assert 'run_{{ var("workflow_run_id")' in res.sql
    assert "invocation_id" not in res.sql


def test_expr_translator_rejects_invalid_run_id_var() -> None:
    with pytest.raises(ValueError, match="run_id_var"):
        translate_expression("$PMWorkflowRunId", run_id_var="bad var")
    with pytest.raises(ValueError, match="run_id_var"):
        with use_run_id_var("123bad"):
            pass


def _run_pipeline(
    work: Path,
    xml_text: str,
    capsys: pytest.CaptureFixture[str],
    *,
    overrides: dict[str, Any] | None = None,
    target_dialect: str = "duckdb",
) -> tuple[int, dict[str, Any], Path]:
    work.mkdir(parents=True, exist_ok=True)
    xml = work / "wf.XML"
    xml.write_text(xml_text, encoding="windows-1252")
    ir_dir, prop_dir, dbt_dir, db = work / "ir", work / "prop", work / "dbt", work / "state.db"
    extra: list[str] = []
    if overrides is not None:
        ov = work / "overrides.yml"
        ov.write_text(yaml.safe_dump(overrides), encoding="utf-8")
        extra = ["--overrides", str(ov)]
    common = ["--state-db", str(db), "--format", "toon"]
    assert main(["ingest", "--input", str(xml), "--out-ir", str(ir_dir), *common]) == 0
    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--out-proposal",
                str(prop_dir),
                *extra,
                *common,
            ]
        )
        == 0
    )
    for pf in prop_dir.glob("*.yml"):
        approve_proposal_file(pf, overrides=overrides)
    capsys.readouterr()
    rc = main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            target_dialect,
            "--dbt-dir",
            str(dbt_dir),
            "--mode",
            "deterministic",
            "--schema-freeze",
            "true",
            *extra,
            *common,
        ]
    )
    out = toon_format.decode(capsys.readouterr().out)
    return rc, out, dbt_dir


_RUN_ID_VAR_SQL = "CAST({{ var('workflow_run_id') }} AS BIGINT)"


@pytest.mark.parametrize(
    ("expr", "dept_hash_sql"),
    [
        pytest.param(
            "$PMWorkflowRunId", f"{_RUN_ID_VAR_SQL} as dept_hash", id="$PMWorkflowRunId"
        ),
        pytest.param(
            "$PMWorkflowRunId + 0",
            f"{_RUN_ID_VAR_SQL} + 0 as dept_hash",
            id="$PMWorkflowRunId + 0",
        ),
        pytest.param(
            "TO_INTEGER($PMWorkflowRunId)",
            f"CAST(ROUND(CAST({_RUN_ID_VAR_SQL} AS DECIMAL(38, 18))) AS INT) as dept_hash",
            id="TO_INTEGER($PMWorkflowRunId)",
        ),
    ],
)
def test_cli_numeric_run_id_blocked_without_override_and_unblocked_with_run_id_var(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    expr: str,
    dept_hash_sql: str,
) -> None:
    fixture_text = FIXTURE.read_text(encoding="windows-1252")
    xml_text = fixture_text.replace(MD5_EXPR, f'EXPRESSION ="{expr}"')

    rc_blocked, out_blocked, dbt_blocked = _run_pipeline(tmp_path / "no_ov", xml_text, capsys)
    assert rc_blocked == 1
    gen006 = [str(d) for d in out_blocked.get("diagnostics", []) if "INF-GEN-006" in str(d)]
    assert any("dept_hash" in d and "invocation_id" in d and "run_id_var" in d for d in gen006)
    mart_blocked = next(dbt_blocked.rglob("dim_departments.sql")).read_text(encoding="utf-8")
    assert "TODO(inf2dbt): INF-GEN-006 run id as number in port dept_hash" in mart_blocked
    dag_blocked = next((dbt_blocked / "airflow" / "dags").glob("dag_*.py")).read_text(
        encoding="utf-8"
    )
    assert "informatica_fail_closed_guard" in dag_blocked
    assert "dbt_vars=" not in dag_blocked

    rc_ok, out_ok, dbt_ok = _run_pipeline(
        tmp_path / "with_ov",
        xml_text,
        capsys,
        overrides={"run_id_var": "workflow_run_id"},
        target_dialect="duckdb",
    )
    assert rc_ok == 0, out_ok
    assert not [d for d in out_ok.get("diagnostics", []) if "INF-GEN-006" in str(d)]

    mart_ok = next(dbt_ok.rglob("dim_departments.sql")).read_text(encoding="utf-8")
    assert "CAST({{ var('workflow_run_id') }} AS BIGINT)" in mart_ok
    assert dept_hash_sql in mart_ok
    assert TODO_MARKER not in mart_ok
    assert "invocation_id" not in mart_ok

    proj_text = (dbt_ok / "dbt_project.yml").read_text(encoding="utf-8")
    assert is_generator_owned(proj_text)
    proj_doc = yaml.safe_load(proj_text)
    assert proj_doc["vars"]["workflow_run_id"] == 0

    dag_ok = next((dbt_ok / "airflow" / "dags").glob("dag_*.py")).read_text(encoding="utf-8")
    ast.parse(dag_ok)
    assert "informatica_fail_closed_guard" not in dag_ok
    assert "'workflow_run_id':" in dag_ok
    assert "dag_run.id" in dag_ok

    static_rep = validate_project_directory(
        dbt_ok, target_dialect="duckdb", schema_freeze=False
    )
    assert static_rep.passed, [d.message for d in static_rep.diagnostics]
    explain_rep = run_offline_duckdb_explain(dbt_ok, target_dialect="duckdb")
    assert explain_rep.passed, [d.message for d in explain_rep.diagnostics]
    if expr == "$PMWorkflowRunId":
        compile_rep = run_dbt_compile(dbt_ok, offline_stubs=True)
        assert compile_rep.passed, [d.message for d in compile_rep.diagnostics]


def test_cli_run_id_var_oracle_dialect_aggregator_and_duckdb_execution(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    fixture_text = FIXTURE.read_text(encoding="windows-1252")
    xml_text = fixture_text.replace(MD5_EXPR, 'EXPRESSION ="$PMWorkflowRunId"').replace(
        AGG_COUNT_EXPR, 'EXPRESSION ="SUM($PMWorkflowRunId)"'
    )

    rc_ora, out_ora, dbt_ora = _run_pipeline(
        tmp_path / "ora",
        xml_text,
        capsys,
        overrides={"run_id_var": "wf_run_id"},
        target_dialect="oracle",
    )
    assert rc_ora == 0, out_ora
    mart_ora = next(dbt_ora.rglob("dim_departments.sql")).read_text(encoding="utf-8")
    assert "CAST({{ var('wf_run_id') }} AS NUMBER(19))" in mart_ora
    assert TODO_MARKER not in mart_ora

    rc_duck, out_duck, dbt_duck = _run_pipeline(
        tmp_path / "duck",
        xml_text,
        capsys,
        overrides={"run_id_var": "wf_run_id"},
        target_dialect="duckdb",
    )
    assert rc_duck == 0, out_duck
    con = duckdb.connect()
    con.execute(
        "create table employees (emp_id int, first_name varchar, last_name varchar, "
        "hired_date timestamp, last_upd_date timestamp, salary decimal(10, 2), "
        "dept_name varchar, loc_code varchar)"
    )
    con.execute(
        "insert into employees values "
        "(1, 'Ada', 'Lovelace', TIMESTAMP '2021-01-01 00:00:00', "
        "TIMESTAMP '2021-01-02 00:00:00', 100.00, 'ENG', 'NYC')"
    )
    stg_sql = next(dbt_duck.rglob("stg_*.sql")).read_text(encoding="utf-8")
    mart_sql = next(dbt_duck.rglob("dim_departments.sql")).read_text(encoding="utf-8")

    def _render_for_duckdb(sql: str, run_id_value: int) -> str:
        s = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.S)
        s = re.sub(r"\{%\s*if is_incremental\(\)\s*%\}.*?\{%\s*endif\s*%\}", "", s, flags=re.S)
        s = re.sub(r"\{\{\s*source\('[^']+',\s*'([^']+)'\)\s*\}\}", r"\1", s)
        s = re.sub(r"\{\{\s*ref\('([^']+)'\)\s*\}\}", r"\1", s)
        s = re.sub(r"\{\{\s*var\('wf_run_id'\)\s*\}\}", str(run_id_value), s)
        s = re.sub(r"\{\{\s*var\('var100'\)\s*\}\}", "0", s)
        s = re.sub(r"\{\{\s*var\(\"var100\"\)\s*\|[^}]+\}\}", "skip", s)
        return s

    stg_name = next(dbt_duck.rglob("stg_*.sql")).stem
    con.execute(f"create view {stg_name} as {_render_for_duckdb(stg_sql, 42001)}")
    for int_file in sorted(dbt_duck.rglob("int_*.sql")):
        con.execute(
            f"create view {int_file.stem} as "
            f"{_render_for_duckdb(int_file.read_text(encoding='utf-8'), 42001)}"
        )
    rows = con.execute(_render_for_duckdb(mart_sql, 42001)).fetchall()
    assert len(rows) == 1
    assert rows[0][0] == 42001


def _render_airflow_jinja(template_str: str, **ctx: Any) -> str:
    env = jinja2.Environment()
    return env.from_string(template_str).render(**ctx)


def test_numeric_run_id_airflow_expr_renders_integers_across_contexts() -> None:
    expr = numeric_run_id_airflow_expr("workflow_run_id")

    assert (
        _render_airflow_jinja(
            expr,
            dag_run=SimpleNamespace(id=42, conf={"workflow_run_id": 987654}),
            logical_date=datetime(2026, 4, 1, 12, 0, tzinfo=UTC),
        )
        == "987654"
    )
    assert (
        _render_airflow_jinja(
            expr,
            dag_run=SimpleNamespace(id=42, conf={"workflow_run_id": 0}),
            logical_date=datetime(2026, 4, 1, 12, 0, tzinfo=UTC),
        )
        == "0"
    )

    assert (
        _render_airflow_jinja(
            expr,
            dag_run=SimpleNamespace(id=42, conf={}),
            logical_date=datetime(2026, 4, 1, 12, 0, tzinfo=UTC),
        )
        == "42"
    )
    assert (
        _render_airflow_jinja(
            expr,
            dag_run=SimpleNamespace(id=77, conf={"other_key": "abc"}),
            logical_date=datetime(2026, 4, 1, 12, 0, tzinfo=UTC),
        )
        == "77"
    )

    rendered_ts = _render_airflow_jinja(
        expr,
        dag_run=SimpleNamespace(id=None, conf={}),
        logical_date=datetime(2026, 4, 1, 12, 0, tzinfo=UTC),
    )
    assert rendered_ts == str(int(datetime(2026, 4, 1, 12, 0, tzinfo=UTC).timestamp()))
    assert int(rendered_ts) > 0

    assert _render_airflow_jinja(expr, dag_run=None, logical_date=None) == "0"


def test_emit_cosmos_dag_wires_run_id_var_for_pure_and_mixed_dags() -> None:
    prop_pure = HierarchyProposal(
        workflow_name="wf_pure",
        folder_name="FIN",
        models=[
            ProposedModel(
                model_name="fct_pure",
                layer="marts",
                relative_path=Path("models/marts/fct_pure.sql"),
                materialization="table",
                source_mapping="m_pure",
                tags=["wf_pure"],
            )
        ],
    )
    wf_pure = WorkflowIR(
        source_file="wf_pure.xml",
        source_sha256="a" * 64,
        folder_name="FIN",
        workflow_name="wf_pure",
        tasks=[
            WorkflowTaskIR(instance_name="Start", task_type="Start"),
            WorkflowTaskIR(
                instance_name="s_pure",
                task_type="Session",
                mapping_name="m_pure",
                attributes={"FAIL_PARENT_IF_INSTANCE_FAILS": "YES"},
            ),
        ],
        links=[WorkflowLinkIR(from_task="Start", to_task="s_pure")],
    )

    dag_no_ov = emit_cosmos_dag(prop_pure, wf_pure)
    assert "dbt_vars=" not in dag_no_ov.content

    dag_pure = emit_cosmos_dag(prop_pure, wf_pure, run_id_var="workflow_run_id")
    ast.parse(dag_pure.content)
    assert "DbtDag(" in dag_pure.content
    assert "dbt_vars=" in dag_pure.content
    assert "'workflow_run_id':" in dag_pure.content
    assert "params=" not in dag_pure.content

    wf_mixed = WorkflowIR(
        source_file="wf_mixed.xml",
        source_sha256="b" * 64,
        folder_name="FIN",
        workflow_name="wf_mixed",
        variables={"$$BATCH_DATE": "2026-04-01", "$PMWorkflowRunId": ""},
        tasks=[
            WorkflowTaskIR(instance_name="Start", task_type="Start"),
            WorkflowTaskIR(
                instance_name="s_pure",
                task_type="Session",
                mapping_name="m_pure",
                attributes={"FAIL_PARENT_IF_INSTANCE_FAILS": "YES"},
            ),
            WorkflowTaskIR(
                instance_name="cmd_done",
                task_type="Command",
                attributes={
                    "command:c1": "echo ok",
                    "FAIL_PARENT_IF_INSTANCE_FAILS": "YES",
                },
            ),
        ],
        links=[
            WorkflowLinkIR(from_task="Start", to_task="s_pure"),
            WorkflowLinkIR(
                from_task="s_pure",
                to_task="cmd_done",
                condition="$s_pure.Status = SUCCEEDED",
            ),
        ],
    )
    dag_mixed = emit_cosmos_dag(prop_pure, wf_mixed, run_id_var="workflow_run_id")
    ast.parse(dag_mixed.content)
    assert "DbtTaskGroup(" in dag_mixed.content
    assert "'workflow_run_id':" in dag_mixed.content
    assert "'batch_date': '{{ params.batch_date }}'" in dag_mixed.content

    with pytest.raises(ValueError, match="run_id_var"):
        emit_cosmos_dag(prop_pure, wf_pure, run_id_var="not-valid!")
