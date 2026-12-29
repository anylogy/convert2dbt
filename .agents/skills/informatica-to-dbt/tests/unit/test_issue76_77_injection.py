from __future__ import annotations

import ast
import io
import json
import re
import subprocess
import sys
from collections.abc import Iterator
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import jinja2.sandbox
import pytest
import sqlglot
import yaml
from conftest import EMPLOYEES_XML
from dag_slice_stubs import with_test_slices
from signing_helpers import sign_approval_requests

from inf2dbt.cli import main
from inf2dbt.convert.cosmos_emitter import emit_cosmos_dag
from inf2dbt.convert.dbt_emitter import (
    UnsafeTemplateValueError,
    attach_provenance_header,
    escaped_jinja_diagnostics,
    get_template_env,
    render_template,
)
from inf2dbt.convert.deterministic import CteBlock
from inf2dbt.convert.expr_translator import (
    escape_with_placeholders,
    translate_expression,
    transpile_sql_override,
)
from inf2dbt.core import escaping
from inf2dbt.models.diagnostics import EmittedFile
from inf2dbt.models.ir import WorkflowIR, WorkflowLinkIR, WorkflowTaskIR
from inf2dbt.models.proposal import HierarchyProposal, ProposedModel, SelectorSpec
from inf2dbt.validate.dbt_jinja import DbtJinjaRenderer, DbtRenderError
from inf2dbt.validate.dbt_validator import find_dbt_executable, run_dbt_compile
from inf2dbt.validate.jinja_allowlist import find_forbidden_constructs

_STUB_IMPORTER = r"""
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

    def __truediv__(self, other):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _Operator(_Any):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        keep = ("task_id", "op_args", "op_kwargs", "bash_command", "filepath")
        CALLS.append({k: v for k, v in kwargs.items() if k in keep})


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
"""

# PEP 263: a comment on line 1 or 2 that matches this sets the source encoding.
_CODING_COOKIE_RE = re.compile(r"^[ \t\f]*#.*?coding[:=][ \t]*([-\w.]+)")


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
    env = jinja2.sandbox.SandboxedEnvironment(keep_trailing_newline=True)
    return env.from_string(text).render()


def _dbt_render_text(text: str) -> str:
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


def _markers(*dirs: Path) -> list[Path]:
    return [p for d in dirs if d.exists() for p in d.rglob("MARKER*")]


def _attr(text: str) -> str:
    return (
        text.replace("&", "&amp;")
        .replace('"', "&quot;")
        .replace("'", "&apos;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace("\n", "&#10;")
    )


def _export(
    dst: Path, *, task_name: str | None = None, literal: str = "'Y'", override: str = ""
) -> Path:
    text = EMPLOYEES_XML.read_text(encoding="windows-1252")
    text = text.replace('EXPRESSION ="MD5(department_nm)"', 'EXPRESSION ="LENGTH(department_nm)"')
    old_lit = 'EXPRESSION ="&apos;Y&apos;" EXPRESSIONTYPE ="GENERAL" NAME ="active"'
    assert old_lit in text, "fixture changed: port 'active' expression not found"
    text = text.replace(
        old_lit, f'EXPRESSION ="{_attr(literal)}" EXPRESSIONTYPE ="GENERAL" NAME ="active"', 1
    )
    old_filter = 'NAME ="Source Filter" VALUE ="Employees.hired_date &gt; &apos;2020-01-01&apos;"'
    assert old_filter in text, "fixture changed: Source Filter not found"
    if override:
        new_filter = "Employees.hired_date > '2020-01-01' and Employees.first_name <> " + override
        text = text.replace(old_filter, f'NAME ="Source Filter" VALUE ="{_attr(new_filter)}"', 1)
    if task_name is not None:
        name = _attr(task_name)
        start = (
            '        <TASK DESCRIPTION ="" NAME ="Start" REUSABLE ="NO" TYPE ="Start" '
            'VERSIONNUMBER ="1"/>\n'
        )
        task = (
            f'        <TASK DESCRIPTION ="" NAME ="{name}" REUSABLE ="NO" TYPE ="Email" '
            'VERSIONNUMBER ="1"/>\n'
        )
        assert start in text, "fixture changed: Start task not found"
        text = text.replace(start, start + task, 1)
        anchor = (
            '        <WORKFLOWLINK CONDITION ="" FROMTASK ="Start" TOTASK ="s_m_employees_load"/>\n'
        )
        assert anchor in text, "fixture changed: Start link not found"
        instance = (
            f'        <TASKINSTANCE DESCRIPTION ="" ISENABLED ="YES" NAME ="{name}" '
            f'REUSABLE ="NO" TASKNAME ="{name}" TASKTYPE ="Email"/>\n'
        )
        link = (
            f'        <WORKFLOWLINK CONDITION ="" FROMTASK ="s_m_employees_load" '
            f'TOTASK ="{name}"/>\n'
        )
        text = text.replace(anchor, instance + anchor + link, 1)
    dst.write_text(text, encoding="windows-1252")
    return dst


def _pipeline(work: Path, xml: Path) -> tuple[int, dict[str, Any], Path, Path]:
    ir_dir, prop_dir, db = work / "ir", work / "proposals", work / "state.db"
    dbt_dir, dags_dir = work / "dbt", work / "dags"
    common = ["--state-db", str(db), "--format", "json"]
    rc, out = _run_cli_json(["ingest", "--input", str(xml), "--out-ir", str(ir_dir), *common])
    assert rc == 0, out
    rc, out = _run_cli_json(
        ["propose", "--ir-dir", str(ir_dir), "--out-proposal", str(prop_dir), *common]
    )
    assert rc == 0, out
    approve = ["approve", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir), *common]
    rc, out = _run_cli_json(approve)
    assert rc == 1, out
    assert sign_approval_requests(prop_dir)
    rc, out = _run_cli_json(approve)
    assert rc == 0, out
    rc, out = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--dbt-dir",
            str(dbt_dir),
            "--airflow-dags-dir",
            str(dags_dir),
            "--mode",
            "deterministic",
            "--packages-mode",
            "local",
            *common,
        ]
    )
    return rc, out, dbt_dir, dags_dir


def test_cli_export_jinja_and_python_in_names_literals_and_overrides_never_run(
    tmp_path: Path,
) -> None:
    assert find_dbt_executable() is not None, "dbt-core v1 must be installed (#4)"

    base_rc, base_out, _, _ = _pipeline(
        tmp_path / "base", _export(tmp_path / "base.XML", task_name="em_notify")
    )
    assert base_rc == 0, base_out["diagnostics"]

    marker = tmp_path / "MARKER"
    task_name = (
        "em_evil\n**(__import__('os').system('touch " + str(marker) + "_DAG') and {} or {})#"
        " {{ cycler.__init__.__globals__.os.system('touch " + str(marker) + "_AF') }}"
    )
    literal = "'Y{{ cycler.__init__.__globals__.os.system(\"touch " + str(marker) + "_LIT\") }}'"
    override = "'{{ run_query(\"delete from hr.audit\") }}'"
    work = tmp_path / "evil"
    rc, out, dbt_dir, dags_dir = _pipeline(
        work,
        _export(tmp_path / "evil.XML", task_name=task_name, literal=literal, override=override),
    )

    assert rc != 0, out
    assert out["conversions"][0]["status"] == "PARTIAL"
    errors = {d["code"] for d in out["diagnostics"] if d["severity"] == "ERROR"}
    assert errors == {"INF-SEC-005", "INF-DAG-002"}, out["diagnostics"]
    blocked = {d["target_path"] for d in out["diagnostics"] if d["code"] == "INF-SEC-005"}
    assert any(str(p).startswith("models/marts/") for p in blocked), blocked
    assert _markers(tmp_path, Path.cwd()) == []

    sql_files = sorted((dbt_dir / "models").rglob("*.sql"))
    sql_text = "\n".join(p.read_text(encoding="utf-8") for p in sql_files)
    assert escaping.jinja_text(literal) in sql_text
    assert escaping.jinja_text(override) in sql_text
    assert "{{ cycler" not in sql_text and "{{ run_query" not in sql_text
    for path in sql_files:
        assert find_forbidden_constructs(path.read_text(encoding="utf-8")) == [], path

    dags = sorted(dags_dir.rglob("dag_*.py"))
    assert len(dags) == 1
    dag_text = dags[0].read_text(encoding="utf-8")
    ast.parse(dag_text)
    assert not any(_CODING_COOKIE_RE.match(ln) for ln in dag_text.splitlines()[:2])
    assert "informatica_fail_closed_guard" in dag_text
    calls = _import_dags(tmp_path, dags)
    targets = [
        _airflow_render(c["op_kwargs"]["target"])
        for c in calls
        if "target" in (c.get("op_kwargs") or {})
    ]
    assert task_name in targets, targets
    assert _markers(tmp_path, Path.cwd()) == []

    _run_cli_json(
        [
            "validate",
            "--dbt-dir",
            str(dbt_dir),
            "--ir-dir",
            str(work / "ir"),
            "--target-dialect",
            "duckdb",
            "--offline-stubs",
            "--state-db",
            str(work / "state.db"),
            "--format",
            "json",
        ]
    )
    assert _markers(tmp_path, Path.cwd(), dbt_dir) == []

    comp = run_dbt_compile(dbt_dir, offline_stubs=True, timeout_s=600)
    assert comp.passed, comp.diagnostics
    compiled = "\n".join(
        p.read_text(encoding="utf-8") for p in (dbt_dir / "target" / "compiled").rglob("*.sql")
    )
    assert literal in compiled
    assert override in compiled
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
        'tab\there | pipe \' {{ "q" }}',
    ]


def _model(name: str, mapping: str) -> ProposedModel:
    return ProposedModel(
        model_name=name,
        layer="marts",
        relative_path=Path("models") / "marts" / f"{name}.sql",
        materialization="table",
        source_mapping=mapping,
        tags=["wf_x"],
    )


def _workflow(folder: str, name: str, session: str, mapping: str, email: str) -> WorkflowIR:
    return WorkflowIR(
        source_file="wf.xml",
        source_sha256="a" * 64,
        folder_name=folder,
        workflow_name=name,
        tasks=[
            WorkflowTaskIR(instance_name="Start", task_type="Start"),
            WorkflowTaskIR(
                instance_name=session,
                task_type="Session",
                mapping_name=mapping,
                attributes={"FAIL_PARENT_IF_INSTANCE_FAILS": "YES"},
            ),
            WorkflowTaskIR(instance_name=email, task_type="Email"),
        ],
        links=[
            WorkflowLinkIR(from_task="Start", to_task=session),
            WorkflowLinkIR(from_task=session, to_task=email, condition="$s.Status = FAILED"),
        ],
    )


def test_dag_names_cannot_inject_python_or_airflow_jinja(tmp_path: Path) -> None:
    marker = tmp_path / "MARKER"
    dag_files: list[Path] = []
    for idx, text in enumerate(_hostile(marker)):
        mapping = f"m{idx} {text}"
        wf = _workflow(f"F {text}", f"wf{idx} {text}", f"s{idx} {text}", mapping, f"e {text}")
        prop = HierarchyProposal(
            workflow_name=wf.workflow_name,
            folder_name=wf.folder_name,
            models=[_model(f"dim_{idx}", mapping)],
        )
        simple_wf = wf.model_copy(update={"tasks": wf.tasks[:2], "links": wf.links[:1]})
        simple_prop = prop.model_copy(
            update={"selectors": [SelectorSpec(name=f"sel {text}", description=text)]}
        )
        cases = [
            (prop, wf, (), ()),
            (prop, wf, (mapping,), [f"INF-GEN-006: blocked {text}"]),
            (simple_prop, simple_wf, (), ()),
        ]
        for case, (c_prop, c_wf, blocked, errors) in enumerate(cases):
            dag = emit_cosmos_dag(c_prop, c_wf, blocked_mappings=blocked, blocking_errors=errors)
            assert ("DbtDag(" in dag.content) == (case == 2)
            lines = dag.content.splitlines()
            assert lines[0].startswith("#") and lines[1].startswith("#"), lines[:3]
            assert not any(_CODING_COOKIE_RE.match(ln) for ln in lines[:2]), lines[:2]
            ast.parse(dag.content)
            path = tmp_path / "dags" / f"dag_{idx}_{case}.py"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(dag.content.encode("utf-8"))
            dag_files.append(path)

    calls = _import_dags(tmp_path, dag_files)
    assert _markers(tmp_path, Path.cwd()) == []

    rendered = {_airflow_render(s) for call in calls for s in _strings(call.get("op_kwargs") or {})}
    for text in _hostile(marker):
        # Jinja (so Airflow) reads every line break in a template as "\n".
        as_jinja = text.replace("\r\n", "\n").replace("\r", "\n")
        assert any(f"e {as_jinja}" in r for r in rendered), text
        assert any(f"blocked {as_jinja}" in r for r in rendered), text
    assert _markers(tmp_path, Path.cwd()) == []


def test_python_templates_refuse_an_unescaped_multi_line_value() -> None:
    env = get_template_env(python=True)
    with pytest.raises(UnsafeTemplateValueError):
        env.from_string("x = {{ v }}").render(v="a\nimport os")
    assert env.from_string("x = {{ v | py_str }}").render(v="a\nimport os") == "x = 'a\\nimport os'"


def _render_dbt(sql: str, marker: Path, **kwargs: Any) -> Any:
    assert find_forbidden_constructs(sql) == [], sql
    result = DbtJinjaRenderer(target_type="duckdb", **kwargs).render(sql)
    assert _markers(marker.parent) == []
    return result


def _dbt_yaml(body: str) -> Any:
    data = yaml.safe_load(body)

    def walk(value: Any) -> Any:
        if isinstance(value, str):
            return _dbt_render_text(value)
        if isinstance(value, dict):
            return {walk(k): walk(v) for k, v in value.items()}
        if isinstance(value, list):
            return [walk(v) for v in value]
        return value

    return walk(data)


@pytest.mark.parametrize("idx", range(len(_hostile(Path("/x")))))
def test_every_template_keeps_hostile_text_inert(tmp_path: Path, idx: int) -> None:
    marker = tmp_path / "MARKER"
    text = _hostile(marker)[idx]
    as_jinja = text.replace("\r\n", "\n").replace("\r", "\n")

    lit = translate_expression("'" + text.replace("'", "''") + "'", target_dialect="duckdb")
    ovr = transpile_sql_override(
        "select a from t where b = '" + text.replace("'", "''") + "'", target_dialect="duckdb"
    )

    def comments_only(template: str, value: str) -> str:
        cte = CteBlock(name="c1", sql="select 1 as a", comment=f"{value}\n-- TODO second {value}")
        if template == "singular_test.sql.j2":
            return render_template(
                template, tags=[value], comment=value, ctes=[cte], final_from="c1"
            )
        return render_template(
            template,
            materialization="table",
            unique_key=None,
            tags=[value],
            write_mode_warnings=[value],
            ctes=[cte],
            final_projections=["a"],
            final_from="c1",
        )

    def code_lines(sql: str) -> list[str]:
        return [ln for ln in sql.splitlines() if ln.strip() and not ln.lstrip().startswith("--")]

    for template in ("cte_model.sql.j2", "singular_test.sql.j2"):
        result = _render_dbt(comments_only(template, text), marker)
        plain = _render_dbt(comments_only(template, "plain"), marker)
        assert code_lines(result.sql) == code_lines(plain.sql), result.sql
        assert result.config["tags"] == [text]
        printed = escaping.one_line(text).replace("*/", "* /")
        assert f"-- WARNING(inf2dbt): {printed}" in result.sql or template != "cte_model.sql.j2"

    sql = render_template(
        "cte_model.sql.j2",
        materialization="table",
        unique_key=None,
        tags=["t"],
        ctes=[
            CteBlock(name="c1", sql=ovr.sql),
            CteBlock(name="c2", sql=f"select {lit.sql} as a from c1"),
        ],
        final_projections=["a"],
        final_from="c2",
    )
    rendered = _render_dbt(sql, marker).sql
    literals = [
        node.this
        for node in sqlglot.parse_one(rendered, read="duckdb").find_all(sqlglot.exp.Literal)
        if node.is_string
    ]
    assert literals.count(as_jinja) == 2, (literals, rendered)

    sql = render_template(
        "staging_model.sql.j2",
        materialization="view",
        tags=[text],
        columns=["a"],
        source_system=text,
        source_table=text,
    )
    assert _render_dbt(sql, marker).sources == [(text, text)]
    sql = render_template(
        "snapshot_model.sql.j2",
        snapshot_name="snp_x",
        target_schema=text,
        unique_key=text,
        upstream_model=text,
    )
    result = _render_dbt(sql, marker)
    assert result.refs == [text]
    assert result.config["unique_key"] == text
    assert result.config["target_schema"] == text

    macro = render_template(
        "mapplet_macro.sql.j2",
        mapplet_name=text,
        mode=text,
        macro_name="mplt_x",
        params_signature="input_cte",
        macro_sql="select 1 as a from {{ input_cte }}",
    )
    assert find_forbidden_constructs(macro, allow_macro_definitions=True) == []
    renderer = DbtJinjaRenderer(target_type="duckdb", macro_sources=[macro])
    assert renderer.macro_errors == []
    assert "select 1 as a from c" in renderer.render("{{ mplt_x('c') }}").sql

    body = render_template(
        "models_schema.yml.j2",
        models=[
            {
                "name": text,
                "description": text,
                "enforce_contract": True,
                "tests": [{"dbt_utils.unique_combination_of_columns": {text: [text]}}],
                "columns": [
                    {
                        "name": text,
                        "data_type": text,
                        "tests": [
                            "not_null",
                            {"accepted_values": {"arguments": {"values": [text, "b"]}}},
                        ],
                    }
                ],
            }
        ],
    )
    model = _dbt_yaml(body)["models"][0]
    assert model["name"] == model["description"] == as_jinja
    assert model["data_tests"] == [
        {"dbt_utils.unique_combination_of_columns": {as_jinja: [as_jinja]}}
    ]
    col = model["columns"][0]
    assert col["name"] == col["data_type"] == as_jinja
    assert col["data_tests"][1] == {"accepted_values": {"arguments": {"values": [as_jinja, "b"]}}}

    body = render_template(
        "sources.yml.j2",
        source_system=text,
        schema_name=text,
        tables=[
            {
                "name": text,
                "identifier": text,
                "description": text,
                "columns": [{"name": text, "data_type": text}],
            }
        ],
    )
    src = _dbt_yaml(body)["sources"][0]
    assert src["name"] == src["schema"] == as_jinja
    tbl = src["tables"][0]
    assert tbl["name"] == tbl["identifier"] == tbl["description"] == as_jinja
    assert tbl["columns"] == [{"name": as_jinja, "data_type": as_jinja}]

    sel = SimpleNamespace(
        name=text, description=text, definition=SimpleNamespace(method=text, value=text)
    )
    body = render_template("selectors.yml.j2", selectors=[sel])
    assert _dbt_yaml(body)["selectors"] == [
        {
            "name": as_jinja,
            "description": as_jinja,
            "definition": {"method": as_jinja, "value": as_jinja},
        }
    ]

    body = render_template(
        "dbt_project.yml.j2", project_name="p", profile_name="q", dbt_vars={text: text}
    )
    assert _dbt_yaml(body)["vars"] == {as_jinja: as_jinja}

    entry = {
        "name": text,
        "database_type": text,
        "flatfile_delimited": text,
        "codepage": text,
        "columns_count": 3,
    }
    body = render_template(
        "hop_offload.yml.j2",
        workflow_name=text,
        folder_name=text,
        items=[
            {
                "pipeline_name": "hop_x",
                "mapping_name": text,
                "reason": text,
                "sources": [entry],
                "targets": [entry],
            }
        ],
    )
    hop = yaml.safe_load(body)
    assert hop["workflow"] == hop["folder"] == text
    item = hop["offload_pipelines"][0]
    assert item["mapping_name"] == item["reason"] == text
    assert item["sources"][0]["name"] == item["sources"][0]["codepage"] == text
    assert not escaping.has_escaped_jinja(body)

    for rel in (Path("models/m.sql"), Path("models/m.yml"), Path("dags/d.py")):
        content = attach_provenance_header(
            rel,
            "x = 1\n" if rel.suffix == ".py" else "select 1\n",
            folder=text,
            workflow=text,
            mapping=text,
            complexity=text,
            engine=text,
        )
        head = content.splitlines()[:2]
        prefix = "--" if rel.suffix == ".sql" else "#"
        assert all(ln.startswith(prefix) and escaping.is_one_line(ln) for ln in head), head
        assert not any(_CODING_COOKIE_RE.match(ln) for ln in head), head
        if rel.suffix == ".py":
            namespace: dict[str, Any] = {}
            exec(compile(content.encode("utf-8"), str(rel), "exec"), namespace)
            assert namespace["x"] == 1
        if rel.suffix == ".sql":
            _render_dbt(content, marker)
    assert _markers(tmp_path, Path.cwd()) == []


def test_escape_with_placeholders_never_joins_export_brace_to_generator_jinja() -> None:
    sql = escape_with_placeholders("'a{__tok__' || '{{x}}'", {"__tok__": "{{ var('v') }}"})
    assert sql.startswith("'a" + escaping.ESCAPED_JINJA_OPEN + "{{ var('v') }}'")
    assert find_forbidden_constructs(sql) == []
    env = jinja2.sandbox.ImmutableSandboxedEnvironment()
    assert env.from_string(sql).render(var=lambda name: f"<{name}>") == "'a{<v>' || '{{x}}'"


def test_escaped_jinja_blocks_only_dbt_files() -> None:
    hostile = escaping.jinja_text("{{ x }}")
    files = [
        EmittedFile(relative_path=Path("models/a.sql"), content=hostile, file_kind="sql_model"),
        EmittedFile(relative_path=Path("models/a.yml"), content=hostile, file_kind="schema_yml"),
        EmittedFile(
            relative_path=Path("models/b.sql"), content="{{ ref('x') }}", file_kind="sql_model"
        ),
        EmittedFile(relative_path=Path("dags/d.py"), content=hostile, file_kind="cosmos_dag"),
    ]
    diags = escaped_jinja_diagnostics(files, source_artifact="F/m")
    assert [(d.code, d.target_path) for d in diags] == [
        ("INF-SEC-005", Path("models/a.sql")),
        ("INF-SEC-005", Path("models/a.yml")),
    ]
    assert all(d.severity == "ERROR" for d in diags)


def test_offline_renderer_is_sandboxed_and_never_renders_non_allowlisted_jinja(
    tmp_path: Path,
) -> None:
    marker = tmp_path / "MARKER"
    renderer = DbtJinjaRenderer(target_type="duckdb")
    assert isinstance(renderer.env, jinja2.sandbox.ImmutableSandboxedEnvironment)
    payload = "{{ cycler.__init__.__globals__.os.system('touch " + str(marker) + "') }}"
    with pytest.raises(DbtRenderError, match="allowlist"):
        renderer.render("select 1 " + payload)
    with pytest.raises(DbtRenderError, match="allowlist"):
        renderer.render("select '{{ run_query(\"delete from hr.audit\") }}'")
    evil_macro = "{% macro m() %}" + payload + "{% endmacro %}"
    loaded = DbtJinjaRenderer(target_type="duckdb", macro_sources=[evil_macro])
    assert loaded.macro_errors and "allowlist" in loaded.macro_errors[0]
    with pytest.raises(DbtRenderError):
        loaded.render("{{ m() }}")
    assert _markers(tmp_path) == []
