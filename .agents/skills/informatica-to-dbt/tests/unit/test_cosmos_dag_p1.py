from __future__ import annotations

import ast
import subprocess
import sys
import types
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import jinja2
import pytest
from dag_slice_stubs import with_test_slices

from inf2dbt.convert.cosmos_emitter import (
    cosmos_dag_diagnostics,
    emit_cosmos_dag,
    hop_pipeline_relpath,
    parse_link_condition,
)
from inf2dbt.convert.dbt_emitter import render_template
from inf2dbt.models.ir import WorkflowIR, WorkflowLinkIR, WorkflowTaskIR
from inf2dbt.models.proposal import (
    CommandTaskSpec,
    HierarchyProposal,
    OffloadTaskSpec,
    ProposedModel,
)


class AirflowFailError(Exception):
    pass


class AirflowSkipError(Exception):
    pass


class _Registry:
    def __init__(self) -> None:
        self.nodes: dict[str, _Node] = {}
        self.edges: list[tuple[str, str]] = []


_REG = _Registry()


class _Node:
    kind = "node"

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.node_id: str = (
            kwargs.pop("task_id", None) or kwargs.pop("group_id", None) or kwargs.pop("dag_id")
        )
        self.kwargs = kwargs
        _REG.nodes[self.node_id] = self

    def __rshift__(self, other: _Node) -> _Node:
        _REG.edges.append((self.node_id, other.node_id))
        return other


class _Bash(_Node):
    kind = "bash"


class _Empty(_Node):
    kind = "empty"


class _Python(_Node):
    kind = "python"


class _Group(_Node):
    kind = "dbt_group"


class _Sensor(_Node):
    kind = "sensor"


class _Dag:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.kwargs = kwargs

    def __enter__(self) -> _Dag:
        return self

    def __exit__(self, *exc: object) -> None:
        return None


class _Anything:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.kwargs = kwargs


class _Enum:
    def __getattr__(self, name: str) -> str:
        return name


@pytest.fixture()
def airflow_stubs(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Registry]:
    def _mod(name: str, **attrs: Any) -> None:
        mod = types.ModuleType(name)
        for key, value in attrs.items():
            setattr(mod, key, value)
        monkeypatch.setitem(sys.modules, name, mod)

    _mod("airflow")
    _mod("airflow.providers")
    _mod("airflow.providers.standard")
    _mod("airflow.sdk", DAG=_Dag)
    _mod(
        "airflow.sdk.exceptions",
        AirflowFailException=AirflowFailError,
        AirflowSkipException=AirflowSkipError,
    )
    _mod("airflow.providers.standard.operators")
    _mod("airflow.providers.standard.operators.bash", BashOperator=_Bash)
    _mod("airflow.providers.standard.operators.empty", EmptyOperator=_Empty)
    _mod("airflow.providers.standard.operators.python", PythonOperator=_Python)
    _mod("airflow.providers.standard.sensors")
    _mod("airflow.providers.standard.sensors.python", PythonSensor=_Sensor)
    sys.modules["airflow.sdk"].TriggerRule = _Enum()
    _mod(
        "cosmos",
        DbtDag=_Group,
        DbtTaskGroup=_Group,
        ExecutionConfig=_Anything,
        ExecutionMode=_Enum(),
        LoadMode=_Enum(),
        ProfileConfig=_Anything,
        ProjectConfig=_Anything,
        RenderConfig=_Anything,
    )
    _REG.nodes.clear()
    _REG.edges.clear()
    yield _REG


class _TI:
    """The Task SDK RuntimeTaskInstance surface that the generated callables use."""

    def __init__(self, task_id: str, run_states: dict[str, str | None]) -> None:
        self.task_id = task_id
        self.run_states = run_states

    def get_task_states(self, dag_id: str, run_ids: list[str]) -> dict[str, dict[str, Any]]:
        assert run_ids == [_RUN_ID]
        return {_RUN_ID: dict(self.run_states)}


_RUN_ID = "manual__2026-01-01T00:00:00+00:00"


def _ti_id(node: _Node) -> str:
    # A DbtTaskGroup holds Cosmos tasks named "<group_id>.<model>_run".
    return f"{node.node_id}.model_run" if node.kind == "dbt_group" else node.node_id


def run_dag(
    content: str, reg: _Registry, outcomes: dict[str, str] | None = None
) -> tuple[dict[str, Any], dict[str, str]]:
    outcomes = outcomes or {}
    ns: dict[str, Any] = {"__name__": "generated_dag"}
    exec(compile(with_test_slices(content), "generated_dag.py", "exec"), ns)
    upstream: dict[str, set[str]] = {nid: set() for nid in reg.nodes}
    for src, dst in reg.edges:
        upstream[dst].add(src)
    states: dict[str, str] = {}
    ti_states: dict[str, str | None] = {_ti_id(n): None for n in reg.nodes.values()}
    pending = list(reg.nodes)
    while pending:
        ready = [n for n in pending if all(u in states for u in upstream[n])]
        assert ready, f"cycle or dangling dependency among {pending}"
        for nid in ready:
            pending.remove(nid)
            node = reg.nodes[nid]
            ups = [states[u] for u in upstream[nid]]
            rule = node.kwargs.get("trigger_rule", "ALL_SUCCESS")
            if rule == "ALL_SUCCESS" and any(s in {"failed", "upstream_failed"} for s in ups):
                state = "upstream_failed"
            elif rule == "ALL_SUCCESS" and any(s == "skipped" for s in ups):
                state = "skipped"
            elif node.kind == "python":
                ctx = {"run_id": _RUN_ID, "task_instance": _TI(nid, ti_states)}
                try:
                    node.kwargs["python_callable"](**node.kwargs.get("op_kwargs", {}), **ctx)
                    state = "success"
                except AirflowSkipError:
                    state = "skipped"
                except AirflowFailError:
                    state = "failed"
            else:
                state = outcomes.get(nid, "success")
            states[nid] = state
            ti_states[_ti_id(node)] = state
    leaves = [n for n in reg.nodes if not any(src == n for src, _ in reg.edges)]
    failed = any(states[n] in {"failed", "upstream_failed"} for n in leaves)
    states["__dag_run__"] = "failed" if failed else "success"
    return ns, states


def _session(name: str, mapping: str, **attrs: str) -> WorkflowTaskIR:
    return WorkflowTaskIR(
        instance_name=name, task_type="Session", mapping_name=mapping, attributes=attrs
    )


def _model(name: str, mapping: str, refs: list[str] | None = None, mat: str = "table") -> Any:
    layer = "staging" if name.startswith("stg_") else "marts"
    return ProposedModel(
        model_name=name,
        layer=layer,
        relative_path=Path("models") / layer / f"{name}.sql",
        materialization=mat,
        source_mapping=mapping,
        upstream_refs=refs or [],
        tags=["wf_p1"],
    )


def _workflow(
    tasks: list[WorkflowTaskIR], links: list[tuple[str, str, str | None]]
) -> WorkflowIR:
    return WorkflowIR(
        source_file="wf_p1.xml",
        source_sha256="a" * 64,
        folder_name="P1",
        workflow_name="wf_p1",
        tasks=[WorkflowTaskIR(instance_name="Start", task_type="Start"), *tasks],
        links=[WorkflowLinkIR(from_task=f, to_task=t, condition=c) for f, t, c in links],
    )


def _proposal(models: list[Any], offload: list[str] | None = None) -> HierarchyProposal:
    offload = offload or []
    return HierarchyProposal(
        workflow_name="wf_p1",
        folder_name="P1",
        models=models,
        offload_tasks=offload,
        offload_specs=[
            OffloadTaskSpec(
                mapping_name=m,
                folder_name="P1",
                reason="FIXED_WIDTH",
                manifest_path=Path("offload") / "wf_p1_offload.yml",
            )
            for m in offload
        ],
    )


def _two_session_wf(
    cond: str | None, *, fail_parent_a: str | None = None
) -> tuple[HierarchyProposal, WorkflowIR]:
    attrs = {"FAIL_PARENT_IF_INSTANCE_FAILS": fail_parent_a} if fail_parent_a else {}
    wf = _workflow(
        [
            _session("s_a", "m_a", **attrs),
            WorkflowTaskIR(instance_name="email_b", task_type="Email"),
        ],
        [("Start", "s_a", None), ("s_a", "email_b", cond)],
    )
    return _proposal([_model("a_tbl", "m_a")]), wf


def _hop_wf() -> tuple[HierarchyProposal, WorkflowIR]:
    wf = _workflow(
        [_session("s_fixed_1", "m_fixed_1"), _session("s_fixed_2", "m_fixed_2")],
        [("Start", "s_fixed_1", None), ("s_fixed_1", "s_fixed_2", "$s_fixed_1.Status = SUCCEEDED")],
    )
    return _proposal([], offload=["m_fixed_1", "m_fixed_2"]), wf


def _render_bash(cmd: str, variables: dict[str, str]) -> str:
    class _Var:
        @staticmethod
        def get(name: str, default: str) -> str:
            return variables.get(name, default)

    return jinja2.Template(cmd).render(var={"value": _Var()})


def test_each_hop_task_runs_only_its_own_pipeline_by_absolute_path(
    airflow_stubs: _Registry, tmp_path: Path
) -> None:
    prop, wf = _hop_wf()
    dag = emit_cosmos_dag(prop, wf, hop_project_dir="/srv/hop/project")
    assert "offload/wf_p1_offload.yml" not in dag.content
    assert "hop-run.sh -f" not in dag.content
    ns, _ = run_dag(dag.content, airflow_stubs)
    assert ns["HOP_PROJECT_DIR_DEFAULT"] == "/srv/hop/project"

    project = tmp_path / "hop project"
    (project / "pipelines").mkdir(parents=True)
    for m in ("m_fixed_1", "m_fixed_2"):
        (project / hop_pipeline_relpath(m)).write_text("<pipeline/>", encoding="utf-8")
    fake_run = tmp_path / "hop-run.sh"
    fake_run.write_text('#!/usr/bin/env bash\necho "ARGS $*"\n', encoding="utf-8")
    fake_run.chmod(0o755)
    variables = {
        "inf2dbt_hop_project_dir": str(project),
        "inf2dbt_hop_run_script": str(fake_run),
    }
    elsewhere = tmp_path / "unrelated_cwd"
    elsewhere.mkdir()

    for task_id, mapping in (("s_fixed_1", "m_fixed_1"), ("s_fixed_2", "m_fixed_2")):
        cmd = airflow_stubs.nodes[task_id].kwargs["bash_command"]
        script = _render_bash(cmd, variables)
        out = subprocess.run(
            ["bash", "-c", script], cwd=elsewhere, capture_output=True, text=True, check=True
        )
        assert out.stdout.strip() == (
            f"ARGS --file={project / hop_pipeline_relpath(mapping)} --runconfig=local"
        )

    cmd = airflow_stubs.nodes["s_fixed_1"].kwargs["bash_command"]
    bad = subprocess.run(
        ["bash", "-c", _render_bash(cmd, {**variables, "inf2dbt_hop_project_dir": "rel/dir"})],
        cwd=elsewhere,
        capture_output=True,
        text=True,
    )
    assert bad.returncode == 1
    assert "must be an absolute path" in bad.stderr
    (project / hop_pipeline_relpath("m_fixed_1")).unlink()
    missing = subprocess.run(
        ["bash", "-c", _render_bash(cmd, variables)], capture_output=True, text=True
    )
    assert missing.returncode == 1
    assert "Hop pipeline not found" in missing.stderr


def test_hop_defaults_must_be_absolute() -> None:
    prop, wf = _hop_wf()
    with pytest.raises(ValueError, match="hop_project_dir"):
        emit_cosmos_dag(prop, wf, hop_project_dir="offload")


def test_hop_manifest_names_the_same_pipeline_file_the_dag_runs() -> None:
    body = render_template(
        "hop_offload.yml.j2",
        workflow_name="wf_p1",
        folder_name="P1",
        items=[
            {
                "pipeline_name": "hop_m_fixed_1",
                "mapping_name": "m_fixed_1",
                "reason": "FIXED_WIDTH",
                "sources": [],
                "targets": [],
            }
        ],
    )
    assert f"pipeline_file: {hop_pipeline_relpath('m_fixed_1')}" in body


@pytest.mark.parametrize(
    ("condition", "expected"),
    [
        (None, []),
        (
            "$s_x.Status  = Succeeded",
            [[{"instance": "s_x", "negate": False, "status": "SUCCEEDED"}]],
        ),
        (
            "$s_x.Status = FAILED OR $s_y.Status <> SUCCEEDED",
            [
                [{"instance": "s_x", "negate": False, "status": "FAILED"}],
                [{"instance": "s_y", "negate": True, "status": "SUCCEEDED"}],
            ],
        ),
        ("$s_x.TgtSuccessRows > 0", None),
        ("$s_x.Status = SUCCEEDED AND $s_x.TgtSuccessRows > 0", None),
        ("($s_x.Status = SUCCEEDED)", None),
        ("$s_x.Status = ABORTED", None),
        ("$$RUN_FLAG = 1", None),
    ],
)
def test_parse_link_condition(condition: str | None, expected: Any) -> None:
    assert parse_link_condition(condition) == expected


def test_succeeded_link_is_a_plain_all_success_dependency(airflow_stubs: _Registry) -> None:
    prop, wf = _two_session_wf("$s_a.Status = SUCCEEDED")
    dag = emit_cosmos_dag(prop, wf)
    assert "WorkflowLink condition" not in dag.content
    assert "__link_gate" not in dag.content
    _, ok = run_dag(dag.content, airflow_stubs)
    assert ok["email_b"] == "success"
    assert ok["__dag_run__"] == "success"
    assert ("s_a", "email_b") in airflow_stubs.edges

    airflow_stubs.nodes.clear()
    airflow_stubs.edges.clear()
    _, failed = run_dag(dag.content, airflow_stubs, {"s_a": "failed"})
    assert failed["email_b"] == "upstream_failed"
    assert failed["__dag_run__"] == "failed"


def test_failed_status_link_runs_only_after_failure(airflow_stubs: _Registry) -> None:
    prop, wf = _two_session_wf("$s_a.Status = FAILED")
    dag = emit_cosmos_dag(prop, wf)
    _, ok = run_dag(dag.content, airflow_stubs)
    assert ok["email_b"] == "skipped"
    assert ok["__dag_run__"] == "success"

    airflow_stubs.nodes.clear()
    airflow_stubs.edges.clear()
    _, failed = run_dag(dag.content, airflow_stubs, {"s_a": "failed"})
    assert failed["email_b"] == "success"
    assert failed["informatica_fail_parent_watcher"] == "failed"
    assert failed["__dag_run__"] == "failed"


def test_fail_parent_no_lets_the_run_succeed(airflow_stubs: _Registry) -> None:
    prop, wf = _two_session_wf("$s_a.Status = FAILED", fail_parent_a="NO")
    dag = emit_cosmos_dag(prop, wf)
    _, states = run_dag(dag.content, airflow_stubs, {"s_a": "failed"})
    assert states["email_b"] == "success"
    assert states["__dag_run__"] == "success"
    (warn,) = [d for d in cosmos_dag_diagnostics(prop, wf) if d.code == "INF-DAG-003"]
    assert "for 1 task instance(s)" in warn.message


def test_fail_parent_yes_fails_the_run_when_downstream_is_skipped(
    airflow_stubs: _Registry,
) -> None:
    prop, wf = _two_session_wf(None, fail_parent_a="YES")
    dag = emit_cosmos_dag(prop, wf)
    _, states = run_dag(dag.content, airflow_stubs, {"s_a": "failed"})
    assert states["email_b"] == "success"
    assert states["informatica_fail_parent_watcher"] == "failed"
    assert states["__dag_run__"] == "failed"
    leaves = {s for s, _ in airflow_stubs.edges}
    assert set(airflow_stubs.nodes) - leaves == {"informatica_fail_parent_watcher"}


def test_link_from_a_task_that_did_not_run_does_not_fire(airflow_stubs: _Registry) -> None:
    wf = _workflow(
        [
            _session("s_a", "m_a"),
            _session("s_b", "m_b"),
            WorkflowTaskIR(instance_name="cmd_c", task_type="Command"),
        ],
        [
            ("Start", "s_a", None),
            ("s_a", "s_b", "$s_a.Status = FAILED"),
            ("s_b", "cmd_c", None),
        ],
    )
    prop = _proposal([_model("a_tbl", "m_a"), _model("b_tbl", "m_b")]).model_copy(
        update={
            "command_tasks": [
                CommandTaskSpec(
                    instance_name="cmd_c",
                    override_key="P1/wf_p1/cmd_c",
                    replacement_command="true",
                    manifest_path=Path("offload") / "wf_p1_offload.yml",
                )
            ]
        }
    )
    dag = emit_cosmos_dag(prop, wf)
    _, states = run_dag(dag.content, airflow_stubs)
    assert states["s_b"] == "skipped"
    assert states["cmd_c"] == "skipped"
    assert states["__dag_run__"] == "success"


def test_or_input_links_when_treat_inputlink_as_and_is_no(airflow_stubs: _Registry) -> None:
    wf = _workflow(
        [
            _session("s_a", "m_a"),
            _session("s_b", "m_b", FAIL_PARENT_IF_INSTANCE_FAILS="NO"),
            WorkflowTaskIR(
                instance_name="email_c",
                task_type="Email",
                attributes={"TREAT_INPUTLINK_AS_AND": "NO"},
            ),
        ],
        [
            ("Start", "s_a", None),
            ("Start", "s_b", None),
            ("s_a", "email_c", "$s_a.Status = SUCCEEDED"),
            ("s_b", "email_c", "$s_b.Status = SUCCEEDED"),
        ],
    )
    prop = _proposal([_model("a_tbl", "m_a"), _model("b_tbl", "m_b")])
    dag = emit_cosmos_dag(prop, wf)
    _, states = run_dag(dag.content, airflow_stubs, {"s_b": "failed"})
    assert states["email_c"] == "success"
    assert states["__dag_run__"] == "success"


@pytest.mark.parametrize(
    "condition",
    ["$s_a.TgtSuccessRows > 0", "$s_a.Status = SUCCEEDED AND $s_a.TgtSuccessRows > 0"],
)
def test_unevaluable_condition_fails_closed(airflow_stubs: _Registry, condition: str) -> None:
    prop, wf = _two_session_wf(condition)
    dag = emit_cosmos_dag(prop, wf)
    ast.parse(dag.content)
    _, states = run_dag(dag.content, airflow_stubs)
    assert states["informatica_fail_closed_guard"] == "failed"
    assert states["s_a"] == "upstream_failed"
    assert states["email_b"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"
    message = airflow_stubs.nodes["informatica_fail_closed_guard"].kwargs["op_kwargs"]["message"]
    assert "TgtSuccessRows" in message
    diags = cosmos_dag_diagnostics(prop, wf)
    assert [d.code for d in diags if d.severity == "ERROR"] == ["INF-DAG-001"]


def test_session_without_models_fails_closed(airflow_stubs: _Registry) -> None:
    wf = _workflow(
        [_session("s_a", "m_a"), _session("s_missing", "m_missing")],
        [("Start", "s_a", None), ("s_a", "s_missing", "$s_a.Status = SUCCEEDED")],
    )
    prop = _proposal([_model("a_tbl", "m_a")])
    dag = emit_cosmos_dag(prop, wf)
    assert "tag:" not in dag.content
    _, states = run_dag(dag.content, airflow_stubs)
    assert states["__dag_run__"] == "failed"
    assert states["s_a"] == "upstream_failed"
    assert [d.code for d in cosmos_dag_diagnostics(prop, wf)][:1] == ["INF-DAG-002"]


def test_sequential_sessions_get_own_groups_in_link_order(airflow_stubs: _Registry) -> None:
    wf = _workflow(
        [_session("s_3", "m_3"), _session("s_1", "m_1"), _session("s_2", "m_2")],
        [
            ("Start", "s_1", None),
            ("s_1", "s_2", "$s_1.Status = Succeeded"),
            ("s_2", "s_3", "$s_2.Status = Succeeded"),
        ],
    )
    prop = _proposal(
        [
            _model("stg_src__shared", "m_1", mat="view"),
            _model("base_tbl", "m_1", ["stg_src__shared"]),
            _model("one_tbl", "m_1", ["base_tbl"]),
            _model("int_m_2", "m_2", ["base_tbl"], mat="ephemeral"),
            _model("two_tbl", "m_2", ["int_m_2"]),
            _model("stg_src__only3", "m_3", mat="view"),
            _model("three_tbl", "m_3", ["stg_src__only3"]),
        ]
    )
    dag = emit_cosmos_dag(prop, wf)
    assert "tag:" not in dag.content
    assert "DbtDag(" not in dag.content
    ns, states = run_dag(dag.content, airflow_stubs)
    assert ns["DBT_MANIFEST_SLICES"] == {
        "shared_models": {"models": ["base_tbl"], "reads": ["stg_src__shared"]},
        "s_1": {"models": ["one_tbl"], "reads": []},
        "s_2": {"models": ["two_tbl"], "reads": []},
        "s_3": {"models": ["three_tbl"], "reads": ["stg_src__only3"]},
    }
    groups = {nid for nid, n in airflow_stubs.nodes.items() if n.kind == "dbt_group"}
    assert groups == {"shared_models", "s_1", "s_2", "s_3"}
    edges = set(airflow_stubs.edges)
    assert {("s_1", "s_2"), ("s_2", "s_3")} <= edges
    assert {("shared_models", "s_1"), ("shared_models", "s_2")} <= edges
    assert ("shared_models", "s_3") not in edges
    gate_edges = {e for e in edges if e[0] == "shared_staging_gate"}
    assert gate_edges == {("shared_staging_gate", "shared_models"), ("shared_staging_gate", "s_3")}
    assert states["__dag_run__"] == "success"

    airflow_stubs.nodes.clear()
    airflow_stubs.edges.clear()
    _, failed = run_dag(dag.content, airflow_stubs, {"s_1": "failed"})
    assert failed["s_2"] == "upstream_failed"
    assert failed["s_3"] == "upstream_failed"
    assert failed["__dag_run__"] == "failed"


def test_single_session_workflow_keeps_dbt_dag() -> None:
    wf = _workflow([_session("s_a", "m_a")], [("Start", "s_a", None)])
    dag = emit_cosmos_dag(_proposal([_model("a_tbl", "m_a")]), wf)
    assert "DbtDag(" in dag.content
    assert "schedule=None" in dag.content


def test_generated_dags_parse_for_real_fixture_conditions() -> None:
    wf = _workflow(
        [
            _session("s_COMPTIME_Current_Pay_Period", "m_cur"),
            _session("s_COMPTIME_Load_COMP_TIME_DAILY_TBL", "m_load"),
            WorkflowTaskIR(instance_name="email_COMPTIME_Complete", task_type="Email"),
        ],
        [
            ("Start", "s_COMPTIME_Current_Pay_Period", None),
            (
                "s_COMPTIME_Current_Pay_Period",
                "s_COMPTIME_Load_COMP_TIME_DAILY_TBL",
                "$s_COMPTIME_Current_Pay_Period.Status  = Succeeded",
            ),
            (
                "s_COMPTIME_Load_COMP_TIME_DAILY_TBL",
                "email_COMPTIME_Complete",
                "$s_COMPTIME_Load_COMP_TIME_DAILY_TBL.Status = Succeeded",
            ),
        ],
    )
    prop = _proposal([_model("daily_tbl", "m_load")], offload=["m_cur"])
    dag = emit_cosmos_dag(prop, wf)
    ast.parse(dag.content)
    assert "s_comptime_current_pay_period >> s_comptime_load_comp_time_daily_tbl" in dag.content
    assert "__link_gate" not in dag.content


def test_blocked_mapping_session_fails_closed(airflow_stubs: _Registry) -> None:
    wf = _workflow([_session("s_a", "m_a")], [("Start", "s_a", None)])
    prop = _proposal([_model("a_tbl", "m_a")])
    dag = emit_cosmos_dag(prop, wf, blocked_mappings={"m_a"})
    assert "DbtDag(" not in dag.content
    _, states = run_dag(dag.content, airflow_stubs)
    assert states["s_a"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"
    diags = cosmos_dag_diagnostics(prop, wf, blocked_mappings={"m_a"})
    assert "blocked in conversion" in diags[0].message
