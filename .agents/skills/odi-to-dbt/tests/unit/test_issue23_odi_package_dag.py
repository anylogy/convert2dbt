from __future__ import annotations

import ast
import json
import sys
import types
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from dag_slice_stubs import with_test_slices

from odi2dbt.cli import main
from odi2dbt.convert.cosmos_emitter import build_cosmos_dag_file, cosmos_dag_diagnostics
from odi2dbt.models.diagnostics import ConversionDiagnostic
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

REPO_ROOT = Path(__file__).resolve().parents[5]
ODI_FIXTURES = REPO_ROOT / "tests" / "fixtures" / "odi"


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


class _Python(_Node):
    kind = "python"


class _Group(_Node):
    kind = "dbt_group"


class _Sensor(_Node):
    kind = "sensor"


class _Trigger(_Node):
    kind = "trigger"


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
    return f"{node.node_id}.model_run" if node.kind == "dbt_group" else node.node_id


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
    _mod("airflow.providers.standard.operators.python", PythonOperator=_Python)
    _mod("airflow.providers.standard.operators.trigger_dagrun", TriggerDagRunOperator=_Trigger)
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


def run_odi_dag(
    content: str,
    reg: _Registry,
    *,
    outcomes: dict[str, str] | None = None,
    implemented_tasks: set[str] | None = None,
) -> tuple[dict[str, str], list[str]]:
    reg.nodes.clear()
    reg.edges.clear()
    outcomes = outcomes or {}
    implemented = implemented_tasks or set()
    ns: dict[str, Any] = {"__name__": "generated_odi_dag"}
    if "DBT_PROJECT_PATH" in content:  # the DAG of a multi-mapping package runs no dbt itself
        content = with_test_slices(content)
    exec(compile(content, "generated_odi_dag.py", "exec"), ns)

    upstream: dict[str, set[str]] = {nid: set() for nid in reg.nodes}
    for src, dst in reg.edges:
        upstream[dst].add(src)

    states: dict[str, str] = {}
    ti_states: dict[str, str | None] = {_ti_id(n): None for n in reg.nodes.values()}
    executed: list[str] = []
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
                fn = node.kwargs["python_callable"]
                if getattr(fn, "__name__", "") == "_not_implemented" and nid in implemented:
                    executed.append(nid)
                    state = outcomes.get(nid, "success")
                else:
                    ctx = {"run_id": _RUN_ID, "task_instance": _TI(nid, ti_states)}
                    args = node.kwargs.get("op_args", ())
                    kwargs = node.kwargs.get("op_kwargs", {})
                    executed.append(nid)
                    try:
                        if getattr(fn, "__name__", "") == "_not_implemented":
                            fn(*args)
                        else:
                            fn(*args, **kwargs, **ctx)
                        state = "success"
                    except AirflowSkipError:
                        state = "skipped"
                    except AirflowFailError:
                        state = "failed"
            else:
                executed.append(nid)
                state = outcomes.get(nid, "success")
            states[nid] = state
            ti_states[_ti_id(node)] = state

    leaves = [n for n in reg.nodes if not any(src == n for src, _ in reg.edges)]
    failed = any(states[n] in {"failed", "upstream_failed"} for n in leaves)
    states["__dag_run__"] = "failed" if failed else "success"
    return states, executed


_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Insert",
    options={"TRUNCATE_TARGET_TABLE": "true"},
)


def _mapping(
    name: str = "MAP_LOAD",
    *,
    package_name: str = "PKG_LOAD",
    source_comp_type: str = "DATASTORE",
) -> MappingIR:
    return MappingIR(
        source_file=f"{package_name}.xml",
        source_sha256="a" * 64,
        folder_name="DW",
        package_name=package_name,
        mapping_name=name,
        components=[
            ComponentIR(
                comp_id="1",
                name="SRC_A",
                comp_type=source_comp_type,
                role="SOURCE",
                model_name="RAW",
                table_name="SRC_A",
                attributes=[AttributeIR(attr_id="s1", name="ID", datatype="NUMBER", length=10)],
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
                knowledge_modules=[_IKM_TRUNC],
            ),
        ],
        connections=[ConnectionIR(from_comp="SRC_A", from_cp="O", to_comp="DIM_A", to_cp="I")],
    )


def _pkg(
    steps: list[PackageStepIR],
    *,
    package_name: str = "PKG_LOAD",
    mapping_name: str = "MAP_LOAD",
) -> PackageIR:
    return PackageIR(
        source_file=f"{package_name}.xml",
        source_sha256="a" * 64,
        folder_name="DW",
        package_name=package_name,
        mapping_name=mapping_name,
        steps=steps,
        aux_steps=[s for s in steps if s.step_type != "MAPPING"],
    )


def test_sequential_pre_mapping_and_post_steps_preserve_ok_next_step_order(
    airflow_stubs: _Registry,
) -> None:
    m = _mapping()
    pkg = _pkg(
        [
            PackageStepIR(
                step_id="1",
                name="Refresh Batch Date",
                step_type="VARIABLE",
                ok_next_step="2",
                properties={"StepType": "VR"},
            ),
            PackageStepIR(
                step_id="2",
                name="Set Batch Mode",
                step_type="VARIABLE",
                ok_next_step="3",
                properties={"StepType": "VS"},
            ),
            PackageStepIR(
                step_id="3",
                name="MAP_LOAD",
                step_type="MAPPING",
                mapping_name="MAP_LOAD",
                ok_next_step="4",
                properties={"StepType": "M"},
            ),
            PackageStepIR(
                step_id="4",
                name="Set Done Flag",
                step_type="VARIABLE",
                ok_next_step=None,
                properties={"StepType": "VS"},
            ),
        ]
    )
    prop = build_hierarchy_proposal(m, package=pkg, target_dialect="duckdb")
    assert cosmos_dag_diagnostics(m, prop, package=pkg) == []

    dag = build_cosmos_dag_file(m, prop, package=pkg, conversion_status="CONVERTED")
    ast.parse(dag.content)
    assert "DbtTaskGroup(" in dag.content
    assert "odi_fail_closed_guard" not in dag.content

    states_unimpl, _ = run_odi_dag(dag.content, airflow_stubs)
    assert airflow_stubs.edges == [
        ("shared_staging_gate", "dbt_pkg_load"),
        ("aux_1_refresh_batch_date", "aux_2_set_batch_mode"),
        ("aux_2_set_batch_mode", "shared_staging_gate"),
        ("dbt_pkg_load", "aux_3_set_done_flag"),
    ]
    assert states_unimpl["aux_1_refresh_batch_date"] == "failed"
    assert states_unimpl["aux_2_set_batch_mode"] == "upstream_failed"
    assert states_unimpl["shared_staging_gate"] == "upstream_failed"
    assert states_unimpl["dbt_pkg_load"] == "upstream_failed"
    assert states_unimpl["aux_3_set_done_flag"] == "upstream_failed"
    assert states_unimpl["__dag_run__"] == "failed"

    impl = {"aux_1_refresh_batch_date", "aux_2_set_batch_mode", "aux_3_set_done_flag"}
    states_ok, order_ok = run_odi_dag(dag.content, airflow_stubs, implemented_tasks=impl)
    assert order_ok == [
        "aux_1_refresh_batch_date",
        "aux_2_set_batch_mode",
        "shared_staging_gate",
        "dbt_pkg_load",
        "aux_3_set_done_flag",
    ]
    assert states_ok["__dag_run__"] == "success"

    states_fail, _ = run_odi_dag(
        dag.content,
        airflow_stubs,
        implemented_tasks=impl,
        outcomes={"dbt_pkg_load": "failed"},
    )
    assert states_fail["aux_3_set_done_flag"] == "upstream_failed"
    assert states_fail["__dag_run__"] == "failed"


def test_ok_and_ko_branches_follow_odi_runtime_semantics(airflow_stubs: _Registry) -> None:
    m = _mapping()
    pkg = _pkg(
        [
            PackageStepIR(
                step_id="1",
                name="Refresh Var",
                step_type="VARIABLE",
                ok_next_step="2",
                ko_next_step=None,
                properties={"StepType": "VR"},
            ),
            PackageStepIR(
                step_id="2",
                name="MAP_LOAD",
                step_type="MAPPING",
                mapping_name="MAP_LOAD",
                ok_next_step="3",
                ko_next_step="4",
                properties={"StepType": "M"},
            ),
            PackageStepIR(
                step_id="3",
                name="Set Success Flag",
                step_type="VARIABLE",
                properties={"StepType": "VS"},
            ),
            PackageStepIR(
                step_id="4",
                name="Set Error Flag",
                step_type="VARIABLE",
                properties={"StepType": "VS"},
            ),
        ]
    )
    prop = build_hierarchy_proposal(m, package=pkg, target_dialect="duckdb")
    dag = build_cosmos_dag_file(m, prop, package=pkg, conversion_status="CONVERTED")
    ast.parse(dag.content)
    assert cosmos_dag_diagnostics(m, prop, package=pkg) == []

    all_impl = {"aux_1_refresh_var", "aux_2_set_success_flag", "aux_3_set_error_flag"}

    st_ok, _ = run_odi_dag(dag.content, airflow_stubs, implemented_tasks=all_impl)
    assert st_ok["aux_2_set_success_flag"] == "success"
    assert st_ok["aux_3_set_error_flag"] == "skipped"
    assert st_ok["__dag_run__"] == "success"

    st_ko_unimpl, _ = run_odi_dag(
        dag.content,
        airflow_stubs,
        implemented_tasks={"aux_1_refresh_var", "aux_2_set_success_flag"},
        outcomes={"dbt_pkg_load": "failed"},
    )
    assert st_ko_unimpl["aux_2_set_success_flag"] == "upstream_failed"
    assert st_ko_unimpl["aux_3_set_error_flag"] == "failed"
    assert st_ko_unimpl["odi_package_status_watcher"] == "failed"
    assert st_ko_unimpl["__dag_run__"] == "failed"

    st_ko_ok, _ = run_odi_dag(
        dag.content,
        airflow_stubs,
        implemented_tasks=all_impl,
        outcomes={"dbt_pkg_load": "failed"},
    )
    assert st_ko_ok["aux_2_set_success_flag"] == "upstream_failed"
    assert st_ko_ok["aux_3_set_error_flag"] == "success"
    assert st_ko_ok["odi_package_status_watcher"] == "success"
    assert st_ko_ok["__dag_run__"] == "success"

    st_pre_fail, _ = run_odi_dag(
        dag.content,
        airflow_stubs,
        implemented_tasks=all_impl,
        outcomes={"aux_1_refresh_var": "failed"},
    )
    assert st_pre_fail["dbt_pkg_load"] == "upstream_failed"
    assert st_pre_fail["aux_2_set_success_flag"] == "upstream_failed"
    assert st_pre_fail["aux_3_set_error_flag"] == "skipped"
    assert st_pre_fail["odi_package_status_watcher"] == "failed"
    assert st_pre_fail["__dag_run__"] == "failed"


def test_shared_ko_handler_and_diamond_merge_semantics(airflow_stubs: _Registry) -> None:
    m = _mapping()
    pkg = _pkg(
        [
            PackageStepIR(
                step_id="1",
                name="Eval Run Flag",
                step_type="VARIABLE",
                ok_next_step="2",
                ko_next_step="3",
                properties={"StepType": "VE"},
            ),
            PackageStepIR(
                step_id="2",
                name="MAP_LOAD",
                step_type="MAPPING",
                mapping_name="MAP_LOAD",
                ok_next_step="4",
                ko_next_step="3",
                properties={"StepType": "M"},
            ),
            PackageStepIR(
                step_id="3",
                name="Handle Error",
                step_type="VARIABLE",
                ok_next_step="4",
                properties={"StepType": "VS"},
            ),
            PackageStepIR(
                step_id="4",
                name="Finalize Audit",
                step_type="VARIABLE",
                properties={"StepType": "VS"},
            ),
        ]
    )
    prop = build_hierarchy_proposal(m, package=pkg, target_dialect="duckdb")
    dag = build_cosmos_dag_file(m, prop, package=pkg, conversion_status="CONVERTED")
    ast.parse(dag.content)

    all_impl = {"aux_1_eval_run_flag", "aux_2_handle_error", "aux_3_finalize_audit"}

    st_happy, _ = run_odi_dag(dag.content, airflow_stubs, implemented_tasks=all_impl)
    assert st_happy["dbt_pkg_load"] == "success"
    assert st_happy["aux_2_handle_error"] == "skipped"
    assert st_happy["aux_3_finalize_audit"] == "success"
    assert st_happy["__dag_run__"] == "success"

    st_eval_ko, _ = run_odi_dag(
        dag.content,
        airflow_stubs,
        implemented_tasks=all_impl,
        outcomes={"aux_1_eval_run_flag": "failed"},
    )
    assert st_eval_ko["dbt_pkg_load"] == "upstream_failed"
    assert st_eval_ko["aux_2_handle_error"] == "success"
    assert st_eval_ko["aux_3_finalize_audit"] == "success"
    assert st_eval_ko["__dag_run__"] == "success"

    st_map_ko, _ = run_odi_dag(
        dag.content,
        airflow_stubs,
        implemented_tasks=all_impl,
        outcomes={"dbt_pkg_load": "failed"},
    )
    assert st_map_ko["aux_2_handle_error"] == "success"
    assert st_map_ko["aux_3_finalize_audit"] == "success"
    assert st_map_ko["__dag_run__"] == "success"


def test_file_offload_runs_inside_mapping_step_between_pre_and_post_and_triggers_ko(
    airflow_stubs: _Registry,
) -> None:
    m = _mapping(source_comp_type="FILE")
    pkg = _pkg(
        [
            PackageStepIR(
                step_id="1",
                name="Pre Var",
                step_type="VARIABLE",
                ok_next_step="2",
                properties={"StepType": "VR"},
            ),
            PackageStepIR(
                step_id="2",
                name="MAP_LOAD",
                step_type="MAPPING",
                mapping_name="MAP_LOAD",
                ok_next_step="3",
                ko_next_step="4",
                properties={"StepType": "M"},
            ),
            PackageStepIR(step_id="3", name="Post OK", step_type="VARIABLE"),
            PackageStepIR(step_id="4", name="Post KO", step_type="VARIABLE"),
        ]
    )
    prop = build_hierarchy_proposal(m, package=pkg, target_dialect="duckdb")
    assert len(prop.offload_tasks) == 1
    offload_id = prop.offload_tasks[0].task_name
    dag = build_cosmos_dag_file(m, prop, package=pkg, conversion_status="CONVERTED")
    ast.parse(dag.content)

    st_off_fail, _ = run_odi_dag(
        dag.content,
        airflow_stubs,
        implemented_tasks={"aux_1_pre_var", "aux_2_post_ok", "aux_3_post_ko", offload_id},
        outcomes={offload_id: "failed"},
    )
    assert ("aux_1_pre_var", offload_id) in airflow_stubs.edges
    assert (offload_id, "dbt_pkg_load") in airflow_stubs.edges
    assert ("dbt_pkg_load", "aux_2_post_ok") in airflow_stubs.edges
    assert st_off_fail["dbt_pkg_load"] == "upstream_failed"
    assert st_off_fail["aux_2_post_ok"] == "upstream_failed"
    assert st_off_fail["aux_3_post_ko"] == "success"
    assert st_off_fail["__dag_run__"] == "success"


def test_blocked_conversion_with_ko_branch_still_fails_closed_via_watcher(
    airflow_stubs: _Registry,
) -> None:
    m = _mapping()
    pkg = _pkg(
        [
            PackageStepIR(step_id="1", name="Pre Var", step_type="VARIABLE", ok_next_step="2"),
            PackageStepIR(
                step_id="2",
                name="MAP_LOAD",
                step_type="MAPPING",
                mapping_name="MAP_LOAD",
                ok_next_step="3",
                ko_next_step="4",
            ),
            PackageStepIR(step_id="3", name="Post OK", step_type="VARIABLE"),
            PackageStepIR(step_id="4", name="Post KO", step_type="VARIABLE"),
        ]
    )
    prop = build_hierarchy_proposal(m, package=pkg, target_dialect="duckdb")
    err = ConversionDiagnostic.from_code(
        "ODI-GEN-007", source_artifact=m.artifact_id, message="Blocked placeholder"
    )
    dag = build_cosmos_dag_file(
        m, prop, package=pkg, conversion_status="PARTIAL", diagnostics=[err]
    )
    ast.parse(dag.content)

    all_impl = {"aux_1_pre_var", "aux_2_post_ok", "aux_3_post_ko"}
    states, _ = run_odi_dag(dag.content, airflow_stubs, implemented_tasks=all_impl)
    assert states["odi_fail_closed_guard"] == "failed"
    assert states["aux_1_pre_var"] == "upstream_failed"
    assert states["dbt_pkg_load"] == "upstream_failed"
    assert states["aux_2_post_ok"] == "upstream_failed"
    assert states["aux_3_post_ko"] == "skipped"
    assert states["odi_package_status_watcher"] == "failed"
    assert states["__dag_run__"] == "failed"


def test_missing_package_ir_when_auxiliary_steps_exist_fails_closed(
    airflow_stubs: _Registry,
) -> None:
    m = _mapping()
    pkg = _pkg(
        [
            PackageStepIR(step_id="1", name="Pre Var", step_type="VARIABLE", ok_next_step="2"),
            PackageStepIR(
                step_id="2", name="MAP_LOAD", step_type="MAPPING", mapping_name="MAP_LOAD"
            ),
        ]
    )
    prop = build_hierarchy_proposal(m, package=pkg, target_dialect="duckdb")
    assert prop.auxiliary_steps == ["Pre Var"]

    diags = cosmos_dag_diagnostics(m, prop, package=None)
    assert [d.code for d in diags] == ["ODI-DAG-001"]

    dag = build_cosmos_dag_file(m, prop, package=None, conversion_status="CONVERTED")
    ast.parse(dag.content)
    states, _ = run_odi_dag(dag.content, airflow_stubs, implemented_tasks={"aux_1_pre_var"})
    assert states["odi_fail_closed_guard"] == "failed"
    assert states["dbt_pkg_load"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"


@pytest.mark.parametrize(
    "bad_steps",
    [
        [
            PackageStepIR(step_id="1", name="Pre", step_type="VARIABLE", ok_next_step="2"),
            PackageStepIR(
                step_id="2",
                name="MAP_LOAD",
                step_type="MAPPING",
                mapping_name="MAP_LOAD",
                ko_next_step="1",
            ),
        ],
        [
            PackageStepIR(step_id="1", name="Pre", step_type="VARIABLE", ok_next_step="999"),
            PackageStepIR(
                step_id="2", name="MAP_LOAD", step_type="MAPPING", mapping_name="MAP_LOAD"
            ),
        ],
        [
            PackageStepIR(step_id="1", name="Run Proc", step_type="PROCEDURE", ok_next_step="2"),
            PackageStepIR(
                step_id="2", name="MAP_LOAD", step_type="MAPPING", mapping_name="MAP_LOAD"
            ),
        ],
        [
            PackageStepIR(step_id="1", name="Orphan Var", step_type="VARIABLE"),
            PackageStepIR(
                step_id="2", name="MAP_LOAD", step_type="MAPPING", mapping_name="MAP_LOAD"
            ),
        ],
        [
            PackageStepIR(step_id="1", name="Only Var", step_type="VARIABLE"),
        ],
    ],
)
def test_invalid_package_step_flows_fail_closed_with_odi_dag_001(
    bad_steps: list[PackageStepIR],
    airflow_stubs: _Registry,
) -> None:
    m = _mapping()
    pkg = _pkg(bad_steps)
    prop = build_hierarchy_proposal(m, package=pkg, target_dialect="duckdb")

    diags = cosmos_dag_diagnostics(m, prop, package=pkg)
    assert any(d.code == "ODI-DAG-001" for d in diags)

    dag = build_cosmos_dag_file(m, prop, package=pkg, conversion_status="CONVERTED")
    ast.parse(dag.content)
    states, _ = run_odi_dag(dag.content, airflow_stubs)
    assert states["odi_fail_closed_guard"] == "failed"
    assert states["dbt_pkg_load"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"


def _make_step_xml(
    step_id: str,
    nno: str,
    name: str,
    step_type: str,
    *,
    ok_next: str | None = None,
    ko_next: str | None = None,
) -> str:
    ok_val = ok_next if ok_next is not None else "null"
    ko_val = ko_next if ko_next is not None else "null"
    return f"""<Object class="com.sunopsis.dwg.dbobj.SnpStep">
\t<Field name="IPackage" type="com.sunopsis.sql.DbInt"><![CDATA[11]]></Field>
\t<Field name="IStep" type="com.sunopsis.sql.DbInt"><![CDATA[{step_id}]]></Field>
\t<Field name="KoExit" type="java.lang.String"><![CDATA[1]]></Field>
\t<Field name="KoNextStep" type="com.sunopsis.sql.DbInt"><![CDATA[{ko_val}]]></Field>
\t<Field name="Nno" type="com.sunopsis.sql.DbInt"><![CDATA[{nno}]]></Field>
\t<Field name="OkExit" type="java.lang.String"><![CDATA[0]]></Field>
\t<Field name="OkNextStep" type="com.sunopsis.sql.DbInt"><![CDATA[{ok_val}]]></Field>
\t<Field name="StepName" type="java.lang.String"><![CDATA[{name}]]></Field>
\t<Field name="StepType" type="java.lang.String"><![CDATA[{step_type}]]></Field>
</Object>
"""


def test_cli_end_to_end_fixture_package_preserves_pre_post_and_ko_branches(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    airflow_stubs: _Registry,
) -> None:
    base_xml = (ODI_FIXTURES / "odi_pkg_single_mapping.xml").read_text(encoding="utf-8")
    step_marker = '<Object class="com.sunopsis.dwg.dbobj.SnpStep">'
    idx = base_xml.index(step_marker)
    end_idx = base_xml.index("</Object>", idx) + len("</Object>")
    orig_step = base_xml[idx:end_idx]
    updated_step = (
        orig_step.replace(
            '<Field name="OkNextStep" type="com.sunopsis.sql.DbInt"><![CDATA[null]]></Field>',
            '<Field name="OkNextStep" type="com.sunopsis.sql.DbInt"><![CDATA[12]]></Field>',
        )
        .replace(
            '<Field name="KoNextStep" type="com.sunopsis.sql.DbInt"><![CDATA[null]]></Field>',
            '<Field name="KoNextStep" type="com.sunopsis.sql.DbInt"><![CDATA[13]]></Field>',
        )
        .replace(
            '<Field name="Nno" type="com.sunopsis.sql.DbInt"><![CDATA[0]]></Field>',
            '<Field name="Nno" type="com.sunopsis.sql.DbInt"><![CDATA[1]]></Field>',
        )
    )
    pre_step = _make_step_xml("10", "0", "Refresh Batch", "VR", ok_next="11")
    post_ok = _make_step_xml("12", "2", "Set Done", "VS")
    post_ko = _make_step_xml("13", "3", "Set Error", "VS")
    pkg_xml = base_xml[:idx] + pre_step + updated_step + "\n" + post_ok + post_ko + base_xml[end_idx:]

    xml_file = tmp_path / "pkg_with_steps.xml"
    xml_file.write_text(pkg_xml, encoding="utf-8")

    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    db = tmp_path / "state.db"

    assert main(["ingest", "--input", str(xml_file), "--out-ir", str(ir_dir), "--state-db", str(db)]) == 0
    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--out-proposal",
                str(prop_dir),
                "--target-dialect",
                "duckdb",
                "--state-db",
                str(db),
            ]
        )
        == 0
    )
    from signing_helpers import sign_proposal

    from odi2dbt.models.proposal import HierarchyProposal

    for pf in prop_dir.glob("*.yml"):
        prop = HierarchyProposal.from_yaml(pf)
        prop = prop.model_copy(
            update={"models": [m.model_copy(update={"review_blockers": [], "materialization": "table" if m.materialization == "unresolved" else m.materialization}) for m in prop.models]}
        )
        pf.write_text(sign_proposal(prop, ir_dir=ir_dir).to_yaml(), encoding="utf-8")
    capsys.readouterr()

    rc = main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--dbt-dir",
            str(dbt_dir),
            "--target-dialect",
            "duckdb",
            "--packages-mode",
            "local",
            "--state-db",
            str(db),
            "--format",
            "json",
        ]
    )
    payload = json.loads(capsys.readouterr().out)
    assert rc == 0, payload["diagnostics"]
    assert payload["result"] == "OK"
    assert not any(d["code"] == "ODI-DAG-001" for d in payload["diagnostics"])

    dag_path = dbt_dir / "airflow" / "dags" / "dag_new_package.py"
    dag_text = dag_path.read_text(encoding="utf-8")
    ast.parse(dag_text)
    assert "DbtTaskGroup(" in dag_text
    assert "odi_fail_closed_guard" not in dag_text

    impl = {"aux_1_refresh_batch", "aux_2_set_done", "aux_3_set_error"}

    st_ok, order_ok = run_odi_dag(dag_text, airflow_stubs, implemented_tasks=impl)
    assert ("aux_1_refresh_batch", "shared_staging_gate") in airflow_stubs.edges
    assert ("shared_staging_gate", "dbt_new_package") in airflow_stubs.edges
    assert ("dbt_new_package", "aux_2_set_done") in airflow_stubs.edges
    assert order_ok.index("aux_1_refresh_batch") < order_ok.index("dbt_new_package")
    assert order_ok.index("dbt_new_package") < order_ok.index("aux_2_set_done")
    assert st_ok["aux_2_set_done"] == "success"
    assert st_ok["aux_3_set_error"] == "skipped"
    assert st_ok["__dag_run__"] == "success"

    st_ko, _ = run_odi_dag(
        dag_text,
        airflow_stubs,
        implemented_tasks=impl,
        outcomes={"dbt_new_package": "failed"},
    )
    assert st_ko["aux_2_set_done"] == "upstream_failed"
    assert st_ko["aux_3_set_error"] == "success"
    assert st_ko["__dag_run__"] == "success"


def test_mapping_as_root_and_unconditional_ok_ko_same_target(airflow_stubs: _Registry) -> None:
    m = _mapping()
    pkg = _pkg(
        [
            PackageStepIR(
                step_id="1",
                name="MAP_LOAD",
                step_type="MAPPING",
                mapping_name="MAP_LOAD",
                ok_next_step="2",
                ko_next_step="2",
            ),
            PackageStepIR(step_id="2", name="Always Cleanup", step_type="VARIABLE"),
        ]
    )
    prop = build_hierarchy_proposal(m, package=pkg, target_dialect="duckdb")
    dag = build_cosmos_dag_file(m, prop, package=pkg, conversion_status="CONVERTED")
    ast.parse(dag.content)

    impl = {"aux_1_always_cleanup"}
    st_ok, _ = run_odi_dag(dag.content, airflow_stubs, implemented_tasks=impl)
    assert st_ok["aux_1_always_cleanup"] == "success"
    assert st_ok["__dag_run__"] == "success"

    st_ko, _ = run_odi_dag(
        dag.content,
        airflow_stubs,
        implemented_tasks=impl,
        outcomes={"dbt_pkg_load": "failed"},
    )
    assert st_ko["aux_1_always_cleanup"] == "success"
    assert st_ko["__dag_run__"] == "success"


def test_unmodified_single_mapping_package_fixture_waits_for_shared_staging() -> None:
    from odi2dbt.ingest.normalizer import normalize_document
    from odi2dbt.ingest.xml_loader import load_odi_xml

    doc = load_odi_xml(ODI_FIXTURES / "odi_pkg_single_mapping.xml")
    maps, _, (pkg,), _, accepted = normalize_document(doc)
    assert accepted and len(maps) == 1
    prop = build_hierarchy_proposal(maps[0], package=pkg, target_dialect="duckdb")
    assert cosmos_dag_diagnostics(maps[0], prop, package=pkg) == []
    dag = build_cosmos_dag_file(maps[0], prop, package=pkg, conversion_status="CONVERTED")
    ast.parse(dag.content)
    assert "DbtTaskGroup(" in dag.content
    assert "DbtDag(" not in dag.content
    assert "odi_fail_closed_guard" not in dag.content
    assert "shared_staging_gate >> dbt_group" in dag.content
    slices = ast.literal_eval(
        dag.content.split("DBT_MANIFEST_SLICES = ", 1)[1].split("\n", 1)[0]
    )
    assert slices == {
        "dbt_new_package": {
            "models": ["ogg_deployment_profile"],
            "reads": ["stg_testmodel__ogg_deployment_history"],
        }
    }
