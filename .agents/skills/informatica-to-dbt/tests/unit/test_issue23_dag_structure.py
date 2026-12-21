from __future__ import annotations

import ast
import sys
import types
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from test_cosmos_dag_p1 import (
    AirflowFailError,
    AirflowSkipError,
    _Anything,
    _Bash,
    _Dag,
    _Empty,
    _Enum,
    _Group,
    _Node,
    _Python,
    _Registry,
    _Sensor,
    run_dag,
)

from inf2dbt.convert.cosmos_emitter import (
    cosmos_dag_diagnostics,
    emit_cosmos_dag,
    translate_legacy_schedule,
)
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.ir import WorkflowIR, WorkflowLinkIR, WorkflowTaskIR
from inf2dbt.models.proposal import (
    CommandTaskSpec,
    HierarchyProposal,
    ProposedModel,
    TriggerSpec,
)
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies

REPO_ROOT = Path(__file__).resolve().parents[5]
INFA_FIXTURES = REPO_ROOT / "tests" / "fixtures" / "informatica"


class _FileSensor(_Node):
    kind = "file_sensor"


class _CapturingDag(_Dag):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        _REG_CAP.dag_kwargs = kwargs


class _CapturingRegistry(_Registry):
    def __init__(self) -> None:
        super().__init__()
        self.dag_kwargs: dict[str, Any] = {}


_REG_CAP = _CapturingRegistry()


@pytest.fixture()
def full_airflow_stubs(monkeypatch: pytest.MonkeyPatch) -> Iterator[_CapturingRegistry]:
    import test_cosmos_dag_p1 as p1

    monkeypatch.setattr(p1, "_REG", _REG_CAP)

    def _mod(name: str, **attrs: Any) -> None:
        mod = types.ModuleType(name)
        for key, value in attrs.items():
            setattr(mod, key, value)
        monkeypatch.setitem(sys.modules, name, mod)

    _mod("airflow")
    _mod("airflow.providers")
    _mod("airflow.providers.standard")
    _mod("airflow.sdk", DAG=_CapturingDag)
    _mod("pendulum", datetime=lambda *args, **kwargs: ("pendulum", args, kwargs))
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
    _mod("airflow.providers.standard.sensors.filesystem", FileSensor=_FileSensor)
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
    _REG_CAP.nodes.clear()
    _REG_CAP.edges.clear()
    _REG_CAP.dag_kwargs = {}
    yield _REG_CAP


def _model(name: str, mapping: str) -> ProposedModel:
    return ProposedModel(
        model_name=name,
        layer="marts",
        relative_path=Path("models/marts") / f"{name}.sql",
        materialization="table",
        source_mapping=mapping,
        tags=["wf_test"],
    )


def _session(name: str, mapping: str, **attrs: str) -> WorkflowTaskIR:
    merged = {"FAIL_PARENT_IF_INSTANCE_FAILS": "YES", **attrs}
    return WorkflowTaskIR(
        instance_name=name, task_type="Session", mapping_name=mapping, attributes=merged
    )


def _single_session_wf(
    *,
    schedule: dict[str, str] | None = None,
    variables: dict[str, str] | None = None,
) -> tuple[HierarchyProposal, WorkflowIR]:
    wf = WorkflowIR(
        source_file="wf_sched.xml",
        source_sha256="a" * 64,
        folder_name="SCHED",
        workflow_name="wf_sched",
        schedule=schedule or {},
        variables=variables or {},
        tasks=[
            WorkflowTaskIR(instance_name="Start", task_type="Start"),
            _session("s_load", "m_load"),
        ],
        links=[WorkflowLinkIR(from_task="Start", to_task="s_load")],
    )
    prop = HierarchyProposal(
        workflow_name="wf_sched",
        folder_name="SCHED",
        models=[_model("tgt_load", "m_load")],
    )
    return prop, wf


def _airflow_trigger(wf: WorkflowIR, *, timezone: str | None = "Europe/Istanbul") -> TriggerSpec:
    schedule, problem = translate_legacy_schedule(wf)
    return TriggerSpec(
        model="airflow_schedule",
        airflow_schedule=schedule,
        airflow_schedule_problem=problem,
        timezone=timezone,
    )


@pytest.mark.parametrize(
    ("schedule", "expected_literal"),
    [
        ({"scheduler_name": "Scheduler", "scheduletype": "ONDEMAND"}, "None"),
        ({"scheduler_name": "Scheduler", "scheduleoptions_scheduletype": "ONDEMAND"}, "None"),
        (
            {
                "scheduleoptions_scheduletype": "RECURRING",
                "startoptions_starttime": "12:00",
                "recurring_days": "1",
                "recurring_hours": "0",
                "recurring_minutes": "0",
                "endoptions_endtype": "RUNFOREVER",
                "endoptions_runforever": "YES",
            },
            "'0 12 * * *'",
        ),
        (
            {
                "scheduleoptions_scheduletype": "RECURRING",
                "startoptions_starttime": "06:30",
                "recurring_days": "1",
            },
            "'30 6 * * *'",
        ),
        (
            {
                "scheduleoptions_scheduletype": "RECURRING",
                "startoptions_starttime": "00:15",
                "recurring_hours": "1",
            },
            "'15 * * * *'",
        ),
        (
            {
                "scheduleoptions_scheduletype": "RECURRING",
                "startoptions_starttime": "00:30",
                "recurring_hours": "6",
            },
            "'30 */6 * * *'",
        ),
        (
            {
                "scheduleoptions_scheduletype": "RECURRING",
                "startoptions_starttime": "02:30",
                "recurring_hours": "6",
            },
            "'30 2,8,14,20 * * *'",
        ),
        (
            {
                "scheduleoptions_scheduletype": "RECURRING",
                "startoptions_starttime": "00:00",
                "recurring_minutes": "15",
            },
            "'*/15 * * * *'",
        ),
        (
            {
                "scheduleoptions_scheduletype": "RECURRING",
                "recurring_minutes": "1",
            },
            "'* * * * *'",
        ),
        (
            {
                "scheduleoptions_scheduletype": "RECURRING",
                "startoptions_startdate": "9/28/2018",
                "startoptions_starttime": "12:00",
                "recurring_days": "7",
            },
            "'0 12 * * 5'",
        ),
        (
            {
                "scheduleoptions_scheduletype": "CUSTOM",
                "startoptions_starttime": "04:45",
                "repeat_type": "DAILY",
                "repeat_frequency": "1",
            },
            "'45 4 * * *'",
        ),
        (
            {
                "scheduleoptions_scheduletype": "CUSTOM",
                "startoptions_starttime": "08:00",
                "repeat_type": "WEEKLY",
                "repeat_frequency": "1",
                "weekly_monday": "YES",
                "weekly_wednesday": "YES",
                "weekly_friday": "YES",
            },
            "'0 8 * * 1,3,5'",
        ),
        (
            {
                "scheduleoptions_scheduletype": "CUSTOM",
                "startoptions_starttime": "01:00",
                "repeat_type": "MONTHLY",
                "repeat_frequency": "1",
                "monthlydayofmonth_day1": "YES",
                "monthlydayofmonth_day15": "YES",
            },
            "'0 1 1,15 * *'",
        ),
    ],
)
def test_schedule_literal_maps_supported_scheduleinfo(
    schedule: dict[str, str],
    expected_literal: str,
    full_airflow_stubs: _CapturingRegistry,
) -> None:
    prop, wf = _single_session_wf(schedule=schedule)
    expected_value = ast.literal_eval(expected_literal)
    assert translate_legacy_schedule(wf) == (expected_value, None)

    assert prop.trigger.model == "external_scheduler"
    dag_ext = emit_cosmos_dag(prop, wf)
    assert "schedule=None," in dag_ext.content
    assert "LEGACY_SCHEDULE = " in dag_ext.content
    assert "max_active_runs=1," in dag_ext.content
    ext_diags = cosmos_dag_diagnostics(prop, wf)
    assert [d.severity for d in ext_diags] == (["INFO"] if expected_value else [])

    prop_af = prop.model_copy(update={"trigger": _airflow_trigger(wf)})
    dag = emit_cosmos_dag(prop_af, wf)
    ast.parse(dag.content)
    assert f"schedule={expected_literal}" in dag.content
    assert "DbtDag(" in dag.content
    assert cosmos_dag_diagnostics(prop_af, wf) == []

    _, states = run_dag(dag.content, full_airflow_stubs)
    assert states["__dag_run__"] == "success"
    dag_kwargs = full_airflow_stubs.nodes["wf_sched"].kwargs
    assert dag_kwargs["schedule"] == expected_value
    assert dag_kwargs["max_active_runs"] == 1
    if expected_value is not None:
        assert dag_kwargs["start_date"] == ("pendulum", (2026, 1, 1), {"tz": "Europe/Istanbul"})


@pytest.mark.parametrize(
    "bad_schedule",
    [
        {"scheduleoptions_scheduletype": "RECURRING", "startoptions_starttime": "12:00"},
        {"scheduleoptions_scheduletype": "RECURRING", "recurring_hours": "5"},
        {"scheduleoptions_scheduletype": "RECURRING", "recurring_days": "3"},
        {"scheduleoptions_scheduletype": "RECURRING", "recurring_minutes": "7"},
        {"scheduleoptions_scheduletype": "RECURRING", "recurring_days": "7"},
        {"scheduleoptions_scheduletype": "RUNONSERVERINIT"},
        {"scheduleoptions_scheduletype": "RUNCONTINUOUSLY"},
        {
            "scheduleoptions_scheduletype": "RECURRING",
            "recurring_days": "1",
            "endoptions_endtype": "ENDCOUNT",
        },
        {
            "scheduleoptions_scheduletype": "CUSTOM",
            "repeat_type": "MONTHLY",
            "monthlydayofmonth_lastday": "YES",
        },
        {"scheduler_name": "Scheduler", "scheduleoptions_scheduletype": "RUNONCE"},
        {
            "scheduleoptions_scheduletype": "RECURRING",
            "startoptions_startdate": "3/1/2027",
            "startoptions_starttime": "12:00",
            "recurring_days": "1",
        },
    ],
)
def test_unsupported_schedule_fails_closed_with_inf_dag_006(
    bad_schedule: dict[str, str],
    full_airflow_stubs: _CapturingRegistry,
) -> None:
    prop, wf = _single_session_wf(schedule=bad_schedule)
    schedule, problem = translate_legacy_schedule(wf)
    assert schedule is None and problem

    assert [d.code for d in cosmos_dag_diagnostics(prop, wf)] == ["INF-DAG-008"]
    assert "DbtDag(" in emit_cosmos_dag(prop, wf).content

    prop = prop.model_copy(update={"trigger": _airflow_trigger(wf)})
    dag = emit_cosmos_dag(prop, wf)
    ast.parse(dag.content)
    assert "DbtDag(" not in dag.content
    assert "schedule=None" in dag.content

    diags = cosmos_dag_diagnostics(prop, wf)
    assert [d.code for d in diags if d.severity == "ERROR"] == ["INF-DAG-006"]
    assert problem in diags[0].message

    _, states = run_dag(dag.content, full_airflow_stubs)
    assert states["informatica_fail_closed_guard"] == "failed"
    assert states["s_load"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"


def test_real_fixture_hhs_ehrp2biis_update_schedule_parses_and_emits_daily_cron(
    full_airflow_stubs: _CapturingRegistry,
) -> None:
    xml_path = INFA_FIXTURES / "hhs_ehrp2biis_update.xml"
    bundle = split_powermart_xml(load_powermart_xml(xml_path))
    corpus = normalize_bundles([bundle])
    wf = corpus.workflows[0]
    assert wf.workflow_name == "wf_EHRP2BIIS_UPDATE"
    assert wf.schedule["scheduleoptions_scheduletype"] == "RECURRING"
    assert wf.schedule["startoptions_starttime"] == "12:00"
    assert wf.schedule["recurring_days"] == "1"
    assert wf.schedule["recurring_hours"] == "0"
    assert wf.schedule["recurring_minutes"] == "0"

    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]
    assert prop.trigger.model == "external_scheduler"
    assert prop.trigger.legacy_schedule.startswith("RECURRING (")
    assert "STARTOPTIONS_STARTTIME=12:00" in prop.trigger.legacy_schedule
    assert prop.trigger.airflow_schedule == "0 12 * * *"
    assert prop.trigger.max_active_runs == 1

    dag_cm = emit_cosmos_dag(prop, wf)
    ast.parse(dag_cm.content)
    assert "schedule=None" in dag_cm.content
    assert repr(prop.trigger.legacy_schedule) in dag_cm.content
    assert [d.code for d in cosmos_dag_diagnostics(prop, wf)] == ["INF-DAG-008"]

    prop_no_tz = prop.model_copy(
        update={"trigger": prop.trigger.model_copy(update={"model": "airflow_schedule"})}
    )
    diags_no_tz = cosmos_dag_diagnostics(prop_no_tz, wf)
    assert "INF-DAG-006" in [d.code for d in diags_no_tz]
    assert any("trigger.timezone" in d.message for d in diags_no_tz)

    prop_edit = prop.model_copy(
        update={
            "trigger": prop.trigger.model_copy(
                update={
                    "model": "airflow_schedule",
                    "timezone": "America/New_York",
                    "airflow_schedule": "0 13 * * *",
                }
            )
        }
    )
    assert "INF-DAG-006" in [d.code for d in cosmos_dag_diagnostics(prop_edit, wf)]

    prop = prop.model_copy(
        update={
            "trigger": prop.trigger.model_copy(
                update={"model": "airflow_schedule", "timezone": "America/New_York"}
            )
        }
    )
    dag_cron = emit_cosmos_dag(prop, wf)
    ast.parse(dag_cron.content)
    assert "schedule='0 12 * * *'" in dag_cron.content
    assert "tz='America/New_York'" in dag_cron.content
    diags_cron = cosmos_dag_diagnostics(prop, wf)
    assert diags_cron == []

    _, states = run_dag(dag_cron.content, full_airflow_stubs)
    assert full_airflow_stubs.dag_kwargs["schedule"] == "0 12 * * *"
    assert states["__dag_run__"] == "success"


@pytest.mark.parametrize("task_type", ["EventWait", "Event Wait"])
def test_eventwait_static_filewatch_maps_to_file_sensor_in_link_order(
    task_type: str,
    full_airflow_stubs: _CapturingRegistry,
) -> None:
    wf = WorkflowIR(
        source_file="wf_ew.xml",
        source_sha256="b" * 64,
        folder_name="OPS",
        workflow_name="wf_ew",
        tasks=[
            WorkflowTaskIR(instance_name="Start", task_type="Start"),
            WorkflowTaskIR(
                instance_name="ew_trigger",
                task_type=task_type,
                attributes={
                    "Filewatch name": "/data/incoming/ready.trg",
                    "Delete filewatch file": "NO",
                    "FAIL_PARENT_IF_INSTANCE_FAILS": "YES",
                },
            ),
            _session("s_load", "m_load"),
        ],
        links=[
            WorkflowLinkIR(from_task="Start", to_task="ew_trigger"),
            WorkflowLinkIR(
                from_task="ew_trigger",
                to_task="s_load",
                condition="$ew_trigger.Status = SUCCEEDED",
            ),
        ],
    )
    prop = HierarchyProposal(
        workflow_name="wf_ew",
        folder_name="OPS",
        models=[_model("tgt_load", "m_load")],
    )
    dag = emit_cosmos_dag(prop, wf)
    ast.parse(dag.content)
    assert "from airflow.providers.standard.sensors.filesystem import FileSensor" in dag.content
    assert "FileSensor(" in dag.content
    assert "EmptyOperator(" not in dag.content
    assert "informatica_fail_closed_guard" not in dag.content
    assert cosmos_dag_diagnostics(prop, wf) == []

    _, states = run_dag(dag.content, full_airflow_stubs)
    sensor = full_airflow_stubs.nodes["ew_trigger"]
    assert sensor.kind == "file_sensor"
    assert sensor.kwargs["filepath"] == "/data/incoming/ready.trg"
    assert ("ew_trigger", "s_load") in full_airflow_stubs.edges
    assert states["__dag_run__"] == "success"


@pytest.mark.parametrize(
    ("task_type", "attrs"),
    [
        ("EventWait", {}),
        ("EventWait", {"Event Type": "User Defined", "User Defined Event": "EV_DONE"}),
        ("EventWait", {"Filewatch name": "$PMSourceFileDir/ready.trg"}),
        ("EventWait", {"Filewatch name": "$$IN_DIR/ready.trg"}),
        (
            "EventWait",
            {"Filewatch name": "/data/incoming/ready.trg", "Delete filewatch file": "YES"},
        ),
        ("Decision", {"Decision Condition": "$s_load.Status = SUCCEEDED"}),
        ("Decision", {}),
        ("Assignment", {}),
        ("Worklet", {}),
    ],
)
def test_decision_and_non_filewatch_eventwait_fail_closed_with_inf_dag_005(
    task_type: str,
    attrs: dict[str, str],
    full_airflow_stubs: _CapturingRegistry,
) -> None:
    wf = WorkflowIR(
        source_file="wf_ctrl.xml",
        source_sha256="c" * 64,
        folder_name="OPS",
        workflow_name="wf_ctrl",
        tasks=[
            WorkflowTaskIR(instance_name="Start", task_type="Start"),
            WorkflowTaskIR(
                instance_name="ctrl_step",
                task_type=task_type,
                attributes={"FAIL_PARENT_IF_INSTANCE_FAILS": "YES", **attrs},
            ),
            _session("s_load", "m_load"),
        ],
        links=[
            WorkflowLinkIR(from_task="Start", to_task="ctrl_step"),
            WorkflowLinkIR(
                from_task="ctrl_step",
                to_task="s_load",
                condition="$ctrl_step.Status = SUCCEEDED",
            ),
        ],
    )
    prop = HierarchyProposal(
        workflow_name="wf_ctrl",
        folder_name="OPS",
        models=[_model("tgt_load", "m_load")],
    )
    dag = emit_cosmos_dag(prop, wf)
    ast.parse(dag.content)
    assert "EmptyOperator(" not in dag.content
    assert "informatica_fail_closed_guard" in dag.content

    diags = cosmos_dag_diagnostics(prop, wf)
    assert [d.code for d in diags if d.severity == "ERROR"] == ["INF-DAG-005"]
    assert diags[0].node_name == "ctrl_step"

    _, states = run_dag(dag.content, full_airflow_stubs)
    assert states["informatica_fail_closed_guard"] == "failed"
    assert states["ctrl_step"] == "upstream_failed"
    assert states["s_load"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"


def test_workflow_variables_passed_as_params_and_dbt_vars_excluding_builtins(
    full_airflow_stubs: _CapturingRegistry,
) -> None:
    prop, wf = _single_session_wf(
        variables={
            "$Start.Status": "",
            "$s_load.TgtSuccessRows": "",
            "$PMWorkflowRunId": "",
            "$$RUN_DATE": "2026-01-15",
            "$$REGION": "EMEA",
        }
    )
    dag = emit_cosmos_dag(prop, wf, dbt_vars={"region": "APAC", "extra_flag": "true"})
    ast.parse(dag.content)

    _, states = run_dag(dag.content, full_airflow_stubs)
    assert states["__dag_run__"] == "success"
    dbt_dag_node = full_airflow_stubs.nodes["wf_sched"]
    assert dbt_dag_node.kwargs["params"] == {"run_date": "2026-01-15"}
    dbt_vars = dbt_dag_node.kwargs["project_config"].kwargs["dbt_vars"]
    assert dbt_vars == {
        "run_date": "{{ params.run_date }}",
        "extra_flag": "true",
        "region": "APAC",
    }
    assert not any("start" in k or "tgtsuccessrows" in k or "pmworkflow" in k for k in dbt_vars)


def test_real_fixture_hhs_comptime_preserves_task_order_and_workflow_dbt_vars(
    full_airflow_stubs: _CapturingRegistry,
) -> None:
    xml_path = INFA_FIXTURES / "hhs_comptime.xml"
    bundle = split_powermart_xml(load_powermart_xml(xml_path))
    corpus = normalize_bundles([bundle])
    wf = corpus.workflows[0]
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]

    prop = prop.model_copy(update={"trigger": _airflow_trigger(wf)})
    dag = emit_cosmos_dag(prop, wf)
    ast.parse(dag.content)
    assert "schedule=None" in dag.content

    _, states = run_dag(dag.content, full_airflow_stubs)
    assert states["__dag_run__"] == "success"

    edges = set(full_airflow_stubs.edges)
    assert (
        "s_comptime_current_pay_period",
        "s_comptime_load_comp_time_daily_tbl",
    ) in edges
    assert (
        "s_comptime_load_comp_time_daily_tbl",
        "s_comptime_build_message_counters",
    ) in edges
    assert (
        "s_comptime_build_message_counters",
        "email_comptime_complete",
    ) in edges

    expected_keys = {
        "wf_comptime_email_list",
        "wf_message",
        "wf_pp_end_year",
        "wf_pp_num",
        "wf_pp_year_num",
        "wf_subject",
    }
    assert set(full_airflow_stubs.dag_kwargs["params"]) == expected_keys
    dbt_node = full_airflow_stubs.nodes["s_comptime_load_comp_time_daily_tbl"]
    assert dbt_node.kind == "dbt_group"
    dbt_vars = dbt_node.kwargs["project_config"].kwargs["dbt_vars"]
    assert set(dbt_vars) == expected_keys
    assert dbt_vars["wf_pp_year_num"] == "{{ params.wf_pp_year_num }}"


def test_combined_mixed_workflow_schedule_filesensor_branches_and_dbt_vars(
    full_airflow_stubs: _CapturingRegistry,
) -> None:
    wf = WorkflowIR(
        source_file="wf_combined.xml",
        source_sha256="d" * 64,
        folder_name="OPS",
        workflow_name="wf_combined",
        schedule={
            "scheduleoptions_scheduletype": "RECURRING",
            "startoptions_starttime": "03:15",
            "recurring_days": "1",
            "endoptions_endtype": "RUNFOREVER",
            "endoptions_runforever": "YES",
        },
        variables={
            "$Start.Status": "",
            "$$BATCH_DATE": "2026-04-01",
            "$$ENV_NAME": "prod",
        },
        tasks=[
            WorkflowTaskIR(instance_name="Start", task_type="Start"),
            WorkflowTaskIR(
                instance_name="ew_file",
                task_type="Event Wait",
                attributes={
                    "Filewatch name": "/srv/in/feed.ok",
                    "FAIL_PARENT_IF_INSTANCE_FAILS": "YES",
                },
            ),
            _session("s_load", "m_load", FAIL_PARENT_IF_INSTANCE_FAILS="NO"),
            WorkflowTaskIR(
                instance_name="cmd_ok",
                task_type="Command",
                attributes={"command:c1": "echo ok", "FAIL_PARENT_IF_INSTANCE_FAILS": "YES"},
            ),
            WorkflowTaskIR(
                instance_name="email_fail",
                task_type="Email",
                attributes={"FAIL_PARENT_IF_INSTANCE_FAILS": "YES"},
            ),
        ],
        links=[
            WorkflowLinkIR(from_task="Start", to_task="ew_file"),
            WorkflowLinkIR(
                from_task="ew_file", to_task="s_load", condition="$ew_file.Status = SUCCEEDED"
            ),
            WorkflowLinkIR(
                from_task="s_load", to_task="cmd_ok", condition="$s_load.Status = SUCCEEDED"
            ),
            WorkflowLinkIR(
                from_task="s_load", to_task="email_fail", condition="$s_load.Status = FAILED"
            ),
        ],
    )
    prop = HierarchyProposal(
        workflow_name="wf_combined",
        folder_name="OPS",
        models=[_model("tgt_combined", "m_load")],
        command_tasks=[
            CommandTaskSpec(
                instance_name="cmd_ok",
                override_key="OPS/wf_combined/cmd_ok",
                replacement_command="echo ok",
                manifest_path=Path("offload") / "wf_combined_offload.yml",
            )
        ],
    )
    prop = prop.model_copy(update={"trigger": _airflow_trigger(wf)})
    dag = emit_cosmos_dag(prop, wf)
    ast.parse(dag.content)
    assert cosmos_dag_diagnostics(prop, wf) == []

    _, st_ok = run_dag(dag.content, full_airflow_stubs)
    assert full_airflow_stubs.dag_kwargs["schedule"] == "15 3 * * *"
    assert full_airflow_stubs.dag_kwargs["params"] == {
        "batch_date": "2026-04-01",
        "env_name": "prod",
    }
    dbt_vars = full_airflow_stubs.nodes["s_load"].kwargs["project_config"].kwargs["dbt_vars"]
    assert dbt_vars == {
        "batch_date": "{{ params.batch_date }}",
        "env_name": "{{ params.env_name }}",
    }
    assert st_ok["ew_file"] == "success"
    assert st_ok["s_load"] == "success"
    assert st_ok["cmd_ok"] == "success"
    assert st_ok["email_fail"] == "skipped"
    assert st_ok["__dag_run__"] == "success"

    full_airflow_stubs.nodes.clear()
    full_airflow_stubs.edges.clear()
    _, st_fail = run_dag(dag.content, full_airflow_stubs, {"s_load": "failed"})
    assert st_fail["cmd_ok"] == "upstream_failed"
    assert st_fail["email_fail"] == "success"
    assert st_fail["__dag_run__"] == "success"

    full_airflow_stubs.nodes.clear()
    full_airflow_stubs.edges.clear()
    _, st_sensor_fail = run_dag(dag.content, full_airflow_stubs, {"ew_file": "failed"})
    assert st_sensor_fail["s_load"] == "upstream_failed"
    assert st_sensor_fail["cmd_ok"] == "upstream_failed"
    assert st_sensor_fail["email_fail"] == "skipped"
    assert st_sensor_fail["__dag_run__"] == "failed"
