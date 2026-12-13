from __future__ import annotations

import ast

from test_issue23_odi_package_dag import (
    _mapping,
    _Registry,
    airflow_stubs,
    run_odi_dag,
)

from odi2dbt.convert.cosmos_emitter import build_cosmos_dag_file, cosmos_dag_diagnostics
from odi2dbt.models.proposal import ODI_LEGACY_SCHEDULE, HierarchyProposal
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal

__all__ = ["airflow_stubs"]


def _proposal(**trigger: object) -> tuple[HierarchyProposal, object]:
    mapping = _mapping()
    prop = build_hierarchy_proposal(mapping, target_dialect="duckdb")
    if trigger:
        prop = prop.model_copy(
            update={"trigger": prop.trigger.model_copy(update=trigger)}
        )
    return prop, mapping


def test_default_trigger_is_external_scheduler_with_max_active_runs_1(
    airflow_stubs: _Registry,
) -> None:
    prop, mapping = _proposal()
    assert prop.trigger.model == "external_scheduler"
    assert prop.trigger.legacy_schedule == ODI_LEGACY_SCHEDULE
    assert prop.trigger.max_active_runs == 1
    md = prop.to_markdown_tree()
    assert "## Trigger (reviewer decides)" in md
    assert "| `trigger.model` | `external_scheduler` |" in md
    assert ODI_LEGACY_SCHEDULE in md
    assert "trigger:" in prop.to_yaml()

    dag = build_cosmos_dag_file(mapping, prop, conversion_status="CONVERTED").content
    ast.parse(dag)
    assert "schedule=None," in dag
    assert "max_active_runs=1," in dag
    assert "doc_md=DAG_DOC_MD," in dag
    assert f"LEGACY_SCHEDULE = {ODI_LEGACY_SCHEDULE!r}" in dag
    assert cosmos_dag_diagnostics(mapping, prop, conversion_status="CONVERTED") == []
    states, _ = run_odi_dag(dag, airflow_stubs)
    assert states["__dag_run__"] == "success"


def test_reviewer_max_active_runs_is_emitted() -> None:
    prop, mapping = _proposal(max_active_runs=4)
    dag = build_cosmos_dag_file(mapping, prop, conversion_status="CONVERTED").content
    assert "max_active_runs=4," in dag


def test_airflow_schedule_fails_closed_without_a_legacy_schedule(
    airflow_stubs: _Registry,
) -> None:
    prop, mapping = _proposal(model="airflow_schedule")
    diags = cosmos_dag_diagnostics(mapping, prop, conversion_status="CONVERTED")
    assert [d.code for d in diags] == ["ODI-DAG-002"]
    assert diags[0].severity == "ERROR"
    dag = build_cosmos_dag_file(mapping, prop, conversion_status="CONVERTED").content
    assert "odi_fail_closed_guard" in dag
    assert "schedule=None," in dag
    states, _ = run_odi_dag(dag, airflow_stubs)
    assert states["odi_fail_closed_guard"] == "failed"
    assert states["__dag_run__"] == "failed"
