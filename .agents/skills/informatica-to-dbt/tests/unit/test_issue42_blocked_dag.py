from __future__ import annotations

import ast
import json
from pathlib import Path
from typing import Any

import pytest
from signing_helpers import approve_proposal_file
from test_cosmos_dag_p1 import _Registry, airflow_stubs, run_dag

import inf2dbt.cli as infa_cli
from inf2dbt.cli import main
from inf2dbt.convert.cosmos_emitter import (
    _plan_needs_mixed,
    cosmos_dag_diagnostics,
    emit_cosmos_dag,
)
from inf2dbt.core.approval import compute_proposal_source_sha256
from inf2dbt.ingest.splitter import write_ir_directory
from inf2dbt.models.diagnostics import (
    ConversionDiagnostic,
    ConversionResult,
)
from inf2dbt.models.ir import (
    ConnectorIR,
    MappingIR,
    MappingVariableIR,
    NodeIR,
    PortIR,
    WorkflowIR,
    WorkflowLinkIR,
    WorkflowTaskIR,
)
from inf2dbt.models.proposal import HierarchyProposal, OffloadTaskSpec, ProposedModel
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies, write_proposal_yaml

__all__ = ["airflow_stubs"]


def _simple_mapping(
    name: str,
    *,
    folder: str = "F",
    target_name: str | None = None,
    source_name: str = "SRC_TBL",
    expression: str = "ID",
    variables: list[MappingVariableIR] | None = None,
    resolved_params: dict[str, str] | None = None,
    truncate: str = "YES",
) -> MappingIR:
    tgt = target_name or f"TGT_{name}"
    return MappingIR(
        source_file=f"{name}.xml",
        source_sha256="a" * 64,
        folder_name=folder,
        mapping_name=name,
        variables=variables or [],
        resolved_params=resolved_params or {},
        nodes=[
            NodeIR(
                instance_name=source_name,
                transformation_name=source_name,
                node_type="Source Definition",
                dbdname="HR",
                ports=[PortIR(name="ID", datatype="integer", port_type="OUTPUT")],
            ),
            NodeIR(
                instance_name="SQ_SRC",
                transformation_name="SQ_SRC",
                node_type="Source Qualifier",
                associated_sources=[source_name],
                ports=[PortIR(name="ID", datatype="integer", port_type="INPUT/OUTPUT")],
            ),
            NodeIR(
                instance_name="EXP_1",
                transformation_name="EXP_1",
                node_type="Expression",
                ports=[
                    PortIR(name="ID", datatype="integer", port_type="INPUT"),
                    PortIR(
                        name="OUT_ID",
                        datatype="integer",
                        port_type="OUTPUT",
                        expression=expression,
                    ),
                ],
            ),
            NodeIR(
                instance_name=tgt,
                transformation_name=tgt,
                node_type="Target Definition",
                attributes={"Truncate target table option": truncate},
                ports=[PortIR(name="OUT_ID", datatype="integer", port_type="INPUT")],
            ),
        ],
        connectors=[
            ConnectorIR(
                from_instance=source_name, from_field="ID", to_instance="SQ_SRC", to_field="ID"
            ),
            ConnectorIR(
                from_instance="SQ_SRC", from_field="ID", to_instance="EXP_1", to_field="ID"
            ),
            ConnectorIR(
                from_instance="EXP_1", from_field="OUT_ID", to_instance=tgt, to_field="OUT_ID"
            ),
        ],
    )


def _single_session_workflow(wf_name: str, mapping_name: str, *, folder: str = "F") -> WorkflowIR:
    sess = f"s_{mapping_name}"
    return WorkflowIR(
        source_file=f"{wf_name}.xml",
        source_sha256="b" * 64,
        folder_name=folder,
        workflow_name=wf_name,
        tasks=[
            WorkflowTaskIR(instance_name="Start", task_type="Start"),
            WorkflowTaskIR(
                instance_name=sess,
                task_type="Session",
                mapping_name=mapping_name,
                attributes={"FAIL_PARENT_IF_INSTANCE_FAILS": "YES"},
            ),
        ],
        links=[WorkflowLinkIR(from_task="Start", to_task=sess)],
    )


def _write_approved_proposals(
    tmp_path: Path,
    mappings: list[MappingIR],
    workflows: list[WorkflowIR],
    proposals: list[HierarchyProposal] | None = None,
) -> dict[str, Path]:
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"
    write_ir_directory(ir_dir, mappings, workflows)
    planned = proposals or plan_corpus_hierarchies(mappings, workflows, ir_dir=ir_dir)
    for prop in planned:
        prop_with_ir = prop.model_copy(update={"ir_dir": str(ir_dir)})
        src_sha = prop_with_ir.source_sha256 or compute_proposal_source_sha256(
            prop_with_ir, mappings, workflows
        )
        unsigned = prop_with_ir.model_copy(update={"source_sha256": src_sha})
        approve_proposal_file(write_proposal_yaml(unsigned, prop_dir), ir_dir=ir_dir)
    return {"ir": ir_dir, "prop": prop_dir, "dbt": dbt_dir, "state": state_db}


def _run_convert(
    paths: dict[str, Path], capsys: pytest.CaptureFixture[str], *extra: str
) -> tuple[int, dict[str, Any]]:
    rc = main(
        [
            "convert",
            "--proposal",
            str(paths["prop"]),
            "--ir-dir",
            str(paths["ir"]),
            "--dbt-dir",
            str(paths["dbt"]),
            "--target-dialect",
            "duckdb",
            "--packages-mode",
            "local",
            "--state-db",
            str(paths["state"]),
            "--format",
            "json",
            *extra,
        ]
    )
    out = capsys.readouterr().out
    return rc, json.loads(out) if out.strip() else {}


def test_orphan_workflow_with_blocked_mapping_emits_guard_and_blocks_dbt_group(
    airflow_stubs: _Registry,
) -> None:
    prop = HierarchyProposal(
        workflow_name="wf_orphan_m_bad",
        folder_name="F",
        models=[
            ProposedModel(
                model_name="tgt_bad",
                layer="marts",
                relative_path=Path("models/marts/f/tgt_bad.sql"),
                materialization="table",
                source_mapping="m_bad",
            )
        ],
    )

    assert _plan_needs_mixed(prop, None, frozenset()) is False
    clean_dag = emit_cosmos_dag(prop, None)
    assert "DbtDag(" in clean_dag.content
    assert "informatica_fail_closed_guard" not in clean_dag.content

    assert _plan_needs_mixed(prop, None, frozenset({"m_bad"})) is True
    dag = emit_cosmos_dag(prop, None, blocked_mappings={"m_bad"})
    ast.parse(dag.content)
    assert "DbtDag(" not in dag.content
    assert "DbtTaskGroup(" in dag.content

    _, states = run_dag(dag.content, airflow_stubs)
    assert states["informatica_fail_closed_guard"] == "failed"
    assert states["dbt_wf_orphan_m_bad"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"
    assert ("informatica_fail_closed_guard", "dbt_wf_orphan_m_bad") in airflow_stubs.edges

    diags = cosmos_dag_diagnostics(prop, None, blocked_mappings={"m_bad"})
    assert [d.code for d in diags] == ["INF-DAG-002"]
    assert "m_bad" in diags[0].message


def test_orphan_workflow_with_offload_and_blocked_mapping_blocks_everything(
    airflow_stubs: _Registry,
) -> None:
    prop = HierarchyProposal(
        workflow_name="wf_orphan_mix",
        folder_name="F",
        models=[
            ProposedModel(
                model_name="tgt_a",
                layer="marts",
                relative_path=Path("models/marts/f/tgt_a.sql"),
                materialization="table",
                source_mapping="m_a",
            )
        ],
        offload_tasks=["m_off"],
        offload_specs=[
            OffloadTaskSpec(
                mapping_name="m_off",
                folder_name="F",
                reason="FIXED_WIDTH",
                manifest_path=Path("offload/wf_orphan_mix_offload.yml"),
            )
        ],
    )
    dag = emit_cosmos_dag(prop, None, blocked_mappings={"m_a"})
    ast.parse(dag.content)
    _, states = run_dag(dag.content, airflow_stubs)
    assert states["informatica_fail_closed_guard"] == "failed"
    assert states["m_off"] == "upstream_failed"
    assert states["dbt_wf_orphan_mix"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"


def test_blocked_offload_session_in_workflow_fails_closed(airflow_stubs: _Registry) -> None:
    wf = _single_session_workflow("wf_off", "m_off")
    prop = HierarchyProposal(
        workflow_name="wf_off",
        folder_name="F",
        offload_tasks=["m_off"],
        offload_specs=[
            OffloadTaskSpec(
                mapping_name="m_off",
                folder_name="F",
                reason="FIXED_WIDTH",
                manifest_path=Path("offload/wf_off_offload.yml"),
            )
        ],
    )
    dag = emit_cosmos_dag(prop, wf, blocked_mappings={"m_off"})
    ast.parse(dag.content)
    _, states = run_dag(dag.content, airflow_stubs)
    assert states["informatica_fail_closed_guard"] == "failed"
    assert states["s_m_off"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"
    diags = cosmos_dag_diagnostics(prop, wf, blocked_mappings={"m_off"})
    assert any(d.code == "INF-DAG-002" for d in diags)


def test_cli_convert_orphan_blocked_mapping_emits_guarded_dag(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    airflow_stubs: _Registry,
) -> None:
    m_bad = _simple_mapping("m_orphan_bad", expression="ABORT('bad row')")
    paths = _write_approved_proposals(tmp_path, [m_bad], [])
    rc, payload = _run_convert(paths, capsys)

    assert rc == 1
    assert payload["status"] == "FAIL"
    assert any(d["code"] == "INF-DAG-002" for d in payload["diagnostics"])

    dag_files = list((paths["dbt"] / "airflow" / "dags").glob("dag_*.py"))
    assert len(dag_files) == 1
    dag_text = dag_files[0].read_text(encoding="utf-8")
    ast.parse(dag_text)
    assert "DbtDag(" not in dag_text
    assert "DbtTaskGroup(" in dag_text

    _, states = run_dag(dag_text, airflow_stubs)
    assert states["informatica_fail_closed_guard"] == "failed"
    dbt_groups = [nid for nid, node in airflow_stubs.nodes.items() if node.kind == "dbt_group"]
    assert dbt_groups
    assert all(states[g] == "upstream_failed" for g in dbt_groups)
    assert states["__dag_run__"] == "failed"


def test_cli_convert_inf_gen_020_var_conflict_blocks_affected_dags(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    airflow_stubs: _Registry,
) -> None:
    m_eu = _simple_mapping("m_eu", folder="A", resolved_params={"$$REGION": "EU"})
    m_us = _simple_mapping("m_us", folder="B", resolved_params={"$$REGION": "US"})
    m_indep = _simple_mapping("m_indep", folder="C")
    wfs = [
        _single_session_workflow("wf_eu", "m_eu", folder="A"),
        _single_session_workflow("wf_us", "m_us", folder="B"),
        _single_session_workflow("wf_indep", "m_indep", folder="C"),
    ]
    paths = _write_approved_proposals(tmp_path, [m_eu, m_us, m_indep], wfs)
    rc, payload = _run_convert(paths, capsys)

    assert rc == 1
    assert all(c["status"] == "CONVERTED" for c in payload["conversions"])
    assert any(d["code"] == "INF-GEN-020" for d in payload["diagnostics"])

    dags_dir = paths["dbt"] / "airflow" / "dags"
    for blocked_dag in ("dag_wf_eu.py", "dag_wf_us.py"):
        airflow_stubs.nodes.clear()
        airflow_stubs.edges.clear()
        text = (dags_dir / blocked_dag).read_text(encoding="utf-8")
        ast.parse(text)
        assert "DbtDag(" not in text
        _, states = run_dag(text, airflow_stubs)
        assert states["informatica_fail_closed_guard"] == "failed"
        assert states["__dag_run__"] == "failed"

    indep_text = (dags_dir / "dag_wf_indep.py").read_text(encoding="utf-8")
    assert "shared_staging_gate >> s_m_indep" in indep_text
    assert "informatica_fail_closed_guard" not in indep_text


def test_cli_convert_inf_gen_021_file_clash_blocks_both_dags(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    airflow_stubs: _Registry,
) -> None:
    m_one = _simple_mapping("m_one", folder="SHARED", target_name="DIM_CLASH", expression="ID + 1")
    m_two = _simple_mapping("m_two", folder="SHARED", target_name="DIM_CLASH", expression="ID + 2")
    wfs = [
        _single_session_workflow("wf_one", "m_one", folder="SHARED"),
        _single_session_workflow("wf_two", "m_two", folder="SHARED"),
    ]
    paths = _write_approved_proposals(tmp_path, [m_one, m_two], wfs)
    rc, payload = _run_convert(paths, capsys)

    assert rc == 1
    assert any(d["code"] == "INF-GEN-021" for d in payload["diagnostics"])

    dags_dir = paths["dbt"] / "airflow" / "dags"
    for dag_name in ("dag_wf_one.py", "dag_wf_two.py"):
        airflow_stubs.nodes.clear()
        airflow_stubs.edges.clear()
        text = (dags_dir / dag_name).read_text(encoding="utf-8")
        ast.parse(text)
        assert "DbtDag(" not in text
        _, states = run_dag(text, airflow_stubs)
        assert states["informatica_fail_closed_guard"] == "failed"
        assert states["__dag_run__"] == "failed"


def test_cli_convert_inf_sec_003_symlink_escape_blocks_dag(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    airflow_stubs: _Registry,
) -> None:
    m_clean = _simple_mapping("m_clean", folder="SEC")
    wf = _single_session_workflow("wf_sec", "m_clean", folder="SEC")
    paths = _write_approved_proposals(tmp_path, [m_clean], [wf])

    outside = tmp_path / "outside"
    outside.mkdir()
    marts_parent = paths["dbt"] / "models" / "marts"
    marts_parent.mkdir(parents=True)
    (marts_parent / "sec").symlink_to(outside)

    rc, payload = _run_convert(paths, capsys)
    assert rc == 1
    assert any(d["code"] == "INF-SEC-003" for d in payload["diagnostics"])
    assert list(outside.iterdir()) == []

    dag_text = (paths["dbt"] / "airflow" / "dags" / "dag_wf_sec.py").read_text(encoding="utf-8")
    ast.parse(dag_text)
    assert "DbtDag(" not in dag_text
    _, states = run_dag(dag_text, airflow_stubs)
    assert states["informatica_fail_closed_guard"] == "failed"
    assert states["s_m_clean"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"


def test_cli_convert_project_level_inf_sec_003_blocks_dag(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    airflow_stubs: _Registry,
) -> None:
    m_clean = _simple_mapping("m_proj", folder="PROJ")
    wf = _single_session_workflow("wf_proj", "m_proj", folder="PROJ")
    paths = _write_approved_proposals(tmp_path, [m_clean], [wf])

    outside_file = tmp_path / "outside_project.yml"
    outside_file.write_text("name: outside\n", encoding="utf-8")
    paths["dbt"].mkdir(parents=True)
    (paths["dbt"] / "dbt_project.yml").symlink_to(outside_file)

    rc, payload = _run_convert(paths, capsys)
    assert rc == 1
    assert any(d["code"] == "INF-SEC-003" for d in payload["diagnostics"])

    dag_text = (paths["dbt"] / "airflow" / "dags" / "dag_wf_proj.py").read_text(encoding="utf-8")
    ast.parse(dag_text)
    assert "DbtDag(" not in dag_text
    _, states = run_dag(dag_text, airflow_stubs)
    assert states["informatica_fail_closed_guard"] == "failed"
    assert states["s_m_proj"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"


def test_cli_convert_error_diagnostic_blocks_dag_even_if_status_converted(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    airflow_stubs: _Registry,
) -> None:
    m_clean = _simple_mapping("m_sneaky", folder="SNK")
    wf = _single_session_workflow("wf_snk", "m_sneaky", folder="SNK")
    paths = _write_approved_proposals(tmp_path, [m_clean], [wf])

    real_engine = infa_cli.DeterministicConversionEngine

    class _ErrorWithConvertedStatus(real_engine):
        def convert(self, mapping: Any, proposal: Any, target_dialect: Any, config: Any) -> Any:
            res = super().convert(mapping, proposal, target_dialect, config)
            err = ConversionDiagnostic.from_code(
                "INF-GEN-006",
                source_artifact=mapping.artifact_id,
                message="Injected ERROR while status stayed CONVERTED",
            )
            return ConversionResult(
                artifact_id=res.artifact_id,
                engine_name=res.engine_name,
                files=list(res.files),
                diagnostics=[*res.diagnostics, err],
                status="CONVERTED",
            )

    monkeypatch.setattr(infa_cli, "DeterministicConversionEngine", _ErrorWithConvertedStatus)
    rc, payload = _run_convert(paths, capsys)
    assert rc == 1
    assert any(d["code"] == "INF-GEN-006" for d in payload["diagnostics"])

    dag_text = (paths["dbt"] / "airflow" / "dags" / "dag_wf_snk.py").read_text(encoding="utf-8")
    ast.parse(dag_text)
    assert "DbtDag(" not in dag_text
    _, states = run_dag(dag_text, airflow_stubs)
    assert states["informatica_fail_closed_guard"] == "failed"
    assert states["s_m_sneaky"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"
