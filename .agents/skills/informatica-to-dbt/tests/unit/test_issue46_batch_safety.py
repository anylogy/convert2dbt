from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest
from signing_helpers import approve_proposal_file

import inf2dbt.cli as infa_cli
import inf2dbt.core.approval as approval_mod
import inf2dbt.core.io_safety as io_safety
import inf2dbt.ingest.splitter as splitter_mod
from inf2dbt.cli import (
    dbt_workspace_lock_path,
    main,
    state_db_lock_path,
)
from inf2dbt.convert.dbt_emitter import attach_provenance_header
from inf2dbt.convert.egress_guard import EgressBlockedError
from inf2dbt.convert.llm_engine import HybridLlmEngine, LlmResponse
from inf2dbt.core.approval import (
    seal_proposal,
    write_approved_proposal,
    write_proposal_guarded,
)
from inf2dbt.core.io_safety import RunLogger, atomic_write_text, workspace_lock
from inf2dbt.core.naming import stable_stem
from inf2dbt.ingest.splitter import (
    load_ir_directory,
    load_ir_manifest,
    load_ir_mapplets,
    split_xml_files,
    write_ir_directory,
)
from inf2dbt.models.diagnostics import (
    ConversionDiagnostic,
    ConversionResult,
    ErrorSeverity,
)
from inf2dbt.models.ir import (
    ConnectorIR,
    CorpusManifest,
    MappingIR,
    MappletIR,
    NodeIR,
    PortIR,
    WorkflowIR,
    WorkflowLinkIR,
    WorkflowTaskIR,
)
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies, write_proposal_yaml
from inf2dbt.state.ledger import StateLedger
from inf2dbt.validate.dbt_validator import DbtValidationResult


def _make_mapping(
    name: str,
    *,
    folder: str = "FIN",
    target_name: str | None = None,
    source_name: str = "SRC_ORDERS",
    stateful: bool = False,
) -> MappingIR:
    tgt = target_name or f"DIM_{name.upper()}"
    if stateful:
        return MappingIR(
            source_file=f"{name}.xml",
            source_sha256="f" * 64,
            folder_name=folder,
            mapping_name=name,
            nodes=[
                NodeIR(
                    instance_name="exp_delta",
                    transformation_name="exp_delta",
                    node_type="Expression",
                    ports=[
                        PortIR(name="acct_id", datatype="integer", port_type="INPUT"),
                        PortIR(
                            name="v_diff",
                            datatype="decimal",
                            port_type="LOCAL VARIABLE",
                            expression="amount - v_prev",
                        ),
                        PortIR(
                            name="v_prev",
                            datatype="decimal",
                            port_type="LOCAL VARIABLE",
                            expression="amount",
                        ),
                    ],
                ),
                NodeIR(
                    instance_name=tgt,
                    transformation_name=tgt,
                    node_type="Target Definition",
                    ports=[
                        PortIR(name="acct_id", datatype="integer", port_type="INPUT"),
                        PortIR(name="o_delta", datatype="decimal", port_type="INPUT"),
                    ],
                ),
            ],
        )
    return MappingIR(
        source_file=f"{name}.xml",
        source_sha256="a" * 64,
        folder_name=folder,
        mapping_name=name,
        nodes=[
            NodeIR(
                instance_name=source_name,
                transformation_name=source_name,
                node_type="Source Definition",
                attributes={"database_type": "Oracle", "dbdname": f"{folder}_DB"},
                ports=[PortIR(name="ID", datatype="integer", port_type="OUTPUT")],
            ),
            NodeIR(
                instance_name=f"SQ_{source_name}",
                transformation_name=f"SQ_{source_name}",
                node_type="Source Qualifier",
                associated_sources=[source_name],
                ports=[PortIR(name="ID", datatype="integer", port_type="INPUT/OUTPUT")],
            ),
            NodeIR(
                instance_name=tgt,
                transformation_name=tgt,
                node_type="Target Definition",
                ports=[
                    PortIR(
                        name="ID",
                        datatype="integer",
                        port_type="INPUT",
                        key_type="PRIMARY KEY",
                    )
                ],
            ),
        ],
        connectors=[
            ConnectorIR(
                from_instance=source_name,
                from_field="ID",
                to_instance=f"SQ_{source_name}",
                to_field="ID",
            ),
            ConnectorIR(
                from_instance=f"SQ_{source_name}",
                from_field="ID",
                to_instance=tgt,
                to_field="ID",
            ),
        ],
    )


def _make_workflow(wf_name: str, mapping_name: str, *, folder: str = "FIN") -> WorkflowIR:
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
                session_name=sess,
                attributes={"FAIL_PARENT_IF_INSTANCE_FAILS": "YES"},
            ),
        ],
        links=[WorkflowLinkIR(from_task="Start", to_task=sess)],
    )


def _make_xml_file(
    path: Path,
    *,
    folder: str,
    mapping_name: str,
    workflow_name: str,
    source_name: str,
    target_name: str,
    mapplet_name: str | None = None,
) -> Path:
    mapplet_xml = ""
    if mapplet_name:
        mapplet_xml = f"""
      <MAPPLET NAME="{mapplet_name}">
        <TRANSFORMATION NAME="mplt_in" TYPE="Input Transformation">
          <TRANSFORMFIELD NAME="ID" DATATYPE="integer" PORTTYPE="OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="mplt_out" TYPE="Output Transformation">
          <TRANSFORMFIELD NAME="ID" DATATYPE="integer" PORTTYPE="INPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="mplt_in" TRANSFORMATION_NAME="mplt_in"
                  TRANSFORMATION_TYPE="Input Transformation" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="mplt_out" TRANSFORMATION_NAME="mplt_out"
                  TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
        <CONNECTOR FROMINSTANCE="mplt_in" FROMFIELD="ID" TOINSTANCE="mplt_out" TOFIELD="ID"/>
      </MAPPLET>"""
    xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="{folder}" SHARED="NOTSHARED">
      <SOURCE NAME="{source_name}" DATABASETYPE="Oracle" DBDNAME="{folder}_DB">
        <SOURCEFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="{target_name}" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0" KEYTYPE="PRIMARY KEY"/>
      </TARGET>{mapplet_xml}
      <MAPPING NAME="{mapping_name}">
        <TRANSFORMATION NAME="SQ_{source_name}" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ID" DATATYPE="integer" PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="{source_name}" TRANSFORMATION_NAME="{source_name}"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_{source_name}" TRANSFORMATION_NAME="SQ_{source_name}"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="{source_name}"/>
        </INSTANCE>
        <INSTANCE NAME="{target_name}" TRANSFORMATION_NAME="{target_name}"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="{source_name}" FROMFIELD="ID"
                   TOINSTANCE="SQ_{source_name}" TOFIELD="ID"/>
        <CONNECTOR FROMINSTANCE="SQ_{source_name}" FROMFIELD="ID"
                   TOINSTANCE="{target_name}" TOFIELD="ID"/>
      </MAPPING>
      <WORKFLOW NAME="{workflow_name}">
        <SESSION NAME="s_{mapping_name}" MAPPINGNAME="{mapping_name}"/>
        <TASKINSTANCE NAME="Start" TASKTYPE="Start" TASKNAME="Start"/>
        <TASKINSTANCE NAME="s_{mapping_name}" TASKTYPE="Session" TASKNAME="s_{mapping_name}"
                      FAIL_PARENT_IF_INSTANCE_FAILS="YES"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_{mapping_name}"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    path.write_text(xml, encoding="utf-8")
    return path


def _setup_approved_workspace(
    tmp_path: Path,
    mappings: list[MappingIR],
    workflows: list[WorkflowIR],
    *,
    subdir: str = "ws",
) -> dict[str, Path]:
    root = tmp_path / subdir
    ir_dir = root / "ir"
    prop_dir = root / "proposals"
    dbt_dir = root / "dbt"
    state_db = root / "state.db"
    write_ir_directory(ir_dir, mappings, workflows)
    for prop in plan_corpus_hierarchies(mappings, workflows, ir_dir=ir_dir):
        approve_proposal_file(write_proposal_yaml(prop, prop_dir), principal="alice")
    return {"root": root, "ir": ir_dir, "prop": prop_dir, "dbt": dbt_dir, "state": state_db}


def test_convert_isolates_translator_exception_records_failed_and_continues_batch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    m_good = _make_mapping("m_good", folder="FIN", target_name="DIM_GOOD", source_name="SRC_GOOD")
    m_boom = _make_mapping("m_boom", folder="HR", target_name="DIM_BOOM", source_name="SRC_BOOM")
    wf_good = _make_workflow("wf_good", "m_good", folder="FIN")
    wf_boom = _make_workflow("wf_boom", "m_boom", folder="HR")
    ws = _setup_approved_workspace(tmp_path, [m_good, m_boom], [wf_good, wf_boom])

    real_engine = infa_cli.DeterministicConversionEngine

    class _ExplodingOnBoom(real_engine):
        def convert(self, mapping: Any, proposal: Any, target_dialect: Any, config: Any) -> Any:
            if mapping.mapping_name == "m_boom":
                raise RuntimeError("translator crash with password=supersecret")
            return super().convert(mapping, proposal, target_dialect, config)

    monkeypatch.setattr(infa_cli, "DeterministicConversionEngine", _ExplodingOnBoom)

    rc = main(
        [
            "convert",
            "--proposal",
            str(ws["prop"]),
            "--ir-dir",
            str(ws["ir"]),
            "--target-dialect",
            "duckdb",
            "--dbt-dir",
            str(ws["dbt"]),
            "--state-db",
            str(ws["state"]),
            "--format",
            "json",
        ]
    )
    captured = capsys.readouterr()

    assert rc == 1
    assert captured.err == ""
    payload = json.loads(captured.out)
    assert payload["status"] == "FAIL"
    assert payload["incomplete_mappings"] == 1
    assert payload["errors"] >= 1

    by_aid = {c["artifact_id"]: c for c in payload["conversions"]}
    assert by_aid["FIN/m_good"]["status"] == "CONVERTED"
    assert by_aid["HR/m_boom"]["status"] == "FAILED"

    assert (ws["dbt"] / "models" / "marts" / "fin" / "dim_good.sql").is_file()
    good_dag = (ws["dbt"] / "airflow" / "dags" / "dag_wf_good.py").read_text(encoding="utf-8")
    boom_dag = (ws["dbt"] / "airflow" / "dags" / "dag_wf_boom.py").read_text(encoding="utf-8")
    assert "informatica_fail_closed_guard" not in good_dag
    assert "informatica_fail_closed_guard" in boom_dag

    int_diags = [d for d in payload["diagnostics"] if d["code"] == "INF-INT-001"]
    assert len(int_diags) == 1
    assert int_diags[0]["artifact"] == "HR/m_boom"
    assert "supersecret" not in int_diags[0]["message"]

    with StateLedger(ws["state"]) as ledger:
        run_row = ledger.get_run(payload["run_id"])
        assert run_row is not None and run_row["status"] == "FAILED"
        convs = {c["artifact_id"]: c for c in ledger.list_conversions(run_id=payload["run_id"])}
        assert convs["FIN/m_good"]["status"] == "CONVERTED"
        assert convs["HR/m_boom"]["status"] == "FAILED"
        diags = ledger.list_diagnostics(run_id=payload["run_id"], severity="ERROR")
        assert any(
            d["code"] == "INF-INT-001" and d["source_artifact"] == "HR/m_boom" for d in diags
        )

    run_log_path = Path(payload["run_log"])
    assert run_log_path.is_file()
    assert run_log_path.parent == ws["dbt"] / ".inf2dbt" / "runs"
    events = RunLogger(run_log_path).read_events()
    assert events[0]["event"] == "run.start"
    assert events[-1]["event"] == "run.finish"
    assert events[-1]["status"] == "FAILED"
    failed_events = [e for e in events if e["event"] == "mapping.failed"]
    assert len(failed_events) == 1
    assert failed_events[0]["artifact_id"] == "HR/m_boom"
    assert failed_events[0]["exception_type"] == "RuntimeError"
    assert "INF-INT-001" in failed_events[0]["error_codes"]


def test_convert_isolates_egress_blocked_error_and_continues_sibling_mappings(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    m_det = _make_mapping("m_det", folder="FIN", target_name="DIM_DET", source_name="SRC_DET")
    m_hyb = _make_mapping("m_hyb", folder="HR", target_name="FCT_HYB", stateful=True)
    wf_det = _make_workflow("wf_det", "m_det", folder="FIN")
    wf_hyb = _make_workflow("wf_hyb", "m_hyb", folder="HR")
    ws = _setup_approved_workspace(tmp_path, [m_det, m_hyb], [wf_det, wf_hyb])
    monkeypatch.setattr(infa_cli, "find_dbt_executable", lambda _e=None: None)

    rc = main(
        [
            "convert",
            "--proposal",
            str(ws["prop"]),
            "--ir-dir",
            str(ws["ir"]),
            "--target-dialect",
            "postgres",
            "--dbt-dir",
            str(ws["dbt"]),
            "--mode",
            "hybrid",
            "--llm-base-url",
            "https://api.openai.com/v1",
            "--state-db",
            str(ws["state"]),
            "--format",
            "json",
        ]
    )
    captured = capsys.readouterr()

    assert rc == 1
    assert captured.err == ""
    payload = json.loads(captured.out)
    by_aid = {c["artifact_id"]: c for c in payload["conversions"]}
    assert by_aid["FIN/m_det"]["status"] == "CONVERTED"
    assert by_aid["HR/m_hyb"]["status"] == "FAILED"
    assert (ws["dbt"] / "models" / "marts" / "fin" / "dim_det.sql").is_file()

    sec_diags = [d for d in payload["diagnostics"] if d["code"] == "INF-SEC-001"]
    assert len(sec_diags) == 1
    assert sec_diags[0]["artifact"] == "HR/m_hyb"

    with StateLedger(ws["state"]) as ledger:
        convs = {c["artifact_id"]: c for c in ledger.list_conversions(run_id=payload["run_id"])}
        assert convs["FIN/m_det"]["status"] == "CONVERTED"
        assert convs["HR/m_hyb"]["status"] == "FAILED"

    events = RunLogger(Path(payload["run_log"])).read_events()
    failed_ev = next(e for e in events if e["event"] == "mapping.failed")
    assert failed_ev["artifact_id"] == "HR/m_hyb"
    assert failed_ev["exception_type"] == "EgressBlockedError"
    assert "INF-SEC-001" in failed_ev["error_codes"]


def test_convert_isolates_exceptions_under_parallel_hybrid_concurrency(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    m1 = _make_mapping("m_h1", folder="FIN", target_name="FCT_H1", stateful=True)
    m2 = _make_mapping("m_h2", folder="FIN", target_name="FCT_H2", stateful=True)
    ws = _setup_approved_workspace(tmp_path, [m1, m2], [])

    class _PartialBoomHybrid(HybridLlmEngine):
        def convert(self, mapping_ir: Any, proposal: Any, target_dialect: Any, config: Any) -> Any:
            if mapping_ir.mapping_name == "m_h1":
                raise EgressBlockedError(
                    ConversionDiagnostic.from_code(
                        "INF-SEC-001",
                        source_artifact="llm-gateway",
                        message="Blocked host for m_h1",
                    )
                )
            reply = json.dumps(
                {
                    "files": [
                        {
                            "relative_path": "models/marts/fin/fct_h2.sql",
                            "file_kind": "sql_model",
                            "content": (
                                "{{ config(materialized='table') }}\n"
                                "select acct_id, 1 as o_delta from {{ ref('stg_src') }}\n"
                            ),
                        }
                    ],
                    "diagnostics": [],
                }
            )
            sub = HybridLlmEngine(
                llm_config=self._llm_override,
                llm_caller=lambda _m, _model: LlmResponse(content=reply),
            )
            return sub.convert(mapping_ir, proposal, target_dialect, config)

    monkeypatch.setattr(infa_cli, "HybridLlmEngine", _PartialBoomHybrid)
    monkeypatch.setattr(infa_cli, "find_dbt_executable", lambda _e=None: None)

    rc = main(
        [
            "convert",
            "--proposal",
            str(ws["prop"]),
            "--ir-dir",
            str(ws["ir"]),
            "--target-dialect",
            "postgres",
            "--dbt-dir",
            str(ws["dbt"]),
            "--mode",
            "hybrid",
            "--concurrency",
            "2",
            "--llm-base-url",
            "http://127.0.0.1:4000/v1",
            "--state-db",
            str(ws["state"]),
            "--format",
            "json",
        ]
    )
    captured = capsys.readouterr()
    assert rc == 1
    assert captured.err == ""
    payload = json.loads(captured.out)
    by_aid = {c["artifact_id"]: c for c in payload["conversions"]}
    assert by_aid["FIN/m_h1"]["status"] == "FAILED"
    assert by_aid["FIN/m_h2"]["status"] == "CONVERTED"
    assert (ws["dbt"] / "models" / "marts" / "fin" / "fct_h2.sql").is_file()


def test_convert_isolates_hybrid_post_emit_repair_exception(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    m1 = _make_mapping("m_h1", folder="FIN", target_name="FCT_H1", stateful=True)
    ws = _setup_approved_workspace(tmp_path, [m1], [])

    class _RepairCrashHybrid(HybridLlmEngine):
        def convert(self, mapping_ir: Any, proposal: Any, target_dialect: Any, config: Any) -> Any:
            reply = json.dumps(
                {
                    "files": [
                        {
                            "relative_path": "models/marts/fin/fct_h1.sql",
                            "file_kind": "sql_model",
                            "content": (
                                "{{ config(materialized='table') }}\n"
                                "select acct_id, 1 as o_delta from {{ ref('missing_ref') }}\n"
                            ),
                        }
                    ],
                    "diagnostics": [],
                }
            )
            sub = HybridLlmEngine(
                llm_config=self._llm_override,
                llm_caller=lambda _m, _model: LlmResponse(content=reply),
            )
            return sub.convert(mapping_ir, proposal, target_dialect, config)

        def fix_files(self, *args: Any, **kwargs: Any) -> ConversionResult:
            raise RuntimeError("repair crash")

    def _failing_compile(root: Path, **_kwargs: Any) -> DbtValidationResult:
        return DbtValidationResult(
            dbt_available=True,
            diagnostics=[
                ConversionDiagnostic.from_code(
                    "INF-VAL-003",
                    source_artifact=str(root),
                    message="models/marts/fin/fct_h1.sql missing_ref",
                )
            ],
        )

    monkeypatch.setattr(infa_cli, "HybridLlmEngine", _RepairCrashHybrid)
    monkeypatch.setattr(infa_cli, "find_dbt_executable", lambda _e=None: "/usr/bin/dbt")
    monkeypatch.setattr(infa_cli, "run_dbt_compile", _failing_compile)

    rc = main(
        [
            "convert",
            "--proposal",
            str(ws["prop"]),
            "--ir-dir",
            str(ws["ir"]),
            "--target-dialect",
            "postgres",
            "--dbt-dir",
            str(ws["dbt"]),
            "--mode",
            "hybrid",
            "--max-fix-attempts",
            "1",
            "--llm-base-url",
            "http://127.0.0.1:4000/v1",
            "--state-db",
            str(ws["state"]),
            "--format",
            "json",
        ]
    )
    captured = capsys.readouterr()
    assert rc == 1
    assert captured.err == ""
    payload = json.loads(captured.out)
    assert payload["conversions"][0]["status"] == "FAILED"
    assert any(d["code"] == "INF-INT-001" for d in payload["diagnostics"])
    events = RunLogger(Path(payload["run_log"])).read_events()
    assert any(e["event"] == "mapping.repair_failed" for e in events)


def test_atomic_write_text_wired_in_approval_hierarchy_planner_and_manifest(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorded_paths: list[Path] = []
    real_atomic = io_safety.atomic_write_text

    def _spy_atomic(path: Path, content: str, *, encoding: str = "utf-8") -> None:
        recorded_paths.append(Path(path).resolve())
        real_atomic(path, content, encoding=encoding)

    monkeypatch.setattr(approval_mod, "atomic_write_text", _spy_atomic)
    monkeypatch.setattr(splitter_mod, "atomic_write_text", _spy_atomic)

    m = _make_mapping("m_atom", folder="FIN", target_name="DIM_ATOM")
    wf = _make_workflow("wf_atom", "m_atom", folder="FIN")
    mp = MappletIR(source_file="m_atom.xml", folder_name="FIN", mapplet_name="mplt_a")
    ir_dir = tmp_path / "ir"
    write_ir_directory(ir_dir, [m], [wf], [mp], run_id="run_atom")

    assert (ir_dir / "manifest.json").resolve() in recorded_paths
    assert (
        ir_dir / "mappings" / f"{stable_stem('FIN', 'm_atom')}.json"
    ).resolve() in recorded_paths
    assert (
        ir_dir / "workflows" / f"{stable_stem('FIN', 'wf_atom')}.json"
    ).resolve() in recorded_paths
    assert (
        ir_dir / "mapplets" / f"{stable_stem('FIN', 'mplt_a')}.json"
    ).resolve() in recorded_paths

    prop = plan_corpus_hierarchies([m], [wf], ir_dir=ir_dir)[0]
    prop_file = write_proposal_yaml(prop, tmp_path / "proposals")
    assert prop_file.resolve() in recorded_paths

    sealed, _ = seal_proposal(prop, approved_by="alice")
    write_approved_proposal(sealed, prop_file)
    assert recorded_paths.count(prop_file.resolve()) == 2

    prev_prop_text = prop_file.read_text(encoding="utf-8")
    prev_manifest_text = (ir_dir / "manifest.json").read_text(encoding="utf-8")

    def _fail_replace(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        raise OSError("simulated replace crash")

    monkeypatch.setattr(io_safety.os, "replace", _fail_replace)
    with pytest.raises(OSError, match="simulated replace crash"):
        write_proposal_guarded(prop, prop_file, force=True)
    assert prop_file.read_text(encoding="utf-8") == prev_prop_text
    assert [p.name for p in prop_file.parent.iterdir()] == [prop_file.name]

    with pytest.raises(OSError, match="simulated replace crash"):
        write_ir_directory(ir_dir, [m], [wf], [mp], run_id="run_broken")
    assert (ir_dir / "manifest.json").read_text(encoding="utf-8") == prev_manifest_text
    assert not list(ir_dir.rglob("*.tmp"))


def test_workspace_lock_blocks_concurrent_convert_validate_and_signoff(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("INF2DBT_LOCK_TIMEOUT", "0.05")
    m = _make_mapping("m_lock", folder="FIN", target_name="DIM_LOCK")
    wf = _make_workflow("wf_lock", "m_lock", folder="FIN")
    ws = _setup_approved_workspace(tmp_path, [m], [wf])

    with workspace_lock(dbt_workspace_lock_path(ws["dbt"]), timeout_s=1.0):
        rc_conv_locked = main(
            [
                "convert",
                "--proposal",
                str(ws["prop"]),
                "--ir-dir",
                str(ws["ir"]),
                "--target-dialect",
                "duckdb",
                "--dbt-dir",
                str(ws["dbt"]),
                "--state-db",
                str(ws["state"]),
                "--format",
                "json",
            ]
        )
        cap_conv = capsys.readouterr()
        assert rc_conv_locked == 1
        assert "workspace lock" in cap_conv.err.lower()
        assert not (ws["dbt"] / "dbt_project.yml").exists()

    assert (
        main(
            [
                "convert",
                "--proposal",
                str(ws["prop"]),
                "--ir-dir",
                str(ws["ir"]),
                "--target-dialect",
                "duckdb",
                "--dbt-dir",
                str(ws["dbt"]),
                "--state-db",
                str(ws["state"]),
                "--format",
                "json",
            ]
        )
        == 0
    )
    capsys.readouterr()

    with workspace_lock(dbt_workspace_lock_path(ws["dbt"]), timeout_s=1.0):
        rc_val_locked = main(
            [
                "validate",
                "--dbt-dir",
                str(ws["dbt"]),
                "--ir-dir",
                str(ws["ir"]),
                "--target-dialect",
                "duckdb",
                "--state-db",
                str(ws["state"]),
                "--format",
                "json",
            ]
        )
        cap_val = capsys.readouterr()
        assert rc_val_locked == 1
        assert "workspace lock" in cap_val.err.lower()

    with workspace_lock(state_db_lock_path(ws["state"]), timeout_s=1.0):
        rc_so_locked = main(
            [
                "signoff",
                "--model",
                "dim_lock",
                "--state-db",
                str(ws["state"]),
                "--format",
                "json",
            ]
        )
        cap_so = capsys.readouterr()
        assert rc_so_locked == 1
        assert "workspace lock" in cap_so.err.lower()


def test_explicit_run_log_flag_writes_structured_jsonl_across_commands(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    xml_path = _make_xml_file(
        tmp_path / "wf_log.xml",
        folder="FIN",
        mapping_name="m_log",
        workflow_name="wf_log",
        source_name="SRC_LOG",
        target_name="DIM_LOG",
    )
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "prop"
    dbt_dir = tmp_path / "dbt"
    state_db = tmp_path / "state.db"

    ingest_log = tmp_path / "logs" / "ingest.jsonl"
    convert_log = tmp_path / "logs" / "convert.jsonl"
    validate_log = tmp_path / "logs" / "validate.jsonl"
    signoff_log = tmp_path / "logs" / "signoff.jsonl"

    assert (
        main(
            [
                "ingest",
                "--input",
                str(xml_path),
                "--out-ir",
                str(ir_dir),
                "--state-db",
                str(state_db),
                "--run-log",
                str(ingest_log),
                "--format",
                "json",
            ]
        )
        == 0
    )
    ingest_out = json.loads(capsys.readouterr().out)
    assert Path(ingest_out["run_log"]) == ingest_log.resolve()
    ingest_events = RunLogger(ingest_log).read_events()
    assert [e["event"] for e in ingest_events] == ["run.start", "run.finish"]
    assert ingest_events[0]["run_id"] == ingest_out["run_id"]

    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--out-proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    for pf in sorted(prop_dir.glob("*.yml")):
        approve_proposal_file(pf)
    capsys.readouterr()

    assert (
        main(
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
                "--state-db",
                str(state_db),
                "--run-log",
                str(convert_log),
                "--format",
                "json",
            ]
        )
        == 0
    )
    conv_out = json.loads(capsys.readouterr().out)
    assert Path(conv_out["run_log"]) == convert_log.resolve()
    conv_events = RunLogger(convert_log).read_events()
    assert conv_events[0]["event"] == "run.start"
    assert any(e["event"] == "mapping.converted" for e in conv_events)
    assert conv_events[-1]["event"] == "run.finish"
    assert conv_events[-1]["run_id"] == conv_out["run_id"]

    assert (
        main(
            [
                "validate",
                "--dbt-dir",
                str(dbt_dir),
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--state-db",
                str(state_db),
                "--run-log",
                str(validate_log),
                "--format",
                "json",
            ]
        )
        == 0
    )
    val_out = json.loads(capsys.readouterr().out)
    assert Path(val_out["run_log"]) == validate_log.resolve()
    val_events = RunLogger(validate_log).read_events()
    assert [e["event"] for e in val_events] == ["run.start", "run.finish"]
    assert val_events[-1]["status"] == "COMPLETED"

    rc_so = main(
        [
            "signoff",
            "--model",
            "dim_log",
            "--state-db",
            str(state_db),
            "--run-log",
            str(signoff_log),
            "--format",
            "json",
        ]
    )
    assert rc_so == 1
    capsys.readouterr()
    so_events = RunLogger(signoff_log).read_events()
    assert [e["event"] for e in so_events] == ["run.start", "run.finish"]
    assert so_events[-1]["status"] == "REFUSED"


def test_manifest_driven_ir_loading_ignores_stale_json_and_fails_when_missing(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    xml_a = _make_xml_file(
        tmp_path / "xml_a.xml",
        folder="FIN",
        mapping_name="m_alpha",
        workflow_name="wf_alpha",
        source_name="SRC_ALPHA",
        target_name="DIM_ALPHA",
        mapplet_name="mplt_alpha",
    )
    xml_b = _make_xml_file(
        tmp_path / "xml_b.xml",
        folder="HR",
        mapping_name="m_beta",
        workflow_name="wf_beta",
        source_name="SRC_BETA",
        target_name="DIM_BETA",
        mapplet_name="mplt_beta",
    )
    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"

    assert (
        main(
            [
                "ingest",
                "--input",
                str(xml_a),
                str(xml_b),
                "--out-ir",
                str(ir_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        == 0
    )
    capsys.readouterr()
    beta_map_file = ir_dir / "mappings" / f"{stable_stem('HR', 'm_beta')}.json"
    beta_wf_file = ir_dir / "workflows" / f"{stable_stem('HR', 'wf_beta')}.json"
    beta_mp_file = ir_dir / "mapplets" / f"{stable_stem('HR', 'mplt_beta')}.json"
    assert beta_map_file.is_file()
    assert beta_wf_file.is_file()
    assert beta_mp_file.is_file()

    assert (
        main(
            [
                "ingest",
                "--input",
                str(xml_a),
                "--out-ir",
                str(ir_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        == 0
    )
    capsys.readouterr()

    manifest = load_ir_manifest(ir_dir)
    assert isinstance(manifest, CorpusManifest)
    assert manifest.files_parsed == 1
    assert manifest.files_rejected == 0
    assert len(manifest.mappings) == 1
    assert len(manifest.workflows) == 1
    assert len(manifest.mapplets) == 1

    assert beta_map_file.is_file()
    mappings, workflows = load_ir_directory(ir_dir)
    mapplets = load_ir_mapplets(ir_dir)
    assert [m.mapping_name for m in mappings] == ["m_alpha"]
    assert [w.workflow_name for w in workflows] == ["wf_alpha"]
    assert [mp.mapplet_name for mp in mapplets] == ["mplt_alpha"]

    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt"
    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--out-proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        == 0
    )
    prop_out = json.loads(capsys.readouterr().out)
    assert prop_out["workflow"] == "wf_alpha"
    for pf in sorted(prop_dir.glob("*.yml")):
        approve_proposal_file(pf)

    assert (
        main(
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
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        == 0
    )
    conv_out = json.loads(capsys.readouterr().out)
    assert [c["artifact_id"] for c in conv_out["conversions"]] == ["FIN/m_alpha"]

    (ir_dir / "manifest.json").unlink()
    with pytest.raises(FileNotFoundError, match="manifest.json"):
        load_ir_directory(ir_dir)
    with pytest.raises(FileNotFoundError, match="manifest.json"):
        load_ir_mapplets(ir_dir)

    rc_prop_missing = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(tmp_path / "prop_missing"),
            "--state-db",
            str(state_db),
        ]
    )
    assert rc_prop_missing == 1
    assert "manifest.json" in capsys.readouterr().err

    rc_conv_missing = main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--dbt-dir",
            str(tmp_path / "dbt_missing"),
            "--state-db",
            str(state_db),
        ]
    )
    assert rc_conv_missing == 1
    assert "manifest.json" in capsys.readouterr().err

    escape_manifest = CorpusManifest(mappings=["../escape.json"])
    atomic_write_text(ir_dir / "manifest.json", escape_manifest.model_dump_json())
    with pytest.raises(ValueError, match="must stay inside"):
        load_ir_directory(ir_dir)


def test_convert_and_validate_report_orphaned_generator_files_and_preserve_human_edits(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    m_a = _make_mapping("m_a", folder="FIN", target_name="DIM_A", source_name="SRC_A")
    m_b = _make_mapping("m_b", folder="HR", target_name="DIM_B", source_name="SRC_B")
    wf_a = _make_workflow("wf_a", "m_a", folder="FIN")
    wf_b = _make_workflow("wf_b", "m_b", folder="HR")

    ws_both = _setup_approved_workspace(tmp_path, [m_a, m_b], [wf_a, wf_b], subdir="both")
    ws_a_only = _setup_approved_workspace(tmp_path, [m_a], [wf_a], subdir="a_only")
    shared_dbt = tmp_path / "shared_dbt"
    state_db = tmp_path / "state.db"

    rc1 = main(
        [
            "convert",
            "--proposal",
            str(ws_both["prop"]),
            "--ir-dir",
            str(ws_both["ir"]),
            "--target-dialect",
            "duckdb",
            "--dbt-dir",
            str(shared_dbt),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out1 = json.loads(capsys.readouterr().out)
    assert rc1 == 0
    assert out1["orphaned_files_count"] == 0
    assert "orphaned_files" not in out1

    manual_sql = shared_dbt / "models" / "marts" / "fin" / "custom_manual.sql"
    manual_sql.write_text("select 1 as id\n", encoding="utf-8")
    edited_hr_stg = shared_dbt / "models" / "staging" / "hr" / "stg_hr__src_b.sql"
    edited_hr_stg.write_text(
        edited_hr_stg.read_text(encoding="utf-8") + "\n-- human edit\n",
        encoding="utf-8",
    )

    rc2 = main(
        [
            "convert",
            "--proposal",
            str(ws_a_only["prop"]),
            "--ir-dir",
            str(ws_a_only["ir"]),
            "--target-dialect",
            "duckdb",
            "--dbt-dir",
            str(shared_dbt),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out2 = json.loads(capsys.readouterr().out)
    assert rc2 == 0
    assert out2["orphaned_files_count"] >= 2
    orphans = set(out2["orphaned_files"])
    assert "models/marts/hr/dim_b.sql" in orphans
    assert "airflow/dags/dag_wf_b.py" in orphans
    assert "models/marts/fin/custom_manual.sql" not in orphans
    assert "models/staging/hr/stg_hr__src_b.sql" not in orphans
    assert any(
        d["code"] == "INF-GEN-008" and d["severity"] == "WARNING"
        for d in out2.get("diagnostics", [])
    )
    conv_events = RunLogger(Path(out2["run_log"])).read_events()
    assert any(e["event"] == "orphans.detected" for e in conv_events)

    rc_val = main(
        [
            "validate",
            "--dbt-dir",
            str(shared_dbt),
            "--ir-dir",
            str(ws_a_only["ir"]),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    val_out = json.loads(capsys.readouterr().out)
    assert rc_val == 1
    stale = [d for d in val_out["diagnostics"] if d["code"] == "INF-VAL-007"]
    assert len(stale) == 1 and "stg_hr__src_b.sql" in json.dumps(stale[0])
    assert val_out["orphaned_files_count"] >= 2
    val_orphans = set(val_out["orphaned_files"])
    assert "models/marts/hr/dim_b.sql" in val_orphans
    assert "airflow/dags/dag_wf_b.py" in val_orphans
    assert "models/marts/fin/custom_manual.sql" not in val_orphans
    assert "models/staging/hr/stg_hr__src_b.sql" not in val_orphans
    val_events = RunLogger(Path(val_out["run_log"])).read_events()
    assert any(e["event"] == "orphans.detected" for e in val_events)

    edited_hr_stg.write_text(
        "".join(
            ln
            for ln in edited_hr_stg.read_text(encoding="utf-8").splitlines(keepends=True)
            if "inf2dbt-hash:" not in ln
        ),
        encoding="utf-8",
    )

    (shared_dbt / ".inf2dbt" / "emitted_files.json").unlink()
    stale_prefix_file = shared_dbt / "models" / "marts" / "fin" / "dim_legacy_stale.sql"
    atomic_write_text(
        stale_prefix_file,
        attach_provenance_header(
            Path("models/marts/fin/dim_legacy_stale.sql"),
            "select 1 as id\n",
            folder="FIN",
            workflow="wf_deleted",
            mapping="m_deleted",
        ),
    )
    rc_val2 = main(
        [
            "validate",
            "--dbt-dir",
            str(shared_dbt),
            "--ir-dir",
            str(ws_a_only["ir"]),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    val_out2 = json.loads(capsys.readouterr().out)
    assert rc_val2 == 0
    assert "models/marts/fin/dim_legacy_stale.sql" in set(val_out2["orphaned_files"])
    assert "models/marts/fin/dim_a.sql" not in set(val_out2["orphaned_files"])


def test_ingest_isolates_bad_xml_persists_good_corpus_and_exits_nonzero(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    good_xml = _make_xml_file(
        tmp_path / "good.xml",
        folder="FIN",
        mapping_name="m_good",
        workflow_name="wf_good",
        source_name="SRC_GOOD",
        target_name="DIM_GOOD",
    )
    corrupt_xml = tmp_path / "corrupt.xml"
    corrupt_xml.write_text("<POWERMART><UNCLOSED></POWERMART>", encoding="utf-8")
    wrong_root_xml = tmp_path / "not_powermart.xml"
    wrong_root_xml.write_text("<SOMETHING_ELSE><ITEM/></SOMETHING_ELSE>", encoding="utf-8")

    split_res = split_xml_files([good_xml, corrupt_xml, wrong_root_xml])
    assert split_res.files_parsed == 1
    assert split_res.files_rejected == 2
    assert len(split_res.bundles) == 1
    assert all(d.code == "INF-ING-005" for d in split_res.diagnostics)

    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"
    run_log = tmp_path / "ingest.jsonl"
    rc = main(
        [
            "ingest",
            "--input",
            str(good_xml),
            str(corrupt_xml),
            str(wrong_root_xml),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--run-log",
            str(run_log),
            "--format",
            "json",
        ]
    )
    captured = capsys.readouterr()

    assert rc == 1
    assert captured.err == ""
    payload = json.loads(captured.out)
    assert payload["status"] == "FAIL"
    assert payload["files_parsed"] == 1
    assert payload["files_rejected"] == 2
    assert payload["mappings_count"] == 1
    assert payload["workflows_count"] == 1
    assert payload["errors"] == 2
    assert len([d for d in payload["diagnostics"] if d["code"] == "INF-ING-005"]) == 2

    manifest = load_ir_manifest(ir_dir)
    assert manifest.files_parsed == 1
    assert manifest.files_rejected == 2
    mappings, workflows = load_ir_directory(ir_dir)
    assert [m.mapping_name for m in mappings] == ["m_good"]
    assert [w.workflow_name for w in workflows] == ["wf_good"]

    with StateLedger(state_db) as ledger:
        run_row = ledger.get_run(payload["run_id"])
        assert run_row is not None and run_row["status"] == "FAILED"
        errs = ledger.list_diagnostics(run_id=payload["run_id"], severity="ERROR")
        assert len(errs) == 2
        assert {e["code"] for e in errs} == {"INF-ING-005"}

    events = RunLogger(run_log).read_events()
    assert len([e for e in events if e["event"] == "ingest.file_rejected"]) == 2
    assert events[-1]["event"] == "run.finish"
    assert events[-1]["status"] == "FAILED"


def test_ingest_all_bad_xml_exits_nonzero_with_empty_manifest(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    corrupt_xml = tmp_path / "broken.xml"
    corrupt_xml.write_bytes(b"<POWERMART><BROKEN")
    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"

    rc = main(
        [
            "ingest",
            "--input",
            str(corrupt_xml),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    captured = capsys.readouterr()
    assert rc == 1
    assert captured.err == ""
    payload = json.loads(captured.out)
    assert payload["status"] == "FAIL"
    assert payload["files_parsed"] == 0
    assert payload["files_rejected"] == 1
    assert payload["errors"] == 1
    manifest = load_ir_manifest(ir_dir)
    assert manifest.mappings == []
    assert manifest.workflows == []
    assert manifest.files_rejected == 1


def test_ingest_exits_nonzero_when_error_diagnostic_emitted_without_file_rejection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    good_xml = _make_xml_file(
        tmp_path / "good.xml",
        folder="FIN",
        mapping_name="m_good",
        workflow_name="wf_good",
        source_name="SRC_GOOD",
        target_name="DIM_GOOD",
    )
    real_normalize = infa_cli.normalize_bundles

    def _normalize_with_error(*args: Any, **kwargs: Any) -> Any:
        corpus = real_normalize(*args, **kwargs)
        corpus.diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-ING-003",
                source_artifact="FIN/m_good",
                severity=ErrorSeverity.ERROR,
                message="Simulated ERROR diagnostic during normalization",
            )
        )
        return corpus

    monkeypatch.setattr(infa_cli, "normalize_bundles", _normalize_with_error)

    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"
    rc = main(
        [
            "ingest",
            "--input",
            str(good_xml),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    payload = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert payload["status"] == "FAIL"
    assert payload["files_parsed"] == 1
    assert payload["files_rejected"] == 0
    assert payload["errors"] == 1
    with StateLedger(state_db) as ledger:
        run_row = ledger.get_run(payload["run_id"])
        assert run_row is not None and run_row["status"] == "FAILED"
