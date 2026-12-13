from __future__ import annotations

import ast
import json
import re
from datetime import UTC, datetime
from pathlib import Path

import pytest
from signing_helpers import approve_proposal_file, cli_approve

import inf2dbt.ingest.splitter as splitter_mod
from inf2dbt.cli import _find_validate_orphans, main
from inf2dbt.convert.cosmos_emitter import (
    dag_subpath_from_relpath,
    emit_cosmos_dag,
    resolve_cosmos_dag_id,
    resolve_cosmos_dag_path,
)
from inf2dbt.convert.dbt_emitter import attach_provenance_header, write_emitted_files
from inf2dbt.convert.deterministic import emit_project_scaffolding
from inf2dbt.core.approval import (
    index_workflows_by_key,
    write_approved_proposal,
)
from inf2dbt.core.naming import NameCollisionError, stable_stem
from inf2dbt.ingest.exec_log_loader import ExecutionLogIndex
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.param_parser import ParameterStore
from inf2dbt.ingest.splitter import (
    load_ir_directory,
    load_ir_manifest,
    load_ir_mapplets,
    mapping_ir_stem,
    mapplet_ir_stem,
    split_powermart_xml,
    workflow_ir_stem,
    write_ir_directory,
)
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.config import (
    OverridesConfig,
    ProjectConfig,
)
from inf2dbt.models.diagnostics import EmittedFile
from inf2dbt.models.ir import (
    ConnectorIR,
    MappingIR,
    MappletIR,
    NodeIR,
    PortIR,
    WorkflowIR,
    WorkflowLinkIR,
    WorkflowTaskIR,
)
from inf2dbt.models.proposal import HierarchyProposal, OffloadTaskSpec, ProposedModel, SelectorSpec
from inf2dbt.propose.hierarchy_planner import (
    load_proposals,
    plan_corpus_hierarchies,
    plan_workflow_hierarchy,
    write_proposal_yaml,
)
from inf2dbt.reconcile.query_builder import ReconcileSuiteConfig, TableReconcileSpec
from inf2dbt.reconcile.runner import generate_audit_helper_ext_files


def _make_mapping(
    *,
    folder: str,
    name: str,
    target_name: str,
    source_name: str = "SRC_ORDERS",
    dbdname: str | None = None,
    source_sha256: str = "a" * 64,
    session_name: str | None = None,
) -> MappingIR:
    dbd = dbdname or f"{folder}_DB"
    return MappingIR(
        source_file=f"{folder}_{name}.xml",
        source_sha256=source_sha256,
        folder_name=folder,
        mapping_name=name,
        session_name=session_name,
        nodes=[
            NodeIR(
                instance_name=source_name,
                transformation_name=source_name,
                node_type="Source Definition",
                attributes={"database_type": "Oracle", "dbdname": dbd},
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
                instance_name=target_name,
                transformation_name=target_name,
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
                to_instance=target_name,
                to_field="ID",
            ),
        ],
    )


def _make_workflow(
    *,
    folder: str,
    workflow_name: str,
    mapping_name: str,
    session_name: str | None = None,
    source_sha256: str = "b" * 64,
) -> WorkflowIR:
    sess = session_name or f"s_{mapping_name}"
    return WorkflowIR(
        source_file=f"{folder}_{workflow_name}.xml",
        source_sha256=source_sha256,
        folder_name=folder,
        workflow_name=workflow_name,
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


def _extract_dag_id(dag_source: str) -> str:
    match = re.search(r"""^DAG_ID = ('[^'\\]+'|"[^"\\]+")$""", dag_source, re.MULTILINE)
    assert match is not None, f"dag_id not found in:\n{dag_source}"
    return str(ast.literal_eval(match.group(1)))


def test_ir_file_stems_disambiguate_space_vs_underscore_and_cross_folder(tmp_path: Path) -> None:
    m_space = _make_mapping(folder="F1", name="A B", target_name="DIM_1", source_name="SRC_1")
    m_under = _make_mapping(folder="F1", name="A_B", target_name="DIM_2", source_name="SRC_2")
    m_folder_space = _make_mapping(
        folder="A B", name="m_load", target_name="DIM_3", source_name="SRC_3"
    )
    m_folder_under = _make_mapping(
        folder="A_B", name="m_load", target_name="DIM_4", source_name="SRC_4"
    )
    m_sess_space = _make_mapping(
        folder="F1",
        name="m_split",
        session_name="s A B",
        target_name="DIM_5",
        source_name="SRC_5",
    )
    m_sess_under = _make_mapping(
        folder="F1",
        name="m_split",
        session_name="s A_B",
        target_name="DIM_6",
        source_name="SRC_6",
    )

    wf_space = _make_workflow(folder="F1", workflow_name="wf A B", mapping_name="A B")
    wf_under = _make_workflow(folder="F1", workflow_name="wf A_B", mapping_name="A_B")
    wf_folder_space = _make_workflow(folder="A B", workflow_name="wf_daily", mapping_name="m_load")
    wf_folder_under = _make_workflow(folder="A_B", workflow_name="wf_daily", mapping_name="m_load")

    mp_space = MappletIR(source_file="x.xml", folder_name="F1", mapplet_name="mplt A B")
    mp_under = MappletIR(source_file="x.xml", folder_name="F1", mapplet_name="mplt A_B")
    mp_folder_space = MappletIR(source_file="x.xml", folder_name="A B", mapplet_name="mplt_shared")
    mp_folder_under = MappletIR(source_file="x.xml", folder_name="A_B", mapplet_name="mplt_shared")

    mappings = [m_space, m_under, m_folder_space, m_folder_under, m_sess_space, m_sess_under]
    workflows = [wf_space, wf_under, wf_folder_space, wf_folder_under]
    mapplets = [mp_space, mp_under, mp_folder_space, mp_folder_under]

    assert mapping_ir_stem(m_space) == stable_stem("F1", "A B")
    assert mapping_ir_stem(m_under) == stable_stem("F1", "A_B")
    assert mapping_ir_stem(m_space) != mapping_ir_stem(m_under)
    assert mapping_ir_stem(m_folder_space) != mapping_ir_stem(m_folder_under)
    assert mapping_ir_stem(m_sess_space) != mapping_ir_stem(m_sess_under)
    assert workflow_ir_stem(wf_space) != workflow_ir_stem(wf_under)
    assert workflow_ir_stem(wf_folder_space) != workflow_ir_stem(wf_folder_under)
    assert mapplet_ir_stem(mp_space) != mapplet_ir_stem(mp_under)
    assert mapplet_ir_stem(mp_folder_space) != mapplet_ir_stem(mp_folder_under)

    ir_dir = tmp_path / "ir"
    written = write_ir_directory(ir_dir, mappings, workflows, mapplets)

    assert len(list((ir_dir / "mappings").glob("*.json"))) == len(mappings)
    assert len(list((ir_dir / "workflows").glob("*.json"))) == len(workflows)
    assert len(list((ir_dir / "mapplets").glob("*.json"))) == len(mapplets)
    assert written[m_space.artifact_id] != written[m_under.artifact_id]
    assert written[wf_space.artifact_id] != written[wf_under.artifact_id]

    manifest = load_ir_manifest(ir_dir)
    assert len(manifest.mappings) == len(mappings)
    assert len(manifest.workflows) == len(workflows)
    assert len(manifest.mapplets) == len(mapplets)

    loaded_m, loaded_w = load_ir_directory(ir_dir)
    loaded_mp = load_ir_mapplets(ir_dir)
    assert {(m.folder_name, m.mapping_name, m.session_name) for m in loaded_m} == {
        (m.folder_name, m.mapping_name, m.session_name) for m in mappings
    }
    assert {(w.folder_name, w.workflow_name) for w in loaded_w} == {
        (w.folder_name, w.workflow_name) for w in workflows
    }
    assert {(mp.folder_name, mp.mapplet_name) for mp in loaded_mp} == {
        (mp.folder_name, mp.mapplet_name) for mp in mapplets
    }


def test_write_ir_directory_fails_closed_with_name_collision_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    m1 = _make_mapping(folder="F1", name="A B", target_name="DIM_1")
    m2 = _make_mapping(folder="F1", name="A_B", target_name="DIM_2")

    ir_dup = tmp_path / "ir_dup"
    with pytest.raises(NameCollisionError, match="ir_file collision"):
        write_ir_directory(ir_dup, [m1, m1.model_copy(update={"source_file": "other.xml"})], [])
    assert not ir_dup.exists()

    wf1 = _make_workflow(folder="F1", workflow_name="wf_daily", mapping_name="A B")
    ir_dup_wf = tmp_path / "ir_dup_wf"
    with pytest.raises(NameCollisionError, match="ir_file collision"):
        write_ir_directory(ir_dup_wf, [], [wf1, wf1.model_copy(update={"source_file": "b.xml"})])
    assert not ir_dup_wf.exists()

    monkeypatch.setattr(splitter_mod, "mapping_ir_stem", lambda _m: "forced_same_stem")
    ir_forced = tmp_path / "ir_forced"
    with pytest.raises(NameCollisionError, match="ir_file collision"):
        write_ir_directory(ir_forced, [m1, m2], [])
    assert not ir_forced.exists()


def test_normalizer_disambiguates_same_named_embedded_sessions_across_workflows(
    tmp_path: Path,
) -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="F1" SHARED="NOTSHARED">
      <SOURCE NAME="S1" DATABASETYPE="Oracle">
        <SOURCEFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="T1" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_shared">
        <INSTANCE NAME="S1" TRANSFORMATION_NAME="S1"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="T1" TRANSFORMATION_NAME="T1"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
      </MAPPING>
      <WORKFLOW NAME="wf_ins">
        <SESSION NAME="s_load" MAPPINGNAME="m_shared" REUSABLE="NO">
          <ATTRIBUTE NAME="Treat source rows as" VALUE="Insert"/>
        </SESSION>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_load" TASKNAME="s_load" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_load"/>
      </WORKFLOW>
      <WORKFLOW NAME="wf_upd">
        <SESSION NAME="s_load" MAPPINGNAME="m_shared" REUSABLE="NO">
          <ATTRIBUTE NAME="Treat source rows as" VALUE="Data Driven"/>
        </SESSION>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_load" TASKNAME="s_load" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_load"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    xml_path = tmp_path / "dup_sess.xml"
    xml_path.write_text(xml, encoding="utf-8")
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(xml_path))])

    assert len(corpus.mappings) == 2
    assert {m.session_name for m in corpus.mappings} == {"wf_ins.s_load", "wf_upd.s_load"}
    ir_dir = tmp_path / "ir"
    write_ir_directory(ir_dir, corpus.mappings, corpus.workflows)
    loaded_m, _ = load_ir_directory(ir_dir)
    assert len(loaded_m) == 2


def test_cross_folder_same_named_workflows_end_to_end_ingest_propose_convert_validate(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    xml_text = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="FolderA" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_A" DATABASETYPE="Oracle" DBDNAME="DB_A">
        <SOURCEFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="DIM_A" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0" KEYTYPE="PRIMARY KEY"/>
      </TARGET>
      <MAPPING NAME="m_daily">
        <MAPPINGVARIABLE NAME="$$TAG" DATATYPE="string" ISPARAM="YES"/>
        <INSTANCE NAME="SRC_A" TRANSFORMATION_NAME="SRC_A"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_A" TRANSFORMATION_NAME="SQ_A"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_A"/>
        </INSTANCE>
        <INSTANCE NAME="DIM_A" TRANSFORMATION_NAME="DIM_A"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <TRANSFORMATION NAME="SQ_A" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ID" DATATYPE="integer" PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <CONNECTOR FROMINSTANCE="SRC_A" FROMFIELD="ID" TOINSTANCE="SQ_A" TOFIELD="ID"/>
        <CONNECTOR FROMINSTANCE="SQ_A" FROMFIELD="ID" TOINSTANCE="DIM_A" TOFIELD="ID"/>
      </MAPPING>
      <WORKFLOW NAME="wf_daily">
        <SESSION NAME="s_daily" MAPPINGNAME="m_daily" REUSABLE="NO">
          <ATTRIBUTE NAME="Treat source rows as" VALUE="Insert"/>
        </SESSION>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_daily" TASKNAME="s_daily" TASKTYPE="Session"
                      FAIL_PARENT_IF_INSTANCE_FAILS="YES"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_daily"/>
      </WORKFLOW>
    </FOLDER>
    <FOLDER NAME="FolderB" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_B" DATABASETYPE="Oracle" DBDNAME="DB_B">
        <SOURCEFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="DIM_B" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0" KEYTYPE="PRIMARY KEY"/>
      </TARGET>
      <MAPPING NAME="m_daily">
        <MAPPINGVARIABLE NAME="$$TAG" DATATYPE="string" ISPARAM="YES"/>
        <INSTANCE NAME="SRC_B" TRANSFORMATION_NAME="SRC_B"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_B" TRANSFORMATION_NAME="SQ_B"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_B"/>
        </INSTANCE>
        <INSTANCE NAME="DIM_B" TRANSFORMATION_NAME="DIM_B"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <TRANSFORMATION NAME="SQ_B" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ID" DATATYPE="integer" PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <CONNECTOR FROMINSTANCE="SRC_B" FROMFIELD="ID" TOINSTANCE="SQ_B" TOFIELD="ID"/>
        <CONNECTOR FROMINSTANCE="SQ_B" FROMFIELD="ID" TOINSTANCE="DIM_B" TOFIELD="ID"/>
      </MAPPING>
      <WORKFLOW NAME="wf_daily">
        <SESSION NAME="s_daily" MAPPINGNAME="m_daily" REUSABLE="NO">
          <ATTRIBUTE NAME="Treat source rows as" VALUE="Insert"/>
        </SESSION>
        <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_daily" TASKNAME="s_daily" TASKTYPE="Session"
                      FAIL_PARENT_IF_INSTANCE_FAILS="YES"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_daily"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    xml_path = tmp_path / "cross_folder.xml"
    xml_path.write_text(xml_text, encoding="utf-8")

    par_path = tmp_path / "params.par"
    par_path.write_text(
        "[FolderA.WF:wf_daily.ST:s_daily]\n$$TAG=VAL_SHARED\n\n"
        "[FolderB.WF:wf_daily.ST:s_daily]\n$$TAG=VAL_SHARED\n",
        encoding="utf-8",
    )

    exec_csv = tmp_path / "exec_logs.csv"
    exec_csv.write_text(
        "FOLDER_NAME,WORKFLOW_NAME,SESSION_NAME,MAPPING_NAME,ACTUAL_START,RUN_STATUS_CODE\n"
        "FolderA,wf_daily,s_daily,m_daily,2026-11-15 03:00:00,1\n"
        "FolderB,wf_daily,s_daily,m_daily,2024-01-01 03:00:00,1\n",
        encoding="utf-8",
    )
    store = ParameterStore()
    store.load_file(par_path)
    exec_idx = ExecutionLogIndex(lookback_days=365, as_of=datetime(2026, 12, 1, tzinfo=UTC))
    exec_idx.load_csv(exec_csv)
    corpus_checked = normalize_bundles(
        [split_powermart_xml(load_powermart_xml(xml_path))],
        param_store=store,
        exec_logs=exec_idx,
    )
    by_folder = {m.folder_name: m for m in corpus_checked.mappings}
    assert by_folder["FolderA"].activity_status == "ACTIVE"
    assert by_folder["FolderB"].activity_status == "DORMANT"

    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt"
    dags_dir = tmp_path / "airflow_dags"
    state_db = tmp_path / "state.db"

    assert (
        main(
            [
                "ingest",
                "--input",
                str(xml_path),
                "--params",
                str(par_path),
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

    single_prop_dir = tmp_path / "prop_only_a"
    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--workflow",
                "FolderA/wf_daily",
                "--out-proposal",
                str(single_prop_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        == 0
    )
    capsys.readouterr()
    only_a = load_proposals(single_prop_dir)
    assert len(only_a) == 1
    assert only_a[0].folder_name == "FolderA"
    assert only_a[0].cosmos_dag_path == Path(
        f"airflow/dags/dag_{stable_stem('FolderA', 'wf_daily')}.py"
    )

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
    capsys.readouterr()
    proposals = load_proposals(prop_dir)
    assert len(proposals) == 2
    assert {p.cosmos_dag_path for p in proposals} == {
        Path(f"airflow/dags/dag_{stable_stem('FolderA', 'wf_daily')}.py"),
        Path(f"airflow/dags/dag_{stable_stem('FolderB', 'wf_daily')}.py"),
    }
    assert len({p.selectors[0].name for p in proposals}) == 2

    assert (
        cli_approve(
            main,
            [
                "approve",
                "--proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ],
            principal="alice",
        )
        == 0
    )
    capsys.readouterr()

    rc_conv = main(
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
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    conv_out = json.loads(capsys.readouterr().out)
    assert rc_conv == 0, conv_out
    assert conv_out["cosmos_dags_emitted"] == 2

    assert (dags_dir / "shared_staging_dag.py").is_file()
    dag_files = sorted(dags_dir.glob("dag_*.py"))
    assert len(dag_files) == 2
    dag_ids = set()
    for df in dag_files:
        text = df.read_text(encoding="utf-8")
        ast.parse(text, filename=str(df))
        dag_ids.add(_extract_dag_id(text))
    assert dag_ids == {
        stable_stem("FolderA", "wf_daily"),
        stable_stem("FolderB", "wf_daily"),
    }

    rc_val = main(
        [
            "validate",
            "--dbt-dir",
            str(dbt_dir),
            "--airflow-dags-dir",
            str(dags_dir),
            "--ir-dir",
            str(ir_dir),
            "--proposal",
            str(prop_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    val_out = json.loads(capsys.readouterr().out)
    assert rc_val == 0, val_out
    assert val_out["orphaned_files_count"] == 0


def test_duplicate_folder_workflow_key_fails_closed() -> None:
    wf_a = _make_workflow(folder="HR", workflow_name="wf_daily", mapping_name="m_1")
    wf_b = _make_workflow(folder="HR", workflow_name="wf_daily", mapping_name="m_2")
    with pytest.raises(NameCollisionError, match="workflow collision"):
        index_workflows_by_key([wf_a, wf_b])

    m1 = _make_mapping(folder="HR", name="m_1", target_name="DIM_1")
    m2 = _make_mapping(folder="HR", name="m_2", target_name="DIM_2")
    with pytest.raises(NameCollisionError, match="workflow collision"):
        plan_corpus_hierarchies([m1, m2], [wf_a, wf_b])


def test_orphan_detection_keys_workflows_by_folder_and_workflow_name(tmp_path: Path) -> None:
    dbt_dir = tmp_path / "dbt"
    dag_a_rel = Path("airflow/dags/dag_foldera__wf_daily.py")
    dag_b_rel = Path("airflow/dags/dag_folderb__wf_daily.py")
    write_emitted_files(
        dbt_dir,
        [
            EmittedFile(
                relative_path=dag_a_rel,
                content=attach_provenance_header(
                    dag_a_rel, "x = 1\n", folder="FolderA", workflow="wf_daily"
                ),
                file_kind="cosmos_dag",
            ),
            EmittedFile(
                relative_path=dag_b_rel,
                content=attach_provenance_header(
                    dag_b_rel, "x = 2\n", folder="FolderB", workflow="wf_daily"
                ),
                file_kind="cosmos_dag",
            ),
        ],
    )
    wf_b = _make_workflow(folder="FolderB", workflow_name="wf_daily", mapping_name="m_b")
    orphans = _find_validate_orphans(dbt_dir, mappings=[], workflows=[wf_b])
    assert orphans == [dag_a_rel]


def test_dag_path_disambiguation_for_space_vs_underscore_and_orphan_clash() -> None:
    m1 = _make_mapping(folder="F1", name="m_1", target_name="DIM_1", source_name="SRC_1")
    m2 = _make_mapping(folder="F1", name="m_2", target_name="DIM_2", source_name="SRC_2")
    wf_space = _make_workflow(folder="F1", workflow_name="wf A B", mapping_name="m_1")
    wf_under = _make_workflow(folder="F1", workflow_name="wf A_B", mapping_name="m_2")

    proposals = plan_corpus_hierarchies([m1, m2], [wf_space, wf_under])
    assert len(proposals) == 2
    p_space, p_under = proposals
    assert p_space.cosmos_dag_path == Path(f"airflow/dags/dag_{stable_stem('F1', 'wf A B')}.py")
    assert p_under.cosmos_dag_path == Path(f"airflow/dags/dag_{stable_stem('F1', 'wf A_B')}.py")
    assert p_space.cosmos_dag_path != p_under.cosmos_dag_path

    dag_space = emit_cosmos_dag(p_space, wf_space)
    dag_under = emit_cosmos_dag(p_under, wf_under)
    assert dag_space.relative_path != dag_under.relative_path
    assert _extract_dag_id(dag_space.content) != _extract_dag_id(dag_under.content)

    m_real = _make_mapping(folder="FIN", name="m_real", target_name="DIM_REAL", source_name="SRC_R")
    m_orphan = _make_mapping(
        folder="SALES", name="m_orphan", target_name="DIM_ORPHAN", source_name="SRC_O"
    )
    wf_sales = _make_workflow(folder="FIN", workflow_name="wf_sales", mapping_name="m_real")
    mixed_props = plan_corpus_hierarchies([m_real, m_orphan], [wf_sales])
    assert len(mixed_props) == 2
    assert len({p.cosmos_dag_path for p in mixed_props}) == 2
    assert len({p.selectors[0].name for p in mixed_props}) == 2

    no_path_a = HierarchyProposal(
        workflow_name="wf_daily",
        folder_name="FolderA",
        models=[
            ProposedModel(
                model_name="dim_a",
                layer="marts",
                relative_path=Path("models/marts/foldera/dim_a.sql"),
                materialization="table",
                source_mapping="m_a",
            )
        ],
    )
    no_path_b = no_path_a.model_copy(update={"folder_name": "FolderB"})
    path_a = resolve_cosmos_dag_path(no_path_a, disambiguate=True)
    path_b = resolve_cosmos_dag_path(no_path_b, disambiguate=True)
    assert path_a != path_b
    assert resolve_cosmos_dag_id(no_path_a, path_a) != resolve_cosmos_dag_id(no_path_b, path_b)


def test_airflow_dags_dir_preserves_subdirectories_without_basename_flattening(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert dag_subpath_from_relpath(Path("airflow/dags/folder_a/dag_wf_daily.py")) == Path(
        "folder_a/dag_wf_daily.py"
    )
    assert dag_subpath_from_relpath(Path("airflow/dags/dag_wf_daily.py")) == Path("dag_wf_daily.py")

    m_a = _make_mapping(
        folder="FolderA",
        name="m_a",
        target_name="DIM_A",
        source_name="SRC_A",
        source_sha256="1" * 64,
    )
    m_b = _make_mapping(
        folder="FolderB",
        name="m_b",
        target_name="DIM_B",
        source_name="SRC_B",
        source_sha256="2" * 64,
    )
    wf_a = _make_workflow(
        folder="FolderA", workflow_name="wf_daily", mapping_name="m_a", source_sha256="1" * 64
    )
    wf_b = _make_workflow(
        folder="FolderB", workflow_name="wf_daily", mapping_name="m_b", source_sha256="2" * 64
    )

    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt"
    dags_dir = tmp_path / "external_dags"
    state_db = tmp_path / "state.db"
    write_ir_directory(ir_dir, [m_a, m_b], [wf_a, wf_b])

    planned = plan_corpus_hierarchies([m_a, m_b], [wf_a, wf_b], ir_dir=ir_dir)
    for prop, sub in zip(planned, ("folder_a", "folder_b"), strict=True):
        nested = prop.model_copy(
            update={"cosmos_dag_path": Path("airflow") / "dags" / sub / "dag_wf_daily.py"}
        )
        pf = write_proposal_yaml(nested, prop_dir)
        approve_proposal_file(pf, principal="alice")

    rc_conv = main(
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
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    conv_out = json.loads(capsys.readouterr().out)
    assert rc_conv == 0, conv_out
    assert conv_out["cosmos_dags_emitted"] == 2

    dag_a_path = dags_dir / "folder_a" / "dag_wf_daily.py"
    dag_b_path = dags_dir / "folder_b" / "dag_wf_daily.py"
    assert dag_a_path.is_file()
    assert dag_b_path.is_file()
    assert not (dags_dir / "dag_wf_daily.py").exists()

    dag_a_text = dag_a_path.read_text(encoding="utf-8")
    dag_b_text = dag_b_path.read_text(encoding="utf-8")
    ast.parse(dag_a_text, filename=str(dag_a_path))
    ast.parse(dag_b_text, filename=str(dag_b_path))
    assert _extract_dag_id(dag_a_text) == "folder_a__wf_daily"
    assert _extract_dag_id(dag_b_text) == "folder_b__wf_daily"
    assert "folder=FolderA" in dag_a_text
    assert "folder=FolderB" in dag_b_text

    rc_val = main(
        [
            "validate",
            "--dbt-dir",
            str(dbt_dir),
            "--airflow-dags-dir",
            str(dags_dir),
            "--ir-dir",
            str(ir_dir),
            "--proposal",
            str(prop_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    val_out = json.loads(capsys.readouterr().out)
    assert rc_val == 0, val_out
    assert val_out["dag_files_checked"] == 3
    assert val_out["orphaned_files_count"] == 0


def test_convert_fails_closed_when_two_proposals_collide_on_dag_path_or_id(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    m_a = _make_mapping(
        folder="FolderA",
        name="m_a",
        target_name="DIM_A",
        source_name="SRC_A",
        source_sha256="1" * 64,
    )
    m_b = _make_mapping(
        folder="FolderB",
        name="m_b",
        target_name="DIM_B",
        source_name="SRC_B",
        source_sha256="2" * 64,
    )
    wf_a = _make_workflow(
        folder="FolderA", workflow_name="wf_daily", mapping_name="m_a", source_sha256="1" * 64
    )
    wf_b = _make_workflow(
        folder="FolderB", workflow_name="wf_daily", mapping_name="m_b", source_sha256="2" * 64
    )

    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals_collide"
    dbt_dir = tmp_path / "dbt_collide"
    dags_dir = tmp_path / "dags_collide"
    state_db = tmp_path / "state.db"
    write_ir_directory(ir_dir, [m_a, m_b], [wf_a, wf_b])

    planned = plan_corpus_hierarchies([m_a, m_b], [wf_a, wf_b], ir_dir=ir_dir)
    for prop in planned:
        colliding = prop.model_copy(
            update={"cosmos_dag_path": Path("airflow/dags/dag_wf_daily.py")}
        )
        prop_file = prop_dir / f"{stable_stem(prop.folder_name, prop.workflow_name)}.yml"
        write_approved_proposal(colliding, prop_file)
        approve_proposal_file(prop_file, principal="alice")

    rc = main(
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
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    err = capsys.readouterr().err
    assert rc == 1
    assert "collision" in err.lower()
    assert not dbt_dir.exists()
    assert not dags_dir.exists()


def test_write_emitted_files_fails_closed_on_exact_and_case_only_path_collisions(
    tmp_path: Path,
) -> None:
    f1 = EmittedFile(
        relative_path=Path("models/marts/fin/Dim_Orders.sql"),
        content="select 1 as id\n",
        file_kind="sql_model",
    )
    f2 = EmittedFile(
        relative_path=Path("models/marts/fin/dim_orders.sql"),
        content="select 2 as id\n",
        file_kind="sql_model",
    )
    out_dir = tmp_path / "out"
    with pytest.raises(NameCollisionError, match="emitted_file collision"):
        write_emitted_files(out_dir, [f1, f2])
    assert not out_dir.exists()


def test_hierarchy_planner_disambiguates_a_b_vs_a_underscore_b_and_fails_on_override_clash() -> (
    None
):
    m1 = _make_mapping(folder="F1", name="m_A B", target_name="DIM A B", source_name="SRC A B")
    m2 = _make_mapping(folder="F1", name="m_A_B", target_name="DIM A_B", source_name="SRC A_B")
    wf = WorkflowIR(
        source_file="f.xml",
        source_sha256="c" * 64,
        folder_name="F1",
        workflow_name="wf_both",
        tasks=[
            WorkflowTaskIR(instance_name="Start", task_type="Start"),
            WorkflowTaskIR(instance_name="s1", task_type="Session", mapping_name="m_A B"),
            WorkflowTaskIR(instance_name="s2", task_type="Session", mapping_name="m_A_B"),
        ],
    )
    prop = plan_workflow_hierarchy(wf, [m1, m2], {})
    stg_models = [pm for pm in prop.models if pm.layer == "staging"]
    mart_models = [pm for pm in prop.models if pm.layer == "marts"]
    assert len(stg_models) == 2
    assert len({pm.model_name for pm in stg_models}) == 2
    assert len(mart_models) == 2
    assert len({pm.model_name for pm in mart_models}) == 2

    bad_overrides = OverridesConfig(
        model_name_overrides={
            mart_models[0].model_name: "dim_combined",
            mart_models[1].model_name: "dim_combined",
        }
    )
    with pytest.raises(NameCollisionError, match="dbt_model collision"):
        plan_workflow_hierarchy(wf, [m1, m2], {}, overrides=bad_overrides)


def test_scaffolding_and_reconcile_fail_closed_and_disambiguate() -> None:
    p1 = HierarchyProposal(
        proposal_id="prop_a",
        workflow_name="wf_daily",
        folder_name="FolderA",
        selectors=[SelectorSpec(name="wf_daily")],
    )
    p2 = HierarchyProposal(
        proposal_id="prop_b",
        workflow_name="wf_daily",
        folder_name="FolderB",
        selectors=[SelectorSpec(name="wf_daily")],
    )
    with pytest.raises(NameCollisionError, match="selector collision"):
        emit_project_scaffolding(
            [p1, p2], [], target_dialect="duckdb", project_config=ProjectConfig()
        )

    p3 = HierarchyProposal(
        proposal_id="prop_c",
        workflow_name="wf_off",
        folder_name="FolderA",
        offload_specs=[
            OffloadTaskSpec(
                mapping_name="m_off_a",
                folder_name="FolderA",
                reason="FIXED_WIDTH",
                manifest_path=Path("offload/wf_off_offload.yml"),
            )
        ],
    )
    p4 = HierarchyProposal(
        proposal_id="prop_d",
        workflow_name="wf_off",
        folder_name="FolderB",
        offload_specs=[
            OffloadTaskSpec(
                mapping_name="m_off_b",
                folder_name="FolderB",
                reason="FIXED_WIDTH",
                manifest_path=Path("offload/wf_off_offload.yml"),
            )
        ],
    )
    with pytest.raises(NameCollisionError, match="offload_manifest collision"):
        emit_project_scaffolding(
            [p3, p4], [], target_dialect="duckdb", project_config=ProjectConfig()
        )

    suite = ReconcileSuiteConfig(
        tables=[
            TableReconcileSpec(
                model_name="dim A B",
                source_table="legacy.dim_a_b",
                target_table="dbt.dim_a_b",
            ),
            TableReconcileSpec(
                model_name="dim A_B",
                source_table="legacy.dim_a_under_b",
                target_table="dbt.dim_a_under_b",
            ),
        ]
    )
    rec_files = generate_audit_helper_ext_files(suite)
    assert len(rec_files) == 2
    assert len({ef.relative_path for ef in rec_files}) == 2
