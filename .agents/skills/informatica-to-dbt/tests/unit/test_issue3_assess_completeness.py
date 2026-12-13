from __future__ import annotations

import json
from pathlib import Path

import pytest
import toon_format

from inf2dbt.analyze.complexity import assess_corpus, summarize_corpus
from inf2dbt.cli import main
from inf2dbt.ingest.splitter import write_ir_directory
from inf2dbt.models.diagnostics import DIAGNOSTIC_CATALOG, ErrorKind, ErrorSeverity
from inf2dbt.models.ir import MappingIR, NodeIR, WorkflowIR, WorkflowTaskIR
from inf2dbt.state.ledger import StateLedger


def _simple_mapping_xml(name: str, *, with_filter: bool = False) -> str:
    filter_trans = ""
    filter_inst = ""
    if with_filter:
        filter_trans = (
            '      <TRANSFORMATION NAME="FIL_ACTIVE" TYPE="Filter" REUSABLE="NO">\n'
            '        <TRANSFORMFIELD NAME="ID" DATATYPE="integer" PORTTYPE="INPUT/OUTPUT"/>\n'
            '        <TABLEATTRIBUTE NAME="Filter Condition" VALUE="ID &gt; 0"/>\n'
            "      </TRANSFORMATION>\n"
        )
        filter_inst = (
            '      <INSTANCE NAME="FIL_ACTIVE" TRANSFORMATION_NAME="FIL_ACTIVE" '
            'TRANSFORMATION_TYPE="Filter" TYPE="TRANSFORMATION"/>\n'
        )
        mid_from = "FIL_ACTIVE"
        conn_mid = (
            '      <CONNECTOR FROMINSTANCE="SQ_SRC" FROMFIELD="ID" '
            'TOINSTANCE="FIL_ACTIVE" TOFIELD="ID"/>\n'
        )
    else:
        mid_from = "SQ_SRC"
        conn_mid = ""

    return (
        f'    <MAPPING NAME="{name}">\n'
        '      <TRANSFORMATION NAME="SQ_SRC" TYPE="Source Qualifier" REUSABLE="NO">\n'
        '        <TRANSFORMFIELD NAME="ID" DATATYPE="integer" PORTTYPE="INPUT/OUTPUT"/>\n'
        "      </TRANSFORMATION>\n"
        f"{filter_trans}"
        '      <INSTANCE NAME="SRC_TBL" TRANSFORMATION_NAME="SRC_TBL" '
        'TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE" DBDNAME="ORA_SRC"/>\n'
        '      <INSTANCE NAME="SQ_SRC" TRANSFORMATION_NAME="SQ_SRC" '
        'TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">\n'
        '        <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_TBL"/>\n'
        "      </INSTANCE>\n"
        f"{filter_inst}"
        '      <INSTANCE NAME="TGT_TBL" TRANSFORMATION_NAME="TGT_TBL" '
        'TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>\n'
        '      <CONNECTOR FROMINSTANCE="SRC_TBL" FROMFIELD="ID" '
        'TOINSTANCE="SQ_SRC" TOFIELD="ID"/>\n'
        f"{conn_mid}"
        f'      <CONNECTOR FROMINSTANCE="{mid_from}" FROMFIELD="ID" '
        'TOINSTANCE="TGT_TBL" TOFIELD="ID"/>\n'
        "    </MAPPING>\n"
    )


def _wrap_powermart(folder_name: str, body: str) -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        "<POWERMART>\n"
        '  <REPOSITORY NAME="REP_DEV">\n'
        f'    <FOLDER NAME="{folder_name}">\n'
        '      <SOURCE NAME="SRC_TBL" DATABASETYPE="Oracle" DBDNAME="ORA_SRC">\n'
        '        <SOURCEFIELD NAME="ID" DATATYPE="number" PRECISION="10" SCALE="0"/>\n'
        "      </SOURCE>\n"
        '      <TARGET NAME="TGT_TBL" DATABASETYPE="Oracle">\n'
        '        <TARGETFIELD NAME="ID" DATATYPE="number" PRECISION="10" SCALE="0"/>\n'
        "      </TARGET>\n"
        f"{body}"
        "    </FOLDER>\n"
        "  </REPOSITORY>\n"
        "</POWERMART>\n"
    )


def _synthetic_mapping(
    folder: str,
    name: str,
    *,
    session_name: str | None = None,
    extra_nodes: list[NodeIR] | None = None,
) -> MappingIR:
    nodes = [
        NodeIR(instance_name="S", transformation_name="S", node_type="Source Definition"),
        NodeIR(instance_name="SQ", transformation_name="SQ", node_type="Source Qualifier"),
        *(extra_nodes or []),
        NodeIR(instance_name="T", transformation_name="T", node_type="Target Definition"),
    ]
    return MappingIR(
        source_file="synthetic.xml",
        source_sha256="0" * 64,
        folder_name=folder,
        mapping_name=name,
        session_name=session_name,
        nodes=nodes,
    )


def test_diagnostic_catalog_registers_issue3_codes() -> None:
    assert DIAGNOSTIC_CATALOG["INF-ASM-010"][:2] == (ErrorKind.ANALYSIS, ErrorSeverity.ERROR)
    assert DIAGNOSTIC_CATALOG["INF-ASM-011"][:2] == (ErrorKind.ANALYSIS, ErrorSeverity.ERROR)
    assert DIAGNOSTIC_CATALOG["INF-ASM-012"][:2] == (ErrorKind.ANALYSIS, ErrorSeverity.WARNING)


def test_complete_export_assess_cli_toon_json_md(
    employees_xml_path: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"

    assert (
        main(
            [
                "ingest",
                "--input",
                str(employees_xml_path),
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

    for fmt in ("toon", "json", "md"):
        rc = main(
            [
                "assess",
                "--ir-dir",
                str(ir_dir),
                "--state-db",
                str(state_db),
                "--format",
                fmt,
            ]
        )
        assert rc == 0
        out = capsys.readouterr().out
        if fmt == "toon":
            parsed = toon_format.decode(out)
        elif fmt == "json":
            parsed = json.loads(out)
        else:
            assert "### corpus_summary" in out
            assert "completeness_status" in out
            assert "`COMPLETE`" in out
            assert "### transformation_types" in out
            assert "**Expression**: `3`" in out
            assert "**Filter**: `2`" in out
            assert "**Source Qualifier**: `1`" in out
            assert "**Aggregator**: `1`" in out
            continue

        assert parsed["corpus_summary"] == {
            "completeness_status": "COMPLETE",
            "workflows_count": 1,
            "mappings_count": 1,
            "session_tasks_count": 1,
            "missing_session_definitions_count": 0,
            "missing_mappings_count": 0,
            "missing_references_count": 0,
            "orphan_mappings_count": 0,
            "diagnostics_count": 0,
            "errors_count": 0,
        }
        assert parsed["route_summary"] == {"DETERMINISTIC": 1}
        assert parsed["transformation_types"] == {
            "Expression": 3,
            "Filter": 2,
            "Aggregator": 1,
            "Source Qualifier": 1,
        }
        assert "missing_references" not in parsed
        assert "orphan_mappings" not in parsed
        assert "diagnostics" not in parsed


def test_missing_session_definition_and_missing_mapping_in_xml_export(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    xml_body = (
        _simple_mapping_xml("m_present", with_filter=True)
        + '    <WORKFLOW NAME="wf_incomplete">\n'
        '      <SESSION NAME="s_present" MAPPINGNAME="m_present" REUSABLE="NO"/>\n'
        '      <SESSION NAME="s_missing_map" MAPPINGNAME="m_absent" REUSABLE="NO"/>\n'
        '      <TASK NAME="cmd_post" TYPE="Command" REUSABLE="NO"/>\n'
        '      <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>\n'
        '      <TASKINSTANCE NAME="s_present" TASKNAME="s_present" TASKTYPE="Session"/>\n'
        '      <TASKINSTANCE NAME="s_missing_map" TASKNAME="s_missing_map" '
        'TASKTYPE="Session"/>\n'
        '      <TASKINSTANCE NAME="s_no_session_def" TASKNAME="s_no_session_def" '
        'TASKTYPE="Session"/>\n'
        '      <TASKINSTANCE NAME="cmd_post" TASKNAME="cmd_post" TASKTYPE="Command"/>\n'
        "    </WORKFLOW>\n"
    )
    xml_path = tmp_path / "incomplete.xml"
    xml_path.write_text(_wrap_powermart("SALES", xml_body), encoding="utf-8")

    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"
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
                "--format",
                "json",
            ]
        )
        == 0
    )
    capsys.readouterr()

    for fmt in ("toon", "json", "md"):
        rc = main(
            [
                "assess",
                "--ir-dir",
                str(ir_dir),
                "--state-db",
                str(state_db),
                "--format",
                fmt,
            ]
        )
        assert rc == 0
        out = capsys.readouterr().out
        if fmt == "toon":
            parsed = toon_format.decode(out)
        elif fmt == "json":
            parsed = json.loads(out)
        else:
            assert "`INCOMPLETE`" in out
            assert "### missing_references" in out
            assert "INF-ASM-010" in out
            assert "INF-ASM-011" in out
            assert "m_absent" in out
            continue

        assert parsed["corpus_summary"]["completeness_status"] == "INCOMPLETE"
        assert parsed["corpus_summary"]["workflows_count"] == 1
        assert parsed["corpus_summary"]["mappings_count"] == 1
        assert parsed["corpus_summary"]["session_tasks_count"] == 3
        assert parsed["corpus_summary"]["missing_session_definitions_count"] == 1
        assert parsed["corpus_summary"]["missing_mappings_count"] == 1
        assert parsed["corpus_summary"]["missing_references_count"] == 2
        assert parsed["corpus_summary"]["orphan_mappings_count"] == 0
        assert parsed["corpus_summary"]["errors_count"] == 2
        assert parsed["transformation_types"] == {"Filter": 1, "Source Qualifier": 1}

        refs_by_task = {r["task"]: r for r in parsed["missing_references"]}
        assert refs_by_task["s_no_session_def"]["reason"] == "MISSING_SESSION_DEFINITION"
        assert refs_by_task["s_no_session_def"]["mapping"] == "-"
        assert refs_by_task["s_missing_map"]["reason"] == "MISSING_MAPPING"
        assert refs_by_task["s_missing_map"]["mapping"] == "m_absent"

        diag_codes = {d["code"] for d in parsed["diagnostics"]}
        assert diag_codes == {"INF-ASM-010", "INF-ASM-011"}
        assert all(d["severity"] == "ERROR" for d in parsed["diagnostics"])

    with StateLedger(state_db) as ledger:
        stored_codes = {d["code"] for d in ledger.list_diagnostics()}
        assert {"INF-ASM-010", "INF-ASM-011"}.issubset(stored_codes)


def test_unscheduled_orphan_mappings_with_and_without_workflows(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    xml_body = (
        _simple_mapping_xml("m_scheduled")
        + _simple_mapping_xml("m_orphan", with_filter=True)
        + '    <WORKFLOW NAME="wf_partial">\n'
        '      <SESSION NAME="s_scheduled" MAPPINGNAME="m_scheduled" REUSABLE="NO"/>\n'
        '      <TASKINSTANCE NAME="Start" TASKNAME="Start" TASKTYPE="Start"/>\n'
        '      <TASKINSTANCE NAME="s_scheduled" TASKNAME="s_scheduled" TASKTYPE="Session"/>\n'
        "    </WORKFLOW>\n"
    )
    xml_path = tmp_path / "with_orphan.xml"
    xml_path.write_text(_wrap_powermart("SALES", xml_body), encoding="utf-8")

    ir_dir = tmp_path / "ir_with_wf"
    state_db = tmp_path / "state.db"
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
                "--format",
                "json",
            ]
        )
        == 0
    )
    capsys.readouterr()

    assert (
        main(
            [
                "assess",
                "--ir-dir",
                str(ir_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        == 0
    )
    parsed = json.loads(capsys.readouterr().out)
    assert parsed["corpus_summary"]["completeness_status"] == "HAS_ORPHANS"
    assert parsed["corpus_summary"]["missing_references_count"] == 0
    assert parsed["corpus_summary"]["orphan_mappings_count"] == 1
    assert parsed["corpus_summary"]["errors_count"] == 0
    assert parsed["orphan_mappings"] == [{"artifact": "SALES/m_orphan"}]
    assert [d["code"] for d in parsed["diagnostics"]] == ["INF-ASM-012"]
    assert parsed["diagnostics"][0]["severity"] == "WARNING"
    assert parsed["diagnostics"][0]["artifact"] == "SALES/m_orphan"
    assert parsed["transformation_types"] == {"Source Qualifier": 2, "Filter": 1}

    no_wf_xml = tmp_path / "mappings_only.xml"
    no_wf_xml.write_text(
        _wrap_powermart("FIN", _simple_mapping_xml("m_only_a") + _simple_mapping_xml("m_only_b")),
        encoding="utf-8",
    )
    ir_no_wf = tmp_path / "ir_no_wf"
    assert (
        main(
            [
                "ingest",
                "--input",
                str(no_wf_xml),
                "--out-ir",
                str(ir_no_wf),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert (
        main(
            [
                "assess",
                "--ir-dir",
                str(ir_no_wf),
                "--state-db",
                str(state_db),
                "--format",
                "toon",
            ]
        )
        == 0
    )
    no_wf_out = toon_format.decode(capsys.readouterr().out)
    assert no_wf_out["corpus_summary"]["workflows_count"] == 0
    assert no_wf_out["corpus_summary"]["orphan_mappings_count"] == 2
    assert no_wf_out["corpus_summary"]["completeness_status"] == "HAS_ORPHANS"
    assert {row["artifact"] for row in no_wf_out["orphan_mappings"]} == {
        "FIN/m_only_a",
        "FIN/m_only_b",
    }
    assert all(d["code"] == "INF-ASM-012" for d in no_wf_out["diagnostics"])


def test_cross_folder_reference_and_command_only_workflow_fail_closed() -> None:
    m_fin = _synthetic_mapping("FINANCE", "m_shared_load")
    wf_sales = WorkflowIR(
        source_file="wf_sales.xml",
        folder_name="SALES",
        workflow_name="wf_sales",
        tasks=[
            WorkflowTaskIR(
                instance_name="s_load",
                task_type="Session",
                session_name="s_load",
                mapping_name="m_shared_load",
            )
        ],
    )
    wf_cmd_only = WorkflowIR(
        source_file="wf_cmd.xml",
        folder_name="FINANCE",
        workflow_name="wf_cmd_only",
        tasks=[WorkflowTaskIR(instance_name="cmd_ping", task_type="Command")],
    )

    assessments, mapping_diags = assess_corpus([m_fin])
    assert mapping_diags == []
    summary, diags = summarize_corpus([m_fin], [wf_sales, wf_cmd_only], assessments)

    assert summary.completeness_status == "INCOMPLETE"
    assert summary.missing_mappings_count == 1
    assert summary.orphan_mappings_count == 1
    assert summary.orphan_mappings == ["FINANCE/m_shared_load"]

    by_code = {d.code: d for d in diags}
    assert set(by_code) == {"INF-ASM-011", "INF-ASM-012"}
    assert "FINANCE" in by_code["INF-ASM-011"].message
    assert by_code["INF-ASM-012"].source_artifact == "FINANCE/m_shared_load"


def test_session_qualified_split_mapping_detects_unscheduled_variant() -> None:
    m_active = _synthetic_mapping("SALES", "m_split", session_name="s_active")
    m_unused = _synthetic_mapping("SALES", "m_split", session_name="s_unused")
    wf = WorkflowIR(
        source_file="wf.xml",
        folder_name="SALES",
        workflow_name="wf_daily",
        tasks=[
            WorkflowTaskIR(
                instance_name="s_active",
                task_type="Session",
                session_name="s_active",
                mapping_name="m_split",
            )
        ],
    )

    assessments, all_diags = assess_corpus([m_active, m_unused], workflows=[wf])
    assert len(assessments) == 2
    assert [d.code for d in all_diags] == ["INF-ASM-012"]
    assert all_diags[0].source_artifact == "SALES/m_split@s_unused"


def test_cross_file_reusable_session_resolves_without_false_positive(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    sessions_xml = tmp_path / "sessions.xml"
    sessions_xml.write_text(
        _wrap_powermart(
            "CORE",
            _simple_mapping_xml("m_target")
            + '    <SESSION NAME="s_reusable_target" MAPPINGNAME="m_target" REUSABLE="YES"/>\n',
        ),
        encoding="utf-8",
    )
    workflow_xml = tmp_path / "workflow.xml"
    workflow_xml.write_text(
        _wrap_powermart(
            "CORE",
            '    <WORKFLOW NAME="wf_uses_reusable">\n'
            '      <TASKINSTANCE NAME="s_reusable_target" TASKNAME="s_reusable_target" '
            'TASKTYPE="Session"/>\n'
            "    </WORKFLOW>\n",
        ),
        encoding="utf-8",
    )

    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"
    assert (
        main(
            [
                "ingest",
                "--input",
                str(sessions_xml),
                str(workflow_xml),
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

    assert (
        main(
            [
                "assess",
                "--ir-dir",
                str(ir_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        == 0
    )
    parsed = json.loads(capsys.readouterr().out)
    assert parsed["corpus_summary"]["completeness_status"] == "COMPLETE"
    assert parsed["corpus_summary"]["missing_references_count"] == 0
    assert parsed["corpus_summary"]["orphan_mappings_count"] == 0
    assert "diagnostics" not in parsed


def test_include_diagnostics_surfaces_mapping_and_completeness_diagnostics_and_empty_corpus(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    m_java = _synthetic_mapping(
        "CORE",
        "m_java",
        extra_nodes=[
            NodeIR(
                instance_name="JTX_1",
                transformation_name="JTX_1",
                node_type="Java Transformation",
            )
        ],
    )
    ir_dir = tmp_path / "ir_java"
    write_ir_directory(ir_dir, [m_java], [])
    state_db = tmp_path / "state.db"

    assert (
        main(
            [
                "assess",
                "--ir-dir",
                str(ir_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        == 0
    )
    without_flag = json.loads(capsys.readouterr().out)
    assert [d["code"] for d in without_flag["diagnostics"]] == ["INF-ASM-012"]
    assert without_flag["corpus_summary"]["diagnostics_count"] == 2
    assert without_flag["corpus_summary"]["errors_count"] == 1

    assert (
        main(
            [
                "assess",
                "--ir-dir",
                str(ir_dir),
                "--state-db",
                str(state_db),
                "--include-diagnostics",
                "--format",
                "json",
            ]
        )
        == 0
    )
    with_flag = json.loads(capsys.readouterr().out)
    assert {d["code"] for d in with_flag["diagnostics"]} == {"INF-GEN-001", "INF-ASM-012"}

    empty_ir = tmp_path / "ir_empty"
    write_ir_directory(empty_ir, [], [])
    for fmt in ("toon", "json", "md"):
        assert (
            main(
                [
                    "assess",
                    "--ir-dir",
                    str(empty_ir),
                    "--state-db",
                    str(state_db),
                    "--format",
                    fmt,
                ]
            )
            == 0
        )
        out = capsys.readouterr().out
        if fmt == "md":
            assert "_None._" in out
            assert "`COMPLETE`" in out
        elif fmt == "json":
            assert json.loads(out)["corpus_summary"]["completeness_status"] == "COMPLETE"
        else:
            assert toon_format.decode(out)["corpus_summary"]["completeness_status"] == "COMPLETE"
