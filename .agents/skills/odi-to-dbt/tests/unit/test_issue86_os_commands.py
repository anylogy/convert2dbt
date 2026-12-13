from __future__ import annotations

from pathlib import Path

import pytest
from test_ingest_p0 import _base, _obj, _src_tgt, _write
from test_issue23_odi_package_dag import _mapping

from odi2dbt.convert.cosmos_emitter import build_cosmos_dag_file
from odi2dbt.ingest.package_guard import validate_odi_document
from odi2dbt.ingest.xml_loader import load_odi_xml
from odi2dbt.models.proposal import HierarchyProposal, OffloadTask

TEMPLATES = Path(__file__).resolve().parents[2] / "assets" / "templates"


@pytest.mark.parametrize("step_type", ["OE", "O", "T"])
def test_package_with_os_command_step_is_rejected_at_ingest(
    tmp_path: Path, step_type: str
) -> None:
    objs = [
        _obj("SnpPackage", IPackage="7", PackName="PKG", IFolder="1"),
        _obj("SnpStep", IStep="1", IPackage="7", StepName="RUN_OS", StepType=step_type,
             OkNextStep="2"),
        _obj("SnpStep", IStep="2", IPackage="7", StepName="MAP", StepType="M", IMapping="1"),
    ]
    guard = validate_odi_document(load_odi_xml(_write(tmp_path, _base(_src_tgt() + objs))))
    assert not guard.accepted
    assert [d.code for d in guard.diagnostics] == ["ODI-ING-016"]


def test_odi_dag_template_has_no_shell_operator() -> None:
    for template in TEMPLATES.glob("*dag*.j2"):
        assert "BashOperator" not in template.read_text(encoding="utf-8"), template


def test_non_sql_offload_task_fails_closed_in_the_dag() -> None:
    mapping = _mapping()
    proposal = HierarchyProposal(
        proposal_id="p",
        artifact_id=mapping.artifact_id,
        mapping_name=mapping.mapping_name,
        package_name=mapping.package_name,
        folder_name=mapping.folder_name,
        cosmos_dag_path="airflow/dags/dag_map_load.py",
        offload_tasks=[
            OffloadTask(
                task_name="os_proc",
                engine="airflow_operator",
                source_component="SRC_A",
                reason="NON_SQL_KM_OR_PROC",
                manifest_path="offload/map_load_offload.yml",
            )
        ],
    )
    dag = build_cosmos_dag_file(mapping, proposal).content
    assert "BashOperator" not in dag
    assert "python_callable=_not_implemented" in dag
