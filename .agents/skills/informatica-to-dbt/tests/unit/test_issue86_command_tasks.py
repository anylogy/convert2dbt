from __future__ import annotations

import ast
import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from signing_helpers import cli_approve
from test_cosmos_dag_p1 import _Registry, airflow_stubs, run_dag

from inf2dbt.cli import main
from inf2dbt.convert.cosmos_emitter import (
    cosmos_dag_diagnostics,
    emit_cosmos_dag,
    scrub_command_text,
)
from inf2dbt.models.ir import WorkflowIR, WorkflowLinkIR, WorkflowTaskIR
from inf2dbt.models.proposal import CommandTaskSpec, HierarchyProposal, ProposedModel

__all__ = ["airflow_stubs"]

REPO_ROOT = Path(__file__).resolve().parents[5]
EMPLOYEES_XML = REPO_ROOT / "tests" / "fixtures" / "informatica" / "wf_m_employees_load.XML"
FOLDER = "Conversion_From_Infa"
CMD_KEY = f"{FOLDER}/wf_m_employees_load/cmd_notify"
JINJA_LEAK = "echo {{ conn.prod_dwh.password }} && $(id)"
PMCMD = "pmcmd startworkflow -sv IS_PRD -d Dom_Prd -u admin -p s3cretPw -f FOLDER wf_next"


def _xml_with_command_task(tmp_path: Path) -> Path:
    raw = EMPLOYEES_XML.read_text(encoding="windows-1252")
    raw = raw.replace('EXPRESSION ="MD5(department_nm)"', 'EXPRESSION ="LENGTH(department_nm)"')
    start_task = (
        '<TASK DESCRIPTION ="" NAME ="Start" REUSABLE ="NO" TYPE ="Start" VERSIONNUMBER ="1"/>'
    )
    command_task = (
        '<TASK DESCRIPTION ="" NAME ="cmd_notify" REUSABLE ="NO" TYPE ="Command" '
        'VERSIONNUMBER ="1">\n'
        '<ATTRIBUTE NAME ="Fail task if any command fails" VALUE ="YES"/>\n'
        '<VALUEPAIR EXECORDER ="1" NAME ="notify" REVERSEASSIGNMENT ="NO" '
        'VALUE ="echo {{ conn.prod_dwh.password }} &amp;&amp; $(id)"/>\n'
        f'<VALUEPAIR EXECORDER ="2" NAME ="restart" REVERSEASSIGNMENT ="NO" VALUE ="{PMCMD}"/>\n'
        "</TASK>"
    )
    link = '<WORKFLOWLINK CONDITION ="" FROMTASK ="Start" TOTASK ="s_m_employees_load"/>'
    command_instance = (
        '<TASKINSTANCE DESCRIPTION ="" FAIL_PARENT_IF_INSTANCE_DID_NOT_RUN ="NO" '
        'FAIL_PARENT_IF_INSTANCE_FAILS ="YES" ISENABLED ="YES" NAME ="cmd_notify" REUSABLE ="NO" '
        'TASKNAME ="cmd_notify" TASKTYPE ="Command" TREAT_INPUTLINK_AS_AND ="YES"/>\n'
        '<WORKFLOWLINK CONDITION ="$s_m_employees_load.Status = SUCCEEDED" '
        'FROMTASK ="s_m_employees_load" TOTASK ="cmd_notify"/>'
    )
    assert start_task in raw and link in raw
    raw = raw.replace(start_task, f"{start_task}\n{command_task}", 1)
    raw = raw.replace(link, f"{link}\n{command_instance}", 1)
    out = tmp_path / "wf_m_employees_load.XML"
    out.write_text(raw, encoding="windows-1252")
    return out


def _cli(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    rc = main(list(argv))
    captured = capsys.readouterr()
    return rc, captured.out, captured.err


def _propose_approve_convert(
    work: Path,
    capsys: pytest.CaptureFixture[str],
    *,
    overrides: Path | None = None,
) -> tuple[int, dict[str, Any], str]:
    ov = ["--overrides", str(overrides)] if overrides else []
    rc, md, err = _cli(
        capsys,
        "propose",
        "--ir-dir", str(work / "ir"),
        "--out-proposal", str(work / "proposals"),
        "--state-db", str(work / "state.db"),
        "--format", "md",
        "--force",
        *ov,
    )
    assert rc == 0, err
    rc = cli_approve(
        main,
        [
            "approve",
            "--proposal", str(work / "proposals"),
            "--state-db", str(work / "state.db"),
            *ov,
        ],
    )
    err = capsys.readouterr().err
    assert rc == 0, err
    rc, out, err = _cli(
        capsys,
        "convert",
        "--proposal", str(work / "proposals"),
        "--ir-dir", str(work / "ir"),
        "--dbt-dir", str(work / "dbt"),
        "--target-dialect", "duckdb",
        "--packages-mode", "local",
        "--state-db", str(work / "state.db"),
        "--format", "json",
        *ov,
    )
    return rc, json.loads(out), md


def _diag_codes(payload: dict[str, Any]) -> list[str]:
    return [d["code"] for d in payload.get("diagnostics", [])]


def test_command_task_fails_closed_until_reviewed_then_runs_without_jinja(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    airflow_stubs: _Registry,
) -> None:
    xml = _xml_with_command_task(tmp_path)
    rc, _, err = _cli(
        capsys,
        "ingest",
        "--input", str(xml),
        "--out-ir", str(tmp_path / "ir"),
        "--state-db", str(tmp_path / "state.db"),
    )
    assert rc == 0, err

    rc, payload, md = _propose_approve_convert(tmp_path, capsys)
    assert "### Command Tasks (`Command`)" in md
    assert "#### `cmd_notify`: BLOCKED" in md
    assert CMD_KEY in md
    assert "s3cretPw" not in md
    assert "-p <redacted>" in md

    prop_file = next((tmp_path / "proposals").glob("*.yml"))
    prop_doc = yaml.safe_load(prop_file.read_text(encoding="utf-8"))
    [cmd_spec] = prop_doc["command_tasks"]
    assert cmd_spec["instance_name"] == "cmd_notify"
    assert cmd_spec["override_key"] == CMD_KEY
    assert cmd_spec["replacement_command"] is None
    assert [c["name"] for c in cmd_spec["legacy_commands"]] == ["notify", "restart"]
    assert cmd_spec["legacy_commands"][0]["command"] == JINJA_LEAK
    assert "s3cretPw" not in prop_file.read_text(encoding="utf-8")

    assert rc == 1
    assert "INF-DAG-007" in _diag_codes(payload)
    dag_text = (tmp_path / "dbt" / "airflow" / "dags" / "dag_wf_m_employees_load.py").read_text(
        encoding="utf-8"
    )
    ast.parse(dag_text)
    assert "conn.prod_dwh.password" not in dag_text
    assert "s3cretPw" not in dag_text
    assert "pmcmd" not in dag_text
    assert "_ReviewedCommandOperator" not in dag_text

    manifest = yaml.safe_load(
        (tmp_path / "dbt" / "offload" / "wf_m_employees_load_offload.yml").read_text(
            encoding="utf-8"
        )
    )
    assert manifest["offload_pipelines"] == []
    [entry] = manifest["command_tasks"]
    assert entry["override_key"] == CMD_KEY
    assert entry["status"] == "pending_review"
    assert entry["replacement_command"] is None
    assert "s3cretPw" not in json.dumps(entry)

    _, states = run_dag(dag_text, airflow_stubs)
    assert states["informatica_fail_closed_guard"] == "failed"
    assert states["cmd_notify"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"

    replacement = "echo '{{ conn.prod_dwh.password }}' > /dev/null && /opt/scripts/notify.sh"
    overrides = tmp_path / "overrides.yml"
    overrides.write_text(
        yaml.safe_dump({"command_overrides": {CMD_KEY: replacement}}), encoding="utf-8"
    )
    rc, payload, md = _propose_approve_convert(tmp_path, capsys, overrides=overrides)
    assert "#### `cmd_notify`: reviewed replacement" in md
    assert "INF-DAG-007" not in _diag_codes(payload)
    assert rc == 0, payload

    dag_text = (tmp_path / "dbt" / "airflow" / "dags" / "dag_wf_m_employees_load.py").read_text(
        encoding="utf-8"
    )
    assert "pmcmd" not in dag_text
    assert "informatica_fail_closed_guard" not in dag_text
    airflow_stubs.nodes.clear()
    airflow_stubs.edges.clear()
    ns, states = run_dag(dag_text, airflow_stubs)
    op_cls = ns["_ReviewedCommandOperator"]
    assert op_cls.template_fields == ()
    assert op_cls.template_ext == ()
    node = airflow_stubs.nodes["cmd_notify"]
    assert isinstance(node, op_cls)
    assert node.kwargs["bash_command"] == replacement
    assert states["__dag_run__"] == "success", states

    manifest = yaml.safe_load(
        (tmp_path / "dbt" / "offload" / "wf_m_employees_load_offload.yml").read_text(
            encoding="utf-8"
        )
    )
    assert manifest["command_tasks"][0]["status"] == "reviewed"
    assert manifest["command_tasks"][0]["replacement_command"] == replacement


def test_unmatched_command_override_key_fails_propose(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    xml = _xml_with_command_task(tmp_path)
    assert _cli(
        capsys, "ingest", "--input", str(xml), "--out-ir", str(tmp_path / "ir"),
        "--state-db", str(tmp_path / "state.db"),
    )[0] == 0
    overrides = tmp_path / "overrides.yml"
    overrides.write_text(
        yaml.safe_dump({"command_overrides": {f"{FOLDER}/wf_m_employees_load/cmd_typo": "true"}}),
        encoding="utf-8",
    )
    rc, _, err = _cli(
        capsys,
        "propose",
        "--ir-dir", str(tmp_path / "ir"),
        "--out-proposal", str(tmp_path / "proposals"),
        "--state-db", str(tmp_path / "state.db"),
        "--overrides", str(overrides),
    )
    assert rc != 0
    assert "command_overrides key" in err and "cmd_typo" in err


def _wf_with_command() -> WorkflowIR:
    return WorkflowIR(
        source_file="wf.xml",
        source_sha256="a" * 64,
        folder_name="F",
        workflow_name="wf_cmd",
        tasks=[
            WorkflowTaskIR(instance_name="Start", task_type="Start"),
            WorkflowTaskIR(instance_name="s_load", task_type="Session", mapping_name="m_load"),
            WorkflowTaskIR(
                instance_name="cmd_x",
                task_type="Command",
                attributes={"command:c1": JINJA_LEAK, "FAIL_PARENT_IF_INSTANCE_FAILS": "YES"},
            ),
        ],
        links=[
            WorkflowLinkIR(from_task="Start", to_task="s_load"),
            WorkflowLinkIR(
                from_task="s_load", to_task="cmd_x", condition="$s_load.Status = SUCCEEDED"
            ),
        ],
    )


def _proposal(command_tasks: list[CommandTaskSpec]) -> HierarchyProposal:
    return HierarchyProposal(
        workflow_name="wf_cmd",
        folder_name="F",
        models=[
            ProposedModel(
                model_name="tgt_load",
                layer="marts",
                relative_path=Path("models/marts/f/tgt_load.sql"),
                materialization="table",
                source_mapping="m_load",
            )
        ],
        command_tasks=command_tasks,
    )


def test_command_task_missing_from_proposal_fails_closed(airflow_stubs: _Registry) -> None:
    prop, wf = _proposal([]), _wf_with_command()
    dag = emit_cosmos_dag(prop, wf)
    assert "conn.prod_dwh" not in dag.content
    diags = cosmos_dag_diagnostics(prop, wf)
    [d7] = [d for d in diags if d.code == "INF-DAG-007"]
    assert d7.severity == "ERROR"
    assert "not listed in the approved proposal" in d7.message
    _, states = run_dag(dag.content, airflow_stubs)
    assert states["cmd_x"] in {"failed", "upstream_failed"}
    assert states["__dag_run__"] == "failed"


@pytest.mark.parametrize(
    ("raw", "secret"),
    [
        ("pmcmd startworkflow -u admin -p Secr3t wf_a", "Secr3t"),
        ("pmrep connect -r REP -n admin -x 'Secr3t pw'", "Secr3t"),
        ("sqlplus scott/Tiger1@PRODDB @run.sql", "Tiger1"),
        ("curl --password Hunter2 https://h.example/x", "Hunter2"),
        ("load.sh --token=abc123def", "abc123def"),
        ("export PASSWORD=Hunter2; run.sh", "Hunter2"),
    ],
)
def test_scrub_command_text_removes_credentials(raw: str, secret: str) -> None:
    scrubbed = scrub_command_text(raw)
    assert secret not in scrubbed
    assert "redacted" in scrubbed or "credentials-removed" in scrubbed
