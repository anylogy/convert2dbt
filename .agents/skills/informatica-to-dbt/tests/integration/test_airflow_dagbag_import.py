from __future__ import annotations

import atexit
import importlib.util
import io
import json
import os
import shutil
import subprocess
import tempfile
from contextlib import redirect_stdout
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import yaml
from signing_helpers import approve_proposal_file

from inf2dbt.cli import main
from inf2dbt.convert.cosmos_emitter import emit_cosmos_dag
from inf2dbt.ingest.splitter import load_ir_directory
from inf2dbt.models.ir import WorkflowIR, WorkflowLinkIR, WorkflowTaskIR
from inf2dbt.models.proposal import CommandTaskSpec, HierarchyProposal, ProposedModel
from inf2dbt.propose.hierarchy_planner import load_proposals
from inf2dbt.validate.dbt_validator import find_dbt_executable

_MISSING_DEPS = [
    pkg for pkg in ("airflow", "cosmos") if importlib.util.find_spec(pkg) is None
]
pytestmark = pytest.mark.skipif(
    bool(_MISSING_DEPS) and os.environ.get("REQUIRE_AIRFLOW_DAGBAG") != "1",
    reason=(
        "Skipping Airflow DagBag import tests: missing "
        f"{', '.join(_MISSING_DEPS)} in current environment "
        "(install the runtime stack that requirements-runtime.lock.txt pins: "
        'RUNTIME_ONLY=1 scripts/install_offline.sh "$PWD/vendor/wheels" "$PWD/.venv").'
    ),
)

REPO_ROOT = Path(__file__).resolve().parents[5]
INFA_FIXTURES = REPO_ROOT / "tests" / "fixtures" / "informatica"
PAR_FILE = INFA_FIXTURES / "sample_data" / "infa_fixtures.par"

DBT_OFFLINE_ENV = {
    **os.environ,
    "DO_NOT_TRACK": "1",
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    "DBT_VERSION_CHECK": "false",
}


def _load_dagbag(dag_folder: Path) -> Any:
    if "AIRFLOW_HOME" not in os.environ:
        temp_home = tempfile.mkdtemp(prefix="inf2dbt_airflow_home_")
        os.environ["AIRFLOW_HOME"] = temp_home
        atexit.register(shutil.rmtree, temp_home, True)
    os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
    os.environ.setdefault("AIRFLOW__COSMOS__ENABLE_CACHE", "False")

    import cosmos.settings
    from airflow.models import DagBag

    cosmos.settings.enable_cache = False
    return DagBag(dag_folder=str(dag_folder), include_examples=False)


def _require_dbt_exe() -> str:
    exe = find_dbt_executable(None)
    assert exe is not None, "dbt-core v1 executable is required to compile target/manifest.json"
    return exe


def _approve_proposals(proposals_dir: Path) -> None:
    for prop_file in sorted(proposals_dir.glob("*.yml")):
        approve_proposal_file(prop_file)


@dataclass(frozen=True)
class _Deployment:
    dbt_dir: Path
    dags_dir: Path
    profiles_yml: Path
    dbt_exe: str
    target_name: str = "dagbag"

    def convert_args(self) -> list[str]:
        return [
            "--dbt-dir",
            str(self.dbt_dir),
            "--airflow-dags-dir",
            str(self.dags_dir),
            "--airflow-dbt-project-path",
            str(self.dbt_dir),
            "--airflow-dbt-executable",
            self.dbt_exe,
            "--airflow-profiles-yml",
            str(self.profiles_yml),
            "--airflow-dbt-target",
            self.target_name,
        ]


def _deployment(work_dir: Path) -> _Deployment:
    return _Deployment(
        dbt_dir=work_dir / "deployed" / "dbt_project",
        dags_dir=work_dir / "deployed" / "airflow_dags",
        profiles_yml=work_dir / "deployed" / "dbt_profiles" / "profiles.yml",
        dbt_exe=os.path.abspath(_require_dbt_exe()),
    )


def _compile_dbt_manifest(deploy: _Deployment) -> str:
    profiles_dir = deploy.profiles_yml.parent
    profiles_dir.mkdir(parents=True, exist_ok=True)
    project_cfg = yaml.safe_load(
        (deploy.dbt_dir / "dbt_project.yml").read_text(encoding="utf-8")
    )
    profile_name = str(project_cfg["profile"])
    assert profile_name == "corporate_dwh"
    deploy.profiles_yml.write_text(
        yaml.safe_dump(
            {
                profile_name: {
                    "target": deploy.target_name,
                    "outputs": {
                        deploy.target_name: {
                            "type": "duckdb",
                            "path": str(profiles_dir / "dagbag_test.duckdb"),
                            "schema": "dbt_target",
                            "threads": 1,
                        }
                    },
                }
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    base = ["--project-dir", str(deploy.dbt_dir), "--profiles-dir", str(profiles_dir)]
    deps = subprocess.run(
        [deploy.dbt_exe, "deps", *base],
        env=DBT_OFFLINE_ENV,
        capture_output=True,
        text=True,
        check=False,
    )
    assert deps.returncode == 0, f"dbt deps failed:\n{deps.stdout}\n{deps.stderr}"

    parse = subprocess.run(
        [deploy.dbt_exe, "parse", "--no-partial-parse", "--target", deploy.target_name, *base],
        env=DBT_OFFLINE_ENV,
        capture_output=True,
        text=True,
        check=False,
    )
    assert parse.returncode == 0, f"dbt parse failed:\n{parse.stdout}\n{parse.stderr}"
    assert (deploy.dbt_dir / "target" / "manifest.json").is_file()
    return profile_name


def _write_dag_manifests(
    deploy: _Deployment, dags_dir: Path | None = None, *, expect_problems: bool = False
) -> dict[str, Any]:
    out = io.StringIO()
    with redirect_stdout(out):
        rc = main(
            ["dag-manifests", "--dbt-dir", str(deploy.dbt_dir), "--airflow-dags-dir",
             str(dags_dir or deploy.dags_dir), "--format", "json"]
        )
    report = json.loads(out.getvalue())
    assert rc == (1 if expect_problems else 0), f"dag-manifests problems: {report['problems']}"
    return report


def _assert_staging_gate(dag: Any, group: str) -> None:
    gate = dag.get_task("shared_staging_gate")
    assert type(gate).__name__ == "PythonSensor"
    members = {t for t in dag.task_ids if t.startswith(f"{group}.")}
    roots = {t for t in members if not dag.get_task(t).upstream_task_ids & members}
    assert roots, (roots, gate.downstream_task_ids)
    assert roots <= gate.downstream_task_ids, (roots, gate.downstream_task_ids)


def _generated_dags(deploy: _Deployment) -> list[Path]:
    dag_files = sorted(deploy.dags_dir.glob("dag_*.py"))
    assert dag_files, f"No generated DAG files found in {deploy.dags_dir}"
    assert not (deploy.dags_dir / "airflow").exists()
    for dag_file in dag_files:
        content = dag_file.read_text(encoding="utf-8")
        assert f"DBT_PROJECT_PATH = Path({str(deploy.dbt_dir)!r})" in content
        assert f"DBT_EXECUTABLE_PATH = {str(deploy.dbt_exe)!r}" in content
        assert f"Path({str(deploy.profiles_yml)!r})" in content
        assert f"target_name={str(deploy.target_name)!r}" in content
        assert "/opt/airflow/" not in content
    return dag_files


def _convert_fixtures(
    xml_paths: list[Path],
    work_dir: Path,
    capsys: pytest.CaptureFixture[str],
    *,
    expect_clean: bool = False,
) -> tuple[Path, Path, _Deployment]:
    ir_dir = work_dir / "ir"
    proposals_dir = work_dir / "proposals"
    state_db = work_dir / "state.db"
    deploy = _deployment(work_dir)

    rc_ingest = main(
        [
            "ingest",
            "--input",
            *[str(p) for p in xml_paths],
            "--params",
            str(PAR_FILE),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
        ]
    )
    assert rc_ingest == 0, capsys.readouterr()
    capsys.readouterr()

    rc_propose = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(proposals_dir),
            "--state-db",
            str(state_db),
        ]
    )
    assert rc_propose == 0, capsys.readouterr()
    capsys.readouterr()

    _approve_proposals(proposals_dir)

    rc_convert = main(
        [
            "convert",
            "--proposal",
            str(proposals_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            *deploy.convert_args(),
            "--mode",
            "deterministic",
            "--packages-mode",
            "local",
            "--schema-freeze",
            "true",
            "--state-db",
            str(state_db),
        ]
    )
    out = capsys.readouterr()
    if expect_clean:
        assert rc_convert == 0, f"convert failed (rc={rc_convert}):\n{out.out}\n{out.err}"
    return ir_dir, proposals_dir, deploy


def _assert_non_empty_task_groups(dag: Any) -> None:
    for group_id in dag.task_group_dict:
        group_tasks = [tid for tid in dag.task_ids if tid.startswith(f"{group_id}.")]
        assert group_tasks, f"DAG {dag.dag_id} task group {group_id!r} contains 0 tasks"


def test_airflow_dagbag_imports_four_core_informatica_fixtures(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    fixtures = [
        INFA_FIXTURES / "wf_m_employees_load.XML",
        INFA_FIXTURES / "hhs_comptime.xml",
        INFA_FIXTURES / "hhs_pay_calendar.xml",
        INFA_FIXTURES / "hhs_ehrp2biis_update.xml",
    ]
    _, _, deploy = _convert_fixtures(fixtures, tmp_path, capsys)
    _compile_dbt_manifest(deploy)
    assert len(_generated_dags(deploy)) == 4
    report = _write_dag_manifests(deploy, expect_problems=True)
    assert [(p["dag_file"], p["group"]) for p in report["problems"]] == [
        ("dag_wf_comptime.py", "s_comptime_load_comp_time_daily_tbl")
    ]
    assert "needs pay_period, which no DAG builds" in report["problems"][0]["message"]

    dagbag = _load_dagbag(deploy.dags_dir)
    assert [Path(p).name for p in dagbag.import_errors] == ["dag_wf_comptime.py"]
    assert "needs pay_period" in next(iter(dagbag.import_errors.values()))
    assert set(dagbag.dags) == {
        "wf_ehrp2biis_update",
        "wf_m_employees_load",
        "wf_pay_calendar",
        "inf2dbt__shared_staging",
    }

    pay_cal = dagbag.dags["wf_pay_calendar"]
    assert {
        "informatica_fail_closed_guard",
        "informatica_fail_parent_watcher",
        "email_pay_calendar",
    } <= set(pay_cal.task_ids)
    assert not any("stg_ora_biis__pay_period" in t for t in pay_cal.task_ids)
    _assert_non_empty_task_groups(pay_cal)

    for blocked_dag_id, session_task in (
        ("wf_ehrp2biis_update", "s_m_ehrp2biis_update"),
        ("wf_m_employees_load", "s_m_employees_load"),
    ):
        dag = dagbag.dags[blocked_dag_id]
        assert {
            "informatica_fail_closed_guard",
            "informatica_fail_parent_watcher",
            session_task,
        } == set(dag.task_ids)


def test_airflow_dagbag_imports_clean_mixed_workflow_with_offload_and_shared_staging(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _, _, deploy = _convert_fixtures([INFA_FIXTURES / "hhs_comptime.xml"], tmp_path, capsys)
    _compile_dbt_manifest(deploy)
    _generated_dags(deploy)
    report = _write_dag_manifests(deploy)
    assert report["shared_staging_views"] == 1

    dagbag = _load_dagbag(deploy.dags_dir)
    assert dagbag.import_errors == {}
    assert set(dagbag.dags) == {"wf_comptime", "inf2dbt__shared_staging"}
    comptime = dagbag.dags["wf_comptime"]
    assert comptime.catchup is False
    assert "informatica_fail_closed_guard" not in comptime.task_ids
    assert {
        "s_comptime_current_pay_period",
        "s_comptime_build_message_counters",
        "email_comptime_complete",
        "informatica_fail_parent_watcher",
        "s_comptime_load_comp_time_daily_tbl.int_comptime_load_comp_time_daily_tbl__staged_run",
        "s_comptime_load_comp_time_daily_tbl.comp_time_daily_tbl_run",
    } <= set(comptime.task_ids)
    assert not any("stg_flatfile__u0287d01" in t for t in comptime.task_ids)
    _assert_staging_gate(comptime, "s_comptime_load_comp_time_daily_tbl")
    _assert_non_empty_task_groups(comptime)


def test_airflow_dagbag_imports_clean_single_session_dbt_dag_and_dbt_vars(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    raw = (INFA_FIXTURES / "wf_m_employees_load.XML").read_text(encoding="windows-1252")
    patched = raw.replace('EXPRESSION ="MD5(department_nm)"', 'EXPRESSION ="LENGTH(department_nm)"')
    assert patched != raw
    clean_xml = tmp_path / "wf_m_employees_load.XML"
    clean_xml.write_text(patched, encoding="windows-1252")

    ir_dir, proposals_dir, deploy = _convert_fixtures(
        [clean_xml], tmp_path / "work", capsys, expect_clean=True
    )
    profile_name = _compile_dbt_manifest(deploy)

    [cli_dag] = _generated_dags(deploy)
    assert cli_dag.name == "dag_wf_m_employees_load.py"
    report = _write_dag_manifests(deploy)
    assert report["shared_staging_views"] == 1
    assert "DbtTaskGroup(" in cli_dag.read_text(encoding="utf-8")

    dagbag = _load_dagbag(deploy.dags_dir)
    assert dagbag.import_errors == {}
    assert set(dagbag.dags) == {"wf_m_employees_load", "inf2dbt__shared_staging"}
    dag = dagbag.dags["wf_m_employees_load"]
    expected_tasks = {
        "s_m_employees_load.dim_party_run",
        "s_m_employees_load.dim_departments.run",
        "s_m_employees_load.dim_departments.test",
    }
    assert expected_tasks <= set(dag.task_ids)
    assert not any("int_employees_load__enriched" in t for t in dag.task_ids), dag.task_ids
    assert not any("stg_hr__employees" in t for t in dag.task_ids), dag.task_ids
    _assert_staging_gate(dag, "s_m_employees_load")
    staging = dagbag.dags["inf2dbt__shared_staging"]
    assert staging.task_ids == ["build_shared_staging_views"]

    proposal = load_proposals(proposals_dir)[0]
    _, workflows = load_ir_directory(ir_dir)
    emitted = emit_cosmos_dag(
        proposal,
        workflows[0],
        dbt_project_path=str(deploy.dbt_dir),
        dbt_executable_path=deploy.dbt_exe,
        profile_name=profile_name,
        target_name=deploy.target_name,
        profiles_yml_path=str(deploy.profiles_yml),
        dbt_vars={"run_date": "2026-01-01"},
    )
    direct_dir = tmp_path / "direct_dag"
    direct_dir.mkdir()
    (direct_dir / emitted.relative_path.name).write_text(emitted.content, encoding="utf-8")
    _write_dag_manifests(deploy, direct_dir)

    direct_bag = _load_dagbag(direct_dir)
    assert direct_bag.import_errors == {}
    assert set(direct_bag.dags) == {"wf_m_employees_load"}
    assert expected_tasks <= set(direct_bag.dags["wf_m_employees_load"].task_ids)


@pytest.mark.parametrize(
    ("fixture_name", "expected_dag_id"),
    [
        ("hhs_pseudossn.xml", "wf_pseudossn"),
        ("hhs_les.xml", "wf_les"),
        ("hhs_cpm.xml", "wf_cpm"),
    ],
)
def test_airflow_dagbag_imports_large_hhs_fixtures(
    fixture_name: str,
    expected_dag_id: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _, _, deploy = _convert_fixtures([INFA_FIXTURES / fixture_name], tmp_path, capsys)
    _compile_dbt_manifest(deploy)
    _generated_dags(deploy)
    _write_dag_manifests(deploy)

    dagbag = _load_dagbag(deploy.dags_dir)
    assert dagbag.import_errors == {}
    assert set(dagbag.dags) - {"inf2dbt__shared_staging"} == {expected_dag_id}

    dag = dagbag.dags[expected_dag_id]
    assert {"informatica_fail_closed_guard", "informatica_fail_parent_watcher"} <= set(
        dag.task_ids
    )
    _assert_non_empty_task_groups(dag)


def test_airflow_dagbag_imports_status_gate_command_and_dbt_vars_mixed_dag(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    raw = (INFA_FIXTURES / "wf_m_employees_load.XML").read_text(encoding="windows-1252")
    clean_xml = tmp_path / "wf_m_employees_load.XML"
    clean_xml.write_text(
        raw.replace('EXPRESSION ="MD5(department_nm)"', 'EXPRESSION ="LENGTH(department_nm)"'),
        encoding="windows-1252",
    )
    _, _, deploy = _convert_fixtures(
        [clean_xml], tmp_path / "work", capsys, expect_clean=True
    )
    profile_name = _compile_dbt_manifest(deploy)

    workflow = WorkflowIR(
        source_file="wf_mixed_gate.xml",
        source_sha256="a" * 64,
        folder_name="Conversion_From_Infa",
        workflow_name="wf_mixed_gate",
        tasks=[
            WorkflowTaskIR(instance_name="Start", task_type="Start"),
            WorkflowTaskIR(
                instance_name="s_employees",
                task_type="Session",
                mapping_name="m_employees_load",
                attributes={"FAIL_PARENT_IF_INSTANCE_FAILS": "NO"},
            ),
            WorkflowTaskIR(
                instance_name="cmd_on_failure",
                task_type="Command",
                attributes={"command:1": "echo 'notify failure'"},
            ),
        ],
        links=[
            WorkflowLinkIR(from_task="Start", to_task="s_employees", condition=None),
            WorkflowLinkIR(
                from_task="s_employees",
                to_task="cmd_on_failure",
                condition="$s_employees.Status = FAILED",
            ),
        ],
    )
    replacement = "echo '{{ conn.prod_dwh.password }}' > /dev/null"
    proposal = HierarchyProposal(
        workflow_name="wf_mixed_gate",
        folder_name="Conversion_From_Infa",
        command_tasks=[
            CommandTaskSpec(
                instance_name="cmd_on_failure",
                override_key="Conversion_From_Infa/wf_mixed_gate/cmd_on_failure",
                replacement_command=replacement,
                manifest_path=Path("offload") / "wf_mixed_gate_offload.yml",
            )
        ],
        models=[
            ProposedModel(
                model_name="stg_hr__employees",
                layer="staging",
                relative_path=Path("models/staging/hr/stg_hr__employees.sql"),
                materialization="view",
                source_mapping="m_employees_load",
                upstream_refs=[],
                tags=["wf_mixed_gate"],
            ),
            ProposedModel(
                model_name="dim_party",
                layer="marts",
                relative_path=Path("models/marts/conversion_from_infa/dim_party.sql"),
                materialization="table",
                source_mapping="m_employees_load",
                upstream_refs=["stg_hr__employees"],
                tags=["wf_mixed_gate"],
            ),
        ],
    )
    emitted = emit_cosmos_dag(
        proposal,
        workflow,
        dbt_project_path=str(deploy.dbt_dir),
        dbt_executable_path=deploy.dbt_exe,
        profile_name=profile_name,
        target_name=deploy.target_name,
        profiles_yml_path=str(deploy.profiles_yml),
        dbt_vars={"batch_id": "42"},
    )
    dags_dir = tmp_path / "dags"
    dags_dir.mkdir()
    (dags_dir / emitted.relative_path.name).write_text(emitted.content, encoding="utf-8")
    _write_dag_manifests(deploy, dags_dir)

    dagbag = _load_dagbag(dags_dir)
    assert dagbag.import_errors == {}
    assert set(dagbag.dags) == {"wf_mixed_gate"}

    dag = dagbag.dags["wf_mixed_gate"]
    assert not any("stg_hr__employees" in t for t in dag.task_ids), dag.task_ids
    _assert_staging_gate(dag, "s_employees")
    assert {
        "s_employees.dim_party_run",
        "cmd_on_failure__link_gate",
        "cmd_on_failure",
        "informatica_fail_parent_watcher",
    } <= set(dag.task_ids)
    assert "informatica_fail_closed_guard" not in dag.task_ids
    gate_task = dag.get_task("cmd_on_failure__link_gate")
    assert "cmd_on_failure" in gate_task.downstream_task_ids
    cmd_task = dag.get_task("cmd_on_failure")
    assert "informatica_fail_parent_watcher" in cmd_task.downstream_task_ids
    assert tuple(cmd_task.template_fields) == ()
    cmd_task.render_template_fields(context={})
    assert cmd_task.bash_command == replacement
