from __future__ import annotations

import ast
from pathlib import Path

import pytest
from signing_helpers import cli_approve

from inf2dbt.cli import main
from inf2dbt.convert.cosmos_emitter import emit_cosmos_dag
from inf2dbt.models.proposal import HierarchyProposal

REPO_ROOT = Path(__file__).resolve().parents[5]
EHRP_XML = REPO_ROOT / "tests" / "fixtures" / "informatica" / "hhs_ehrp2biis_update.xml"
DEPLOY_ARGS = [
    "--airflow-dbt-project-path", "/srv/dwh/dbt/pilot_project",
    "--airflow-dbt-executable", "/srv/venvs/dbt-1.12/bin/dbt",
    "--airflow-profiles-yml", "/srv/dwh/dbt_profiles/profiles.yml",
    "--airflow-dbt-target", "pilot",
]


def _run(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str]:
    rc = main(list(argv))
    captured = capsys.readouterr()
    return rc, captured.err


def _prepare(work: Path, capsys: pytest.CaptureFixture[str]) -> list[str]:
    rc, err = _run(
        capsys, "ingest", "--input", str(EHRP_XML), "--out-ir", str(work / "ir"),
        "--state-db", str(work / "state.db"),
    )
    assert rc == 0, err
    rc, err = _run(
        capsys, "propose", "--ir-dir", str(work / "ir"), "--out-proposal",
        str(work / "proposals"), "--state-db", str(work / "state.db"),
    )
    assert rc == 0, err
    rc = cli_approve(
        main,
        [
            "approve", "--proposal", str(work / "proposals"),
            "--state-db", str(work / "state.db"),
        ],
    )
    err = capsys.readouterr().err
    assert rc == 0, err
    return [
        "convert", "--proposal", str(work / "proposals"), "--ir-dir", str(work / "ir"),
        "--dbt-dir", str(work / "dbt"), "--target-dialect", "duckdb",
        "--packages-mode", "local", "--state-db", str(work / "state.db"),
    ]


def test_convert_flags_set_every_deployment_path_and_dags_dir_layout(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    convert = _prepare(tmp_path, capsys)
    dags_dir = tmp_path / "airflow_dags"
    _run(capsys, *convert, "--airflow-dags-dir", str(dags_dir), *DEPLOY_ARGS)

    assert sorted(p.name for p in dags_dir.iterdir()) == [
        "dag_wf_ehrp2biis_update.py",
        "shared_staging_dag.py",
    ]
    staging = (dags_dir / "shared_staging_dag.py").read_text(encoding="utf-8")
    assert "DBT_PROJECT_PATH = Path('/srv/dwh/dbt/pilot_project')" in staging
    assert "DBT_EXECUTABLE_PATH = '/srv/venvs/dbt-1.12/bin/dbt'" in staging
    assert "PROFILES_YML_PATH = Path('/srv/dwh/dbt_profiles/profiles.yml')" in staging
    assert "TARGET_NAME = 'pilot'" in staging
    assert not (tmp_path / "dbt" / "airflow").exists()
    dag = (dags_dir / "dag_wf_ehrp2biis_update.py").read_text(encoding="utf-8")
    ast.parse(dag)
    assert "DBT_PROJECT_PATH = Path('/srv/dwh/dbt/pilot_project')" in dag
    assert "DBT_EXECUTABLE_PATH = '/srv/venvs/dbt-1.12/bin/dbt'" in dag
    assert "profiles_yml_filepath=Path('/srv/dwh/dbt_profiles/profiles.yml')" in dag
    assert "target_name='pilot'" in dag
    assert "/opt/airflow/" not in dag


def test_convert_defaults_are_the_documented_paths(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    convert = _prepare(tmp_path, capsys)
    _run(capsys, *convert)
    dag = (tmp_path / "dbt" / "airflow" / "dags" / "dag_wf_ehrp2biis_update.py").read_text(
        encoding="utf-8"
    )
    assert "DBT_PROJECT_PATH = Path('/opt/airflow/dbt/enterprise_dwh')" in dag
    assert "DBT_EXECUTABLE_PATH = '/opt/airflow/venvs/dbt-core-v1/bin/dbt'" in dag
    assert "profiles_yml_filepath=Path('/opt/airflow/dbt/profiles/profiles.yml')" in dag
    assert "target_name='prod'" in dag


@pytest.mark.parametrize(
    ("flag", "value", "message"),
    [
        ("--airflow-dbt-project-path", "dbt/project", "plain absolute POSIX path"),
        ("--airflow-dbt-project-path", "/srv/dbt/../etc", "no '..'"),
        ("--airflow-dbt-project-path", '/srv/dbt"); import os; ("', "plain absolute POSIX path"),
        ("--airflow-dbt-executable", "/srv/my venv/bin/dbt", "plain absolute POSIX path"),
        ("--airflow-profiles-yml", "/srv/dbt/prod_profiles.yml", "file called profiles.yml"),
        ("--airflow-profiles-yml", "relative/profiles.yml", "plain absolute POSIX path"),
        ("--airflow-dbt-target", "prod target", "plain name"),
        ("--airflow-dbt-target", "{{ var }}", "plain name"),
    ],
)
def test_convert_refuses_unsafe_deployment_values_before_writing(
    flag: str,
    value: str,
    message: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as exc:
        main([
            "convert", "--proposal", str(tmp_path / "p"), "--dbt-dir", str(tmp_path / "dbt"),
            "--target-dialect", "duckdb", flag, value,
        ])
    assert exc.value.code == 2
    assert message in capsys.readouterr().err
    assert not (tmp_path / "dbt").exists()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"dbt_project_path": "relative/dbt"},
        {"dbt_executable_path": "/opt/dbt bin/dbt"},
        {"profiles_yml_path": "/opt/airflow/dbt/profiles/prod.yml"},
        {"target_name": "prod'"},
    ],
)
def test_emitter_fails_closed_on_unsafe_deployment_values(kwargs: dict[str, str]) -> None:
    prop = HierarchyProposal(workflow_name="wf_x", folder_name="F")
    with pytest.raises(ValueError):
        emit_cosmos_dag(prop, None, **kwargs)
