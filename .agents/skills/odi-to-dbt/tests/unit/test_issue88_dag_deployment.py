from __future__ import annotations

import ast
import json
from pathlib import Path

import pytest
from signing_helpers import sign_proposal

from odi2dbt.cli import main
from odi2dbt.models.proposal import HierarchyProposal

REPO_ROOT = Path(__file__).resolve().parents[5]
PKG_XML = REPO_ROOT / "tests" / "fixtures" / "odi" / "odi_pkg_single_mapping.xml"
DAG_NAME = "dag_new_package.py"
DEPLOY_ARGS = [
    "--airflow-dbt-project-path", "/srv/dwh/dbt/odi_pilot",
    "--airflow-dbt-executable", "/srv/venvs/dbt-1.12/bin/dbt",
    "--airflow-profiles-yml", "/srv/dwh/dbt_profiles/profiles.yml",
    "--airflow-dbt-target", "pilot",
]


def _prepare(work: Path, capsys: pytest.CaptureFixture[str]) -> list[str]:
    db = str(work / "state.db")
    assert main(["ingest", "--input", str(PKG_XML), "--out-ir", str(work / "ir"),
                 "--state-db", db]) == 0
    assert main(["propose", "--ir-dir", str(work / "ir"), "--out-proposal",
                 str(work / "proposals"), "--target-dialect", "duckdb", "--state-db", db]) == 0
    for pf in (work / "proposals").glob("*.yml"):
        prop = HierarchyProposal.from_yaml(pf)
        prop = prop.model_copy(
            update={
                "models": [
                    m.model_copy(
                        update={
                            "review_blockers": [],
                            "materialization": (
                                "table" if m.materialization == "unresolved" else m.materialization
                            ),
                        }
                    )
                    for m in prop.models
                ]
            }
        )
        pf.write_text(sign_proposal(prop, ir_dir=work / "ir").to_yaml(), encoding="utf-8")
    capsys.readouterr()
    return [
        "convert", "--proposal", str(work / "proposals"), "--ir-dir", str(work / "ir"),
        "--dbt-dir", str(work / "dbt"), "--target-dialect", "duckdb",
        "--packages-mode", "local", "--state-db", db,
    ]


def test_convert_flags_set_every_deployment_path_and_dags_dir_layout(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    convert = _prepare(tmp_path, capsys)
    dags_dir = tmp_path / "airflow_dags"
    rc = main([*convert, "--airflow-dags-dir", str(dags_dir), *DEPLOY_ARGS])
    assert rc == 0, capsys.readouterr()

    assert sorted(p.name for p in dags_dir.iterdir()) == [DAG_NAME, "shared_staging_dag.py"]
    assert not (tmp_path / "dbt" / "airflow").exists()
    dag = (dags_dir / DAG_NAME).read_text(encoding="utf-8")
    ast.parse(dag)
    assert "DBT_PROJECT_PATH = Path('/srv/dwh/dbt/odi_pilot')" in dag
    assert "DBT_EXECUTABLE_PATH = '/srv/venvs/dbt-1.12/bin/dbt'" in dag
    assert "PROFILES_YML_PATH = Path('/srv/dwh/dbt_profiles/profiles.yml')" in dag
    assert "target_name='pilot'" in dag
    assert "/opt/airflow/" not in dag


def test_dags_dir_inside_the_dbt_dir_is_not_reported_as_orphan(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    convert = _prepare(tmp_path, capsys)
    dags_dir = tmp_path / "dbt" / "airflow" / "dags"
    rc = main([*convert, "--airflow-dags-dir", str(dags_dir), "--format", "json"])
    out = capsys.readouterr().out
    assert rc == 0, out
    assert (dags_dir / DAG_NAME).is_file()
    assert not (dags_dir / "airflow").exists()
    rc = main([*convert, "--airflow-dags-dir", str(dags_dir), "--format", "json"])
    payload = json.loads(capsys.readouterr().out)
    assert rc == 0, payload
    assert payload["orphaned_files"] == []


def test_convert_defaults_are_the_documented_paths(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    convert = _prepare(tmp_path, capsys)
    assert main(convert) == 0, capsys.readouterr()
    dag = (tmp_path / "dbt" / "airflow" / "dags" / DAG_NAME).read_text(encoding="utf-8")
    assert "DBT_PROJECT_PATH = Path('/opt/airflow/dbt/odi_migrated')" in dag
    assert "DBT_EXECUTABLE_PATH = '/opt/airflow/venvs/dbt-core-v1/bin/dbt'" in dag
    assert "PROFILES_YML_PATH = Path('/opt/airflow/dbt/profiles/profiles.yml')" in dag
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
