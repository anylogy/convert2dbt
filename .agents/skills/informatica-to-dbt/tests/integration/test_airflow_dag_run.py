from __future__ import annotations

import base64
import importlib.util
import os
import re
import shutil
import sqlite3
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest
from test_airflow_dagbag_import import (
    _compile_dbt_manifest,
    _convert_fixtures,
    _Deployment,
    _generated_dags,
    _write_dag_manifests,
)
from test_sample_data_parity import (
    _assert_table_parity,
    _employees_xml_with_string_dept_id,
    _load_employees_duckdb,
)

from inf2dbt.validate.dbt_validator import find_dbt_executable

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_AIRFLOW_DAG_TESTS") != "1",
    reason=(
        "Airflow DAG execution tests are optional and off by default; "
        "set RUN_AIRFLOW_DAG_TESTS=1 to run them."
    ),
)

SHARED_STAGING_DAG_ID = "inf2dbt__shared_staging"
MAPPING_DAG_ID = "wf_m_employees_load"
BROKEN_MODEL = "dim_departments"
_FERNET_KEY = base64.urlsafe_b64encode(b"airflow-dag-run-test-key-32bytes").decode()
MIGRATE_TIMEOUT_SECONDS = 120
DAG_TEST_TIMEOUT_SECONDS = 300
_REF_RE = re.compile(r"\{\{\s*ref\(\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}")


def _require_runtime_deps() -> str:
    missing = [pkg for pkg in ("airflow", "cosmos") if importlib.util.find_spec(pkg) is None]
    assert not missing, f"RUN_AIRFLOW_DAG_TESTS=1 but missing packages: {', '.join(missing)}"
    dbt_exe = find_dbt_executable(None)
    assert dbt_exe is not None, "RUN_AIRFLOW_DAG_TESTS=1 but dbt executable was not found"
    sibling = Path(sys.executable).with_name("airflow")
    if sibling.is_file() and os.access(sibling, os.X_OK):
        airflow_exe = str(sibling)
    else:
        airflow_exe = shutil.which("airflow")
    assert airflow_exe is not None, "RUN_AIRFLOW_DAG_TESTS=1 but airflow CLI was not found"
    return airflow_exe


def _output_tail(stdout: str | bytes | None, stderr: str | bytes | None, lines: int = 60) -> str:
    def _text(value: str | bytes | None) -> str:
        if value is None:
            return ""
        return value.decode("utf-8", errors="replace") if isinstance(value, bytes) else value

    combined = f"{_text(stdout)}\n{_text(stderr)}".strip()
    return "\n".join(combined.splitlines()[-lines:])


def _airflow_env(airflow_home: Path, dags_dir: Path) -> dict[str, str]:
    return {
        **os.environ,
        "DO_NOT_TRACK": "1",
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DBT_VERSION_CHECK": "false",
        "DBT_DISABLE_VERSION_CHECK": "true",
        "AIRFLOW_HOME": str(airflow_home),
        "AIRFLOW__CORE__DAGS_FOLDER": str(dags_dir),
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{airflow_home / 'airflow.db'}",
        # Each airflow command is its own process: without one fixed key, a later process cannot
        # decrypt the Variable that the shared staging DAG wrote, and its gate waits forever.
        "AIRFLOW__CORE__FERNET_KEY": _FERNET_KEY,
        "AIRFLOW__CORE__UNIT_TEST_MODE": "False",
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__CORE__PARALLELISM": "1",
        "AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG": "1",
        "AIRFLOW__COSMOS__ENABLE_CACHE": "False",
    }


def _airflow_db_migrate(airflow_exe: str, env: dict[str, str]) -> None:
    try:
        proc = subprocess.run(
            [airflow_exe, "db", "migrate"],
            env=env,
            capture_output=True,
            text=True,
            timeout=MIGRATE_TIMEOUT_SECONDS,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        tail = _output_tail(exc.stdout, exc.stderr)
        raise AssertionError(
            f"airflow db migrate timed out after {MIGRATE_TIMEOUT_SECONDS}s\n{tail}"
        ) from exc
    if proc.returncode != 0:
        tail = _output_tail(proc.stdout, proc.stderr)
        raise AssertionError(f"airflow db migrate failed (rc={proc.returncode})\n{tail}")


def _read_dag_run_state(
    airflow_home: Path, dag_id: str
) -> tuple[str | None, str | None, list[tuple[str, str | None]]]:
    db_path = airflow_home / "airflow.db"
    if not db_path.is_file():
        return None, None, []
    con = sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True)
    try:
        row = con.execute(
            "SELECT run_id, state FROM dag_run WHERE dag_id = ? ORDER BY id DESC LIMIT 1",
            (dag_id,),
        ).fetchone()
        if row is None:
            return None, None, []
        run_id, dag_state = str(row[0]), row[1]
        tasks = con.execute(
            "SELECT task_id, state FROM task_instance "
            "WHERE dag_id = ? AND run_id = ? ORDER BY task_id",
            (dag_id, run_id),
        ).fetchall()
        return run_id, dag_state, [(str(tid), state) for tid, state in tasks]
    except sqlite3.Error as exc:
        return None, f"sqlite_error: {exc}", []
    finally:
        con.close()


def _run_and_verify_dag(
    airflow_exe: str,
    env: dict[str, str],
    airflow_home: Path,
    dag_id: str,
) -> None:
    try:
        proc = subprocess.run(
            [airflow_exe, "dags", "test", dag_id],
            env=env,
            capture_output=True,
            text=True,
            timeout=DAG_TEST_TIMEOUT_SECONDS,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        tail = _output_tail(exc.stdout, exc.stderr)
        raise AssertionError(
            f"airflow dags test {dag_id} timed out after {DAG_TEST_TIMEOUT_SECONDS}s\n{tail}"
        ) from exc

    run_id, dag_state, tasks = _read_dag_run_state(airflow_home, dag_id)
    bad_tasks = [(tid, state) for tid, state in tasks if state != "success"]
    if proc.returncode != 0 or run_id is None or dag_state != "success" or not tasks or bad_tasks:
        tail = _output_tail(proc.stdout, proc.stderr)
        raise AssertionError(
            f"airflow dags test {dag_id} failed: rc={proc.returncode} run_id={run_id!r} "
            f"dag_state={dag_state!r} task_count={len(tasks)} bad_tasks={bad_tasks!r}\n"
            f"--- airflow output (last 60 lines) ---\n{tail}"
        )


def _break_model(model_sql: Path) -> None:
    original = model_sql.read_text(encoding="utf-8")
    refs = sorted(set(_REF_RE.findall(original)))
    assert refs, f"Expected at least one ref() in {model_sql}"
    depends = "\n".join(f"-- depends_on: {{{{ ref('{name}') }}}}" for name in refs)
    model_sql.write_text(
        "{{ config(materialized='table') }}\n"
        f"{depends}\n"
        "select * from no_such_table_for_negative_control\n",
        encoding="utf-8",
    )


def _prepare_project(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    *,
    break_model: bool = False,
) -> tuple[_Deployment, Path, Path]:
    emp_xml = _employees_xml_with_string_dept_id(tmp_path)
    _, _, deploy = _convert_fixtures([emp_xml], tmp_path / "work", capsys, expect_clean=True)
    if break_model:
        matches = sorted((deploy.dbt_dir / "models").rglob(f"{BROKEN_MODEL}.sql"))
        assert len(matches) == 1, f"Expected one {BROKEN_MODEL}.sql, got {matches}"
        _break_model(matches[0])
    _compile_dbt_manifest(deploy)
    _generated_dags(deploy)
    report = _write_dag_manifests(deploy)
    assert report["shared_staging_views"] == 1
    assert report["blocked_groups"] == 0
    assert (deploy.dags_dir / "shared_staging_dag.py").is_file()
    duckdb_path = deploy.profiles_yml.parent / "dagbag_test.duckdb"
    _load_employees_duckdb(duckdb_path)
    airflow_home = tmp_path / "airflow_home"
    airflow_home.mkdir()
    return deploy, duckdb_path, airflow_home


def test_airflow_dag_run_matches_expected_duckdb_rows(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    airflow_exe = _require_runtime_deps()
    deploy, duckdb_path, airflow_home = _prepare_project(tmp_path, capsys)
    env = _airflow_env(airflow_home, deploy.dags_dir)

    _airflow_db_migrate(airflow_exe, env)
    _run_and_verify_dag(airflow_exe, env, airflow_home, SHARED_STAGING_DAG_ID)

    start_utc = datetime.now(UTC)
    _run_and_verify_dag(airflow_exe, env, airflow_home, MAPPING_DAG_ID)
    end_utc = datetime.now(UTC)

    dept_count = _assert_table_parity(
        duckdb_path, "dim_departments", "wf_m_employees_load__dim_departments"
    )
    party_count = _assert_table_parity(
        duckdb_path,
        "dim_party",
        "wf_m_employees_load__dim_party",
        run_window_utc=(start_utc, end_utc),
    )
    assert dept_count == 3
    assert party_count == 11


def test_airflow_dag_run_fails_on_broken_model(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    airflow_exe = _require_runtime_deps()
    deploy, _, airflow_home = _prepare_project(tmp_path, capsys, break_model=True)
    env = _airflow_env(airflow_home, deploy.dags_dir)

    _airflow_db_migrate(airflow_exe, env)
    _run_and_verify_dag(airflow_exe, env, airflow_home, SHARED_STAGING_DAG_ID)

    with pytest.raises(AssertionError, match=rf"bad_tasks=.*{BROKEN_MODEL}[^']*', 'failed'"):
        _run_and_verify_dag(airflow_exe, env, airflow_home, MAPPING_DAG_ID)
