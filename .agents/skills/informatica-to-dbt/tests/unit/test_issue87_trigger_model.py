from __future__ import annotations

import ast
import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import ValidationError
from signing_helpers import cli_approve

from inf2dbt.cli import main
from inf2dbt.models.proposal import TriggerSpec

REPO_ROOT = Path(__file__).resolve().parents[5]
EHRP_XML = REPO_ROOT / "tests" / "fixtures" / "informatica" / "hhs_ehrp2biis_update.xml"
LEGACY_PREFIX = "RECURRING (ENDOPTIONS_ENDTYPE=RUNFOREVER"


def _cli(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    rc = main(list(argv))
    captured = capsys.readouterr()
    return rc, captured.out, captured.err


def _ingest(work: Path, capsys: pytest.CaptureFixture[str]) -> None:
    rc, _, err = _cli(
        capsys,
        "ingest", "--input", str(EHRP_XML), "--out-ir", str(work / "ir"),
        "--state-db", str(work / "state.db"),
    )
    assert rc == 0, err


def _propose(work: Path, capsys: pytest.CaptureFixture[str], *extra: str) -> str:
    rc, md, err = _cli(
        capsys,
        "propose", "--ir-dir", str(work / "ir"), "--out-proposal", str(work / "proposals"),
        "--state-db", str(work / "state.db"), "--format", "md", "--force", *extra,
    )
    assert rc == 0, err
    return md


def _approve_convert(
    work: Path, capsys: pytest.CaptureFixture[str]
) -> tuple[dict[str, Any], str]:
    rc = cli_approve(
        main,
        [
            "approve", "--proposal", str(work / "proposals"),
            "--state-db", str(work / "state.db"),
        ],
    )
    err = capsys.readouterr().err
    assert rc == 0, err
    _, out, _ = _cli(
        capsys,
        "convert", "--proposal", str(work / "proposals"), "--ir-dir", str(work / "ir"),
        "--dbt-dir", str(work / "dbt"), "--target-dialect", "duckdb", "--packages-mode", "local",
        "--state-db", str(work / "state.db"), "--format", "json",
    )
    dag = (work / "dbt" / "airflow" / "dags" / "dag_wf_ehrp2biis_update.py").read_text(
        encoding="utf-8"
    )
    ast.parse(dag)
    return json.loads(out), dag


def _proposal_file(work: Path) -> Path:
    return next((work / "proposals").glob("*.yml"))


def _diags(payload: dict[str, Any], code: str) -> list[dict[str, Any]]:
    return [d for d in payload.get("diagnostics", []) if d["code"] == code]


def test_external_scheduler_default_shows_and_documents_the_legacy_schedule(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _ingest(tmp_path, capsys)
    md = _propose(tmp_path, capsys)
    assert "### Trigger (reviewer decides)" in md
    assert "| `trigger.model` | `external_scheduler` |" in md
    assert LEGACY_PREFIX in md
    assert "| Exact Airflow translation (`trigger.airflow_schedule`) | `0 12 * * *` |" in md

    trigger = yaml.safe_load(_proposal_file(tmp_path).read_text(encoding="utf-8"))["trigger"]
    assert trigger["model"] == "external_scheduler"
    assert trigger["legacy_schedule"].startswith(LEGACY_PREFIX)
    assert "STARTOPTIONS_STARTTIME=12:00" in trigger["legacy_schedule"]
    assert trigger["airflow_schedule"] == "0 12 * * *"
    assert trigger["max_active_runs"] == 1

    payload, dag = _approve_convert(tmp_path, capsys)
    [info] = _diags(payload, "INF-DAG-008")
    assert info["severity"] == "INFO"
    assert "STARTOPTIONS_STARTTIME=12:00" in info["message"]
    assert "schedule=None," in dag
    assert "max_active_runs=1," in dag
    assert "doc_md=DAG_DOC_MD," in dag
    assert f"LEGACY_SCHEDULE = {trigger['legacy_schedule']!r}" in dag
    assert "TRIGGER_MODEL = 'external_scheduler'" in dag


def test_airflow_schedule_carries_the_legacy_schedule_over_in_the_reviewed_time_zone(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _ingest(tmp_path, capsys)
    _propose(
        tmp_path, capsys, "--trigger-model", "airflow_schedule",
        "--schedule-timezone", "America/New_York",
    )
    payload, dag = _approve_convert(tmp_path, capsys)
    assert not _diags(payload, "INF-DAG-006")
    assert not _diags(payload, "INF-DAG-008")
    assert "schedule='0 12 * * *'," in dag
    assert "import pendulum" in dag
    assert "start_date=pendulum.datetime(2026, 1, 1, tz='America/New_York')," in dag

    prop_file = _proposal_file(tmp_path)
    doc = yaml.safe_load(prop_file.read_text(encoding="utf-8"))
    doc["trigger"]["max_active_runs"] = 3
    prop_file.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
    _, dag = _approve_convert(tmp_path, capsys)
    assert "max_active_runs=3," in dag


def test_airflow_schedule_without_time_zone_fails_closed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _ingest(tmp_path, capsys)
    _propose(tmp_path, capsys, "--trigger-model", "airflow_schedule")
    payload, dag = _approve_convert(tmp_path, capsys)
    [problem] = _diags(payload, "INF-DAG-006")
    assert "trigger.timezone" in problem["message"]
    assert "informatica_fail_closed_guard" in dag
    assert "schedule=None," in dag


@pytest.mark.parametrize("bad", ["Mars/Olympus", "../etc/passwd", " UTC", "Europe/Istanbul\n"])
def test_trigger_timezone_must_be_an_iana_name(bad: str) -> None:
    with pytest.raises(ValidationError, match="IANA time zone"):
        TriggerSpec(timezone=bad)


def test_trigger_max_active_runs_must_be_positive() -> None:
    with pytest.raises(ValidationError):
        TriggerSpec(max_active_runs=0)
