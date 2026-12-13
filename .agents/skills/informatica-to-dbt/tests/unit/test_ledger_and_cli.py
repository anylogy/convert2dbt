from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest
import toon_format

from inf2dbt.cli import main
from inf2dbt.models.diagnostics import ConversionDiagnostic
from inf2dbt.state.ledger import StateLedger


def test_sqlite_ledger_creates_all_tables_and_persists_records(tmp_path: Path) -> None:
    db_path = tmp_path / ".inf2dbt" / "state.db"
    with StateLedger(db_path) as ledger:
        run_id = ledger.start_run("ingest", cli_args={"input": ["wf.xml"]})
        ledger.record_source_artifact(
            run_id,
            artifact_id="F1/m_test",
            source_path="/tmp/wf.xml",
            sha256="abc",
            detected_encoding="Windows-1252",
            object_type="MAPPING",
            folder_name="F1",
            object_name="m_test",
            ir_path="/tmp/ir/F1__m_test.json",
            token_estimate=500,
        )
        ledger.record_diagnostics(
            run_id,
            [
                ConversionDiagnostic.from_code(
                    "INF-ING-001",
                    source_artifact="/tmp/wf.xml",
                    message="Fallback applied",
                )
            ],
        )
        ledger.finish_run(run_id)

        assert len(ledger.list_runs()) == 1
        assert len(ledger.list_source_artifacts(run_id)) == 1
        assert len(ledger.list_diagnostics(run_id=run_id, severity="WARNING")) == 1

    con = sqlite3.connect(str(db_path))
    tables = {
        row[0]
        for row in con.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()
    }
    con.close()
    assert {
        "runs",
        "source_artifacts",
        "assessments",
        "proposals",
        "conversions",
        "diagnostics",
        "reconciliations",
    }.issubset(tables)


def test_cli_ingest_and_assess_toon_roundtrip_on_employees_fixture(
    employees_xml_path: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"
    log_csv = tmp_path / "exec_log.csv"
    log_csv.write_text(
        "WORKFLOW_NAME,MAPPING_NAME,SESSION_NAME,ACTUAL_START,RUN_STATUS_CODE\n"
        "wf_m_employees_load,m_employees_load,s_m_employees_load,2026-11-28 04:00:00,1\n",
        encoding="utf-8",
    )

    rc_ingest = main(
        [
            "ingest",
            "--input",
            str(employees_xml_path),
            "--exec-logs",
            str(log_csv),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "toon",
        ]
    )
    assert rc_ingest == 0
    ingest_out = capsys.readouterr().out
    decoded_ingest = toon_format.decode(ingest_out)
    assert decoded_ingest["files_parsed"] == 1
    assert decoded_ingest["mappings_count"] == 1
    assert decoded_ingest["workflows_count"] == 1
    assert decoded_ingest["mappings"][0]["mapping"] == "m_employees_load"
    assert decoded_ingest["mappings"][0]["encoding"] == "Windows-1252"
    assert decoded_ingest["mappings"][0]["activity"] == "ACTIVE"

    rc_assess = main(
        [
            "assess",
            "--ir-dir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "toon",
            "--fields",
            "mapping,activity,complexity,route,triggers",
        ]
    )
    assert rc_assess == 0
    assess_out = capsys.readouterr().out
    assert (
        "assessments[1]{mapping,activity,complexity,route,triggers}:\n"
        "  m_employees_load,ACTIVE,MEDIUM,DETERMINISTIC,MULTI_TARGET"
        in assess_out
    )
    decoded_assess = toon_format.decode(assess_out)
    assert decoded_assess["assessments"] == [
        {
            "mapping": "m_employees_load",
            "activity": "ACTIVE",
            "complexity": "MEDIUM",
            "route": "DETERMINISTIC",
            "triggers": "MULTI_TARGET",
        }
    ]

    rc_json = main(
        [
            "assess",
            "--ir-dir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
            "--fields",
            "mapping,complexity,route",
        ]
    )
    assert rc_json == 0
    parsed_json = json.loads(capsys.readouterr().out)
    assert parsed_json["assessments"][0] == {
        "mapping": "m_employees_load",
        "complexity": "MEDIUM",
        "route": "DETERMINISTIC",
    }

    rc_md = main(
        [
            "assess",
            "--ir-dir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "md",
            "--fields",
            "mapping,complexity,route",
        ]
    )
    assert rc_md == 0
    md_out = capsys.readouterr().out
    assert "| m_employees_load | MEDIUM | DETERMINISTIC |" in md_out

    rc_status = main(
        [
            "status",
            "--state-db",
            str(state_db),
            "--format",
            "toon",
        ]
    )
    assert rc_status == 0
    status_out = toon_format.decode(capsys.readouterr().out)
    assert status_out["runs_count"] == 4
    assert status_out["assessments_count"] == 3

    with StateLedger(state_db) as ledger:
        runs = ledger.list_runs()
        assert len(runs) == 4
        assert len(ledger.list_source_artifacts()) == 2
        assert len(ledger.list_assessments()) == 3
