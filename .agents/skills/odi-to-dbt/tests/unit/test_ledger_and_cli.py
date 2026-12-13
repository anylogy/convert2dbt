from __future__ import annotations

import json
from pathlib import Path

import pytest
import toon_format

from odi2dbt.cli import main


def test_cli_ingest_assess_status_on_full_odi_fixture_corpus(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"

    rc = main(
        [
            "ingest",
            "--input",
            str(odi_fixtures_dir),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "toon",
        ]
    )
    assert rc == 2
    out_ingest = capsys.readouterr().out
    decoded = toon_format.decode(out_ingest)
    assert decoded["files_parsed"] == 7
    assert decoded["files_rejected"] == 4
    assert decoded["mappings_count"] == 2
    assert decoded["reusable_mappings_count"] == 1
    assert decoded["packages_count"] == 1
    assert (ir_dir / "manifest.json").is_file()

    rc_ass = main(
        [
            "assess",
            "--ir-dir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
            "--fields",
            "mapping,tier,route",
        ]
    )
    assert rc_ass == 0
    ass_payload = json.loads(capsys.readouterr().out)
    assert ass_payload["mappings_assessed"] == 2
    assert ass_payload["route_summary"] == {"DETERMINISTIC": 2}
    assert all(set(row.keys()) == {"mapping", "tier", "route"} for row in ass_payload["assessments"])

    rc_st = main(["status", "--state-db", str(state_db), "--format", "md"])
    assert rc_st == 0
    st_out = capsys.readouterr().out
    assert "active_run_id" in st_out
    assert "DETERMINISTIC" in st_out


def test_cli_ingest_returns_nonzero_when_single_multi_mapping_package_rejected(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    rc = main(
        [
            "ingest",
            "--input",
            str(odi_fixtures_dir / "odi_pkg_multi_mapping.xml"),
            "--out-ir",
            str(tmp_path / "ir"),
            "--state-db",
            str(tmp_path / "state.db"),
            "--format",
            "toon",
        ]
    )
    assert rc == 2
    decoded = toon_format.decode(capsys.readouterr().out)
    assert decoded["files_rejected"] == 1
    assert any(d["code"] == "ODI-ING-005" for d in decoded["diagnostics"])
