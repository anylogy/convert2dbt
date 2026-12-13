from __future__ import annotations

from pathlib import Path

import pytest
import toon_format

from inf2dbt.cli import main
from inf2dbt.models.diagnostics import EmittedFile
from inf2dbt.validate.static_validator import validate_emitted_files, validate_project_directory


def _ingest_and_propose(tmp_path: Path, xml: Path) -> tuple[Path, Path, Path]:
    ir_dir, proposals_dir, state_db = tmp_path / "ir", tmp_path / "prop", tmp_path / "s.db"
    assert main(["ingest", "--input", str(xml), "--out-ir", str(ir_dir),
                 "--state-db", str(state_db)]) == 0
    assert main(["propose", "--ir-dir", str(ir_dir), "--out-proposal", str(proposals_dir),
                 "--state-db", str(state_db)]) == 0
    return ir_dir, proposals_dir, state_db


def test_convert_refuses_unapproved_proposal(
    tmp_path: Path, employees_xml_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    ir_dir, proposals_dir, state_db = _ingest_and_propose(tmp_path, employees_xml_path)
    capsys.readouterr()
    rc = main(["convert", "--proposal", str(proposals_dir), "--ir-dir", str(ir_dir),
               "--target-dialect", "postgres",
               "--dbt-dir", str(tmp_path / "dbt"), "--state-db", str(state_db)])
    out = toon_format.decode(capsys.readouterr().out)
    assert rc == 1
    assert out["status"] == "REFUSED"
    assert {d["code"] for d in out["diagnostics"]} == {"INF-GEN-007"}
    assert not (tmp_path / "dbt").exists()


def test_validate_fails_on_placeholder_and_undeclared_source(tmp_path: Path) -> None:
    files = [
        EmittedFile(
            relative_path=Path("models/marts/x/t.sql"),
            content="select cast(null as varchar) /* TODO(inf2dbt): INF-PRS-002 x */ as a\n"
            "from {{ source('nope', 'tbl') }}",
            file_kind="sql_model",
        ),
    ]
    report = validate_emitted_files(files)
    assert "INF-VAL-004" in {d.code for d in report.diagnostics}
    assert not report.passed

    root = tmp_path / "dbt"
    (root / "models" / "staging").mkdir(parents=True)
    (root / "models" / "staging" / "_s.yml").write_text(
        "version: 2\nsources:\n  - name: ok\n    tables:\n      - name: tbl\n"
    )
    stg = root / "models" / "staging"
    (stg / "a.sql").write_text("select 1 as a from {{ source('ok','tbl') }}")
    (stg / "b.sql").write_text("select 1 as a from {{ source('cpm','x') }}")
    (root / "snapshots").mkdir()
    (root / "snapshots" / "s.sql").write_text(
        "{% snapshot s %}{{ config(unique_key='a') }} select 1 as a {% endsnapshot %}"
    )
    (root / "vendor" / "pkg").mkdir(parents=True)
    (root / "vendor" / "pkg" / "bad.sql").write_text("{% if %}")
    report = validate_project_directory(root)
    msgs = [d.message for d in report.diagnostics if d.severity.value == "ERROR"]
    assert len(msgs) == 1 and "cpm.x" in msgs[0]
