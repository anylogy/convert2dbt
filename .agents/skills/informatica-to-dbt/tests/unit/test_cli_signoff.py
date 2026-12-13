from __future__ import annotations

from pathlib import Path

import pytest
import toon_format

from inf2dbt.cli import main


def test_signoff_refuses_without_evidence_and_status_reports_it(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = str(tmp_path / "s.db")
    rc = main(["signoff", "--model", "dim_x", "--state-db", db])
    out = toon_format.decode(capsys.readouterr().out)
    assert rc == 1 and out["status"] == "REFUSED"
    assert out["models"][0]["model"] == "dim_x"
    assert out["models"][0]["reasons"] != "-"

    assert main(["status", "--state-db", db]) == 0
    status = toon_format.decode(capsys.readouterr().out)
    assert status["verified_count"] == 0
