from __future__ import annotations

import io
import json
from contextlib import redirect_stdout
from pathlib import Path

import pytest
import yaml
from dag_scale_estate import write_estate_ir
from signing_helpers import approve_proposal_file

from inf2dbt.cli import main


def _propose_and_approve(ir_dir: Path, proposals: Path, state_db: Path, staging: str) -> None:
    with redirect_stdout(io.StringIO()):
        rc = main(["propose", "--ir-dir", str(ir_dir), "--out-proposal", str(proposals),
                   "--state-db", str(state_db)])
    assert rc == 0
    for prop_file in sorted(proposals.glob("*.yml")):
        raw = yaml.safe_load(prop_file.read_text(encoding="utf-8"))
        for model in raw["models"]:
            if model.get("layer") == "staging":
                model["materialization"] = staging
        prop_file.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")
        approve_proposal_file(prop_file)


@pytest.mark.parametrize("staging", ["table", "view"])
def test_a_staging_table_in_two_dags_fails_closed_at_convert(tmp_path: Path, staging: str) -> None:
    ir_dir = write_estate_ir(tmp_path, 4, 2)
    _propose_and_approve(ir_dir, tmp_path / "proposals", tmp_path / "state.db", staging)
    dags_dir = tmp_path / "dags"
    dags_dir.mkdir()
    out = io.StringIO()
    with redirect_stdout(out):
        rc = main(["convert", "--proposal", str(tmp_path / "proposals"), "--ir-dir", str(ir_dir),
                   "--target-dialect", "duckdb", "--dbt-dir", str(tmp_path / "dbt"),
                   "--airflow-dags-dir", str(dags_dir), "--mode", "deterministic",
                   "--packages-mode", "local", "--schema-freeze", "true",
                   "--state-db", str(tmp_path / "state.db"), "--format", "json"])
    report = json.loads(out.getvalue())
    codes = [d for d in report.get("diagnostics") or [] if "INF-DAG-009" in json.dumps(d)]
    dag_files = sorted(dags_dir.glob("dag_*.py"))
    assert len(dag_files) == 3
    guarded = [
        p.name for p in dag_files if "informatica_fail_closed_guard" in p.read_text("utf-8")
    ]
    if staging == "view":
        assert rc == 0
        assert codes == []
        assert guarded == []
        return
    assert rc != 0
    text = json.dumps(codes)
    assert "stg_hr__scale_src_0000" in text
    assert "stg_hr__scale_src_0001" in text
    assert guarded == [p.name for p in dag_files]
