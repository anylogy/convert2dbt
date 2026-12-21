from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from signing_helpers import cli_approve

from odi2dbt.cli import main

_VOLATILE = frozenset({
    "run_id", "timestamp", "duration_ms", "latency_ms", "elapsed_ms",
    "run_log", "run_log_path", "dbt_dir", "state_db", "ir_dir", "proposal",
})


def _strip(obj: Any, root: Path) -> Any:
    if isinstance(obj, dict):
        return {k: _strip(v, root) for k, v in obj.items() if k not in _VOLATILE}
    if isinstance(obj, list):
        return [_strip(v, root) for v in obj]
    return obj.replace(str(root), "<ROOT>") if isinstance(obj, str) else obj


def _tree(dbt_dir: Path) -> dict[str, bytes]:
    return {
        p.relative_to(dbt_dir).as_posix(): p.read_bytes()
        for p in sorted(dbt_dir.rglob("*"))
        if p.is_file() and ".odi2dbt" not in p.parts
    }


def _run_jobs(
    ir_dir: Path, prop_dir: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str], jobs: int
) -> tuple[int, Any, int, Any, dict[str, bytes]]:
    work = tmp_path / f"j{jobs}"
    dbt_dir, db = work / "dbt", work / "state.db"
    common = ["--ir-dir", str(ir_dir), "--target-dialect", "duckdb", "--dbt-dir", str(dbt_dir)]
    tail = ["--jobs", str(jobs), "--state-db", str(db), "--format", "json"]
    rc_c = main([
        "convert", "--proposal", str(prop_dir), *common, "--mode", "deterministic",
        "--run-log", str(work / "convert.jsonl"), *tail,
    ])
    out_c = _strip(json.loads(capsys.readouterr().out), work)
    files = _tree(dbt_dir)
    rc_v = main(["validate", *common, "--run-log", str(work / "validate.jsonl"), *tail])
    return rc_c, out_c, rc_v, _strip(json.loads(capsys.readouterr().out), work), files


def test_cli_convert_and_validate_parity_jobs_1_vs_4(
    odi_fixtures_dir: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    ir_dir, prop_dir, db = tmp_path / "ir", tmp_path / "proposals", tmp_path / "prep.db"
    x1 = str(odi_fixtures_dir / "odi_single_mapping_join.xml")
    x2 = str(odi_fixtures_dir / "odi_pkg_single_mapping.xml")
    assert main(["ingest", "--input", x1, x2, "--out-ir", str(ir_dir), "--state-db", str(db)]) == 0
    assert main([
        "propose", "--ir-dir", str(ir_dir), "--out-proposal", str(prop_dir),
        "--target-dialect", "duckdb", "--state-db", str(db),
    ]) == 0
    assert cli_approve(main, [
        "approve", "--proposal", str(prop_dir), "--ir-dir", str(ir_dir),
        "--status", "APPROVED", "--state-db", str(db),
    ]) == 0
    capsys.readouterr()
    assert _run_jobs(ir_dir, prop_dir, tmp_path, capsys, 1) == _run_jobs(
        ir_dir, prop_dir, tmp_path, capsys, 4
    )
