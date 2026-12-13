from __future__ import annotations

import json
from pathlib import Path

import pytest
from signing_helpers import (
    cli_signoff,
    record_ledger_evidence,
    record_signed_conversion,
    signed_sign_off,
)

from odi2dbt.cli import main
from odi2dbt.state.ledger import SignOffRefusedError, StateLedger

TIERS = ("schema", "count", "row", "data")


def _convert(ledger: StateLedger, model: str, status: str = "CONVERTED") -> str:
    return record_signed_conversion(
        ledger,
        model,
        status=status,
        artifact_id=f"DEMO/{model}",
        files=[f"models/marts/demo/{model}.sql"],
    )


def _reconcile_cycle(ledger: StateLedger, model: str, verdict: str = "PASS") -> str:
    run = ledger.start_run("reconcile")
    for t in TIERS:
        ledger.record_reconciliation(
            run, model_name=model, tier=t, verdict=verdict if t == "data" else "PASS", cycle_id=f"cycle-{run}"
        )
    record_ledger_evidence(ledger, run, "reconcile")
    return run


def _validate(ledger: StateLedger, verdict: str, *, dbt_compile: str | None = None) -> None:
    run = ledger.start_run("validate")
    compile_verdict = verdict if dbt_compile is None else dbt_compile
    ledger.record_gate_verdict(run, command="validate", subject="project", gate="dbt_compile", verdict=compile_verdict)
    ledger.record_gate_verdict(run, command="validate", subject="project", gate="overall", verdict=verdict)
    record_ledger_evidence(ledger, run, "validate")
    ledger.finish_run(run, status="COMPLETED" if verdict == "PASS" else "FAILED")


def test_samples_are_masked_by_default(tmp_path: Path) -> None:
    with StateLedger(tmp_path / "s.db") as ledger:
        run = ledger.start_run("reconcile")
        ledger.record_reconciliation(
            run, model_name="m", tier="data", verdict="FAIL",
            details={"samples": [{"diff_kind": "changed", "tckn": "10000000146", "iban": "TR330006100519786457841326"}]},
        )
    raw = (tmp_path / "s.db").read_bytes()
    assert b"10000000146" not in raw and b"TR330006100519786457841326" not in raw
    assert b"changed" in raw


def test_raw_samples_only_when_asked(tmp_path: Path) -> None:
    with StateLedger(tmp_path / "s.db") as ledger:
        run = ledger.start_run("reconcile")
        ledger.record_reconciliation(
            run, model_name="m", tier="data", verdict="FAIL",
            details={"samples": [{"v": "visible-value"}]}, store_raw_samples=True,
        )
    assert b"visible-value" in (tmp_path / "s.db").read_bytes()


def test_status_exits_nonzero_on_failing_or_not_run(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    db = tmp_path / "s.db"
    with StateLedger(db) as ledger:
        _reconcile_cycle(ledger, "m")
        _validate(ledger, "PASS")
    assert main(["status", "--state-db", str(db), "--format", "json"]) == 0
    capsys.readouterr()
    with StateLedger(db) as ledger:
        _reconcile_cycle(ledger, "m", verdict="NOT_RUN")
    assert main(["status", "--state-db", str(db), "--format", "json"]) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["overall"] == "FAIL"
    assert "reconcile:m:data=NOT_RUN" in out["failing"]


def test_signoff_requires_validation_and_two_passing_cycles(tmp_path: Path) -> None:
    with StateLedger(tmp_path / "s.db") as ledger:
        _convert(ledger, "m")
        _reconcile_cycle(ledger, "m")
        with pytest.raises(SignOffRefusedError):
            signed_sign_off(ledger, ["m"])
        _validate(ledger, "NOT_RUN")
        _reconcile_cycle(ledger, "m")
        with pytest.raises(SignOffRefusedError, match="NOT_RUN"):
            signed_sign_off(ledger, ["m"])
        _validate(ledger, "PASS")
        rows = signed_sign_off(ledger, ["m"], wave="w1")
        assert len(rows[0]["reconcile_run_ids"]) == 2
        assert ledger.list_signoff_status(wave="w1")[0]["status"] == "VERIFIED"
        _reconcile_cycle(ledger, "m", verdict="FAIL")
        assert ledger.list_signoff_status(wave="w1")[0]["status"] == "INVALIDATED"


def test_signoff_refused_when_latest_cycle_fails(tmp_path: Path) -> None:
    with StateLedger(tmp_path / "s.db") as ledger:
        _convert(ledger, "m")
        _validate(ledger, "PASS")
        _reconcile_cycle(ledger, "m")
        _reconcile_cycle(ledger, "m")
        _reconcile_cycle(ledger, "m", verdict="FAIL")
        with pytest.raises(SignOffRefusedError):
            signed_sign_off(ledger, ["m"])


def test_cli_signoff_and_status_wave(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    db = tmp_path / "s.db"
    with StateLedger(db) as ledger:
        _convert(ledger, "m")
        _validate(ledger, "PASS")
        _reconcile_cycle(ledger, "m")
    base = ["signoff", "--state-db", str(db), "--model", "m", "--wave", "w1", "--format", "json"]
    assert main(base) == 1
    capsys.readouterr()
    with StateLedger(db) as ledger:
        _reconcile_cycle(ledger, "m")
    assert cli_signoff(main, base) == 0
    capsys.readouterr()
    assert main(["status", "--state-db", str(db), "--wave", "w1", "--format", "json"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["signoffs"][0]["status"] == "VERIFIED"
