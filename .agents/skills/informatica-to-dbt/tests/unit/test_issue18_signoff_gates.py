from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest
import yaml
from signing_helpers import (
    cli_signoff,
    record_ledger_evidence,
    record_signed_conversion,
    signed_sign_off,
)

from inf2dbt.cli import main
from inf2dbt.convert.dbt_packages import install_vendored_packages
from inf2dbt.ingest.splitter import write_ir_directory
from inf2dbt.models.config import ReconcileConfig
from inf2dbt.models.diagnostics import ConversionDiagnostic, ConversionResult
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR
from inf2dbt.reconcile.query_builder import ReconcileSuiteConfig, TableReconcileSpec
from inf2dbt.reconcile.runner import run_duckdb_reconciliation
from inf2dbt.state.ledger import SIGNOFF_REQUIRED_TIERS, SignOffRefusedError, StateLedger


def _record_conversion(
    ledger: StateLedger,
    model: str,
    *,
    status: str = "CONVERTED",
    artifact_id: str | None = None,
    files: list[str] | None = None,
    dbt_dir: Path | None = None,
    content: str = "select 1 as id\n",
) -> str:
    return record_signed_conversion(
        ledger,
        model,
        status=status,
        artifact_id=artifact_id,
        files=files,
        dbt_dir=dbt_dir,
        content=content,
    )


def _record_validation(
    ledger: StateLedger,
    *,
    ok: bool = True,
    dbt_compile: str | None = "PASS",
    record_gates: bool = True,
    cli_dbt_compile: bool = True,
    evidence: bool = True,
) -> str:
    run_id = ledger.start_run("validate", cli_args={"dbt_compile": cli_dbt_compile})
    if record_gates:
        if dbt_compile is not None:
            ledger.record_gate_verdict(
                run_id,
                command="validate",
                subject="project",
                gate="dbt_compile",
                verdict=dbt_compile,
            )
        ledger.record_gate_verdict(
            run_id,
            command="validate",
            subject="project",
            gate="overall",
            verdict="PASS" if ok else "FAIL",
        )
    if evidence:
        record_ledger_evidence(ledger, run_id, "validate")
    ledger.finish_run(run_id, status="COMPLETED" if ok else "FAILED")
    return run_id


def _record_reconcile(
    ledger: StateLedger,
    model: str,
    *,
    verdicts: dict[str, str] | None = None,
    dual_run_cycles_required: int | None = None,
    dbt_dir: Path | None = None,
) -> str:
    run_id = ledger.start_run("reconcile")
    for tier in SIGNOFF_REQUIRED_TIERS:
        verdict = (verdicts or {}).get(tier, "PASS")
        if verdict == "MISSING":
            continue
        ledger.record_reconciliation(
            run_id,
            model_name=model,
            tier=tier,
            schema_match=True,
            source_row_count=1,
            target_row_count=1,
            hash_mismatch_count=0,
            aggregate_deltas=None,
            verdict=verdict,
            dual_run_cycles_required=dual_run_cycles_required,
            cycle_id=f"cycle-{run_id}",
        )
    record_ledger_evidence(ledger, run_id, "reconcile", dbt_dir=dbt_dir)
    ledger.finish_run(run_id)
    return run_id


def _build_valid_dbt_project(root: Path) -> tuple[Path, Path]:
    proj = root / "dbt"
    (proj / "models/staging/hr").mkdir(parents=True)
    (proj / "models/marts/fin").mkdir(parents=True)
    (proj / "dbt_project.yml").write_text(
        'name: "infa_migrated"\nversion: "1.0.0"\nconfig-version: 2\nprofile: "corporate_dwh"\n',
        encoding="utf-8",
    )
    (proj / "packages.yml").write_text(
        "packages:\n"
        "  - local: vendor/dbt_utils\n"
        "  - local: vendor/audit_helper\n"
        "  - local: vendor/audit_helper_ext\n",
        encoding="utf-8",
    )
    install_vendored_packages(proj)
    (proj / "models/staging/hr/_hr__sources.yml").write_text(
        "version: 2\nsources:\n  - name: hr\n    tables:\n      - name: emp\n"
        "        columns:\n          - name: emp_id\n            data_type: integer\n"
        "          - name: emp_name\n            data_type: varchar\n",
        encoding="utf-8",
    )
    (proj / "models/staging/hr/stg_hr__emp.sql").write_text(
        "select emp_id, emp_name from {{ source('hr', 'emp') }}\n",
        encoding="utf-8",
    )
    (proj / "models/marts/fin/dim_emp.sql").write_text(
        "{{ config(materialized='table') }}\n"
        "select cast(emp_id as integer) as emp_id, "
        "cast(upper(emp_name) as varchar) as emp_name "
        "from {{ ref('stg_hr__emp') }}\n",
        encoding="utf-8",
    )
    (proj / "models/marts/fin/_fin__models.yml").write_text(
        "version: 2\nmodels:\n  - name: dim_emp\n    config:\n      contract:\n"
        "        enforced: true\n    columns:\n"
        "      - name: emp_id\n        data_type: integer\n"
        "      - name: emp_name\n        data_type: varchar\n",
        encoding="utf-8",
    )
    mapping = MappingIR(
        source_file="emp.xml",
        source_sha256="b" * 64,
        folder_name="FIN",
        mapping_name="m_dim_emp",
        nodes=[
            NodeIR(
                instance_name="dim_emp",
                transformation_name="dim_emp",
                node_type="Target Definition",
                ports=[
                    PortIR(name="emp_id", datatype="integer", port_type="INPUT"),
                    PortIR(name="emp_name", datatype="string", port_type="INPUT"),
                ],
            )
        ],
    )
    ir_dir = root / "ir"
    write_ir_directory(ir_dir, [mapping], [])
    return proj, ir_dir


def test_signoff_refuses_open_error_diagnostics_and_recovers_after_clean_rerun(
    tmp_path: Path,
) -> None:
    with StateLedger(tmp_path / "s.db") as ledger:
        conv_run = _record_conversion(ledger, "dim_emp")
        ledger.record_diagnostics(
            conv_run,
            [
                ConversionDiagnostic.from_code(
                    "INF-GEN-006",
                    source_artifact="FIN/m_dim_emp",
                    message="blocked logic placeholder",
                )
            ],
        )
        _record_validation(ledger)
        _record_reconcile(ledger, "dim_emp")
        _record_reconcile(ledger, "dim_emp")

        with pytest.raises(SignOffRefusedError, match="INF-GEN-006"):
            signed_sign_off(ledger, "dim_emp")

        other_conv = _record_conversion(ledger, "dim_other")
        ledger.record_diagnostics(
            other_conv,
            [
                ConversionDiagnostic.from_code(
                    "INF-GEN-006",
                    source_artifact="FIN/m_dim_other",
                    message="other mapping blocked",
                )
            ],
        )
        _record_conversion(ledger, "dim_emp")
        assert ledger.check_sign_off("dim_emp").eligible is False
        _record_validation(ledger)
        _record_reconcile(ledger, "dim_emp")
        _record_reconcile(ledger, "dim_emp")
        assert ledger.check_sign_off("dim_emp").eligible is True

        val_bad = _record_validation(ledger)
        ledger.record_diagnostics(
            val_bad,
            [
                ConversionDiagnostic.from_code(
                    "INF-VAL-004",
                    source_artifact="models/marts/fin/dim_emp.sql",
                    message="TODO remains",
                )
            ],
        )
        with pytest.raises(SignOffRefusedError, match="INF-VAL-004"):
            signed_sign_off(ledger, "dim_emp")
        _record_validation(ledger)

        rec_err = _record_reconcile(ledger, "dim_emp")
        ledger.record_diagnostics(
            rec_err,
            [
                ConversionDiagnostic.from_code(
                    "INF-REC-003",
                    source_artifact="dim_emp",
                    message="unexplained diff error",
                )
            ],
        )
        assert ledger.consecutive_passing_cycles("dim_emp") == 0
        with pytest.raises(SignOffRefusedError, match="INF-REC-003"):
            signed_sign_off(ledger, "dim_emp")

        _record_reconcile(ledger, "dim_emp")
        _record_reconcile(ledger, "dim_emp")
        rows = signed_sign_off(ledger, "dim_emp")
        assert len(rows) == 1
        assert ledger.list_signoff_status(["dim_emp"])[0]["status"] == "VERIFIED"


@pytest.mark.parametrize("compile_verdict", [None, "SKIPPED", "NOT_RUN", "FAIL"])
def test_signoff_refuses_non_passing_dbt_compile_gate_and_legacy_fallback(
    tmp_path: Path, compile_verdict: str | None
) -> None:
    with StateLedger(tmp_path / "s.db") as ledger:
        _record_conversion(ledger, "dim_emp")
        _record_validation(ledger, ok=True, dbt_compile=compile_verdict)
        _record_reconcile(ledger, "dim_emp")
        _record_reconcile(ledger, "dim_emp")
        with pytest.raises(SignOffRefusedError, match="dbt_compile"):
            signed_sign_off(ledger, "dim_emp")

    with StateLedger(tmp_path / "legacy.db") as ledger:
        _record_conversion(ledger, "dim_emp")
        _record_reconcile(ledger, "dim_emp")
        _record_reconcile(ledger, "dim_emp")
        _record_validation(ledger, ok=True, record_gates=False, evidence=False)
        with pytest.raises(SignOffRefusedError, match="no validate run on"):
            signed_sign_off(ledger, "dim_emp")
        _record_validation(ledger, ok=True, record_gates=False, cli_dbt_compile=True)
        with pytest.raises(SignOffRefusedError, match="--dbt-compile"):
            signed_sign_off(ledger, "dim_emp")
        _record_validation(ledger, ok=True)
        assert signed_sign_off(ledger, "dim_emp")


def test_cli_signoff_refuses_validate_without_dbt_compile_then_passes_with_it(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    proj, ir_dir = _build_valid_dbt_project(tmp_path)
    db = tmp_path / "state.db"
    mart = proj / "models/marts/fin/dim_emp.sql"
    with StateLedger(db) as ledger:
        _record_conversion(
            ledger, "dim_emp", dbt_dir=proj, content=mart.read_text(encoding="utf-8")
        )
        _record_reconcile(ledger, "dim_emp", dbt_dir=proj)
        _record_reconcile(ledger, "dim_emp", dbt_dir=proj)

    rc_val = main(
        [
            "validate",
            "--dbt-dir",
            str(proj),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--offline-stubs",
            "--state-db",
            str(db),
            "--format",
            "json",
        ]
    )
    val_out = json.loads(capsys.readouterr().out)
    assert rc_val == 0
    assert val_out["dbt_compile_status"] == "SKIPPED"

    rc_so_refused = cli_signoff(
        main, ["signoff", "--model", "dim_emp", "--state-db", str(db), "--format", "json"]
    )
    so_refused = json.loads(capsys.readouterr().out)
    assert rc_so_refused == 1
    assert so_refused["status"] == "REFUSED"
    assert "dbt_compile" in so_refused["models"][0]["reasons"]

    rc_val_compile = main(
        [
            "validate",
            "--dbt-dir",
            str(proj),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--offline-stubs",
            "--dbt-compile",
            "--state-db",
            str(db),
            "--format",
            "json",
        ]
    )
    val_compile_out = json.loads(capsys.readouterr().out)
    assert rc_val_compile == 0
    assert val_compile_out["dbt_compile_status"] == "PASS"

    rc_so_ok = cli_signoff(
        main, ["signoff", "--model", "dim_emp", "--state-db", str(db), "--format", "json"]
    )
    so_ok = json.loads(capsys.readouterr().out)
    assert rc_so_ok == 0
    assert so_ok["status"] == "VERIFIED"


def test_dual_run_cycles_required_honored_and_real_cycle_counts_recorded(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    duckdb_path = tmp_path / "parity.duckdb"
    con = duckdb.connect(str(duckdb_path))
    con.execute("CREATE SCHEMA leg; CREATE SCHEMA dbt;")
    con.execute("CREATE TABLE leg.a (id INT, v VARCHAR); INSERT INTO leg.a VALUES (1, 'x')")
    con.execute("CREATE TABLE dbt.a AS SELECT * FROM leg.a")
    con.execute("CREATE TABLE leg.b (id INT, v VARCHAR); INSERT INTO leg.b VALUES (1, 'y')")
    con.execute("CREATE TABLE dbt.b AS SELECT * FROM leg.b")

    suite = ReconcileSuiteConfig(
        engine="duckdb",
        tier="all",
        tables=[
            TableReconcileSpec(
                model_name="dim_a",
                source_table="leg.a",
                target_table="dbt.a",
                join_columns=["id"],
            )
        ],
    )
    run_res = run_duckdb_reconciliation(suite, con=con)
    assert run_res.passed is True
    assert all(tr.dual_run_cycles == 0 for tr in run_res.tier_results)
    con.close()

    recon_cfg = tmp_path / "reconcile_config.yml"
    recon_cfg.write_text(
        yaml.safe_dump(
            {
                "engine": "duckdb",
                "tier": "all",
                "duckdb_path": str(duckdb_path),
                "dual_run_cycles_required": 4,
                "tables": [
                    {
                        "model_name": "dim_a",
                        "source_table": "leg.a",
                        "target_table": "dbt.a",
                        "join_columns": ["id"],
                        "dual_run_cycles_required": 3,
                    },
                    {
                        "model_name": "dim_b",
                        "source_table": "leg.b",
                        "target_table": "dbt.b",
                        "join_columns": ["id"],
                    },
                ],
            }
        ),
        encoding="utf-8",
    )

    db = tmp_path / "state.db"
    dbt = ["--dbt-dir", str(tmp_path / "dbt")]
    with StateLedger(db) as ledger:
        _record_conversion(ledger, "dim_a")
        _record_conversion(ledger, "dim_b")
        _record_validation(ledger)

    assert main(
        ["reconcile", "--config", str(recon_cfg), "--tier", "schema", "--state-db", str(db), *dbt]
    ) == 0
    capsys.readouterr()
    with StateLedger(db) as ledger:
        assert ledger.consecutive_passing_cycles("dim_a") == 0
        latest_a = [r for r in ledger.list_reconciliations() if r["model_name"] == "dim_a"][0]
        assert latest_a["dual_run_cycles"] == 0
        assert latest_a["dual_run_cycles_required"] == 3

    assert (
        main(
            [
                "reconcile",
                "--config",
                str(recon_cfg),
                "--engine",
                "audit-helper-ext",
                "--state-db",
                str(db),
            ]
        )
        == 1
    )
    capsys.readouterr()
    with StateLedger(db) as ledger:
        assert ledger.consecutive_passing_cycles("dim_a") == 0

    def _new_cycle(day: int) -> int:
        c = duckdb.connect(str(duckdb_path))
        for tbl in ("a", "b"):
            c.execute(f"INSERT INTO leg.{tbl} VALUES ({100 + day}, 'day{day}')")
            c.execute(f"INSERT INTO dbt.{tbl} VALUES ({100 + day}, 'day{day}')")
        c.close()
        return main(
            [
                "reconcile",
                "--config",
                str(recon_cfg),
                "--cycle-id",
                f"2026-12-0{day}",
                "--state-db",
                str(db),
                *dbt,
            ]
        )

    for expected in (1, 2):
        assert _new_cycle(expected) == 0
        capsys.readouterr()
        with StateLedger(db) as ledger:
            assert ledger.consecutive_passing_cycles("dim_a") == expected
            assert ledger.consecutive_passing_cycles("dim_b") == expected
            latest_a = [r for r in ledger.list_reconciliations() if r["model_name"] == "dim_a"][0]
            assert latest_a["dual_run_cycles"] == expected

    rc = cli_signoff(
        main,
        [
            "signoff",
            "--model",
            "dim_a",
            "--required-cycles",
            "2",
            "--state-db",
            str(db),
            "--format",
            "json",
        ],
    )
    out = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert "3 consecutive passing run" in out["models"][0]["reasons"]

    assert _new_cycle(3) == 0
    capsys.readouterr()
    assert (
        cli_signoff(
            main, ["signoff", "--model", "dim_a", "--state-db", str(db), "--format", "json"]
        )
        == 0
    )
    capsys.readouterr()
    rc_b = cli_signoff(
        main, ["signoff", "--model", "dim_b", "--state-db", str(db), "--format", "json"]
    )
    out_b = json.loads(capsys.readouterr().out)
    assert rc_b == 1
    assert "4 consecutive passing run" in out_b["models"][0]["reasons"]

    with StateLedger(db) as ledger:
        chk_default = ledger.check_sign_off("dim_b", reconcile_config=ReconcileConfig())
        assert chk_default.eligible is False
        assert chk_default.required_cycles == 7
        assert chk_default.passing_cycles == 3

        chk_custom = ledger.check_sign_off(
            "dim_b", reconcile_config=ReconcileConfig(dual_run_cycles_required=5)
        )
        assert chk_custom.eligible is False
        assert chk_custom.required_cycles == 5

    rc_bad_cfg = main(
        [
            "signoff",
            "--model",
            "dim_b",
            "--config",
            str(tmp_path / "does_not_exist.yml"),
            "--state-db",
            str(db),
        ]
    )
    assert rc_bad_cfg == 2
    capsys.readouterr()

    con2 = duckdb.connect(str(duckdb_path))
    con2.execute("UPDATE dbt.b SET v = 'drift'")
    con2.close()
    assert main(["reconcile", "--config", str(recon_cfg), "--state-db", str(db), *dbt]) == 1
    capsys.readouterr()
    with StateLedger(db) as ledger:
        assert ledger.consecutive_passing_cycles("dim_b") == 0
        latest_b = [r for r in ledger.list_reconciliations() if r["model_name"] == "dim_b"][0]
        assert latest_b["dual_run_cycles"] == 0


def test_converted_to_verified_state_transition_only_via_signoff(tmp_path: Path) -> None:
    with StateLedger(tmp_path / "s.db") as ledger:
        bad_run = ledger.start_run("convert")
        spoofed = ConversionResult.model_construct(
            artifact_id="FIN/m_spoof",
            engine_name="deterministic",
            files=[],
            diagnostics=[],
            status="VERIFIED",
        )
        with pytest.raises(ValueError, match="VERIFIED"):
            ledger.record_conversion(bad_run, spoofed)

        _record_validation(ledger)
        _record_reconcile(ledger, "dim_dept")
        _record_reconcile(ledger, "dim_dept")
        with pytest.raises(SignOffRefusedError, match="no CONVERTED conversion"):
            signed_sign_off(ledger, "dim_dept")

        for bad_status in ("PARTIAL", "FAILED", "SKIPPED"):
            _record_conversion(ledger, "dim_dept", status=bad_status)
            with pytest.raises(SignOffRefusedError, match=f"status {bad_status}"):
                signed_sign_off(ledger, "dim_dept")

        clean_single = _record_conversion(ledger, "dim_dept", status="CONVERTED")
        _record_validation(ledger)
        _record_reconcile(ledger, "dim_dept")
        _record_reconcile(ledger, "dim_dept")
        signed_sign_off(ledger, "dim_dept")
        assert ledger.list_conversions(run_id=clean_single)[0]["status"] == "VERIFIED"

        conv_run = _record_conversion(
            ledger,
            "dim_multi_1",
            artifact_id="FIN/m_emp_load",
            files=[
                "models/staging/hr/stg_hr__emp.sql",
                "models/intermediate/fin/int_emp__enriched.sql",
                "models/marts/fin/dim_multi_1.sql",
                "models/marts/fin/dim_multi_2.sql",
            ],
        )
        _record_validation(ledger)
        _record_reconcile(ledger, "dim_multi_1")
        _record_reconcile(ledger, "dim_multi_1")
        _record_reconcile(ledger, "dim_multi_2")
        _record_reconcile(ledger, "dim_multi_2")

        assert ledger.list_conversions(run_id=conv_run)[0]["status"] == "CONVERTED"

        signed_sign_off(ledger, "dim_multi_1")
        assert ledger.list_conversions(run_id=conv_run)[0]["status"] == "CONVERTED"
        assert ledger.list_signoff_status(["dim_multi_1"])[0]["status"] == "VERIFIED"
        assert ledger.list_signoff_status(["dim_multi_2"])[0]["status"] == "NOT_VERIFIED"

        signed_sign_off(ledger, "dim_multi_2")
        assert ledger.list_conversions(run_id=conv_run)[0]["status"] == "VERIFIED"
        assert ledger.list_signoff_status(["dim_multi_2"])[0]["status"] == "VERIFIED"

        _record_reconcile(ledger, "dim_multi_1", verdicts={"row": "FAIL"})
        assert ledger.list_conversions(run_id=conv_run)[0]["status"] == "CONVERTED"
        assert ledger.list_signoff_status(["dim_multi_1"])[0]["status"] == "INVALIDATED"
        assert ledger.list_signoff_status(["dim_multi_2"])[0]["status"] == "VERIFIED"

        _record_conversion(
            ledger,
            "dim_multi_2",
            artifact_id="FIN/m_emp_load",
            files=[
                "models/staging/hr/stg_hr__emp.sql",
                "models/marts/fin/dim_multi_1.sql",
                "models/marts/fin/dim_multi_2.sql",
            ],
        )
        assert ledger.list_signoff_status(["dim_multi_2"])[0]["status"] == "INVALIDATED"
