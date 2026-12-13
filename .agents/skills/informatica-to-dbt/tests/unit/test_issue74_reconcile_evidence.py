from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from pydantic import ValidationError
from signing_helpers import (
    cli_signoff,
    record_ledger_evidence,
    record_signed_conversion,
)

from inf2dbt.cli import main
from inf2dbt.reconcile.query_builder import (
    ReconcileSuiteConfig,
    TableReconcileSpec,
    ThresholdRule,
    load_reconcile_config,
    reconcile_config_digest,
    reconcile_config_digest_of,
)
from inf2dbt.reconcile.runner import DuckDBExecutor, run_duckdb_reconciliation, run_reconciliation
from inf2dbt.state.ledger import SIGNOFF_REQUIRED_TIERS, StateLedger

DOWNSTREAM = ("count", "row", "data")


@pytest.fixture
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    c = duckdb.connect(":memory:")
    c.execute("CREATE TABLE s (id INT, amt DECIMAL(10, 2))")
    c.execute("CREATE TABLE t (id INT, amt DECIMAL(10, 2))")
    yield c
    c.close()


def _spec(**kw: Any) -> TableReconcileSpec:
    base: dict[str, Any] = {
        "model_name": "m",
        "source_table": "s",
        "target_table": "t",
        "join_columns": ["id"],
    }
    base.update(kw)
    return TableReconcileSpec(**base)


def _suite(**kw: Any) -> ReconcileSuiteConfig:
    return ReconcileSuiteConfig(tables=[_spec(**kw)])


def _verdicts(res: Any) -> dict[str, str]:
    return {r.tier: r.verdict for r in res.tier_results}


def _limit_kinds(res: Any, model: str = "m") -> set[str]:
    return {lim["kind"] for lim in res.evidence[model].limits}


def test_two_empty_tables_do_not_pass(con: duckdb.DuckDBPyConnection) -> None:
    res = run_duckdb_reconciliation(_suite(), con=con)
    verdicts = _verdicts(res)
    assert verdicts["schema"] == "PASS"
    assert all(verdicts[t] == "NOT_RUN" for t in DOWNSTREAM)
    assert res.passed is False
    assert res.status == "NOT_RUN"
    assert any(d.code == "INF-REC-005" for d in res.diagnostics)


def test_false_filters_do_not_pass_when_real_rows_differ(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("INSERT INTO s VALUES (1, 1.00)")
    con.execute("INSERT INTO t VALUES (1, 9.99)")
    res = run_duckdb_reconciliation(
        _suite(source_filter="1 = 0", target_filter="1 = 0"), con=con
    )
    assert res.passed is False
    assert all(_verdicts(res)[t] == "NOT_RUN" for t in DOWNSTREAM)
    assert {"source_filter", "target_filter"} <= _limit_kinds(res)


def test_empty_partition_window_does_not_pass(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("ALTER TABLE s ADD COLUMN d DATE")
    con.execute("ALTER TABLE t ADD COLUMN d DATE")
    con.execute("INSERT INTO s VALUES (1, 1.00, DATE '2026-01-05')")
    con.execute("INSERT INTO t VALUES (1, 9.99, DATE '2026-01-05')")
    res = run_duckdb_reconciliation(
        _suite(partition_key="d", partition_window="2026-02-01..2026-02-03"), con=con
    )
    assert res.passed is False
    assert all(_verdicts(res)[t] == "NOT_RUN" for t in DOWNSTREAM)


def test_empty_slice_inside_a_compared_window_still_passes(
    con: duckdb.DuckDBPyConnection,
) -> None:
    con.execute("ALTER TABLE s ADD COLUMN d DATE")
    con.execute("ALTER TABLE t ADD COLUMN d DATE")
    con.execute("INSERT INTO s VALUES (1, 1.00, DATE '2026-01-01'), (2, 2.00, DATE '2026-01-03')")
    con.execute("INSERT INTO t SELECT * FROM s")
    res = run_duckdb_reconciliation(
        _suite(
            partition_key="d",
            partition_window={"start": "2026-01-01", "end": "2026-01-04", "granularity": "day"},
        ),
        con=con,
    )
    assert res.passed is True, res.diagnostics
    assert res.evidence["m"].cycle_window == "2026-01-01..2026-01-04"


def test_expected_empty_declaration_passes_and_is_visible(
    con: duckdb.DuckDBPyConnection,
) -> None:
    res = run_duckdb_reconciliation(
        _suite(expected_empty=True, expected_empty_reason="reject table; no rejects expected"),
        con=con,
    )
    assert res.passed is True
    assert res.evidence["m"].expected_empty is True
    assert "expected_empty" in _limit_kinds(res)


def test_expected_empty_with_rows_warns(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("INSERT INTO s VALUES (1, 1.00)")
    con.execute("INSERT INTO t VALUES (1, 1.00)")
    res = run_duckdb_reconciliation(
        _suite(expected_empty=True, expected_empty_reason="reject table"), con=con
    )
    assert res.passed is True
    warn = [d for d in res.diagnostics if d.code == "INF-REC-005"]
    assert warn and warn[0].severity.value == "WARNING"


def test_expected_empty_needs_a_reason() -> None:
    with pytest.raises(ValidationError, match="expected_empty_reason"):
        _spec(expected_empty=True)
    with pytest.raises(ValidationError, match="expected_empty"):
        _spec(expected_empty_reason="orphan reason")


@pytest.mark.parametrize("target", ["main.s", "memory.main.s", '"S"', "MAIN.S"])
def test_same_table_under_another_name_is_rejected(
    con: duckdb.DuckDBPyConnection, target: str
) -> None:
    con.execute("INSERT INTO s VALUES (1, 1.00)")
    res = run_duckdb_reconciliation(_suite(target_table=target), con=con)
    assert res.passed is False
    assert set(_verdicts(res).values()) == {"NOT_RUN"}
    assert any(d.code == "INF-REC-004" and "same relation" in d.message for d in res.diagnostics)


def test_target_view_over_source_is_rejected(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("INSERT INTO s VALUES (1, 1.00)")
    con.execute("CREATE VIEW v AS SELECT * FROM s")
    con.execute("CREATE VIEW v2 AS SELECT id, amt FROM main.v WHERE id IS NOT NULL")
    for target in ("v", "v2"):
        res = run_duckdb_reconciliation(_suite(target_table=target), con=con)
        assert res.passed is False, target
        assert set(_verdicts(res).values()) == {"NOT_RUN"}
        assert any(
            d.code == "INF-REC-004" and "reads the source" in d.message for d in res.diagnostics
        )


def test_source_view_over_target_is_rejected(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("INSERT INTO t VALUES (1, 1.00)")
    con.execute("CREATE VIEW legacy_v AS SELECT * FROM t")
    res = run_duckdb_reconciliation(_suite(source_table="legacy_v"), con=con)
    assert res.passed is False
    assert any(d.code == "INF-REC-004" for d in res.diagnostics)


def test_view_over_other_tables_is_allowed(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("INSERT INTO s VALUES (1, 1.00)")
    con.execute("CREATE TABLE raw_x AS SELECT * FROM s")
    con.execute("CREATE VIEW dbt_v AS SELECT id, amt FROM raw_x")
    res = run_duckdb_reconciliation(_suite(target_table="dbt_v"), con=con)
    assert res.passed is True, res.diagnostics


def test_same_table_with_distinct_filters_is_allowed_and_recorded(
    con: duckdb.DuckDBPyConnection,
) -> None:
    con.execute("CREATE TABLE both_sides (id INT, amt DECIMAL(10, 2), side VARCHAR)")
    con.execute("INSERT INTO both_sides VALUES (1, 1.00, 'L'), (1, 1.00, 'D')")
    res = run_duckdb_reconciliation(
        _suite(
            source_table="both_sides",
            target_table="main.both_sides",
            source_filter="side = 'L'",
            target_filter="side = 'D'",
            drop_columns=["side"],
        ),
        con=con,
    )
    assert res.passed is True, res.diagnostics
    assert {"same_relation", "drop_columns"} <= _limit_kinds(res)


def test_same_table_with_trivially_true_filter_is_rejected(
    con: duckdb.DuckDBPyConnection,
) -> None:
    con.execute("INSERT INTO s VALUES (1, 1.00)")
    res = run_duckdb_reconciliation(
        _suite(target_table="main.s", source_filter="1 = 1"), con=con
    )
    assert res.passed is False
    assert any(d.code == "INF-REC-004" for d in res.diagnostics)


def test_drop_columns_hiding_the_difference_is_shown(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("INSERT INTO s VALUES (1, 1.00)")
    con.execute("INSERT INTO t VALUES (1, 9.99)")
    res = run_duckdb_reconciliation(_suite(drop_columns=["amt"]), con=con)
    assert "drop_columns" in _limit_kinds(res)
    detail = next(x["detail"] for x in res.evidence["m"].limits if x["kind"] == "drop_columns")
    assert "amt" in detail


def test_drop_columns_that_leave_nothing_to_compare_is_rejected(
    con: duckdb.DuckDBPyConnection,
) -> None:
    con.execute("INSERT INTO s VALUES (1, 1.00)")
    con.execute("INSERT INTO t VALUES (2, 9.99)")
    res = run_duckdb_reconciliation(_suite(drop_columns=["id", "amt"], join_columns=[]), con=con)
    assert res.passed is False
    assert any(d.code == "INF-REC-004" and "no column" in d.message for d in res.diagnostics)


def test_hash_override_without_payload_is_rejected_at_load() -> None:
    with pytest.raises(ValidationError, match="payload"):
        _spec(hash_expression_override="1")
    with pytest.raises(ValidationError, match="payload"):
        _spec(hash_expression_override="md5({payload}) || md5({payload})")


@pytest.mark.parametrize(
    "override",
    [
        "CASE WHEN {payload} IS NULL THEN 'a' ELSE 'a' END",
        "length({payload})",
        "'{payload}'",
        "md5('x') -- {payload}",
        "(SELECT md5({payload}))",
    ],
)
def test_constant_or_unsafe_hash_override_is_rejected(
    con: duckdb.DuckDBPyConnection, override: str
) -> None:
    con.execute("INSERT INTO s VALUES (1, 1.00)")
    con.execute("INSERT INTO t VALUES (1, 9.99)")
    res = run_duckdb_reconciliation(_suite(hash_expression_override=override), con=con)
    assert res.passed is False
    assert any(d.code == "INF-REC-004" for d in res.diagnostics)


def test_real_hash_override_still_detects_differences(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("INSERT INTO s VALUES (1, 1.00)")
    con.execute("INSERT INTO t VALUES (1, 9.99)")
    res = run_duckdb_reconciliation(_suite(hash_expression_override="md5({payload})"), con=con)
    assert _verdicts(res)["row"] == "FAIL"
    assert "hash_expression_override" in _limit_kinds(res)


@pytest.mark.parametrize("field", ["abs_tol", "pct_tol"])
@pytest.mark.parametrize("value", [-0.01, float("nan"), float("inf")])
def test_negative_or_non_finite_tolerance_is_rejected(field: str, value: float) -> None:
    with pytest.raises(ValidationError, match=field):
        ThresholdRule(**{field: value})


def test_abs_tolerance_needs_a_reason() -> None:
    with pytest.raises(ValidationError, match="reason"):
        _spec(threshold_columns={"amt": ThresholdRule(abs_tol=0.01)})
    with pytest.raises(ValidationError, match="reason"):
        _spec(threshold_columns={"amt": ThresholdRule(abs_tol=0.01, pct_tol=0.5, reason="  ")})
    _spec(threshold_columns={"amt": ThresholdRule(abs_tol=0.0)})
    _spec(threshold_columns={"amt": ThresholdRule(pct_tol=0.5)})


def test_pct_tol_is_bounded_by_reviewed_maximum() -> None:
    rule = {"amt": ThresholdRule(pct_tol=5.0, reason="fx rounding")}
    with pytest.raises(ValidationError, match="max_pct_tol"):
        ReconcileSuiteConfig(tables=[_spec(threshold_columns=rule)])
    suite = ReconcileSuiteConfig(max_pct_tol=5.0, tables=[_spec(threshold_columns=rule)])
    assert suite.max_pct_tol == 5.0
    with pytest.raises(ValidationError):
        ReconcileSuiteConfig(max_pct_tol=50.0)


def test_large_abs_tolerance_is_shown_with_its_reason(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("INSERT INTO s SELECT i, 100.00 FROM range(100) r(i)")
    con.execute("INSERT INTO t SELECT i, 150.00 FROM range(100) r(i)")
    res = run_duckdb_reconciliation(
        _suite(threshold_columns={"amt": ThresholdRule(abs_tol=1000000, reason="reviewer: FX")}),
        con=con,
    )
    detail = next(x["detail"] for x in res.evidence["m"].limits if x["kind"] == "tolerance")
    assert "abs_tol=1000000" in detail and "reviewer: FX" in detail


def test_config_file_with_negative_tolerance_fails_to_load(tmp_path: Path) -> None:
    cfg = tmp_path / "rc.yml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "tables": [
                    {
                        "model_name": "m",
                        "source_table": "s",
                        "target_table": "t",
                        "threshold_columns": {"amt": {"abs_tol": -1}},
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValidationError, match="greater than or equal to 0"):
        load_reconcile_config(cfg)


def test_cross_executor_identity_detects_same_duckdb_file(tmp_path: Path) -> None:
    db = tmp_path / "x.duckdb"
    c1 = duckdb.connect(str(db))
    c1.execute("CREATE TABLE s (id INT, amt DECIMAL(10, 2)); INSERT INTO s VALUES (1, 1.00)")
    ex = DuckDBExecutor(c1)
    res = run_reconciliation(
        _suite(target_table="main.s"),
        lambda _spec, side: ex,
    )
    c1.close()
    assert res.passed is False
    assert any(d.code == "INF-REC-004" for d in res.diagnostics)


def _write_project(tmp_path: Path, **table: Any) -> tuple[Path, Path, Path]:
    duck = tmp_path / "parity.duckdb"
    c = duckdb.connect(str(duck))
    c.execute("CREATE SCHEMA leg; CREATE SCHEMA dbt;")
    c.execute("CREATE TABLE leg.a (id INT, amt DECIMAL(10, 2), d DATE)")
    c.execute("INSERT INTO leg.a VALUES (1, 1.00, DATE '2026-12-01'), (2, 2.00, DATE '2026-12-02')")
    c.execute("CREATE TABLE dbt.a AS SELECT * FROM leg.a")
    c.close()
    spec: dict[str, Any] = {
        "model_name": "dim_a",
        "source_table": "leg.a",
        "target_table": "dbt.a",
        "join_columns": ["id"],
    }
    spec.update(table)
    cfg = tmp_path / "reconcile_config.yml"
    cfg.write_text(
        yaml.safe_dump({"engine": "duckdb", "duckdb_path": str(duck), "tables": [spec]}),
        encoding="utf-8",
    )
    return duck, cfg, tmp_path / "state.db"


def _reconcile(cfg: Path, db: Path, capsys: pytest.CaptureFixture[str], *extra: str) -> Any:
    rc = main(
        ["reconcile", "--config", str(cfg), "--state-db", str(db), "--format", "json", *extra]
    )
    out = json.loads(capsys.readouterr().out)
    out["_rc"] = rc
    return out


def _add_row(duck: Path, row_id: int, day: str) -> None:
    c = duckdb.connect(str(duck))
    c.execute(f"INSERT INTO leg.a VALUES ({row_id}, {row_id}.00, DATE '{day}')")
    c.execute(f"INSERT INTO dbt.a VALUES ({row_id}, {row_id}.00, DATE '{day}')")
    c.close()


def test_config_digest_holds_no_secret_and_ignores_password_rotation() -> None:
    data: dict[str, Any] = {
        "oracle_dsn": "scott/tiger@db:1521/pdb",
        "tables": [{"model_name": "m", "source_connection": "postgresql://u:S3cret!@h/db"}],
    }
    digest = reconcile_config_digest_of(data)
    assert "tiger" not in digest.canonical_json and "S3cret" not in digest.canonical_json
    rotated = json.loads(json.dumps(data))
    rotated["tables"][0]["source_connection"] = "postgresql://u:Other1@h/db"
    assert reconcile_config_digest_of(rotated).sha256 == digest.sha256
    moved = json.loads(json.dumps(data))
    moved["tables"][0]["source_connection"] = "postgresql://u:S3cret!@other-host/db"
    assert reconcile_config_digest_of(moved).sha256 != digest.sha256


def test_cli_stores_config_content_and_hash(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _duck, cfg, db = _write_project(tmp_path, drop_columns=["d"])
    out = _reconcile(cfg, db, capsys, "--cycle-id", "2026-12-02")
    assert out["_rc"] == 0
    canonical = json.dumps(
        yaml.safe_load(cfg.read_text(encoding="utf-8")),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    sha = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    assert out["config_sha256"] == sha
    assert reconcile_config_digest(cfg).sha256 == sha
    assert out["cycle_id"] == "2026-12-02"
    assert {"model": "dim_a", "kind": "drop_columns", "detail": "d"} in out["evidence"]
    with StateLedger(db) as ledger:
        assert ledger.reconcile_config_hash(out["run_id"]) == sha
        stored = ledger.reconcile_run_config(out["run_id"])
        assert stored is not None
        assert stored["config_sha256"] == sha
        assert json.loads(stored["config_json"]) == yaml.safe_load(cfg.read_text(encoding="utf-8"))
        assert stored["cycle_id"] == "2026-12-02"
        rows = [r for r in ledger.list_reconciliations(out["run_id"])]
        assert rows and all(r["cycle_id"] == "2026-12-02" for r in rows)
        evidence = json.loads(rows[0]["evidence_json"])
        assert {"kind": "drop_columns", "detail": "d"} in evidence["limits"]
        assert ledger.reconcile_config_hash("run_unknown") is None


def test_same_data_twice_is_one_cycle(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    duck, cfg, db = _write_project(tmp_path)

    def cycles() -> int:
        with StateLedger(db) as ledger:
            return ledger.consecutive_passing_cycles("dim_a")

    out = _reconcile(cfg, db, capsys)
    assert out["_rc"] == 0
    assert any(d["code"] == "INF-REC-006" for d in out["diagnostics"])
    assert cycles() == 0
    _reconcile(cfg, db, capsys, "--cycle-id", "2026-12-01")
    _reconcile(cfg, db, capsys, "--cycle-id", "2026-12-01")
    assert cycles() == 1
    out = _reconcile(cfg, db, capsys, "--cycle-id", "2026-12-02")
    assert cycles() == 1
    assert out["cycles"][0]["dual_run_cycles"] == 1
    _add_row(duck, 3, "2026-12-03")
    _reconcile(cfg, db, capsys, "--cycle-id", "2026-12-03")
    assert cycles() == 2
    for window in ("2026-12-01..2026-12-02", "2026-12-01..2026-12-02", "2026-12-02..2026-12-03"):
        _reconcile(cfg, db, capsys, "--partition-key", "d", "--partition-window", window)
    assert cycles() == 4
    _reconcile(
        cfg,
        db,
        capsys,
        "--partition-key",
        "d",
        "--partition-window",
        "2026-12-02..2026-12-03",
        "--partition-step",
        "day",
    )
    assert cycles() == 4


def test_failed_run_breaks_the_cycle_streak(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    duck, cfg, db = _write_project(tmp_path)
    _reconcile(cfg, db, capsys, "--cycle-id", "c1")
    _add_row(duck, 3, "2026-12-03")
    _reconcile(cfg, db, capsys, "--cycle-id", "c2")
    c = duckdb.connect(str(duck))
    c.execute("UPDATE dbt.a SET amt = 99 WHERE id = 3")
    c.close()
    assert _reconcile(cfg, db, capsys, "--cycle-id", "c3")["_rc"] == 1
    with StateLedger(db) as ledger:
        assert ledger.consecutive_passing_cycles("dim_a") == 0


@pytest.mark.parametrize("bad", ["", "  ", "a b", "x;drop", "a" * 65])
def test_cycle_id_is_validated(
    tmp_path: Path, bad: str, capsys: pytest.CaptureFixture[str]
) -> None:
    _duck, cfg, db = _write_project(tmp_path)
    with pytest.raises(SystemExit) as exc:
        main(["reconcile", "--config", str(cfg), "--state-db", str(db), "--cycle-id", bad])
    assert exc.value.code == 2
    assert "business date or batch id" in capsys.readouterr().err


def _bind(ledger: StateLedger, model: str) -> None:
    record_signed_conversion(ledger, model)
    run_id = ledger.start_run("validate", cli_args={"dbt_compile": True})
    for gate in ("dbt_compile", "overall"):
        ledger.record_gate_verdict(
            run_id, command="validate", subject="project", gate=gate, verdict="PASS"
        )
    record_ledger_evidence(ledger, run_id, "validate")
    ledger.finish_run(run_id, status="COMPLETED")


def _record_run(ledger: StateLedger, model: str, cycle_id: str | None) -> str:
    run_id = ledger.start_run("reconcile")
    for tier in SIGNOFF_REQUIRED_TIERS:
        ledger.record_reconciliation(
            run_id,
            model_name=model,
            tier=tier,
            schema_match=True,
            source_row_count=1,
            target_row_count=1,
            hash_mismatch_count=0,
            aggregate_deltas=None,
            verdict="PASS",
            cycle_id=cycle_id,
        )
    record_ledger_evidence(ledger, run_id, "reconcile")
    ledger.finish_run(run_id)
    return run_id


def test_required_cycles_cannot_be_lowered(tmp_path: Path) -> None:
    with StateLedger(tmp_path / "s.db") as ledger:
        _bind(ledger, "m")
        _record_run(ledger, "m", "c1")
        chk = ledger.check_sign_off(
            "m", required_cycles=1
        )
        assert chk.required_cycles == 2
        assert chk.eligible is False
        chk = ledger.check_sign_off(
            "m",
            config_required_cycles=1,
        )
        assert chk.required_cycles == 2
        chk = ledger.check_sign_off(
            "m", required_cycles=5
        )
        assert chk.required_cycles == 5


def test_reviewed_config_value_sets_the_requirement(tmp_path: Path) -> None:
    with StateLedger(tmp_path / "s.db") as ledger:
        _bind(ledger, "m")
        run_id = ledger.start_run("reconcile")
        for tier in SIGNOFF_REQUIRED_TIERS:
            ledger.record_reconciliation(
                run_id,
                model_name="m",
                tier=tier,
                schema_match=True,
                source_row_count=1,
                target_row_count=1,
                hash_mismatch_count=0,
                aggregate_deltas=None,
                verdict="PASS",
                cycle_id="c1",
                dual_run_cycles_required=1,
            )
        record_ledger_evidence(ledger, run_id, "reconcile")
        chk = ledger.check_sign_off("m")
        assert chk.required_cycles == 1
        assert chk.eligible is True
        assert chk.reconcile_run_ids == [run_id]


def test_ledger_counts_distinct_cycle_ids_only(tmp_path: Path) -> None:
    with StateLedger(tmp_path / "s.db") as ledger:
        _bind(ledger, "m")
        _record_run(ledger, "m", None)
        assert ledger.consecutive_passing_cycles("m") == 0
        _record_run(ledger, "m", "2026-12-01")
        r2 = _record_run(ledger, "m", "2026-12-01")
        assert ledger.consecutive_passing_cycles("m") == 1
        r3 = _record_run(ledger, "m", "2026-12-02")
        assert ledger.consecutive_passing_cycles("m") == 2
        chk = ledger.check_sign_off("m")
        assert chk.eligible is True
        assert chk.reconcile_run_ids == [r3, r2]


def test_signoff_cli_required_cycles_cannot_lower(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = tmp_path / "s.db"
    with StateLedger(db) as ledger:
        _bind(ledger, "m")
        _record_run(ledger, "m", "c1")
    rc = cli_signoff(
        main,
        [
            "signoff",
            "--model",
            "m",
            "--required-cycles",
            "1",
            "--state-db",
            str(db),
            "--format",
            "json",
        ],
    )
    out = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert "2 consecutive" in out["models"][0]["reasons"]
