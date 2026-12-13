from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
import sqlglot

from inf2dbt.reconcile.query_builder import (
    ReconcileSuiteConfig,
    TableReconcileSpec,
    ThresholdRule,
    load_reconcile_config,
    threshold_match_predicate,
)
from inf2dbt.reconcile.runner import _within_tolerance, run_duckdb_reconciliation

_TOLERANCE_CASES = [
    ("neither_equal", None, None, 100.0, 100.0, True),
    ("neither_tiny_diff", None, None, 100.0, 100.00001, False),
    ("neither_null_null", None, None, None, None, True),
    ("neither_null_zero", None, None, None, 0.0, False),
    ("abs_only_within", 1.0, None, 10.0, 10.5, True),
    ("abs_only_boundary", 1.0, None, 100.0, 101.0, True),
    ("abs_only_exceeds", 1.0, None, 1000.0, 1005.0, False),
    ("abs_only_zero_src_within", 1.0, None, 0.0, 0.5, True),
    ("abs_only_zero_src_exceeds", 1.0, None, 0.0, 1.5, False),
    ("abs_only_null_zero", 1.0, None, None, 0.0, False),
    ("pct_only_within", None, 1.0, 1000.0, 1005.0, True),
    ("pct_only_boundary", None, 1.0, 100.0, 101.0, True),
    ("pct_only_exceeds", None, 1.0, 10.0, 10.5, False),
    ("pct_only_negative_within", None, 1.0, -100.0, -100.5, True),
    ("pct_only_negative_exceeds", None, 1.0, -100.0, -102.0, False),
    ("pct_only_zero_src_equal", None, 1.0, 0.0, 0.0, True),
    ("pct_only_zero_src_diff", None, 1.0, 0.0, 0.01, False),
    ("pct_only_null_zero", None, 1.0, None, 0.0, False),
    ("both_pass", 1.0, 1.0, 100.0, 100.5, True),
    ("both_boundary", 1.0, 1.0, 100.0, 101.0, True),
    ("both_abs_ok_pct_fail", 1.0, 1.0, 10.0, 10.5, False),
    ("both_abs_fail_pct_ok", 1.0, 1.0, 1000.0, 1005.0, False),
    ("both_fail", 1.0, 1.0, 100.0, 105.0, False),
    ("both_zero_src_equal", 1.0, 1.0, 0.0, 0.0, True),
    ("both_zero_src_diff", 1.0, 1.0, 0.0, 0.01, False),
    ("both_explicit_zero_abs_fails", 0.0, 1.0, 100.0, 100.5, False),
    ("both_explicit_zero_pct_fails", 1.0, 0.0, 100.0, 100.5, False),
    ("both_null_null", 1.0, 1.0, None, None, True),
    ("both_null_zero", 1.0, 1.0, None, 0.0, False),
]


def test_threshold_rule_defaults_to_none_and_loads_from_yaml(tmp_path: Path) -> None:
    empty = ThresholdRule()
    assert empty.abs_tol is None
    assert empty.pct_tol is None

    cfg_path = tmp_path / "reconcile_config.yml"
    cfg_path.write_text(
        "engine: duckdb\n"
        "tables:\n"
        "  - model_name: m\n"
        "    source_table: s\n"
        "    target_table: t\n"
        "    threshold_columns:\n"
        "      c_none: {}\n"
        "      c_abs:\n"
        "        abs_tol: 0.5\n"
        "        reason: rounding\n"
        "      c_pct:\n"
        "        pct_tol: 1.0\n"
        "      c_both:\n"
        "        abs_tol: 0.5\n"
        "        pct_tol: 1.0\n"
        "        reason: rounding\n",
        encoding="utf-8",
    )
    suite = load_reconcile_config(cfg_path)
    rules = suite.tables[0].threshold_columns
    assert rules["c_none"] == ThresholdRule(abs_tol=None, pct_tol=None)
    assert rules["c_abs"] == ThresholdRule(abs_tol=0.5, pct_tol=None, reason="rounding")
    assert rules["c_pct"] == ThresholdRule(abs_tol=None, pct_tol=1.0)
    assert rules["c_both"] == ThresholdRule(abs_tol=0.5, pct_tol=1.0, reason="rounding")


@pytest.mark.parametrize(
    ("name", "abs_tol", "pct_tol", "src_val", "tgt_val", "expected"),
    _TOLERANCE_CASES,
    ids=[c[0] for c in _TOLERANCE_CASES],
)
def test_python_sql_and_duckdb_tiers_agree_on_tolerance(
    name: str,
    abs_tol: float | None,
    pct_tol: float | None,
    src_val: float | None,
    tgt_val: float | None,
    expected: bool,
) -> None:
    rule = ThresholdRule(abs_tol=abs_tol, pct_tol=pct_tol, reason="test tolerance")

    py_ok, _delta = _within_tolerance(src_val, tgt_val, rule)
    assert py_ok is expected, f"{name}: Python mismatch"

    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE TABLE s (id INT, amt DOUBLE)")
        con.execute("CREATE TABLE t (id INT, amt DOUBLE)")
        con.execute("INSERT INTO s VALUES (1, ?)", [src_val])
        con.execute("INSERT INTO t VALUES (1, ?)", [tgt_val])

        pred = threshold_match_predicate("s.amt", "t.amt", rule, dialect="duckdb")
        sql_ok = con.execute(f"SELECT {pred} FROM s JOIN t ON s.id = t.id").fetchone()[0]
        assert sql_ok is expected, f"{name}: SQL predicate mismatch"

        suite = ReconcileSuiteConfig(
            tables=[
                TableReconcileSpec(
                    model_name="m",
                    source_table="s",
                    target_table="t",
                    join_columns=["id"],
                    threshold_columns={"amt": rule},
                )
            ]
        )
        res = run_duckdb_reconciliation(suite, con=con, tier="all")
        verdicts = {r.tier: r.verdict for r in res.tier_results}
        exp_verdict = "PASS" if expected else "FAIL"
        assert verdicts["schema"] == "PASS"
        assert verdicts["count"] == exp_verdict, f"{name}: Tier 2 count verdict {verdicts}"
        assert verdicts["row"] == exp_verdict, f"{name}: Tier 3 row verdict {verdicts}"
        assert verdicts["data"] == exp_verdict, f"{name}: Tier 4 data verdict {verdicts}"
        assert res.passed is expected
    finally:
        con.close()


@pytest.mark.parametrize(
    ("src_val", "tgt_val", "expected"),
    [
        (100.0, 100.5, True),
        (10.0, 10.5, False),
        (1000.0, 1005.0, False),
    ],
)
def test_keyless_row_tier_enforces_both_tolerances(
    src_val: float,
    tgt_val: float,
    expected: bool,
) -> None:
    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE TABLE s (grp VARCHAR, amt DOUBLE)")
        con.execute("CREATE TABLE t (grp VARCHAR, amt DOUBLE)")
        con.execute("INSERT INTO s VALUES ('A', ?)", [src_val])
        con.execute("INSERT INTO t VALUES ('A', ?)", [tgt_val])
        suite = ReconcileSuiteConfig(
            tables=[
                TableReconcileSpec(
                    model_name="m_keyless",
                    source_table="s",
                    target_table="t",
                    join_columns=[],
                    threshold_columns={
                        "amt": ThresholdRule(abs_tol=1.0, pct_tol=1.0, reason="test tolerance")
                    },
                )
            ]
        )
        res = run_duckdb_reconciliation(suite, con=con, tier="row")
        assert res.passed is expected
        assert res.tier_results[0].verdict == ("PASS" if expected else "FAIL")
    finally:
        con.close()


@pytest.mark.parametrize("dialect", ["duckdb", "postgres", "oracle", "teradata", "trino", "spark"])
@pytest.mark.parametrize(
    "rule",
    [
        ThresholdRule(),
        ThresholdRule(abs_tol=0.5),
        ThresholdRule(pct_tol=1.0),
        ThresholdRule(abs_tol=0.5, pct_tol=1.0),
    ],
)
def test_threshold_predicate_parses_across_dialects_for_all_combinations(
    dialect: str, rule: ThresholdRule
) -> None:
    pred = threshold_match_predicate("s.amt", "t.amt", rule, dialect=dialect)
    sqlglot.parse_one(f"SELECT 1 FROM s JOIN t ON {pred}", read=dialect)
