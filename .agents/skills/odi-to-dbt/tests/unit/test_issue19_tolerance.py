from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
import sqlglot

from odi2dbt.reconcile.canonicalizer import ColumnSpec
from odi2dbt.reconcile.query_builder import ThresholdRule, _column_mismatch_predicate
from odi2dbt.reconcile.runner import (
    ColumnThresholdConfig,
    ReconcileSuiteConfig,
    ReconcileTableConfig,
    _num_within_tol,
    run_duckdb_reconciliation,
)

_TOLERANCE_CASES = [
    ("neither_equal", None, None, 100.0, 100.0, True),
    ("neither_tiny_diff", None, None, 100.0, 100.01, False),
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


def test_threshold_config_defaults_and_yaml_loading(tmp_path: Path) -> None:
    empty_cfg = ColumnThresholdConfig()
    assert empty_cfg.abs_tol is None
    assert empty_cfg.pct_tol is None
    empty_rule = ThresholdRule()
    assert empty_rule.abs_tol is None
    assert empty_rule.pct_tol is None

    cfg_path = tmp_path / "reconcile_config.yml"
    cfg_path.write_text(
        "engine: duckdb\n"
        "tables:\n"
        "  - model_name: m\n"
        "    source_table: s\n"
        "    target_table: t\n"
        "    join_columns: [id]\n"
        "    thresholds:\n"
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
    suite = ReconcileSuiteConfig.from_yaml(cfg_path)
    thresholds = suite.tables[0].thresholds
    assert thresholds["c_none"] == ColumnThresholdConfig(abs_tol=None, pct_tol=None)
    assert thresholds["c_abs"] == ColumnThresholdConfig(abs_tol=0.5, pct_tol=None, reason="rounding")
    assert thresholds["c_pct"] == ColumnThresholdConfig(abs_tol=None, pct_tol=1.0)
    assert thresholds["c_both"] == ColumnThresholdConfig(abs_tol=0.5, pct_tol=1.0, reason="rounding")


@pytest.mark.parametrize("col_type", ["DECIMAL(18,2)", "DOUBLE"])
@pytest.mark.parametrize(
    ("name", "abs_tol", "pct_tol", "src_val", "tgt_val", "expected"),
    _TOLERANCE_CASES,
    ids=[c[0] for c in _TOLERANCE_CASES],
)
def test_python_sql_and_duckdb_tiers_agree_on_tolerance(
    col_type: str,
    name: str,
    abs_tol: float | None,
    pct_tol: float | None,
    src_val: float | None,
    tgt_val: float | None,
    expected: bool,
) -> None:
    rule = ThresholdRule(abs_tol=abs_tol, pct_tol=pct_tol)

    assert _num_within_tol(src_val, tgt_val, rule) is expected, f"{name}: Python mismatch"

    con = duckdb.connect(":memory:")
    try:
        con.execute(f"CREATE TABLE s (id INT, amt {col_type})")
        con.execute(f"CREATE TABLE t (id INT, amt {col_type})")
        con.execute("INSERT INTO s VALUES (1, ?)", [src_val])
        con.execute("INSERT INTO t VALUES (1, ?)", [tgt_val])

        family = "float" if col_type == "DOUBLE" else "numeric"
        col = ColumnSpec(logical_name="amt", physical_name="amt", raw_type=col_type, family=family)
        mismatch_sql = _column_mismatch_predicate(col, col, rule, dialect="duckdb")
        is_mismatch = con.execute(f"SELECT {mismatch_sql} FROM s JOIN t ON s.id = t.id").fetchone()[0]
        assert (not is_mismatch) is expected, f"{name} ({col_type}): SQL predicate mismatch"

        suite = ReconcileSuiteConfig(
            tables=[
                ReconcileTableConfig(
                    model_name="m",
                    source_table="s",
                    target_table="t",
                    join_columns=["id"],
                    thresholds={
                        "amt": ColumnThresholdConfig(abs_tol=abs_tol, pct_tol=pct_tol, reason="test tolerance")
                    },
                )
            ]
        )
        res = run_duckdb_reconciliation(suite, con=con, tier="all")
        verdicts = {r.tier: r.verdict for r in res.tier_results}
        exp_verdict = "PASS" if expected else "FAIL"
        assert verdicts["schema"] == "PASS"
        assert verdicts["count"] == exp_verdict, f"{name} ({col_type}): Tier 2 verdict {verdicts}"
        assert verdicts["row"] == exp_verdict, f"{name} ({col_type}): Tier 3 verdict {verdicts}"
        assert verdicts["data"] == exp_verdict, f"{name} ({col_type}): Tier 4 verdict {verdicts}"
        assert res.passed is expected
    finally:
        con.close()


def test_num_within_tol_none_rule_requires_exact_equality() -> None:
    assert _num_within_tol(10, 10, None) is True
    assert _num_within_tol(10, 10.01, None) is False
    assert _num_within_tol(None, None, None) is True
    assert _num_within_tol(None, 0, None) is False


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
def test_column_mismatch_predicate_parses_across_dialects_for_all_combinations(
    dialect: str, rule: ThresholdRule
) -> None:
    col = ColumnSpec(logical_name="amt", physical_name="amt", raw_type="DECIMAL(18,2)", family="numeric")
    pred = _column_mismatch_predicate(col, col, rule, dialect=dialect)
    sqlglot.parse_one(f"SELECT 1 FROM s JOIN t ON s.id = t.id WHERE {pred}", read=dialect)
