from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from odi2dbt.reconcile.canonicalizer import ColumnSpec, canonical_column_expr
from odi2dbt.reconcile.runner import (
    ColumnThresholdConfig,
    ReconcileSuiteConfig,
    ReconcileSuiteResult,
    ReconcileTableConfig,
    run_duckdb_reconciliation,
    run_reconciliation_suite,
)


@pytest.fixture
def con() -> duckdb.DuckDBPyConnection:
    c = duckdb.connect(":memory:")
    yield c
    c.close()


def _suite(**tbl_kwargs: object) -> ReconcileSuiteConfig:
    defaults: dict[str, object] = {
        "model_name": "m",
        "source_table": "s",
        "target_table": "t",
        "join_columns": ["id"],
    }
    defaults.update(tbl_kwargs)
    return ReconcileSuiteConfig(tables=[ReconcileTableConfig(**defaults)])


def _verdicts(res: ReconcileSuiteResult) -> list[tuple[str, str]]:
    return [(r.tier, r.verdict) for r in res.tier_results]


@pytest.mark.parametrize("tier", ["count", "row", "data"])
def test_schema_mismatch_fails_single_requested_downstream_tier(
    con: duckdb.DuckDBPyConnection, tier: str
) -> None:
    con.execute("CREATE TABLE s (id INT, a INT, b INT); INSERT INTO s VALUES (1, 1, 1)")
    con.execute("CREATE TABLE t (id INT, a INT); INSERT INTO t VALUES (1, 1)")
    res = run_duckdb_reconciliation(_suite(), con=con, tier=tier)
    assert res.passed is False
    assert _verdicts(res) == [("schema", "FAIL"), (tier, "NOT_RUN")]


def test_schema_mismatch_records_every_skipped_tier_for_all(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (id INT, a INT); CREATE TABLE t (id INT, z VARCHAR)")
    res = run_duckdb_reconciliation(_suite(), con=con, tier="all")
    assert res.passed is False
    assert _verdicts(res) == [
        ("schema", "FAIL"),
        ("count", "NOT_RUN"),
        ("row", "NOT_RUN"),
        ("data", "NOT_RUN"),
    ]


def test_passed_requires_at_least_one_result_and_no_not_run(con: duckdb.DuckDBPyConnection, tmp_path: Path) -> None:
    assert ReconcileSuiteResult(engine="duckdb").passed is False
    assert run_duckdb_reconciliation(ReconcileSuiteConfig(), con=con).passed is False

    suite_a = ReconcileSuiteConfig(
        engine="audit-helper",
        dbt_dir=str(tmp_path),
        tables=[ReconcileTableConfig(model_name="m", source_table="s", target_table="t", join_columns=["id"])],
    )
    res_a = run_reconciliation_suite(suite_a)
    assert res_a.passed is False
    assert _verdicts(res_a) == [("data", "NOT_RUN")]
    assert len(res_a.emitted_files) == 1

    suite_r = ReconcileSuiteConfig(
        engine="reladiff",
        tables=[ReconcileTableConfig(model_name="m", source_table="s", target_table="t", join_columns=["id"])],
    )
    res_r = run_reconciliation_suite(suite_r)
    assert res_r.passed is False
    assert _verdicts(res_r) == [("data", "NOT_RUN")]


def test_decimal_precision_negative_zero_and_int_vs_decimal(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (id INT, a DECIMAL(22, 2)); INSERT INTO s VALUES (1, 123456789012345678.01)")
    con.execute("CREATE TABLE t (id INT, a DECIMAL(22, 2)); INSERT INTO t VALUES (1, 123456789012345678.02)")
    res_prec = run_duckdb_reconciliation(_suite(), con=con)
    assert res_prec.passed is False
    assert ("row", "FAIL") in _verdicts(res_prec)

    con.execute("DROP TABLE s; DROP TABLE t")
    con.execute("CREATE TABLE s (id INT, a DECIMAL(18,2), b INT); INSERT INTO s VALUES (1, -0.00, 5)")
    con.execute("CREATE TABLE t (id INT, a DECIMAL(18,2), b DECIMAL(18,2)); INSERT INTO t VALUES (1, 0.00, 5.00)")
    res_eq = run_duckdb_reconciliation(_suite(), con=con)
    assert res_eq.passed is True


def test_delimiter_escape_null_sentinel_boolean_and_whitespace(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (id INT, a VARCHAR, b VARCHAR); INSERT INTO s VALUES (1, 'x|y', 'z')")
    con.execute("CREATE TABLE t (id INT, a VARCHAR, b VARCHAR); INSERT INTO t VALUES (1, 'x', 'y|z')")
    assert run_duckdb_reconciliation(_suite(), con=con).passed is False

    con.execute("DROP TABLE s; DROP TABLE t")
    con.execute("CREATE TABLE s (id INT, a VARCHAR, b VARCHAR); INSERT INTO s VALUES (1, 'x\\', 'y')")
    con.execute("CREATE TABLE t (id INT, a VARCHAR, b VARCHAR); INSERT INTO t VALUES (1, 'x', '\\y')")
    assert run_duckdb_reconciliation(_suite(), con=con).passed is False

    con.execute("DROP TABLE s; DROP TABLE t")
    con.execute("CREATE TABLE s (id INT, a VARCHAR); INSERT INTO s VALUES (1, NULL), (2, '_null_recon_')")
    con.execute("CREATE TABLE t (id INT, a VARCHAR); INSERT INTO t VALUES (1, 'N'), (2, NULL)")
    assert run_duckdb_reconciliation(_suite(), con=con).passed is False

    con.execute("DROP TABLE s; DROP TABLE t")
    con.execute("CREATE TABLE s (id INT, flag BOOLEAN); INSERT INTO s VALUES (1, NULL)")
    con.execute("CREATE TABLE t (id INT, flag BOOLEAN); INSERT INTO t VALUES (1, FALSE)")
    assert run_duckdb_reconciliation(_suite(), con=con).passed is False

    con.execute("DROP TABLE s; DROP TABLE t")
    con.execute("CREATE TABLE s (id INT, a VARCHAR); INSERT INTO s VALUES (1, 'abc ')")
    con.execute("CREATE TABLE t (id INT, a VARCHAR); INSERT INTO t VALUES (1, 'abc')")
    assert run_duckdb_reconciliation(_suite(), con=con).passed is False


@pytest.mark.parametrize("dialect", ["duckdb", "postgres", "oracle", "teradata", "spark", "trino", "tsql"])
def test_canonicalizer_all_dialects_exact_decimal_char_rtrim_and_framing(dialect: str) -> None:
    num_sql = canonical_column_expr(ColumnSpec("amt", "amt", "DECIMAL(18,2)", "numeric"), dialect=dialect)
    assert ("NUMBER(38, 2)" if dialect == "oracle" else "DECIMAL(38, 2)") in num_sql
    assert "38, 10)" not in num_sql
    assert "DOUBLE" not in num_sql.upper()
    assert "'N'" in num_sql and "'V:'" in num_sql

    char_sql = canonical_column_expr(ColumnSpec("cd", "cd", "CHAR(10)", "char"), dialect=dialect)
    assert "RTRIM" in char_sql.upper()

    vchar_sql = canonical_column_expr(ColumnSpec("nm", "nm", "VARCHAR(50)", "varchar"), dialect=dialect)
    assert "RTRIM" not in vchar_sql.upper()


def test_thresholds_null_vs_zero_and_pct_tolerance(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (id INT, amt DECIMAL(18,2)); INSERT INTO s VALUES (1, NULL)")
    con.execute("CREATE TABLE t (id INT, amt DECIMAL(18,2)); INSERT INTO t VALUES (1, 0.00)")
    suite = _suite(thresholds={"amt": ColumnThresholdConfig(abs_tol=1.0, reason="test tolerance")})
    assert run_duckdb_reconciliation(suite, con=con).passed is False

    con.execute("DROP TABLE s; DROP TABLE t")
    con.execute("CREATE TABLE s (id INT, amt DECIMAL(18,2)); INSERT INTO s VALUES (1, 100.00)")
    con.execute("CREATE TABLE t (id INT, amt DECIMAL(18,2)); INSERT INTO t VALUES (1, 101.50)")
    suite_pct = ReconcileSuiteConfig(
        max_pct_tol=2.0,
        tables=[
            ReconcileTableConfig(
                model_name="m",
                source_table="s",
                target_table="t",
                join_columns=["id"],
                thresholds={"amt": ColumnThresholdConfig(pct_tol=2.0)},
            )
        ],
    )
    assert run_duckdb_reconciliation(suite_pct, con=con).passed is True

    con.execute("UPDATE t SET amt = 105.00 WHERE id = 1")
    assert run_duckdb_reconciliation(suite_pct, con=con).passed is False


def test_null_join_keys_column_mapping_and_uncapped_ordered_samples(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (id INT, old_col VARCHAR); INSERT INTO s VALUES (NULL, 'ok'), (1, 'a')")
    con.execute("CREATE TABLE t (id INT, new_col VARCHAR); INSERT INTO t VALUES (NULL, 'ok'), (1, 'a')")
    suite_ren = _suite(column_mapping={"old_col": "new_col"})
    assert run_duckdb_reconciliation(suite_ren, con=con).passed is True

    con.execute("DROP TABLE s; DROP TABLE t")
    con.execute("CREATE TABLE s (id INT, v INT); INSERT INTO s VALUES (5,1),(3,1),(1,1),(4,1),(2,1)")
    con.execute("CREATE TABLE t (id INT, v INT); INSERT INTO t VALUES (5,9),(3,9),(1,9),(4,9),(2,9)")
    res = run_duckdb_reconciliation(_suite(sample_limit=3), con=con, tier="data")
    assert res.passed is False
    data_res = next(r for r in res.tier_results if r.tier == "data")
    assert data_res.details["mismatched_keys"] == 5
    assert len(data_res.details["samples"]) == 3
    assert [s["key_id"] for s in data_res.details["samples"]] == ["1", "2", "3"]
