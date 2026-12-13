from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from odi2dbt.reconcile.canonicalizer import ColumnSpec, canonical_column_expr, classify_type_family
from odi2dbt.reconcile.query_builder import (
    UnsafeReconcileConfigError,
    safe_table_ref,
    safe_where_filter,
)
from odi2dbt.reconcile.runner import (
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


def _suite(**kw: object) -> ReconcileSuiteConfig:
    tbl: dict[str, object] = {"model_name": "m", "source_table": "s", "target_table": "t", "join_columns": ["id"]}
    tbl.update(kw.pop("tbl", {}))
    return ReconcileSuiteConfig(tables=[ReconcileTableConfig(**tbl)], **kw)


def _v(res: ReconcileSuiteResult) -> dict[str, str]:
    return {r.tier: r.verdict for r in res.tier_results}


def _codes(res: ReconcileSuiteResult) -> set[str]:
    return {d.code for d in res.diagnostics}


def test_duplicate_keys_fail_data_tier(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s AS SELECT * FROM (VALUES (1, 'a'), (1, 'b'), (2, 'c')) v(id, x)")
    con.execute("CREATE TABLE t AS SELECT * FROM (VALUES (1, 'a'), (1, 'b'), (2, 'c')) v(id, x)")
    res = run_duckdb_reconciliation(_suite(), con=con)
    assert _v(res)["data"] == "FAIL"
    assert "ODI-REC-004" in _codes(res)
    assert res.passed is False


def test_scale_12_difference_is_detected(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (id INT, amt DECIMAL(38, 12))")
    con.execute("CREATE TABLE t (id INT, amt DECIMAL(38, 12))")
    con.execute("INSERT INTO s VALUES (1, 1.000000000001)")
    con.execute("INSERT INTO t VALUES (1, 1.000000000002)")
    res = run_duckdb_reconciliation(_suite(), con=con)
    assert _v(res)["row"] == "FAIL" and _v(res)["data"] == "FAIL"


def test_float_compares_exactly(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (id INT, v DOUBLE)")
    con.execute("CREATE TABLE t (id INT, v DOUBLE)")
    con.execute("INSERT INTO s VALUES (1, 1e-12), (2, -0.0)")
    con.execute("INSERT INTO t VALUES (1, 2e-12), (2, 0.0)")
    res = run_duckdb_reconciliation(_suite(), con=con)
    assert _v(res)["data"] == "FAIL"
    rows = res.tier_results[-1].details
    assert "1" in str(rows) and res.passed is False


def test_equal_tables_pass(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s AS SELECT 1 AS id, CAST(1.50 AS DECIMAL(10,2)) AS amt, 1e-12::DOUBLE AS f")
    con.execute("CREATE TABLE t AS SELECT 1 AS id, CAST(1.5 AS DECIMAL(18,4)) AS amt, 1e-12::DOUBLE AS f")
    res = run_duckdb_reconciliation(_suite(), con=con)
    assert res.passed, [(r.tier, r.verdict, r.details) for r in res.tier_results]


@pytest.mark.parametrize(
    "where",
    [
        "1=1; DROP TABLE s",
        "id IN (SELECT id FROM secrets)",
        "read_csv('/etc/passwd') IS NOT NULL",
        "id = 1 UNION SELECT 1",
        "id = 1 --",
    ],
)
def test_where_filter_injection_is_rejected(where: str, con: duckdb.DuckDBPyConnection) -> None:
    with pytest.raises(UnsafeReconcileConfigError):
        safe_where_filter(where)
    con.execute("CREATE TABLE s AS SELECT 1 AS id")
    con.execute("CREATE TABLE t AS SELECT 1 AS id")
    res = run_duckdb_reconciliation(_suite(tbl={"where_filter": where}), con=con)
    assert res.passed is False and "ODI-REC-005" in _codes(res)
    assert con.execute("SELECT COUNT(*) FROM s").fetchone() == (1,)


def test_safe_where_filter_keeps_plain_predicates() -> None:
    assert safe_where_filter("load_dt >= DATE '2024-01-01' AND status <> 'X'") is not None


@pytest.mark.parametrize("name", ["s; drop table t", "a.b.c.d", "s --", "read_csv('x')", ""])
def test_unsafe_table_names_rejected(name: str) -> None:
    with pytest.raises(UnsafeReconcileConfigError):
        safe_table_ref(name)


def test_source_equal_target_is_rejected(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s AS SELECT 1 AS id")
    res = run_duckdb_reconciliation(_suite(tbl={"target_table": "S"}), con=con)
    assert res.passed is False and "ODI-REC-005" in _codes(res)


def test_non_duckdb_dialect_rejected(con: duckdb.DuckDBPyConnection) -> None:
    res = run_duckdb_reconciliation(_suite(dialect="oracle"), con=con)
    assert res.passed is False
    assert "ODI-REC-005" in _codes(res)
    assert all(r.verdict == "NOT_RUN" for r in res.tier_results)


def test_missing_table_is_not_run_not_crash(con: duckdb.DuckDBPyConnection) -> None:
    res = run_duckdb_reconciliation(_suite(), con=con)
    assert res.passed is False
    assert all(r.verdict in ("NOT_RUN", "FAIL") for r in res.tier_results)


def test_audit_helper_never_overwrites_human_edits(tmp_path: Path) -> None:
    suite = _suite(engine="audit-helper", dbt_dir=str(tmp_path))
    first = run_reconciliation_suite(suite)
    assert first.passed is False
    written = [Path(p) for p in first.emitted_files]
    assert written
    written[0].write_text(written[0].read_text(encoding="utf-8") + "\n-- reviewed by a human\n", encoding="utf-8")
    second = run_reconciliation_suite(suite)
    assert "-- reviewed by a human" in written[0].read_text(encoding="utf-8")
    assert any("human" in d.message.lower() for d in second.diagnostics)


@pytest.mark.parametrize(
    ("raw", "family"),
    [
        ("INTERVAL", "other"),
        ("INTERVAL DAY TO SECOND", "other"),
        ("INTEGER[]", "other"),
        ("DECIMAL(10,2)[]", "other"),
        ("LIST(INTEGER)", "other"),
        ("DOUBLE", "float"),
        ("NUMBER(12,3)", "numeric"),
        ("BIGINT", "numeric"),
    ],
)
def test_type_family_classification(raw: str, family: str) -> None:
    assert classify_type_family(raw) == family


def test_oracle_date_keeps_time_and_varchar_has_length() -> None:
    d = canonical_column_expr(ColumnSpec("d", "D", "DATE", "date"), dialect="oracle")
    assert "HH24:MI:SS" in d
    v = canonical_column_expr(ColumnSpec("v", "V", "VARCHAR2(10)", "varchar"), dialect="oracle")
    assert "VARCHAR2(4000)" in v
    with pytest.raises(ValueError):
        canonical_column_expr(ColumnSpec("v", "V", "TEXT", "varchar"), dialect="mysql")


def test_identifier_quoting_escapes_quotes() -> None:
    expr = canonical_column_expr(ColumnSpec("x", 'a"b', "VARCHAR", "varchar"), dialect="duckdb")
    assert '"a""b"' in expr
