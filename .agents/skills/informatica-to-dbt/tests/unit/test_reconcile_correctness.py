from __future__ import annotations

from collections.abc import Iterator, Sequence
from typing import Any

import duckdb
import pytest

from inf2dbt.reconcile.canonicalizer import (
    ColumnSpec,
    build_row_hash_expression,
    canonicalize_column_expr,
    normalize_logical_type,
)
from inf2dbt.reconcile.query_builder import (
    ReconcileSuiteConfig,
    TableReconcileSpec,
    ThresholdRule,
)
from inf2dbt.reconcile.runner import (
    ReconcileSuiteResult,
    TierExecutionResult,
    execute_reconcile_suite,
    run_duckdb_reconciliation,
)

ALL_DIALECTS = ("duckdb", "postgres", "oracle", "teradata", "spark", "trino", "tsql")


@pytest.fixture
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    c = duckdb.connect(":memory:")
    yield c
    c.close()


def _row_hashes(
    con: duckdb.DuckDBPyConnection,
    types: Sequence[str],
    rows: Sequence[Sequence[Any]],
) -> list[str]:
    names = [f"c{i}" for i in range(len(types))]
    con.execute("DROP TABLE IF EXISTS h")
    cols_sql = ", ".join(f"{n} {t}" for n, t in zip(names, types, strict=True))
    con.execute(f"CREATE TABLE h ({cols_sql})")
    for r in rows:
        con.execute(f"INSERT INTO h VALUES ({', '.join('?' * len(r))})", list(r))
    specs = []
    for n, t in zip(names, types, strict=True):
        ltype, scale = normalize_logical_type(t)
        specs.append(ColumnSpec(n, ltype, scale, raw_type=t))
    expr = build_row_hash_expression(specs, "duckdb", algorithm="md5")
    return [r[0] for r in con.execute(f"SELECT {expr} FROM h ORDER BY rowid").fetchall()]


def _suite(**kw: Any) -> ReconcileSuiteConfig:
    base: dict[str, Any] = {
        "model_name": "m",
        "source_table": "s",
        "target_table": "t",
        "join_columns": ["id"],
    }
    base.update(kw)
    return ReconcileSuiteConfig(tables=[TableReconcileSpec(**base)])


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
    assert _verdicts(res) == [(tier, "NOT_RUN")]
    assert res.tier_results[0].schema_match is False
    assert any(d.code == "INF-REC-001" for d in res.diagnostics)


def test_schema_mismatch_records_every_skipped_tier_for_all(
    con: duckdb.DuckDBPyConnection,
) -> None:
    con.execute("CREATE TABLE s (id INT, a INT); CREATE TABLE t (id INT, z VARCHAR)")
    res = run_duckdb_reconciliation(_suite(), con=con, tier="all")
    assert res.passed is False
    assert _verdicts(res) == [
        ("schema", "FAIL"),
        ("count", "NOT_RUN"),
        ("row", "NOT_RUN"),
        ("data", "NOT_RUN"),
    ]


def test_passed_requires_at_least_one_result_and_no_fail_or_not_run() -> None:
    assert ReconcileSuiteResult(engine="duckdb").passed is False
    ok = TierExecutionResult(model_name="m", tier="row", verdict="PASS")
    warn = TierExecutionResult(model_name="m", tier="row", verdict="WARN")
    not_run = TierExecutionResult(model_name="m", tier="row", verdict="NOT_RUN")
    assert ReconcileSuiteResult(engine="duckdb", tier_results=[ok, warn]).passed is True
    assert ReconcileSuiteResult(engine="duckdb", tier_results=[ok, not_run]).passed is False
    assert ReconcileSuiteResult(engine="duckdb", tier_results=[not_run]).status == "NOT_RUN"


def test_empty_suite_does_not_pass(con: duckdb.DuckDBPyConnection) -> None:
    assert run_duckdb_reconciliation(ReconcileSuiteConfig(), con=con).passed is False


def test_audit_helper_mode_a_is_not_run_not_pass() -> None:
    res = execute_reconcile_suite(_suite(), engine="audit-helper-ext")
    assert res.passed is False
    assert res.status == "NOT_RUN"
    assert _verdicts(res) == [("audit-helper-ext", "NOT_RUN")]
    assert len(res.emitted_files) == 1


def test_reladiff_unavailable_without_duckdb_is_not_run(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("shutil.which", lambda _name: None)
    res = execute_reconcile_suite(_suite(), engine="reladiff")
    assert res.passed is False
    assert _verdicts(res) == [("data", "NOT_RUN")]


def test_decimal_beyond_double_precision_is_distinguished(
    con: duckdb.DuckDBPyConnection,
) -> None:
    h = _row_hashes(
        con,
        ["DECIMAL(38,2)"],
        [("12345678901234567.12",), ("12345678901234567.13",)],
    )
    assert h[0] != h[1]


def test_decimal_half_rounding_is_exact_not_binary(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE d (x DECIMAL(10,3)); INSERT INTO d VALUES (2.675), (-0.001)")
    expr = canonicalize_column_expr(ColumnSpec("x", "DECIMAL", 2), "duckdb")
    vals = [r[0] for r in con.execute(f"SELECT {expr} FROM d ORDER BY rowid").fetchall()]
    assert vals == ["v:2.68", "v:0.00"]


def test_negative_zero_equals_zero(con: duckdb.DuckDBPyConnection) -> None:
    assert len(set(_row_hashes(con, ["DOUBLE"], [(-0.0,), (0.0,)]))) == 1


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
def test_decimal_uses_exact_decimal_cast_in_every_dialect(dialect: str) -> None:
    expr = canonicalize_column_expr(ColumnSpec("x", "DECIMAL", 2), dialect)
    assert "DOUBLE" not in expr.upper()
    assert "PRINTF" not in expr.upper()
    assert ("NUMBER(38, 2)" if dialect == "oracle" else "(38, 2)") in expr


def test_float_nan_and_inf_do_not_error(con: duckdb.DuckDBPyConnection) -> None:
    h = _row_hashes(con, ["DOUBLE"], [(float("nan"),), (float("inf"),), (float("-inf"),)])
    assert len(set(h)) == 3


def test_delimiter_inside_values_does_not_collide(con: duckdb.DuckDBPyConnection) -> None:
    h = _row_hashes(con, ["VARCHAR", "VARCHAR"], [("x|y", "z"), ("x", "y|z")])
    assert h[0] != h[1]


def test_escape_character_inside_values_does_not_collide(
    con: duckdb.DuckDBPyConnection,
) -> None:
    rows = [("a^", "|b"), ("a", "^|b"), ("a^|", "b"), ("a^^", "b")]
    h = _row_hashes(con, ["VARCHAR", "VARCHAR"], rows)
    assert len(set(h)) == len(rows)


def test_null_sentinel_string_does_not_collide_with_null(
    con: duckdb.DuckDBPyConnection,
) -> None:
    h = _row_hashes(con, ["VARCHAR"], [(None,), ("_null_recon_",), ("",)])
    assert len(set(h)) == 3


def test_boolean_null_differs_from_false(con: duckdb.DuckDBPyConnection) -> None:
    h = _row_hashes(con, ["BOOLEAN"], [(None,), (False,), (True,)])
    assert len(set(h)) == 3


def test_varchar_whitespace_is_preserved(con: duckdb.DuckDBPyConnection) -> None:
    h = _row_hashes(con, ["VARCHAR"], [(" x",), ("x",), ("x ",)])
    assert len(set(h)) == 3


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
def test_char_columns_rtrim_only(dialect: str) -> None:
    char_expr = canonicalize_column_expr(
        ColumnSpec("c", "STRING", raw_type="CHAR(10)"), dialect
    )
    assert "RTRIM(" in char_expr
    assert "LTRIM(" not in char_expr and " TRIM(" not in char_expr
    for raw in ("VARCHAR(10)", "CHARACTER VARYING", "NVARCHAR2(5)", "TEXT", ""):
        vexpr = canonicalize_column_expr(ColumnSpec("c", "STRING", raw_type=raw), dialect)
        assert "TRIM(" not in vexpr, (dialect, raw)


def test_char_trailing_pad_matches_varchar(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE p (v VARCHAR); INSERT INTO p VALUES ('ab   ')")
    char_expr = canonicalize_column_expr(ColumnSpec("v", "STRING", raw_type="CHAR(5)"), "duckdb")
    vc_expr = canonicalize_column_expr(ColumnSpec("v", "STRING", raw_type="VARCHAR"), "duckdb")
    got = con.execute(f"SELECT {char_expr}, {vc_expr} FROM p").fetchone()
    assert got == ("v:ab", "v:ab   ")


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
def test_every_dialect_prefixes_values_and_escapes_delimiter(dialect: str) -> None:
    cols = [
        ColumnSpec("a", "STRING"),
        ColumnSpec("b", "BOOLEAN"),
        ColumnSpec("c", "DECIMAL", 2),
        ColumnSpec("d", "INTEGER", 0),
    ]
    h = build_row_hash_expression(cols, dialect)
    assert h.count("'v:'") == len(cols)
    assert h.count("'^p'") == len(cols)
    assert h.count("IS NULL THEN '_null_recon_'") == len(cols)
    b = canonicalize_column_expr(ColumnSpec("b", "BOOLEAN"), dialect)
    assert b.index("IS NULL") < b.index("THEN 'true'")


def _threshold_tables(con: duckdb.DuckDBPyConnection, src_vals: str, tgt_vals: str) -> None:
    con.execute(f"CREATE TABLE s (id INT, a DOUBLE); INSERT INTO s VALUES {src_vals}")
    con.execute(f"CREATE TABLE t (id INT, a DOUBLE); INSERT INTO t VALUES {tgt_vals}")


@pytest.mark.parametrize("tier", ["row", "data"])
def test_threshold_null_vs_zero_is_a_mismatch(con: duckdb.DuckDBPyConnection, tier: str) -> None:
    _threshold_tables(con, "(1, NULL), (2, 1)", "(1, 0), (2, 1)")
    suite = _suite(threshold_columns={"a": ThresholdRule(reason="test tolerance", abs_tol=0.01)})
    res = run_duckdb_reconciliation(suite, con=con, tier=tier)
    assert _verdicts(res) == [(tier, "FAIL")]


@pytest.mark.parametrize("tier", ["row", "data"])
def test_threshold_column_outside_tolerance_fails(
    con: duckdb.DuckDBPyConnection, tier: str
) -> None:
    _threshold_tables(con, "(1, 10.0), (2, 20.0)", "(1, 10.0), (2, 25.0)")
    suite = _suite(threshold_columns={"a": ThresholdRule(reason="test tolerance", abs_tol=0.01)})
    res = run_duckdb_reconciliation(suite, con=con, tier=tier)
    assert _verdicts(res) == [(tier, "FAIL")]
    assert res.tier_results[0].hash_mismatch_count >= 1


@pytest.mark.parametrize("tier", ["row", "data"])
def test_threshold_column_within_tolerance_passes(
    con: duckdb.DuckDBPyConnection, tier: str
) -> None:
    _threshold_tables(
        con, "(1, 10.0), (2, NULL), (3, 5.0)", "(1, 10.004), (2, NULL), (3, 5.0001)"
    )
    suite = _suite(threshold_columns={"a": ThresholdRule(reason="test tolerance", abs_tol=0.01)})
    res = run_duckdb_reconciliation(suite, con=con, tier=tier)
    assert res.passed is True, _verdicts(res)


def test_threshold_pct_tolerance_is_honoured(con: duckdb.DuckDBPyConnection) -> None:
    _threshold_tables(con, "(1, 1000.0)", "(1, 1004.0)")
    loose = _suite(threshold_columns={"a": ThresholdRule(pct_tol=1.0)})
    tight = _suite(threshold_columns={"a": ThresholdRule(pct_tol=0.1)})
    for tier in ("row", "data"):
        assert run_duckdb_reconciliation(loose, con=con, tier=tier).passed is True
        assert run_duckdb_reconciliation(tight, con=con, tier=tier).passed is False


def test_null_join_keys_match(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (id INT, a INT); INSERT INTO s VALUES (NULL, 1), (2, 2)")
    con.execute("CREATE TABLE t (id INT, a INT); INSERT INTO t VALUES (NULL, 1), (2, 2)")
    res = run_duckdb_reconciliation(_suite(), con=con, tier="data")
    assert _verdicts(res) == [("data", "PASS")]


def test_keyed_diff_samples_are_ordered_and_count_is_not_capped(
    con: duckdb.DuckDBPyConnection,
) -> None:
    con.execute("CREATE TABLE s AS SELECT i AS id, i AS a FROM range(200) r(i) ORDER BY random()")
    con.execute("CREATE TABLE t AS SELECT i AS id, i + 1 AS a FROM range(200) r(i)")
    res = run_duckdb_reconciliation(_suite(sample_limit=5), con=con, tier="data")
    tr = res.tier_results[0]
    assert tr.verdict == "FAIL"
    assert tr.hash_mismatch_count == 200
    assert [d["id"] for d in tr.sample_diffs] == [0, 1, 2, 3, 4]
    assert tr.sample_diffs[0]["column_diffs"] == {"a": {"source": 0, "target": 1}}


def test_column_mapping_rename_does_not_reorder_hash(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (id INT, a_x VARCHAR, b VARCHAR); INSERT INTO s VALUES (1,'p','q')")
    con.execute("CREATE TABLE t (id INT, z_x VARCHAR, b VARCHAR); INSERT INTO t VALUES (1,'p','q')")
    res = run_duckdb_reconciliation(_suite(column_mapping={"a_x": "z_x"}), con=con)
    assert res.passed is True, _verdicts(res)


def test_integer_vs_decimal_same_values_match(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (id INT, a INT); INSERT INTO s VALUES (1, 5)")
    con.execute("CREATE TABLE t (id INT, a DECIMAL(18,2)); INSERT INTO t VALUES (1, 5)")
    res = run_duckdb_reconciliation(_suite(), con=con)
    assert res.passed is True, _verdicts(res)
