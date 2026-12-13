from __future__ import annotations

import json
import sys
from dataclasses import dataclass, field
from importlib.machinery import ModuleSpec
from pathlib import Path
from types import ModuleType
from typing import Any

import duckdb
import pytest
import sqlglot
import yaml

from inf2dbt.cli import build_parser, main
from inf2dbt.reconcile.canonicalizer import ColumnSpec, build_row_hash_expression
from inf2dbt.reconcile.oracle_adapter import (
    OracleConnectionConfig,
    OracleDriverUnavailableError,
    OracleExecutor,
    OracleReconcileError,
    build_oracle_partition_metadata_query,
    connect_oracle,
    oracle_parallel_hint,
    resolve_oracle_connection_config,
)
from inf2dbt.reconcile.query_builder import (
    PartitionWindow,
    ReconcileSuiteConfig,
    TableReconcileSpec,
    ThresholdRule,
    UnsafeReconcileConfigError,
    build_count_and_aggregates_query,
    build_key_lookup_query,
    build_keyed_diff_query,
    build_partition_predicate,
    build_reconcile_sql_plan,
    build_row_hash_multiset_diff_query,
    build_row_hash_multiset_samples_query,
    combine_filters,
    expand_partition_windows,
    parse_partition_window,
    safe_column_ref,
)
from inf2dbt.reconcile.runner import (
    DuckDBExecutor,
    execute_reconcile_suite,
    run_duckdb_reconciliation,
    run_oracle_reconciliation,
    run_reconciliation,
)

_CDR_COLS = [
    ColumnSpec("CALL_DT", "DATE", raw_type="DATE"),
    ColumnSpec("CDR_ID", "INTEGER", 0, raw_type="NUMBER(18,0)"),
    ColumnSpec("RATED_AMT", "DECIMAL", 2, raw_type="NUMBER(18,2)"),
    ColumnSpec("RECORD_STATUS", "STRING", raw_type="VARCHAR2(20)"),
]


def _oracle_spec(**overrides: Any) -> TableReconcileSpec:
    base: dict[str, Any] = {
        "model_name": "fct_cdr_usage",
        "source_table": "legacy_infa.fct_cdr_usage",
        "target_table": "dbt_prod.fct_cdr_usage",
        "source_dialect": "oracle",
        "target_dialect": "oracle",
        "join_columns": ["CDR_ID"],
        "partition_key": "call_dt",
        "partition_window": "2026-04-01..2026-04-02",
        "parallel_degree": 8,
        "hash_algorithm": "sha256",
        "sample_limit": 25,
    }
    base.update(overrides)
    return TableReconcileSpec(**base)


@pytest.mark.parametrize(
    ("alg", "expected_token"),
    [
        ("sha256", "STANDARD_HASH("),
        ("md5", "STANDARD_HASH("),
        ("ora_hash", "ORA_HASH("),
    ],
)
def test_oracle_row_hash_algorithms_and_sqlglot_parse(alg: str, expected_token: str) -> None:
    expr = build_row_hash_expression(_CDR_COLS, dialect="oracle", algorithm=alg)
    assert expected_token in expr
    if alg in ("sha256", "md5"):
        assert f"'{alg.upper()}'" in expr
    sqlglot.parse_one(f"SELECT {expr} AS rh FROM dual", read="oracle")

    spec = _oracle_spec(hash_algorithm=alg)
    plan = build_reconcile_sql_plan(spec, _CDR_COLS, _CDR_COLS)
    assert plan.joined_dialect == "oracle"
    assert plan.row_hash_diff_sql is not None
    assert expected_token in plan.row_hash_diff_sql
    assert "/*+ PARALLEL(8) */" in plan.row_hash_diff_sql
    assert "/*+ PARALLEL(8) */" in plan.source_count_sql
    assert "/*+ PARALLEL(8) */" in (plan.keyed_diff_sql or "")
    assert '"CALL_DT" >=' in plan.source_count_sql
    assert '"CALL_DT" <' in plan.source_count_sql
    assert "GROUP BY 1" not in plan.row_hash_diff_sql
    assert "LIMIT" not in (plan.keyed_diff_sql or "")
    assert "FETCH FIRST 25 ROWS ONLY" in (plan.keyed_diff_sql or "")

    for sql in (
        plan.source_schema_sql,
        plan.target_schema_sql,
        plan.source_count_sql,
        plan.target_count_sql,
        plan.source_row_hash_sql,
        plan.target_row_hash_sql,
        plan.row_hash_diff_sql,
        plan.keyed_diff_sql,
    ):
        assert sql is not None
        sqlglot.parse_one(sql, read="oracle")


def test_ora_hash_rejected_on_non_oracle_dialects() -> None:
    for dialect in ("duckdb", "postgres", "spark", "trino", "teradata"):
        with pytest.raises(ValueError, match="ora_hash"):
            build_row_hash_expression(_CDR_COLS, dialect=dialect, algorithm="ora_hash")


def test_oracle_multiset_diff_and_samples_and_key_lookup_sql() -> None:
    spec = _oracle_spec(
        source_filter="record_status = 'POSTED' OR record_status = 'BILLED'",
        target_filter="record_status = 'POSTED' OR record_status = 'BILLED'",
    )
    diff_sql = build_row_hash_multiset_diff_query(spec, _CDR_COLS, _CDR_COLS)
    samp_sql = build_row_hash_multiset_samples_query(spec, _CDR_COLS, _CDR_COLS)
    lookup_sql = build_key_lookup_query(
        spec.source_table,
        _CDR_COLS,
        [_CDR_COLS[1]],
        "v:42",
        dialect="oracle",
        filter_sql='"CALL_DT" >= DATE \'2026-04-01\' AND "CALL_DT" < DATE \'2026-04-02\'',
        parallel_degree=8,
    )
    for sql in (diff_sql, samp_sql, lookup_sql):
        sqlglot.parse_one(sql, read="oracle")
        assert "/*+ PARALLEL(8) */" in sql
        assert "GROUP BY 1" not in sql
    assert "FETCH FIRST 25 ROWS ONLY" in samp_sql
    assert "FETCH FIRST 1 ROWS ONLY" in lookup_sql
    assert "TO_DATE('2026-04-01', 'YYYY-MM-DD')" in lookup_sql
    assert "OR" in diff_sql
    assert "(" in diff_sql.split("WHERE", 1)[1]


def test_oracle_parallel_hint_and_partition_metadata_query() -> None:
    assert oracle_parallel_hint(None, "oracle") == ""
    assert oracle_parallel_hint(1, "oracle") == ""
    assert oracle_parallel_hint(8, "oracle") == "/*+ PARALLEL(8) */ "
    assert oracle_parallel_hint(8, "duckdb") == ""
    for bad in (0, -4, 129, True):
        with pytest.raises(ValueError):
            oracle_parallel_hint(bad, "oracle")

    meta_sql = build_oracle_partition_metadata_query("legacy_infa.fct_cdr_usage")
    sqlglot.parse_one(meta_sql, read="oracle")
    assert "all_part_key_columns" in meta_sql
    assert "all_tab_partitions" in meta_sql
    assert "'LEGACY_INFA'" in meta_sql
    assert "'FCT_CDR_USAGE'" in meta_sql

    with pytest.raises(UnsafeReconcileConfigError):
        build_oracle_partition_metadata_query("legacy.tbl; DROP TABLE x")


def test_partition_window_parsing_slicing_and_sargable_predicates() -> None:
    w_single = parse_partition_window("2026-04-01")
    assert w_single == PartitionWindow(
        start="2026-04-01", end="2026-04-02", granularity="none", kind="date"
    )

    w_week = parse_partition_window("2026-04-01..2026-04-08", granularity="day")
    assert w_week is not None
    day_slices = expand_partition_windows(w_week)
    assert len(day_slices) == 7
    assert day_slices[0].label == "2026-04-01..2026-04-02"
    assert day_slices[-1].label == "2026-04-07..2026-04-08"

    w_hours = parse_partition_window("2026-04-01..2026-04-02", granularity="hour")
    assert w_hours is not None
    hour_slices = expand_partition_windows(w_hours)
    assert len(hour_slices) == 24
    assert hour_slices[0].start == "2026-04-01 00:00:00"
    assert hour_slices[0].end == "2026-04-01 01:00:00"

    w_months = parse_partition_window("2026-01-31..2026-04-01", granularity="month")
    assert w_months is not None
    m_slices = expand_partition_windows(w_months)
    assert [(s.start, s.end) for s in m_slices] == [
        ("2026-01-31", "2026-02-28"),
        ("2026-02-28", "2026-03-28"),
        ("2026-03-28", "2026-04-01"),
    ]

    pred_ora = build_partition_predicate("call_dt", "2026-04-01..2026-04-02", dialect="oracle")
    assert pred_ora == "\"CALL_DT\" >= DATE '2026-04-01' AND \"CALL_DT\" < DATE '2026-04-02'"
    pred_ts = build_partition_predicate(
        "call_ts", "2026-04-01T00:00:00..2026-04-01T06:00:00", dialect="oracle"
    )
    assert "TIMESTAMP '2026-04-01 00:00:00'" in pred_ts
    pred_int = build_partition_predicate("bill_cycle", "20260401..20260408", dialect="oracle")
    assert pred_int == '"BILL_CYCLE" >= 20260401 AND "BILL_CYCLE" < 20260408'

    combined = combine_filters("a = 1 OR b = 2", pred_ora, dialect="oracle")
    assert combined is not None and combined.startswith("(") and "AND (" in combined


@pytest.mark.parametrize(
    "bad_key",
    [
        "",
        "TRUNC(call_dt)",
        "TO_CHAR(call_dt, 'YYYYMMDD')",
        "call_dt; DROP TABLE x",
        "schema.call_dt",
        "call_dt -- comment",
    ],
)
def test_unsafe_or_non_sargable_partition_key_rejected(bad_key: str) -> None:
    with pytest.raises(UnsafeReconcileConfigError):
        safe_column_ref(bad_key, "oracle")


@pytest.mark.parametrize(
    "bad_win",
    [
        "2026-04-08..2026-04-01",
        "2026-04-01..2026-04-01",
        "2026-04-01..20260408",
        "not-a-window",
        "2026-04-01..2026-04-02..2026-04-03",
    ],
)
def test_invalid_partition_window_rejected(bad_win: str) -> None:
    with pytest.raises(UnsafeReconcileConfigError):
        parse_partition_window(bad_win)


def test_excessive_slice_expansion_rejected() -> None:
    win = parse_partition_window("2020-01-01..2026-01-01", granularity="day")
    assert win is not None
    with pytest.raises(UnsafeReconcileConfigError, match="more than"):
        expand_partition_windows(win)


@dataclass
class _CountingDuckExecutor:
    con: duckdb.DuckDBPyConnection
    dialect: str = "duckdb"
    queries: list[str] = field(default_factory=list)
    row_counts_returned: list[int] = field(default_factory=list)

    def fetch(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        self.queries.append(sql)
        headers, rows = DuckDBExecutor(self.con).fetch(sql)
        self.row_counts_returned.append(len(rows))
        return headers, rows


def test_tier3_same_engine_pushdown_returns_one_summary_row_not_all_hashes() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE s AS SELECT i AS id, 'val_' || i AS txt FROM range(200) r(i)")
    con.execute("CREATE TABLE t AS SELECT * FROM s")
    ex = _CountingDuckExecutor(con)
    suite = ReconcileSuiteConfig(
        tables=[
            TableReconcileSpec(
                model_name="m_push",
                source_table="s",
                target_table="t",
                join_columns=["id"],
            )
        ]
    )
    res = run_reconciliation(suite, lambda _s, _side: ex, tier="row")
    con.close()
    assert res.passed is True
    assert res.tier_results[0].source_row_count == 200
    assert res.tier_results[0].target_row_count == 200
    tier3_queries = [q for q in ex.queries if "FULL OUTER JOIN" in q]
    assert len(tier3_queries) == 1
    assert ex.row_counts_returned[-1] == 1


def test_duckdb_partition_window_pruning_and_daily_slicing() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE s (id INT, call_dt DATE, amt DECIMAL(10,2))")
    con.execute("CREATE TABLE t (id INT, call_dt DATE, amt DECIMAL(10,2))")
    rows = [
        (1, "2026-04-01", 10.00),
        (2, "2026-04-02", 20.00),
        (3, "2026-04-03", 30.00),
        (4, "2026-04-04", 40.00),
    ]
    con.executemany("INSERT INTO s VALUES (?, ?, ?)", rows)
    con.executemany(
        "INSERT INTO t VALUES (?, ?, ?)",
        [*rows[:3], (4, "2026-04-04", 99.99)],
    )

    suite_pass = ReconcileSuiteConfig(
        tables=[
            TableReconcileSpec(
                model_name="fct_cdr",
                source_table="s",
                target_table="t",
                join_columns=["id"],
                partition_key="call_dt",
                partition_window=PartitionWindow(
                    start="2026-04-01", end="2026-04-04", granularity="day"
                ),
            )
        ]
    )
    res_pass = run_duckdb_reconciliation(suite_pass, con=con)
    assert res_pass.passed is True
    assert [(r.tier, r.verdict) for r in res_pass.tier_results] == [
        ("schema", "PASS"),
        ("count", "PASS"),
        ("row", "PASS"),
        ("data", "PASS"),
    ]
    count_res = next(r for r in res_pass.tier_results if r.tier == "count")
    assert count_res.source_row_count == 3
    assert count_res.partition_windows == [
        "2026-04-01..2026-04-02",
        "2026-04-02..2026-04-03",
        "2026-04-03..2026-04-04",
    ]

    suite_fail = ReconcileSuiteConfig(
        tables=[
            TableReconcileSpec(
                model_name="fct_cdr",
                source_table="s",
                target_table="t",
                join_columns=["id"],
                partition_key="call_dt",
                partition_window=PartitionWindow(
                    start="2026-04-01", end="2026-04-05", granularity="day"
                ),
            )
        ]
    )
    res_fail = run_duckdb_reconciliation(suite_fail, con=con)
    con.close()
    assert res_fail.passed is False
    assert [(r.tier, r.verdict) for r in res_fail.tier_results] == [
        ("schema", "PASS"),
        ("count", "FAIL"),
        ("row", "FAIL"),
        ("data", "FAIL"),
    ]
    data_res = next(r for r in res_fail.tier_results if r.tier == "data")
    assert data_res.hash_mismatch_count == 1
    assert data_res.sample_diffs[0]["_partition_window"] == "2026-04-04..2026-04-05"
    assert any("[partition 2026-04-04..2026-04-05]" in d.message for d in data_res.diagnostics)


def test_partition_window_without_key_and_missing_partition_key_fail_closed() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE s (id INT, v INT); INSERT INTO s VALUES (1, 1)")
    con.execute("CREATE TABLE t (id INT, v INT); INSERT INTO t VALUES (1, 1)")

    s1 = ReconcileSuiteConfig(
        tables=[
            TableReconcileSpec(
                model_name="m",
                source_table="s",
                target_table="t",
                partition_window="2026-04-01..2026-04-02",
            )
        ]
    )
    r1 = run_duckdb_reconciliation(s1, con=con)
    assert r1.passed is False
    assert all(tr.verdict == "NOT_RUN" for tr in r1.tier_results)

    s2 = ReconcileSuiteConfig(
        tables=[
            TableReconcileSpec(
                model_name="m",
                source_table="s",
                target_table="t",
                partition_key="no_such_col",
                partition_window="2026-04-01..2026-04-02",
            )
        ]
    )
    r2 = run_duckdb_reconciliation(s2, con=con)
    con.close()
    assert r2.passed is False
    assert [(tr.tier, tr.verdict) for tr in r2.tier_results] == [
        ("schema", "PASS"),
        ("count", "NOT_RUN"),
        ("row", "NOT_RUN"),
        ("data", "NOT_RUN"),
    ]


class _FakeOracleCursor:
    def __init__(self, log: list[str], *, mismatch: bool = False) -> None:
        self._log = log
        self._mismatch = mismatch
        self.arraysize = 100
        self.description: list[tuple[str]] = []
        self._rows: list[tuple[Any, ...]] = []

    def execute(self, sql: str) -> None:
        self._log.append(sql)
        upper = sql.upper()
        if upper.startswith("ALTER SESSION"):
            self.description = []
            self._rows = []
            return
        sqlglot.parse_one(sql, read="oracle")
        if "ALL_TAB_COLUMNS" in upper:
            self.description = [("COLUMN_NAME",), ("DATA_TYPE",), ("NULLABLE",)]
            self._rows = [
                ("CDR_ID", "NUMBER(18,0)", "N"),
                ("CALL_DT", "DATE", "N"),
                ("RATED_AMT", "NUMBER(18,2)", "Y"),
            ]
        elif "_ROW_COUNT" in upper:
            self.description = [
                ("_row_count",),
                ("_distinct_key_count",),
                ("_nulls__call_dt",),
                ("_nulls__cdr_id",),
                ("_nulls__rated_amt",),
                ("_min__cdr_id",),
                ("_max__cdr_id",),
                ("_sum__cdr_id",),
                ("_avg__cdr_id",),
                ("_min__rated_amt",),
                ("_max__rated_amt",),
                ("_sum__rated_amt",),
                ("_avg__rated_amt",),
            ]
            self._rows = [
                (
                    1_000_000,
                    1_000_000,
                    0,
                    0,
                    0,
                    1,
                    1_000_000,
                    500_000,
                    500.0,
                    0.1,
                    99.9,
                    1000.0,
                    1.0,
                )
            ]
        elif "_MISMATCHED_ROWS" in upper:
            self.description = [
                ("_source_rows",),
                ("_target_rows",),
                ("_mismatched_rows",),
                ("_mismatched_hashes",),
            ]
            m = 1 if self._mismatch else 0
            self._rows = [(1_000_000, 1_000_000, m, m)]
        elif "_SOURCE_COUNT" in upper and "_TARGET_COUNT" in upper:
            self.description = [("_row_hash",), ("_source_count",), ("_target_count",)]
            self._rows = [("deadbeef", 1, 0)] if self._mismatch else []
        elif "_DUP_KEYS" in upper:
            self.description = [("_dup_keys",), ("_dup_rows",)]
            self._rows = [(0, 0)]
        elif "_TOTAL_MISMATCHES" in upper:
            self.description = [
                ("CDR_ID",),
                ("_diff_status",),
                ("_src_hash",),
                ("_tgt_hash",),
                ("_key_enc",),
                ("_total_mismatches",),
            ]
            self._rows = []
        elif "COUNT(*)" in upper:
            self.description = [("COUNT(*)",)]
            self._rows = [(1_000_000,)]
        else:
            self.description = []
            self._rows = []

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows

    def close(self) -> None:
        pass


class _FakeOracleConnection:
    def __init__(self, *, mismatch: bool = False) -> None:
        self.sql_log: list[str] = []
        self.mismatch = mismatch
        self.closed = False

    def cursor(self) -> _FakeOracleCursor:
        return _FakeOracleCursor(self.sql_log, mismatch=self.mismatch)

    def close(self) -> None:
        self.closed = True


@pytest.mark.parametrize("alg", ["sha256", "ora_hash"])
def test_oracle_engine_end_to_end_pushdown_with_daily_slices(alg: str) -> None:
    conn = _FakeOracleConnection(mismatch=False)
    suite = ReconcileSuiteConfig(
        engine="oracle",
        tier="all",
        parallel_degree=8,
        tables=[
            TableReconcileSpec(
                model_name="fct_cdr_usage",
                source_table="legacy_infa.fct_cdr_usage",
                target_table="dbt_prod.fct_cdr_usage",
                join_columns=["CDR_ID"],
                partition_key="call_dt",
                partition_window=PartitionWindow(
                    start="2026-04-01", end="2026-04-03", granularity="day"
                ),
                hash_algorithm=alg,
            )
        ],
    )
    res = execute_reconcile_suite(suite, engine="oracle", oracle_connection=conn)
    assert res.passed is True
    assert res.engine == "oracle"
    assert [(tr.tier, tr.verdict) for tr in res.tier_results] == [
        ("schema", "PASS"),
        ("count", "PASS"),
        ("row", "PASS"),
        ("data", "PASS"),
    ]
    count_tr = next(tr for tr in res.tier_results if tr.tier == "count")
    assert count_tr.source_row_count == 2_000_000
    assert count_tr.partition_windows == ["2026-04-01..2026-04-02", "2026-04-02..2026-04-03"]

    joined_sql = "\n".join(conn.sql_log)
    assert "ALTER SESSION SET TIME_ZONE = 'UTC'" in joined_sql
    assert "ALTER SESSION ENABLE PARALLEL QUERY" in joined_sql
    assert "/*+ PARALLEL(8) */" in joined_sql
    assert "TO_DATE('2026-04-01', 'YYYY-MM-DD')" in joined_sql
    assert "TO_DATE('2026-04-02', 'YYYY-MM-DD')" in joined_sql
    assert "TO_DATE('2026-04-03', 'YYYY-MM-DD')" in joined_sql
    assert ("ORA_HASH(" if alg == "ora_hash" else "STANDARD_HASH(") in joined_sql
    assert "FETCH FIRST 50 ROWS ONLY" in joined_sql


def test_oracle_missing_dsn_and_driver_unavailable_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for var in (
        "INF2DBT_ORACLE_DSN",
        "INF2DBT_ORACLE_SOURCE_DSN",
        "INF2DBT_ORACLE_TARGET_DSN",
        "ORACLE_DSN",
        "ORACLE_SOURCE_DSN",
        "ORACLE_TARGET_DSN",
    ):
        monkeypatch.delenv(var, raising=False)

    suite = ReconcileSuiteConfig(
        engine="oracle",
        tables=[_oracle_spec()],
    )
    res_no_dsn = run_oracle_reconciliation(suite)
    assert res_no_dsn.passed is False
    assert res_no_dsn.status == "NOT_RUN"
    assert all(tr.verdict == "NOT_RUN" for tr in res_no_dsn.tier_results)

    monkeypatch.setattr("inf2dbt.reconcile.oracle_adapter.is_oracledb_available", lambda: False)
    with pytest.raises(OracleDriverUnavailableError):
        connect_oracle(OracleConnectionConfig(dsn="exa:1521/DWH"))
    res_no_drv = run_oracle_reconciliation(
        suite.model_copy(update={"oracle_dsn": "exa:1521/DWH"})
    )
    assert res_no_drv.passed is False
    assert res_no_drv.status == "NOT_RUN"


def test_oracle_connect_uses_env_credentials_wallet_and_scrubs_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "OraTopSecret99!"
    monkeypatch.setenv("INF2DBT_ORACLE_DSN", "exa.corp.internal:1521/DWHPRD")
    monkeypatch.setenv("INF2DBT_ORACLE_USER", "recon_ro")
    monkeypatch.setenv("INF2DBT_ORACLE_PASSWORD", secret)
    monkeypatch.setenv("TNS_ADMIN", "/etc/oracle/wallet")

    cfg = resolve_oracle_connection_config(parallel_degree=4)
    assert cfg is not None
    assert cfg.dsn == "exa.corp.internal:1521/DWHPRD"
    assert cfg.user == "recon_ro"
    assert cfg.password == secret
    assert secret not in repr(cfg)

    captured: list[dict[str, Any]] = []
    fake_oracledb = ModuleType("oracledb")
    fake_oracledb.__spec__ = ModuleSpec("oracledb", None)

    def _fake_connect(**kwargs: Any) -> _FakeOracleConnection:
        captured.append(kwargs)
        return _FakeOracleConnection()

    fake_oracledb.connect = _fake_connect
    monkeypatch.setitem(sys.modules, "oracledb", fake_oracledb)

    with connect_oracle(cfg) as ex:
        assert isinstance(ex, OracleExecutor)
    assert captured[0]["dsn"] == "exa.corp.internal:1521/DWHPRD"
    assert captured[0]["user"] == "recon_ro"
    assert captured[0]["password"] == secret
    assert captured[0]["wallet_location"] == "/etc/oracle/wallet"

    def _boom(**_kwargs: Any) -> Any:
        raise RuntimeError(
            f"ORA-01017 connecting recon_ro/{secret}@exa.corp.internal:1521/DWH "
            "for alice@corp.example 123-45-6789"
        )

    fake_oracledb.connect = _boom
    with pytest.raises(OracleReconcileError) as exc_info:
        connect_oracle(cfg)
    assert secret not in str(exc_info.value)
    assert "123-45-6789" not in str(exc_info.value)
    assert "alice@corp.example" not in str(exc_info.value)


def test_cli_reconcile_oracle_and_partition_flags_parsed() -> None:
    parser = build_parser()
    ns = parser.parse_args(
        [
            "reconcile",
            "--config",
            "recon.yml",
            "--engine",
            "oracle",
            "--oracle-dsn",
            "exa.corp.internal:1521/DWH",
            "--partition-key",
            "CALL_DT",
            "--partition-window",
            "2026-04-01..2026-04-08",
            "--partition-step",
            "day",
            "--parallel",
            "8",
            "--hash-algorithm",
            "ora_hash",
            "--tier",
            "row",
        ]
    )
    assert ns.engine == "oracle"
    assert ns.oracle_dsn == "exa.corp.internal:1521/DWH"
    assert ns.partition_key == "CALL_DT"
    assert ns.partition_window == "2026-04-01..2026-04-08"
    assert ns.partition_step == "day"
    assert ns.parallel == 8
    assert ns.hash_algorithm == "ora_hash"


def test_cli_reconcile_partition_window_execution_and_dsn_scrubbing(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_file = tmp_path / "cdr.duckdb"
    con = duckdb.connect(str(db_file))
    con.execute("CREATE TABLE s (id INT, call_dt DATE, amt DECIMAL(10,2))")
    con.execute("CREATE TABLE t (id INT, call_dt DATE, amt DECIMAL(10,2))")
    con.execute(
        "INSERT INTO s VALUES (1, DATE '2026-04-01', 10.00), "
        "(2, DATE '2026-04-02', 20.00), (3, DATE '2026-04-03', 30.00)"
    )
    con.execute(
        "INSERT INTO t VALUES (1, DATE '2026-04-01', 10.00), "
        "(2, DATE '2026-04-02', 20.00), (3, DATE '2026-04-03', 99.00)"
    )
    con.close()

    cfg = tmp_path / "recon.yml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "engine": "duckdb",
                "tier": "all",
                "duckdb_path": str(db_file),
                "tables": [
                    {
                        "model_name": "fct_cdr",
                        "source_table": "s",
                        "target_table": "t",
                        "join_columns": ["id"],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    state_db = tmp_path / "state.db"
    rc = main(
        [
            "reconcile",
            "--config",
            str(cfg),
            "--partition-key",
            "call_dt",
            "--partition-window",
            "2026-04-01..2026-04-03",
            "--partition-step",
            "day",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out = capsys.readouterr()
    assert rc == 0
    payload = json.loads(out.out)
    assert payload["status"] == "PASS"
    assert payload["partition_windows"] == ["2026-04-01..2026-04-02", "2026-04-02..2026-04-03"]

    secret = "SuperSecretOra88!"
    monkeypatch.setattr("inf2dbt.reconcile.oracle_adapter.is_oracledb_available", lambda: False)
    state_ora = tmp_path / "state_ora.db"
    rc_ora = main(
        [
            "reconcile",
            "--config",
            str(cfg),
            "--engine",
            "oracle",
            "--oracle-dsn",
            f"recon_ro/{secret}@exa.corp.internal:1521/DWH",
            "--parallel",
            "8",
            "--state-db",
            str(state_ora),
            "--format",
            "json",
        ]
    )
    ora_out = capsys.readouterr()
    assert rc_ora == 1
    assert "oracledb" in ora_out.out.lower()
    assert secret not in ora_out.out
    assert secret not in ora_out.err
    assert secret.encode("utf-8") not in state_ora.read_bytes()

    rc_bad = main(
        [
            "reconcile",
            "--config",
            str(cfg),
            "--parallel",
            "256",
            "--state-db",
            str(state_db),
        ]
    )
    bad_out = capsys.readouterr()
    assert rc_bad == 1
    assert "--parallel" in bad_out.err


def test_build_count_query_oracle_with_parallel_and_thresholds() -> None:
    sql = build_count_and_aggregates_query(
        "legacy.cdr_fact",
        _CDR_COLS,
        dialect="oracle",
        join_columns=["CDR_ID"],
        filter_sql='"CALL_DT" >= DATE \'2026-04-01\' AND "CALL_DT" < DATE \'2026-04-02\'',
        parallel_degree=4,
    )
    sqlglot.parse_one(sql, read="oracle")
    assert "/*+ PARALLEL(4) */" in sql
    assert "COUNT(*)" in sql
    assert "SUM(" in sql

    thr_spec = _oracle_spec(
        threshold_columns={
            "RATED_AMT": ThresholdRule(reason="test tolerance", abs_tol=0.01, pct_tol=0.5)
        }
    )
    k_sql = build_keyed_diff_query(thr_spec, _CDR_COLS, _CDR_COLS)
    sqlglot.parse_one(k_sql, read="oracle")
    assert "/*+ PARALLEL(8) */" in k_sql
    assert "FETCH FIRST 25 ROWS ONLY" in k_sql
    assert "THEN TRUE" not in k_sql
