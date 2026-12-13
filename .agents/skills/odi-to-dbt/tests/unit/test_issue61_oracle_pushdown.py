from __future__ import annotations

import json
import sys
from importlib.machinery import ModuleSpec
from pathlib import Path
from types import ModuleType
from typing import Any

import duckdb
import pytest
import sqlglot
import yaml

from odi2dbt.cli import build_parser, main
from odi2dbt.reconcile.canonicalizer import ColumnSpec, canonical_row_hash_expr
from odi2dbt.reconcile.oracle_adapter import (
    OracleConnectionConfig,
    OracleDriverUnavailableError,
    OracleExecutor,
    OracleReconcileError,
    build_oracle_partition_metadata_query,
    connect_oracle,
    oracle_parallel_hint,
    resolve_oracle_connection_config,
)
from odi2dbt.reconcile.query_builder import (
    PartitionWindow,
    ThresholdRule,
    UnsafeReconcileConfigError,
    build_count_and_agg_sql,
    build_duplicate_key_sql,
    build_keyed_diff_sql,
    build_partition_predicate,
    build_row_hash_diff_sql,
    build_schema_introspection_sql,
    combine_filters,
    expand_partition_windows,
    parse_partition_window,
    safe_column_ref,
)
from odi2dbt.reconcile.runner import (
    ReconcileSuiteConfig,
    ReconcileTableConfig,
    run_duckdb_reconciliation,
    run_oracle_reconciliation,
    run_reconciliation_suite,
)

_CDR_COLS = [
    ColumnSpec("call_dt", "CALL_DT", "DATE", "date", None),
    ColumnSpec("cdr_id", "CDR_ID", "NUMBER(18,0)", "numeric", 0),
    ColumnSpec("billed_amt", "BILLED_AMT", "NUMBER(18,2)", "numeric", 2),
    ColumnSpec("bill_status", "BILL_STATUS", "VARCHAR2(20)", "varchar", None),
]


@pytest.mark.parametrize(
    ("alg", "expected_token"),
    [
        ("sha256", "STANDARD_HASH("),
        ("md5", "STANDARD_HASH("),
        ("ora_hash", "ORA_HASH("),
    ],
)
def test_oracle_row_hash_algorithms_and_sqlglot_parse(alg: str, expected_token: str) -> None:
    expr = canonical_row_hash_expr(_CDR_COLS, dialect="oracle", algorithm=alg)
    assert expected_token in expr
    if alg in ("sha256", "md5"):
        assert f"'{alg.upper()}'" in expr
    sqlglot.parse_one(f"SELECT {expr} AS rh FROM dual", read="oracle")

    part_pred = build_partition_predicate("call_dt", "2026-04-01..2026-04-02", dialect="oracle")
    eff_flt = combine_filters("bill_status = 'POSTED' OR bill_status = 'BILLED'", dialect="oracle", partition_predicate=part_pred)

    schema_sql = build_schema_introspection_sql("legacy_odi.fct_billing_cdr", dialect="oracle")
    count_sql, _labels = build_count_and_agg_sql(
        '"LEGACY_ODI"."FCT_BILLING_CDR"',
        _CDR_COLS,
        where_filter=eff_flt,
        dialect="oracle",
        parallel_degree=8,
    )
    row_sql = build_row_hash_diff_sql(
        '"LEGACY_ODI"."FCT_BILLING_CDR"',
        '"DBT_PROD"."FCT_BILLING_CDR"',
        _CDR_COLS,
        _CDR_COLS,
        dialect="oracle",
        source_filter=eff_flt,
        target_filter=eff_flt,
        algorithm=alg,
        parallel_degree=8,
    )
    dup_sql = build_duplicate_key_sql(
        '"LEGACY_ODI"."FCT_BILLING_CDR"',
        [_CDR_COLS[1]],
        dialect="oracle",
        where_filter=eff_flt,
        parallel_degree=8,
    )
    cnt_sql, samp_sql = build_keyed_diff_sql(
        '"LEGACY_ODI"."FCT_BILLING_CDR"',
        '"DBT_PROD"."FCT_BILLING_CDR"',
        _CDR_COLS,
        _CDR_COLS,
        ["cdr_id"],
        thresholds={"billed_amt": ThresholdRule(abs_tol=0.01, pct_tol=0.5)},
        dialect="oracle",
        source_filter=eff_flt,
        target_filter=eff_flt,
        sample_limit=25,
        parallel_degree=8,
    )

    assert "all_tab_columns" in schema_sql
    assert expected_token in row_sql
    assert "GROUP BY 1" not in row_sql
    assert "/*+ PARALLEL(8) */" in count_sql
    assert "/*+ PARALLEL(8) */" in row_sql
    assert "/*+ PARALLEL(8) */" in dup_sql
    assert "/*+ PARALLEL(8) */" in cnt_sql
    assert "FETCH FIRST 25 ROWS ONLY" in samp_sql
    assert "LIMIT" not in samp_sql
    assert "IS NULL) <> (" not in cnt_sql
    assert "src_base.*" in cnt_sql and "tgt_base.*" in cnt_sql

    for sql in (schema_sql, count_sql, row_sql, dup_sql, cnt_sql, samp_sql):
        sqlglot.parse_one(sql, read="oracle")


def test_ora_hash_rejected_on_non_oracle_dialects() -> None:
    for dialect in ("duckdb", "postgres", "spark", "trino", "teradata", "tsql"):
        with pytest.raises(ValueError, match="ora_hash"):
            canonical_row_hash_expr(_CDR_COLS, dialect=dialect, algorithm="ora_hash")


def test_oracle_parallel_hint_and_partition_metadata_query() -> None:
    assert oracle_parallel_hint(None, "oracle") == ""
    assert oracle_parallel_hint(1, "oracle") == ""
    assert oracle_parallel_hint(8, "oracle") == "/*+ PARALLEL(8) */ "
    assert oracle_parallel_hint(8, "duckdb") == ""
    for bad in (0, -2, 129, True):
        with pytest.raises(ValueError):
            oracle_parallel_hint(bad, "oracle")

    meta_sql = build_oracle_partition_metadata_query("legacy_odi.fct_billing_cdr")
    sqlglot.parse_one(meta_sql, read="oracle")
    assert "all_part_key_columns" in meta_sql
    assert "all_tab_partitions" in meta_sql
    assert "'LEGACY_ODI'" in meta_sql
    assert "'FCT_BILLING_CDR'" in meta_sql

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
    assert len(expand_partition_windows(w_hours)) == 24

    w_months = parse_partition_window("2026-01-31..2026-04-01", granularity="month")
    assert w_months is not None
    assert [(s.start, s.end) for s in expand_partition_windows(w_months)] == [
        ("2026-01-31", "2026-02-28"),
        ("2026-02-28", "2026-03-28"),
        ("2026-03-28", "2026-04-01"),
    ]

    pred_ora = build_partition_predicate("call_dt", "2026-04-01..2026-04-02", dialect="oracle")
    assert pred_ora == "\"CALL_DT\" >= DATE '2026-04-01' AND \"CALL_DT\" < DATE '2026-04-02'"
    pred_int = build_partition_predicate("bill_cycle", "20260401..20260408", dialect="oracle")
    assert pred_int == '"BILL_CYCLE" >= 20260401 AND "BILL_CYCLE" < 20260408'


@pytest.mark.parametrize(
    "bad_key",
    ["", "TRUNC(call_dt)", "TO_CHAR(call_dt, 'YYYYMMDD')", "call_dt; DROP TABLE x", "a.b"],
)
def test_unsafe_or_non_sargable_partition_key_rejected(bad_key: str) -> None:
    with pytest.raises(UnsafeReconcileConfigError):
        safe_column_ref(bad_key, "oracle")


@pytest.mark.parametrize(
    "bad_win",
    ["2026-04-08..2026-04-01", "2026-04-01..2026-04-01", "2026-04-01..20260408", "bad"],
)
def test_invalid_partition_window_rejected(bad_win: str) -> None:
    with pytest.raises(UnsafeReconcileConfigError):
        parse_partition_window(bad_win)


def test_duckdb_partition_window_pruning_daily_slicing_and_asymmetric_filters() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE s (id INT, call_dt DATE, amt DECIMAL(10,2), src_only_flag VARCHAR)")
    con.execute("CREATE TABLE t (id INT, call_dt DATE, amt DECIMAL(10,2), src_only_flag VARCHAR)")
    con.execute(
        "INSERT INTO s VALUES "
        "(1, DATE '2026-04-01', 10.00, 'Y'), "
        "(2, DATE '2026-04-02', 20.00, 'Y'), "
        "(3, DATE '2026-04-03', 30.00, 'Y'), "
        "(4, DATE '2026-04-04', 40.00, 'Y'), "
        "(5, DATE '2026-04-01', 50.00, 'N')"
    )
    con.execute(
        "INSERT INTO t VALUES "
        "(1, DATE '2026-04-01', 10.00, 'Y'), "
        "(2, DATE '2026-04-02', 20.00, 'Y'), "
        "(3, DATE '2026-04-03', 30.00, 'Y'), "
        "(4, DATE '2026-04-04', 99.99, 'Y')"
    )

    suite_pass = ReconcileSuiteConfig(
        tables=[
            ReconcileTableConfig(
                model_name="fct_billing",
                source_table="s",
                target_table="t",
                join_columns=["id"],
                partition_key="call_dt",
                partition_window=PartitionWindow(
                    start="2026-04-01", end="2026-04-04", granularity="day"
                ),
                source_filter="src_only_flag = 'Y'",
                target_filter="src_only_flag = 'Y'",
            )
        ]
    )
    res_pass = run_duckdb_reconciliation(suite_pass, con=con)
    assert res_pass.passed is True
    count_tr = next(r for r in res_pass.tier_results if r.tier == "count")
    assert count_tr.details["row_count"] == 3
    assert count_tr.details["partition_windows"] == [
        "2026-04-01..2026-04-02",
        "2026-04-02..2026-04-03",
        "2026-04-03..2026-04-04",
    ]

    suite_fail = ReconcileSuiteConfig(
        tables=[
            ReconcileTableConfig(
                model_name="fct_billing",
                source_table="s",
                target_table="t",
                join_columns=["id"],
                partition_key="call_dt",
                partition_window=PartitionWindow(
                    start="2026-04-01", end="2026-04-05", granularity="day"
                ),
                source_filter="src_only_flag = 'Y'",
                target_filter="src_only_flag = 'Y'",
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
    data_tr = next(r for r in res_fail.tier_results if r.tier == "data")
    assert data_tr.details["mismatched_keys"] == 1
    assert data_tr.details["samples"][0]["_partition_window"] == "2026-04-04..2026-04-05"


def test_partition_window_without_key_and_missing_key_fail_closed() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE s (id INT, v INT); INSERT INTO s VALUES (1, 1)")
    con.execute("CREATE TABLE t (id INT, v INT); INSERT INTO t VALUES (1, 1)")

    s1 = ReconcileSuiteConfig(
        tables=[
            ReconcileTableConfig(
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
    assert any(d.code == "ODI-REC-005" for d in r1.diagnostics)

    s2 = ReconcileSuiteConfig(
        tables=[
            ReconcileTableConfig(
                model_name="m",
                source_table="s",
                target_table="t",
                partition_key="missing_col",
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
    def __init__(self, log: list[str]) -> None:
        self._log = log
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
                ("BILLED_AMT", "NUMBER(18,2)", "Y"),
            ]
        elif "__ROW_COUNT" in upper:
            self.description = [
                ("__row_count",),
                ("__nulls_0",),
                ("__sum_0",),
                ("__min_0",),
                ("__max_0",),
                ("__nulls_1",),
                ("__nulls_2",),
                ("__sum_2",),
                ("__min_2",),
                ("__max_2",),
            ]
            self._rows = [(500_000, 0, 125000.50, 0.01, 50.00, 0, 0, 250_000, 1, 500_000)]
        elif "MISMATCHED_ROWS" in upper:
            self.description = [
                ("mismatched_rows",),
                ("mismatched_hashes",),
                ("source_rows",),
                ("target_rows",),
            ]
            self._rows = [(0, 0, 500_000, 500_000)]
        elif "DUP_KEYS" in upper:
            self.description = [("dup_keys",), ("dup_rows",)]
            self._rows = [(0, 0)]
        elif "TOTAL_MISMATCHES" in upper:
            self.description = [("total_mismatches",)]
            self._rows = [(0,)]
        elif "FROM MISMATCHES" in upper:
            self.description = [("key_cdr_id",), ("diff_kind",)]
            self._rows = []
        else:
            self.description = []
            self._rows = []

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows

    def close(self) -> None:
        pass


class _FakeOracleConnection:
    def __init__(self) -> None:
        self.sql_log: list[str] = []

    def cursor(self) -> _FakeOracleCursor:
        return _FakeOracleCursor(self.sql_log)

    def close(self) -> None:
        pass


@pytest.mark.parametrize("alg", ["sha256", "ora_hash"])
def test_oracle_engine_end_to_end_pushdown_with_daily_slices(alg: str) -> None:
    conn = _FakeOracleConnection()
    suite = ReconcileSuiteConfig(
        engine="oracle",
        dialect="oracle",
        tier="all",
        parallel_degree=8,
        tables=[
            ReconcileTableConfig(
                model_name="fct_billing_cdr",
                source_table="legacy_odi.fct_billing_cdr",
                target_table="dbt_prod.fct_billing_cdr",
                join_columns=["cdr_id"],
                partition_key="call_dt",
                partition_window=PartitionWindow(
                    start="2026-04-01", end="2026-04-03", granularity="day"
                ),
                hash_algorithm=alg,
            )
        ],
    )
    res = run_reconciliation_suite(suite, engine_override="oracle", oracle_connection=conn)
    assert res.passed is True
    assert res.engine == "oracle"
    assert [(tr.tier, tr.verdict) for tr in res.tier_results] == [
        ("schema", "PASS"),
        ("count", "PASS"),
        ("row", "PASS"),
        ("data", "PASS"),
    ]
    count_tr = next(tr for tr in res.tier_results if tr.tier == "count")
    assert count_tr.details["row_count"] == 1_000_000
    assert count_tr.details["partition_windows"] == ["2026-04-01..2026-04-02", "2026-04-02..2026-04-03"]

    joined_sql = "\n".join(conn.sql_log)
    assert "ALTER SESSION SET TIME_ZONE = 'UTC'" in joined_sql
    assert "ALTER SESSION ENABLE PARALLEL QUERY" in joined_sql
    assert "/*+ PARALLEL(8) */" in joined_sql
    assert "DATE '2026-04-01'" in joined_sql
    assert "DATE '2026-04-02'" in joined_sql
    assert "DATE '2026-04-03'" in joined_sql
    assert ("ORA_HASH(" if alg == "ora_hash" else "STANDARD_HASH(") in joined_sql
    assert "FETCH FIRST 50 ROWS ONLY" in joined_sql
    assert "GROUP BY 1" not in joined_sql


def test_oracle_missing_dsn_and_driver_unavailable_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for var in (
        "ODI2DBT_ORACLE_DSN",
        "ODI2DBT_ORACLE_SOURCE_DSN",
        "ODI2DBT_ORACLE_TARGET_DSN",
        "ORACLE_DSN",
        "ORACLE_SOURCE_DSN",
        "ORACLE_TARGET_DSN",
    ):
        monkeypatch.delenv(var, raising=False)

    suite = ReconcileSuiteConfig(
        engine="oracle",
        dialect="oracle",
        tables=[
            ReconcileTableConfig(
                model_name="fct_billing_cdr",
                source_table="legacy_odi.fct_billing_cdr",
                target_table="dbt_prod.fct_billing_cdr",
                join_columns=["cdr_id"],
            )
        ],
    )
    res_no_dsn = run_oracle_reconciliation(suite)
    assert res_no_dsn.passed is False
    assert all(tr.verdict == "NOT_RUN" for tr in res_no_dsn.tier_results)
    assert any(d.code == "ODI-REC-006" for d in res_no_dsn.diagnostics)

    monkeypatch.setattr("odi2dbt.reconcile.oracle_adapter.is_oracledb_available", lambda: False)
    with pytest.raises(OracleDriverUnavailableError):
        connect_oracle(OracleConnectionConfig(dsn="exa:1521/DWH"))
    res_no_drv = run_oracle_reconciliation(suite.model_copy(update={"oracle_dsn": "exa:1521/DWH"}))
    assert res_no_drv.passed is False
    assert all(tr.verdict == "NOT_RUN" for tr in res_no_drv.tier_results)


def test_oracle_connect_uses_env_credentials_wallet_and_scrubs_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "OdiOraSecret99!"
    monkeypatch.setenv("ODI2DBT_ORACLE_DSN", "exa.corp.internal:1521/DWHPRD")
    monkeypatch.setenv("ODI2DBT_ORACLE_USER", "recon_ro")
    monkeypatch.setenv("ODI2DBT_ORACLE_PASSWORD", secret)
    monkeypatch.setenv("TNS_ADMIN", "/etc/oracle/wallet")

    cfg = resolve_oracle_connection_config(parallel_degree=4)
    assert cfg is not None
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
                "dialect": "duckdb",
                "tier": "all",
                "duckdb_path": str(db_file),
                "tables": [
                    {
                        "model_name": "fct_billing",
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
    assert payload["passed"] is True
    assert payload["partition_windows"] == ["2026-04-01..2026-04-02", "2026-04-02..2026-04-03"]

    secret = "SuperSecretOdi88!"
    monkeypatch.setattr("odi2dbt.reconcile.oracle_adapter.is_oracledb_available", lambda: False)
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
    ora_payload = json.loads(ora_out.out)
    assert any(d["code"] == "ODI-REC-006" for d in ora_payload["diagnostics"])
    assert "oracledb" in ora_out.out.lower()
    assert secret not in ora_out.out
    assert secret not in ora_out.err
    assert secret.encode("utf-8") not in state_ora.read_bytes()

    with pytest.raises(ValueError, match="--parallel"):
        main(["reconcile", "--config", str(cfg), "--parallel", "256", "--state-db", str(state_db)])
