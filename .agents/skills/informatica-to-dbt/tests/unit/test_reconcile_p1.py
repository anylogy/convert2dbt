from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb
import pytest
import sqlglot
from signing_helpers import (
    SIGNER_PRINCIPAL,
    record_ledger_evidence,
    record_signed_conversion,
    signed_sign_off,
)

from inf2dbt.core.human_signature import SignatureError
from inf2dbt.reconcile.canonicalizer import (
    ColumnSpec,
    build_row_hash_expression,
    canonicalize_column_expr,
    is_tz_aware_type,
)
from inf2dbt.reconcile.query_builder import (
    ReconcileSuiteConfig,
    TableReconcileSpec,
    ThresholdRule,
    build_count_and_aggregates_query,
    build_keyed_diff_query,
    build_reconcile_sql_plan,
    build_row_hash_threshold_diff_query,
    threshold_match_predicate,
)
from inf2dbt.reconcile.runner import (
    DuckDBExecutor,
    ReconcileSuiteResult,
    run_duckdb_reconciliation,
    run_reconciliation,
)
from inf2dbt.state.ledger import (
    SIGNOFF_REQUIRED_TIERS,
    SignOffRefusedError,
    StateLedger,
)

PLAN_DIALECTS = ("duckdb", "postgres", "oracle", "teradata", "trino", "spark")


@pytest.fixture
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    c = duckdb.connect(":memory:")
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


def _verdicts(res: ReconcileSuiteResult) -> list[tuple[str, str]]:
    return [(r.tier, r.verdict) for r in res.tier_results]


_PLAN_COLS = [
    ColumnSpec("amt", "FLOAT", raw_type="DOUBLE"),
    ColumnSpec("id", "INTEGER", 0, raw_type="INTEGER"),
    ColumnSpec("name", "STRING", raw_type="VARCHAR"),
    ColumnSpec("ts", "TIMESTAMP", raw_type="TIMESTAMP WITH TIME ZONE"),
]


def _plan_spec(src_d: str, tgt_d: str) -> TableReconcileSpec:
    return _spec(
        source_table="legacy.s",
        target_table="dbt.t",
        source_dialect=src_d,
        target_dialect=tgt_d,
        join_columns=["id", "name"],
        threshold_columns={"amt": ThresholdRule(reason="test tolerance", abs_tol=0.01)},
        sample_limit=25,
    )


@pytest.mark.parametrize("dialect", PLAN_DIALECTS)
def test_sql_plan_parses_in_each_configured_dialect(dialect: str) -> None:
    plan = build_reconcile_sql_plan(_plan_spec(dialect, dialect), _PLAN_COLS, _PLAN_COLS)
    assert plan.joined_dialect == dialect
    sqls = [
        plan.source_schema_sql,
        plan.target_schema_sql,
        plan.source_count_sql,
        plan.target_count_sql,
        plan.source_row_hash_sql,
        plan.target_row_hash_sql,
        plan.source_keyed_side_sql,
        plan.target_keyed_side_sql,
        plan.source_threshold_side_sql,
        plan.target_threshold_side_sql,
        plan.row_diff_sql,
        plan.keyed_diff_sql,
    ]
    for sql in sqls:
        assert sql is not None
        sqlglot.parse_one(sql, read=dialect)
        assert "GROUP BY 1" not in sql  # Oracle and T-SQL have no positional GROUP BY
        assert " AS s\n" not in sql and " AS t\n" not in sql  # Oracle: no AS on table alias


@pytest.mark.parametrize(
    ("dialect", "present", "absent"),
    [
        ("duckdb", ["LIMIT 25", "DESCRIBE", "TIMEZONE('UTC'", "sha256("], ["FETCH FIRST"]),
        (
            "postgres",
            ["LIMIT 25", "information_schema.columns", "DOUBLE PRECISION", "AT TIME ZONE 'UTC'"],
            ["TOP 25"],
        ),
        (
            "oracle",
            ["FETCH FIRST 25 ROWS ONLY", "all_tab_columns", "SYS_EXTRACT_UTC", "STANDARD_HASH"],
            ["LIMIT", "THEN TRUE", "CONCAT_WS"],
        ),
        (
            "teradata",
            ["TOP 25", "DBC.ColumnsV", "OREPLACE(", "AT TIME ZONE 'GMT'", "FLOAT"],
            ["LIMIT", "THEN TRUE", "FETCH FIRST"],
        ),
        ("trino", ["LIMIT 25", "AT_TIMEZONE(", "LOWER(to_hex("], ["FETCH FIRST"]),
        ("spark", ["LIMIT 25", "`id`", "DESCRIBE TABLE", "CURRENT_TIMEZONE()", "sha2("], ['"id"']),
    ],
)
def test_sql_plan_uses_dialect_specific_constructs(
    dialect: str, present: list[str], absent: list[str]
) -> None:
    plan = build_reconcile_sql_plan(_plan_spec(dialect, dialect), _PLAN_COLS, _PLAN_COLS)
    blob = "\n".join(
        s
        for s in (
            plan.source_schema_sql,
            plan.source_count_sql,
            plan.source_row_hash_sql,
            plan.keyed_diff_sql,
            plan.row_diff_sql,
        )
        if s
    )
    for token in present:
        assert token in blob, (dialect, token)
    for token in absent:
        assert token not in blob, (dialect, token)


def test_cross_dialect_plan_renders_each_side_in_its_own_dialect() -> None:
    plan = build_reconcile_sql_plan(_plan_spec("oracle", "postgres"), _PLAN_COLS, _PLAN_COLS)
    assert plan.joined_dialect is None
    assert plan.keyed_diff_sql is None and plan.row_diff_sql is None
    assert "STANDARD_HASH" in (plan.source_keyed_side_sql or "")
    assert "digest(" in (plan.target_keyed_side_sql or "")
    assert "all_tab_columns" in plan.source_schema_sql
    assert "information_schema" in plan.target_schema_sql
    assert "OWNER = 'LEGACY'".lower() in plan.source_schema_sql.lower()


def test_joined_query_refuses_mixed_dialects_without_explicit_engine() -> None:
    spec = _plan_spec("oracle", "postgres")
    with pytest.raises(ValueError, match="differ"):
        build_keyed_diff_query(spec, _PLAN_COLS, _PLAN_COLS)
    with pytest.raises(ValueError, match="differ"):
        build_row_hash_threshold_diff_query(spec, _PLAN_COLS, _PLAN_COLS)
    assert "LIMIT 25" in build_keyed_diff_query(spec, _PLAN_COLS, _PLAN_COLS, dialect="duckdb")


@pytest.mark.parametrize("dialect", ["oracle", "teradata"])
def test_threshold_predicate_has_no_boolean_literals_without_boolean_type(dialect: str) -> None:
    rule = ThresholdRule(reason="test tolerance", abs_tol=0.5, pct_tol=1.0)
    pred = threshold_match_predicate("a", "b", rule, dialect)
    assert "TRUE" not in pred and "FALSE" not in pred
    assert pred.endswith("= 1)")


@dataclass
class _RecordingExecutor:
    con: duckdb.DuckDBPyConnection
    dialect: str
    seen: list[str] = field(default_factory=list)

    def fetch(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        self.seen.append(sql)
        return DuckDBExecutor(self.con).fetch(sql)


def test_runner_generates_sql_in_executor_dialect(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (id INT, a VARCHAR, n DECIMAL(10,2))")
    con.execute("INSERT INTO s VALUES (1, 'x', 1.50), (2, NULL, 2.00)")
    con.execute("CREATE TABLE t AS SELECT * FROM s")
    ex = _RecordingExecutor(con, "postgres")
    suite = _suite(source_dialect="postgres", target_dialect="postgres", hash_algorithm="md5")
    res = run_reconciliation(suite, lambda _spec, _side: ex)
    assert _verdicts(res) == [
        ("schema", "PASS"),
        ("count", "PASS"),
        ("row", "PASS"),
        ("data", "PASS"),
    ]
    joined = "\n".join(ex.seen)
    assert "information_schema.columns" in joined
    assert "DOUBLE PRECISION" in joined
    assert "NUMERIC(38, 2)" in joined
    assert "DESCRIBE" not in joined


def test_runner_refuses_executor_that_does_not_match_configured_dialect(
    con: duckdb.DuckDBPyConnection,
) -> None:
    ex = _RecordingExecutor(con, "postgres")
    res = run_reconciliation(_suite(source_dialect="oracle"), lambda _spec, _side: ex)
    assert {v for _t, v in _verdicts(res)} == {"NOT_RUN"}
    assert res.passed is False
    assert ex.seen == []


@pytest.fixture
def two_engines() -> Iterator[tuple[duckdb.DuckDBPyConnection, duckdb.DuckDBPyConnection]]:
    a, b = duckdb.connect(":memory:"), duckdb.connect(":memory:")
    yield a, b
    a.close()
    b.close()


def _cross(
    engines: tuple[duckdb.DuckDBPyConnection, duckdb.DuckDBPyConnection],
    suite: ReconcileSuiteConfig,
    tier: Any = None,
) -> ReconcileSuiteResult:
    src, tgt = DuckDBExecutor(engines[0]), DuckDBExecutor(engines[1])
    return run_reconciliation(suite, lambda _s, side: src if side == "source" else tgt, tier=tier)


def test_cross_engine_keyed_diff_matches_pushdown(
    two_engines: tuple[duckdb.DuckDBPyConnection, duckdb.DuckDBPyConnection],
) -> None:
    a, b = two_engines
    a.execute("CREATE TABLE s AS SELECT i AS id, i * 2 AS v FROM range(10) r(i)")
    b.execute("CREATE TABLE t AS SELECT i AS id, i * 2 AS v FROM range(10) r(i)")
    assert _cross(two_engines, _suite()).passed is True

    b.execute("UPDATE t SET v = 99 WHERE id = 3; DELETE FROM t WHERE id = 7")
    b.execute("INSERT INTO t VALUES (NULL, 5)")
    res = _cross(two_engines, _suite(), tier="data")
    tr = res.tier_results[0]
    assert tr.verdict == "FAIL"
    assert tr.hash_mismatch_count == 3
    by_status = {d["_diff_status"]: d for d in tr.sample_diffs}
    assert by_status["VALUE_MISMATCH"]["id"] == 3
    assert by_status["VALUE_MISMATCH"]["column_diffs"] == {"v": {"source": 6, "target": 99}}
    assert by_status["ONLY_IN_SOURCE"]["id"] == 7
    assert by_status["ONLY_IN_TARGET"]["id"] is None
    assert all("_key_enc" not in d for d in tr.sample_diffs)


def test_cross_engine_threshold_row_tier(
    two_engines: tuple[duckdb.DuckDBPyConnection, duckdb.DuckDBPyConnection],
) -> None:
    a, b = two_engines
    a.execute("CREATE TABLE s (id INT, amt DOUBLE); INSERT INTO s VALUES (1, 1.0), (2, 2.0)")
    b.execute("CREATE TABLE t (id INT, amt DOUBLE); INSERT INTO t VALUES (1, 1.001), (2, 2.5)")
    suite = _suite(
        join_columns=[],
        threshold_columns={"amt": ThresholdRule(reason="test tolerance", abs_tol=0.01)},
    )
    res = _cross(two_engines, suite, tier="row")
    tr = res.tier_results[0]
    assert tr.verdict == "FAIL"
    assert tr.hash_mismatch_count == 1
    assert tr.sample_diffs[0]["_src__amt"] == 2.0
    assert tr.sample_diffs[0]["_tgt__amt"] == 2.5


def test_timestamptz_hash_is_independent_of_session_time_zone() -> None:
    col = [ColumnSpec("ts", "TIMESTAMP", raw_type="TIMESTAMP WITH TIME ZONE")]
    expr = build_row_hash_expression(col, "duckdb", algorithm="md5")
    text = canonicalize_column_expr(col[0], "duckdb")
    hashes, texts = set(), set()
    for tz in ("UTC", "America/New_York", "Asia/Kolkata"):
        c = duckdb.connect(":memory:")
        c.execute(f"SET TimeZone = '{tz}'")
        c.execute("CREATE TABLE h AS SELECT TIMESTAMPTZ '2024-03-10 06:30:00+00' AS ts")
        hashes.add(c.execute(f"SELECT {expr} FROM h").fetchone()[0])
        texts.add(c.execute(f"SELECT {text} FROM h").fetchone()[0])
        c.close()
    assert len(hashes) == 1
    assert texts == {"v:2024-03-10 06:30:00.000000"}


def test_timestamptz_vs_utc_timestamp_passes_in_non_utc_session(
    con: duckdb.DuckDBPyConnection,
) -> None:
    con.execute("SET TimeZone = 'America/Los_Angeles'")
    con.execute("CREATE TABLE s (id INT, ts TIMESTAMPTZ)")
    con.execute("INSERT INTO s VALUES (1, '2024-07-01 23:30:00+00'), (2, NULL)")
    con.execute("CREATE TABLE t (id INT, ts TIMESTAMP)")
    con.execute("INSERT INTO t VALUES (1, '2024-07-01 23:30:00'), (2, NULL)")
    res = run_duckdb_reconciliation(_suite(), con=con)
    assert res.passed is True, _verdicts(res)
    assert con.execute("SELECT current_setting('TimeZone')").fetchone()[0] == (
        "America/Los_Angeles"
    )


def test_timestamptz_real_difference_still_fails(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("SET TimeZone = 'Europe/Istanbul'")
    con.execute("CREATE TABLE s (id INT, ts TIMESTAMPTZ)")
    con.execute("INSERT INTO s VALUES (1, '2024-01-01 00:00:00+00')")
    con.execute("CREATE TABLE t (id INT, ts TIMESTAMPTZ)")
    con.execute("INSERT INTO t VALUES (1, '2024-01-01 00:00:00+03')")
    res = run_duckdb_reconciliation(_suite(), con=con, tier="data")
    assert _verdicts(res) == [("data", "FAIL")]


def test_plain_timestamp_is_not_zone_shifted(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("SET TimeZone = 'Asia/Tokyo'")
    col = ColumnSpec("ts", "TIMESTAMP", raw_type="TIMESTAMP")
    text = canonicalize_column_expr(col, "duckdb")
    got = con.execute(f"SELECT {text} FROM (SELECT TIMESTAMP '2024-01-01 10:00:00' AS ts)")
    assert got.fetchone()[0] == "v:2024-01-01 10:00:00.000000"
    for d in ("postgres", "oracle", "trino", "teradata"):
        sql = canonicalize_column_expr(col, d)
        assert "UTC" not in sql and "GMT" not in sql, d


@pytest.mark.parametrize(
    ("raw", "dialect", "expected"),
    [
        ("TIMESTAMP WITH TIME ZONE", "duckdb", True),
        ("timestamp with time zone", "postgres", True),
        ("timestamp without time zone", "postgres", False),
        ("TIMESTAMPTZ", "duckdb", True),
        ("TIMESTAMP(6) WITH LOCAL TIME ZONE", "oracle", True),
        ("TIMESTAMP(6)", "oracle", False),
        ("timestamp", "spark", True),
        ("timestamp_ntz", "spark", False),
        ("timestamp(3) with time zone", "trino", True),
        ("DATETIMEOFFSET", "tsql", True),
        ("", "duckdb", False),
    ],
)
def test_is_tz_aware_type(raw: str, dialect: str, expected: bool) -> None:
    assert is_tz_aware_type(raw, dialect) is expected


def test_null_key_on_one_side_only_is_reported(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (id INT, a INT); INSERT INTO s VALUES (NULL, 1), (2, 2)")
    con.execute("CREATE TABLE t (id INT, a INT); INSERT INTO t VALUES (2, 2), (3, 1)")
    res = run_duckdb_reconciliation(_suite(), con=con, tier="data")
    tr = res.tier_results[0]
    assert tr.verdict == "FAIL" and tr.hash_mismatch_count == 2
    statuses = sorted((d["id"] is None, d["_diff_status"]) for d in tr.sample_diffs)
    assert statuses == [(False, "ONLY_IN_TARGET"), (True, "ONLY_IN_SOURCE")]


def test_composite_keys_with_null_parts_match(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (k1 INT, k2 VARCHAR, a INT)")
    con.execute("INSERT INTO s VALUES (1, NULL, 1), (NULL, 'x', 2), (NULL, NULL, 3)")
    con.execute("CREATE TABLE t AS SELECT * FROM s ORDER BY random()")
    res = run_duckdb_reconciliation(_suite(join_columns=["k1", "k2"]), con=con)
    assert res.passed is True, _verdicts(res)


def test_threshold_row_tier_count_is_not_capped_and_samples_are_ordered(
    con: duckdb.DuckDBPyConnection,
) -> None:
    con.execute("CREATE TABLE s AS SELECT i AS k, CAST(i AS DOUBLE) AS amt FROM range(40) r(i)")
    con.execute("CREATE TABLE t AS SELECT i AS k, CAST(i AS DOUBLE) + 5 AS amt FROM range(40) r(i)")
    suite = _suite(
        join_columns=[],
        sample_limit=3,
        threshold_columns={"amt": ThresholdRule(reason="test tolerance", abs_tol=0.1)},
    )
    tr = run_duckdb_reconciliation(suite, con=con, tier="row").tier_results[0]
    assert tr.verdict == "FAIL"
    assert tr.hash_mismatch_count == 40
    assert len(tr.sample_diffs) == 3
    keys = [d["_row_hash"] for d in tr.sample_diffs]
    assert keys == sorted(keys)


def test_column_mapping_on_join_key(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (emp_id INT, a VARCHAR); INSERT INTO s VALUES (1,'p'), (2,'q')")
    con.execute("CREATE TABLE t (employee_id INT, a VARCHAR)")
    con.execute("INSERT INTO t VALUES (1,'p'), (2,'z')")
    suite = _suite(join_columns=["emp_id"], column_mapping={"emp_id": "employee_id"})
    res = run_duckdb_reconciliation(suite, con=con)
    assert dict(_verdicts(res)) == {
        "schema": "PASS",
        "count": "PASS",
        "row": "FAIL",
        "data": "FAIL",
    }
    data = res.tier_results[-1]
    assert data.hash_mismatch_count == 1
    assert data.sample_diffs[0]["emp_id"] == 2
    assert data.sample_diffs[0]["column_diffs"] == {"a": {"source": "q", "target": "z"}}


def test_integer_vs_decimal_real_difference_fails(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (id INT, a INT); INSERT INTO s VALUES (1, 5)")
    con.execute("CREATE TABLE t (id INT, a DECIMAL(18,2)); INSERT INTO t VALUES (1, 5.01)")
    res = run_duckdb_reconciliation(_suite(), con=con, tier="data")
    assert _verdicts(res) == [("data", "FAIL")]


def test_decimal_scales_unify(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (id DECIMAL(10,0), a DECIMAL(18,2)); INSERT INTO s VALUES (1, 5.1)")
    con.execute("CREATE TABLE t (id BIGINT, a DECIMAL(18,4)); INSERT INTO t VALUES (1, 5.1)")
    res = run_duckdb_reconciliation(_suite(), con=con)
    assert res.passed is True, _verdicts(res)


def test_distinct_key_count_does_not_collide_on_delimiter(
    con: duckdb.DuckDBPyConnection,
) -> None:
    con.execute("CREATE TABLE k (k1 VARCHAR, k2 VARCHAR)")
    con.execute(
        "INSERT INTO k VALUES ('a|b', 'c'), ('a', 'b|c'), (NULL, 'x'), ('x', NULL), "
        "(NULL, NULL), (NULL, NULL), ('_null_recon_', 'x')"
    )
    cols = [ColumnSpec("k1", "STRING"), ColumnSpec("k2", "STRING")]
    sql = build_count_and_aggregates_query("k", cols, join_columns=["k1", "k2"])
    rel = con.execute(sql)
    row = dict(zip([d[0] for d in rel.description], rel.fetchone(), strict=True))
    assert row["_row_count"] == 7
    assert row["_distinct_key_count"] == 6


def test_single_null_key_is_counted(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE k AS SELECT * FROM (VALUES (1), (NULL), (NULL)) v(id)")
    sql = build_count_and_aggregates_query(
        "k", [ColumnSpec("id", "INTEGER", 0)], join_columns=["id"]
    )
    assert con.execute(sql).fetchone()[1] == 2


def test_count_tier_catches_composite_key_collision(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE s (k1 VARCHAR, k2 VARCHAR)")
    con.execute("INSERT INTO s VALUES ('a|b', 'c'), ('a', 'b|c')")
    con.execute("CREATE TABLE t (k1 VARCHAR, k2 VARCHAR)")
    con.execute("INSERT INTO t VALUES ('a|b', 'c'), ('a|b', 'c')")
    res = run_duckdb_reconciliation(_suite(join_columns=["k1", "k2"]), con=con, tier="count")
    tr = res.tier_results[0]
    assert tr.verdict == "FAIL"
    assert tr.aggregate_deltas["distinct_key_count"] == -1.0


@pytest.mark.parametrize("dialect", PLAN_DIALECTS)
def test_distinct_key_count_uses_escaped_encoding_in_every_dialect(dialect: str) -> None:
    cols = [ColumnSpec("k1", "STRING"), ColumnSpec("k2", "INTEGER", 0)]
    sql = build_count_and_aggregates_query(
        "x", cols, dialect=dialect, join_columns=["k1", "k2"]
    )
    distinct = sql.split("COUNT(DISTINCT", 1)[1].split("_distinct_key_count")[0]
    assert "_null_recon_" in distinct
    assert "'^p'" in distinct
    sqlglot.parse_one(sql, read=dialect)


def _record_conversion(ledger: StateLedger, model: str, status: str = "CONVERTED") -> str:
    return record_signed_conversion(ledger, model, status=status)


def _record_recon(
    ledger: StateLedger, model: str, verdicts: dict[str, str] | None = None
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
            cycle_id=f"cycle-{run_id}",
        )
    record_ledger_evidence(ledger, run_id, "reconcile")
    ledger.finish_run(run_id)
    return run_id


def _record_validation(
    ledger: StateLedger, *, ok: bool = True, dbt_compile: bool = True
) -> str:
    run_id = ledger.start_run("validate", cli_args={"dbt_compile": dbt_compile})
    ledger.record_gate_verdict(
        run_id,
        command="validate",
        subject="project",
        gate="dbt_compile",
        verdict=("PASS" if ok else "FAIL") if dbt_compile else "SKIPPED",
    )
    ledger.record_gate_verdict(
        run_id,
        command="validate",
        subject="project",
        gate="overall",
        verdict="PASS" if ok else "FAIL",
    )
    record_ledger_evidence(ledger, run_id, "validate")
    ledger.finish_run(run_id, status="COMPLETED" if ok else "FAILED")
    return run_id


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[StateLedger]:
    with StateLedger(tmp_path / "state.db") as led:
        yield led


def test_sign_off_records_verified_state(ledger: StateLedger) -> None:
    _record_conversion(ledger, "fct_a")
    val = _record_validation(ledger)
    r1 = _record_recon(ledger, "fct_a")
    r2 = _record_recon(ledger, "fct_a")
    rows = signed_sign_off(ledger, "fct_a", wave="wave-1", note="ok")
    assert len(rows) == 1
    assert rows[0]["reconcile_run_ids"] == [r2, r1]
    assert rows[0]["validation_run_id"] == val
    stored = ledger.list_signoffs(model_name="fct_a")[0]
    assert stored["signed_off_by"] == SIGNER_PRINCIPAL
    assert stored["wave"] == "wave-1"
    assert stored["signed_off_at"]
    assert stored["reconcile_run_ids"] == [r2, r1]
    status = ledger.list_signoff_status(["fct_a"])[0]
    assert status["status"] == "VERIFIED"
    assert ledger.list_signoff_status(wave="wave-1")[0]["model_name"] == "fct_a"


@pytest.mark.parametrize(
    ("verdicts", "fragment"),
    [
        ({"data": "FAIL"}, "tier 'data' is FAIL"),
        ({"count": "WARN"}, "tier 'count' is WARN"),
        ({"row": "NOT_RUN"}, "tier 'row' is NOT_RUN"),
        ({"schema": "MISSING"}, "did not run tier 'schema'"),
    ],
)
def test_sign_off_refuses_unless_latest_run_has_all_four_tiers_pass(
    ledger: StateLedger, verdicts: dict[str, str], fragment: str
) -> None:
    _record_conversion(ledger, "fct_a")
    _record_validation(ledger)
    _record_recon(ledger, "fct_a")
    _record_recon(ledger, "fct_a", verdicts)
    with pytest.raises(SignOffRefusedError, match=fragment) as err:
        signed_sign_off(ledger, "fct_a")
    assert err.value.checks[0].eligible is False
    assert ledger.list_signoffs() == []
    assert ledger.list_signoff_status(["fct_a"])[0]["status"] == "NOT_VERIFIED"


def test_sign_off_requires_dual_run_cycles(ledger: StateLedger) -> None:
    _record_conversion(ledger, "fct_a")
    _record_validation(ledger)
    _record_recon(ledger, "fct_a")
    with pytest.raises(SignOffRefusedError, match="2 consecutive passing run"):
        signed_sign_off(ledger, "fct_a")
    with pytest.raises(SignOffRefusedError, match="2 consecutive passing run"):
        signed_sign_off(ledger, "fct_a", required_cycles=1)
    _record_recon(ledger, "fct_a")
    rows = signed_sign_off(ledger, "fct_a")
    assert len(rows[0]["reconcile_run_ids"]) == 2


def test_sign_off_requires_passing_latest_validation(ledger: StateLedger) -> None:
    _record_conversion(ledger, "fct_a")
    _record_recon(ledger, "fct_a")
    _record_recon(ledger, "fct_a")
    with pytest.raises(SignOffRefusedError, match="no validate run on"):
        signed_sign_off(ledger, "fct_a")
    _record_validation(ledger, ok=True)
    bad = _record_validation(ledger, ok=False)
    with pytest.raises(SignOffRefusedError, match=f"{bad} has status FAILED"):
        signed_sign_off(ledger, "fct_a")
    _record_conversion(ledger, "fct_a")
    _record_validation(ledger, ok=True)
    with pytest.raises(SignOffRefusedError, match="newer than conversion run"):
        signed_sign_off(ledger, "fct_a")
    _record_recon(ledger, "fct_a")
    _record_recon(ledger, "fct_a")
    assert signed_sign_off(ledger, "fct_a")


def test_sign_off_wave_is_all_or_nothing(ledger: StateLedger) -> None:
    _record_conversion(ledger, "fct_a")
    _record_conversion(ledger, "fct_b")
    _record_validation(ledger)
    for _ in range(2):
        _record_recon(ledger, "fct_a")
        _record_recon(ledger, "fct_b", {"data": "FAIL"})
    with pytest.raises(SignOffRefusedError, match="fct_b") as err:
        signed_sign_off(ledger, ["fct_a", "fct_b"], wave="w1")
    assert [c.eligible for c in err.value.checks] == [True, False]
    assert ledger.list_signoffs() == []
    statuses = {r["model_name"]: r for r in ledger.list_signoff_status()}
    assert statuses["fct_a"]["reason"] == "eligible for sign-off"
    assert "tier 'data' is FAIL" in statuses["fct_b"]["reason"]


def test_sign_off_rejects_bad_signature_and_no_models(ledger: StateLedger) -> None:
    with pytest.raises(ValueError, match="at least one model"):
        ledger.sign_off([], signature="x")
    _record_conversion(ledger, "fct_a")
    _record_validation(ledger)
    _record_recon(ledger, "fct_a")
    _record_recon(ledger, "fct_a")
    with pytest.raises(SignatureError):
        ledger.sign_off("fct_a", signature="  ")
    assert ledger.list_signoffs() == []


def test_later_failing_reconciliation_invalidates_sign_off(ledger: StateLedger) -> None:
    _record_conversion(ledger, "fct_a")
    _record_validation(ledger)
    _record_recon(ledger, "fct_a")
    _record_recon(ledger, "fct_a")
    signed_sign_off(ledger, "fct_a")
    _record_recon(ledger, "fct_a")
    assert ledger.list_signoff_status(["fct_a"])[0]["status"] == "VERIFIED"
    _record_recon(ledger, "fct_a", {"row": "FAIL"})
    status = ledger.list_signoff_status(["fct_a"])[0]
    assert status["status"] == "INVALIDATED"
    assert "tier 'row' is FAIL" in status["reason"]


def test_sign_off_from_real_duckdb_reconciliation(
    ledger: StateLedger, con: duckdb.DuckDBPyConnection
) -> None:
    con.execute("CREATE TABLE s (id INT, a VARCHAR); INSERT INTO s VALUES (1, 'x'), (2, 'y')")
    con.execute("CREATE TABLE t AS SELECT * FROM s")
    _record_conversion(ledger, "dim_x")
    _record_validation(ledger)
    for day in (1, 2):
        con.execute(f"INSERT INTO s VALUES ({10 + day}, 'day{day}')")
        con.execute(f"INSERT INTO t VALUES ({10 + day}, 'day{day}')")
        res = run_duckdb_reconciliation(_suite(model_name="dim_x"), con=con)
        evidence = res.evidence["dim_x"]
        run_id = ledger.start_run("reconcile")
        for tr in res.tier_results:
            ledger.record_reconciliation(
                run_id,
                model_name=tr.model_name,
                tier=tr.tier,
                schema_match=tr.schema_match,
                source_row_count=tr.source_row_count,
                target_row_count=tr.target_row_count,
                hash_mismatch_count=tr.hash_mismatch_count,
                aggregate_deltas=tr.aggregate_deltas,
                verdict=tr.verdict,
                cycle_id=f"2026-12-0{day}",
                data_fingerprint=evidence.data_fingerprint,
            )
        record_ledger_evidence(ledger, run_id, "reconcile")
        ledger.finish_run(run_id)
    signed_sign_off(ledger, "dim_x")
    assert ledger.list_signoff_status(["dim_x"])[0]["status"] == "VERIFIED"
