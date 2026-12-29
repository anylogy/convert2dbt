"""Run generated SQL on a real Oracle and compare it with DuckDB.

DuckDB keeps '' and NULL apart like PowerCenter does, so equal results show that the Oracle SQL
does too. CI runs Oracle 23, which accepts a BOOLEAN column; the site runs 19c, which does not.
"""

from __future__ import annotations

import re
import subprocess
import sys
from collections.abc import Iterator
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pytest
from oracle_harness import (
    OracleConfig,
    oracle_dbt_env,
    oracle_parity_session,
    resolve_oracle_config,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "unit"))

import test_fixed_width_split as fixed_width  # noqa: E402
import test_row_order as row_order  # noqa: E402
import test_scd2_targets as scd2  # noqa: E402
import test_unconnected_lookups_sequences as keys  # noqa: E402
from test_issue38_transformations import _render_sql  # noqa: E402

from inf2dbt.convert.expr_translator import translate_expression  # noqa: E402
from inf2dbt.validate.dbt_validator import find_dbt_executable  # noqa: E402

TYPES = {"S": "string", "V": "string", "A": "decimal", "D": "date/time"}
# (s, v, a, d): text, NULL, blank, padded and zero-filled text; month ends.
ROWS = [
    ("ab", "b", "1.50", "2024-03-30"),
    (None, "b", None, "2024-01-31"),
    ("   ", "b", "-2.50", "2024-02-29"),
    (" x ", None, "0.50", "2023-12-31"),
    ("00", "b", "100", "2024-05-31"),
    ("12.50", "b", "2", "2023-02-28"),
]
BLANK_TESTS = [
    "IIF(LENGTH(LTRIM(RTRIM(S))) = 0, 1, 0)",
    "IIF(NOT (LENGTH(LTRIM(RTRIM(S))) = 0), 1, 0)",
    "IIF(LTRIM(RTRIM(S)) = '', 1, 0)",
    "IIF(LTRIM(RTRIM(S)) != '', 1, 0)",
    "IIF(NOT (LTRIM(S) != ''), 1, 0)",
    "IIF(ISNULL(LTRIM(S)), 1, 0)",
    "IIF(ISNULL(S) OR LTRIM(S) = '', 1, 0)",
    "IIF(NOT ISNULL(S) AND LENGTH(LTRIM(S)) > 0, 1, 0)",
    "IIF(LTRIM(RTRIM(S)) != 'ab', 1, 0)",
    "IIF(LTRIM(RTRIM(S)) < V, 1, 0)",
    "IIF(LTRIM(S) IN ('ab', ''), 1, 0)",
    "IIF(NOT IN(LTRIM(S), 'ab'), 1, 0)",
    "IIF(IS_SPACES(LTRIM(S)), 1, 0)",
    "IIF(NOT IS_NUMBER(LTRIM(S)), 1, 0)",
    "IIF(INSTR(LTRIM(S), 'x') = 0, 1, 0)",
    "IIF(IIF(A > 1, 'big') = '', 1, 0)",
    "IIF(LTRIM(S, '0') = '', '0', S)",
    "DECODE(LTRIM(RTRIM(S)), '', 'BLANK', 'ab', 'AB', 'OTHER')",
    "DECODE(TRUE, ISNULL(LTRIM(S)), 1, LTRIM(S) = '', 2, 3)",
    "NVL(LTRIM(RTRIM(S)), 'z') || '|'",
    "LENGTH(LTRIM(RTRIM(S)))",
    "LPAD(LTRIM(RTRIM(S)), 6, '0')",
    "ISNULL(S)",
    "A > 1",
]
OTHER_TESTS = [
    "ADD_TO_DATE(D, 'MM', 1)",
    "ADD_TO_DATE(D, 'YY', -1)",
    "LAST_DAY(D)",
    "TRUNC(D, 'MM')",
    "TO_CHAR(D, 'YYYYMMDD')",
    "TO_CHAR(A)",
    "ROUND(A)",
    "TO_INTEGER(A)",
    "ROUND(A * 1.005, 2)",
    "SUBSTR(S, -2, 1)",
]


def _require_dbt() -> str:
    exe = find_dbt_executable(None)
    assert exe is not None, "dbt-core v1 executable must be installed (no skips allowed)"
    return str(exe)


@pytest.fixture(scope="module")
def oracle() -> Iterator[tuple[OracleConfig, Any, str, str]]:
    cfg = resolve_oracle_config(_require_dbt)
    with oracle_parity_session(cfg, ()) as (conn, schema, password):
        with conn.cursor() as cur:
            cur.execute(f'ALTER SESSION SET CURRENT_SCHEMA = "{schema}"')
        yield cfg, conn, schema, password


def _plain(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, date):
        return f"{value.isoformat()} 00:00:00"
    if isinstance(value, (bool, int, float, Decimal)):
        return round(float(value), 6)
    return value


def _rows(rows: list[Any], *, blank_is_null: bool = False) -> list[tuple[Any, ...]]:
    return [
        tuple(None if blank_is_null and v == "" else _plain(v) for v in row) for row in rows
    ]


def _fetch(conn: Any, sql: str) -> list[Any]:
    with conn.cursor() as cur:
        cur.execute(sql)
        assert "DB_TYPE_BOOLEAN" not in {d[1].name for d in cur.description}, sql
        return cur.fetchall()


def _create(conn: Any, table: str, columns: str, rows: list[tuple[Any, ...]]) -> None:
    with conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {table}")
        cur.execute(f"CREATE TABLE {table} ({columns})")
        binds = ", ".join(f":{i + 1}" for i in range(len(rows[0])))
        for row in rows:
            cur.execute(f"INSERT INTO {table} VALUES ({binds})", row)


@pytest.mark.parametrize("expr", [*BLANK_TESTS, *OTHER_TESTS])
def test_expression_matches_duckdb_on_oracle(
    oracle: tuple[OracleConfig, Any, str, str], expr: str
) -> None:
    results = {}
    for dialect in ("oracle", "duckdb"):
        res = translate_expression(expr, target_dialect=dialect, col_types=TYPES)
        assert res.diagnostics == [], [d.message for d in res.diagnostics]
        selects = []
        for i, (s, v, a, d) in enumerate(ROWS):
            text = "varchar2(20)" if dialect == "oracle" else "varchar"
            values = [f"'{x}'" if x is not None else "null" for x in (s, v)]
            selects.append(
                f"select {i} as i, cast({values[0]} as {text}) as s, "
                f"cast({values[1]} as {text}) as v, cast({a or 'null'} as decimal(10,2)) as a, "
                f"cast(date '{d}' as timestamp) as d"
                + (" from dual" if dialect == "oracle" else "")
            )
        sql = f"select {res.sql} as o from ({' union all '.join(selects)}) src order by i"
        if dialect == "oracle":
            results[dialect] = _fetch(oracle[1], sql)
        else:
            results[dialect] = duckdb.sql(sql).fetchall()
    assert _rows(results["oracle"]) == _rows(results["duckdb"])


COUNTERS = {
    "plain counter": [("v_N", "v_N + 1", "decimal")],
    "running total": [("v_N", "v_N + AMT", "decimal")],
    "conditional counter": [("v_N", "IIF(K = 'b', v_N + 1, v_N)", "decimal")],
    "restarting counter": [
        ("v_NEW", "IIF(K != v_PREV, 1, 0)", "decimal"),
        ("v_N", "IIF(v_NEW = 1, 1, v_N + 1)", "decimal"),
        ("v_PREV", "K", "string"),
    ],
    "counter set to a value": [("v_N", "IIF(ID = 3, 100, v_N - 1)", "decimal")],
    "kept value": [("v_N", "IIF(V = 'y' OR V = 'w', AMT, v_N)", "decimal")],
}


@pytest.mark.parametrize("name", COUNTERS)
def test_row_order_logic_matches_duckdb_on_oracle(
    oracle: tuple[OracleConfig, Any, str, str], name: str
) -> None:
    _, conn, _, _ = oracle
    data = duckdb.sql(f"select * from (values {row_order.ROWS})").fetchall()
    _create(
        conn, "src", "id number(10), k varchar2(9), v varchar2(9), amt number(10,2)", data
    )
    variables = [row_order._var(n, e, dt, scale=2) for n, e, dt in COUNTERS[name]]
    mapping = row_order._expr(*variables, row_order._out("N", "v_N", scale=2))
    want = row_order._values(mapping, ["ID"])
    _, sql = row_order._convert(mapping, ["ID"], "oracle")
    got = _fetch(conn, f"select * from ({_render_sql(sql)}) order by 1")
    assert _rows(got) == _rows(want)


def test_fixed_width_columns_decode_like_duckdb_on_oracle(
    oracle: tuple[OracleConfig, Any, str, str],
) -> None:
    _, conn, _, _ = oracle
    data = [
        ("H", "2026", "HEADER", "XXXX", "??"),
        ("D", "Ann ", "+01250", "123D", "07"),
        ("D", "    ", "-00005", "123M", "00"),
        ("D", "Bob ", "      ", "1230", "x1"),
    ]
    columns = ("rec", "name", "amt", "zon", "cnt")
    _create(conn, "pay", ", ".join(f"{c} varchar2(9)" for c in columns), data)
    local = duckdb.connect()
    local.execute(f"create table pay({', '.join(f'{c} varchar' for c in columns)})")
    local.executemany("insert into pay values (?, ?, ?, ?, ?)", data)
    results = {}
    for dialect in ("oracle", "duckdb"):
        _, files = fixed_width._convert(fixed_width._mapping(), dialect)
        mart = next(c for p, c in files.items() if p.startswith("models/marts") and ".sql" in p)
        body = _render_sql(mart, table_map={"int_pay__staged": "pay"})
        sql = f"select * from ({body}) t order by zon"
        results[dialect] = (
            _fetch(conn, sql) if dialect == "oracle" else local.execute(sql).fetchall()
        )
    assert len(results["oracle"]) == 3
    assert _rows(results["oracle"]) == _rows(results["duckdb"], blank_is_null=True)


def _write_profile(project: Path, cfg: OracleConfig, schema: str, password: str) -> None:
    (project / "profiles.yml").write_text(
        f"p:\n  target: t\n  outputs:\n    t: {{type: oracle, user: {schema}, "
        f"password: {password}, database: {cfg.database}, schema: {schema}, "
        f"connection_string: '{cfg.dsn}', threads: 1}}\n"
    )


def _dbt_build(cfg: OracleConfig, project: Path) -> None:
    run = subprocess.run(
        [
            cfg.dbt_executable,
            "build",
            "--project-dir",
            str(project),
            "--profiles-dir",
            str(project),
        ],
        env=oracle_dbt_env(),
        capture_output=True,
        text=True,
    )
    assert run.returncode == 0, run.stdout


def test_scd2_snapshot_keeps_history_on_oracle(
    oracle: tuple[OracleConfig, Any, str, str], tmp_path: Path
) -> None:
    """Two dbt builds: a changed row closes its version, an unchanged one stays as it is."""
    cfg, conn, schema, password = oracle
    _, files = scd2._convert(
        scd2._mapping(), scd2.ENTRY, "oracle", snapshot_schema="{{ target.schema }}"
    )
    project = tmp_path / "p"
    for folder in ("models", "snapshots"):
        (project / folder).mkdir(parents=True)
    (project / "dbt_project.yml").write_text("name: p\nversion: '1.0'\nprofile: p\n")
    _write_profile(project, cfg, schema, password)
    (project / "models" / "int_dim_cust__staged.sql").write_text(f"select * from {schema}.cust")
    for name in ("dim_cust", "dim_cust__scd2_input"):
        (project / "models" / f"{name}.sql").write_text(files[name])
    (project / "snapshots" / "snp_dim_cust.sql").write_text(files["snp_dim_cust"])

    def build(rows: list[tuple[int, str]]) -> list[tuple[Any, ...]]:
        _create(conn, "cust", "cust_id number(10), city varchar2(50)", rows)
        _dbt_build(cfg, project)
        rows = _fetch(
            conn,
            "select cust_id, city, current_flag, extract(year from eff_end_date) "
            "from dim_cust order by 1, 2",
        )
        return [(i, city, flag, year == 2400) for i, city, flag, year in rows]

    assert build([(1, "oslo"), (2, "rome")]) == [
        (1, "OSLO", "Y", True),
        (2, "ROME", "Y", True),
    ]
    assert build([(1, "paris"), (2, "rome")]) == [
        (1, "OSLO", "N", False),
        (1, "PARIS", "Y", True),
        (2, "ROME", "Y", True),
    ]


def test_unconnected_lookup_matches_duckdb(oracle: tuple[OracleConfig, Any, str, str]) -> None:
    _, conn, _, _ = oracle
    m = keys._mapping(
        [
            ("NAME", "IIF(N > 1, :LKP.LKP_DIM(K, N + 1), 'skipped')", "string"),
            ("v_KEY", "IIF(ISNULL(v_PREV) OR v_PREV = 0, N + 1, v_KEY + 1)", "decimal"),
            ("v_PREV", "v_KEY", "decimal"),
            ("KEY", "v_KEY", "decimal"),
        ],
        keys._dim_lookup(),
        load="YES",
    )
    order = {"row_order": {keys.EXP: ["ID"]}}

    def run(statement: str) -> Any:
        with conn.cursor() as cur:
            cur.execute(statement.replace("table if exists tgt", "table if exists tgt purge"))
            return cur.fetchall() if cur.description else None

    for table in ("dim", "tgt"):
        run(f"drop table if exists {table}")
    run(keys.DIM.split(";")[0])
    for row in ("'a', 1, 'low'", "'a', 3, 'mid'", "'a', 8, 'top'", "'b', 2, null"):
        run(f"insert into dim values ({row})")
    _, sql = keys._convert(m, "oracle", **order)
    on_oracle = keys._load(run, sql, [keys.RUN_1], dual=" from dual")
    _, sql = keys._convert(m, "duckdb", **order)
    assert _rows(on_oracle[0]) == _rows(keys._duck(sql, [keys.RUN_1], keys.DIM)[0])
    assert [r[1] for r in on_oracle[0]] == ["mid", None, "skipped"]


def test_keys_and_sequence_continue_across_dbt_runs(
    oracle: tuple[OracleConfig, Any, str, str], tmp_path: Path
) -> None:
    """The second dbt run reads the highest key and number that the first one stored."""
    cfg, conn, schema, password = oracle
    m = keys._mapping(
        [
            *[(n, e, "decimal") for n, e in keys.MAX_KEY],
            ("KEY", "NVL(v_KEY, 100 + ID)", "decimal"),
        ],
        keys._max_lookup(),
        links=keys.THROUGH_T,
    )
    res, sql = keys._convert(
        m,
        "oracle",
        row_order={keys.EXP: ["ID"]},
        sequences={keys.SEQ: {"next_value": 50}},
    )
    assert res.status == "CONVERTED"
    staged = re.findall(r"ref\('(\w+)'\)", sql)[0]
    project = tmp_path / "p"
    (project / "models").mkdir(parents=True)
    (project / "dbt_project.yml").write_text("name: p\nversion: '1.0'\nprofile: p\n")
    _write_profile(project, cfg, schema, password)
    (project / "models" / f"{staged}.sql").write_text(f"select * from {schema}.src")
    (project / "models" / "tgt.sql").write_text(sql)

    def build(rows: list[tuple[int, str, int]]) -> list[tuple[Any, ...]]:
        _create(conn, "src", "id number(10), k varchar2(9), n number(9)", rows)
        _dbt_build(cfg, project)
        return _rows(_fetch(conn, "select id, key, seq_no from tgt order by id"))

    with conn.cursor() as cur:
        cur.execute("drop table if exists tgt purge")
    first = [(1, 101, 50), (2, 102, 51), (3, 103, 52)]
    assert build([(2, "b", 5), (1, "a", 5), (3, "a", 1)]) == first
    assert build([(5, "a", 9), (4, "b", 0)]) == [*first, (4, 104, 53), (5, 105, 54)]
