"""Run generated SCD Type 2 models on a real Oracle: two dbt builds keep the history."""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from oracle_harness import (
    OracleConfig,
    oracle_dbt_env,
    oracle_parity_session,
    resolve_oracle_config,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "unit"))

import test_scd2_targets as scd2  # noqa: E402

from odi2dbt.validate.dbt_validator import find_dbt_executable  # noqa: E402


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


def _fetch(conn: Any, sql: str) -> list[Any]:
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def _create(conn: Any, table: str, columns: str, rows: list[tuple[Any, ...]]) -> None:
    with conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {table}")
        cur.execute(f"CREATE TABLE {table} ({columns})")
        binds = ", ".join(f":{i + 1}" for i in range(len(rows[0])))
        for row in rows:
            cur.execute(f"INSERT INTO {table} VALUES ({binds})", row)


def test_scd2_snapshot_keeps_history_on_oracle(
    oracle: tuple[OracleConfig, Any, str, str], tmp_path: Path
) -> None:
    """Two dbt builds: a changed row closes its version, an unchanged one stays as it is."""
    cfg, conn, schema, password = oracle
    with conn.cursor() as cur:
        # Oracle has no schema without a user, so a DBA creates the snapshot schema first.
        cur.execute(
            "CREATE USER IF NOT EXISTS snapshots_fld NO AUTHENTICATION QUOTA UNLIMITED ON users"
        )
        cur.execute("DROP TABLE IF EXISTS snapshots_fld.snp_dim_cust")
        for action in ("CREATE", "ALTER", "DROP", "INSERT", "UPDATE", "DELETE", "SELECT"):
            cur.execute(f"GRANT {action} ANY TABLE TO {schema}")
    _, _, files = scd2._convert(scd2._scd(), scd2.ENTRY, "oracle")
    project = tmp_path / "p"
    for folder in ("models", "snapshots"):
        (project / folder).mkdir(parents=True)
    (project / "dbt_project.yml").write_text("name: p\nversion: '1.0'\nprofile: p\n")
    (project / "profiles.yml").write_text(
        f"p:\n  target: t\n  outputs:\n    t: {{type: oracle, user: {schema}, "
        f"password: {password}, database: {cfg.database}, schema: {schema}, "
        f"connection_string: '{cfg.dsn}', threads: 1}}\n"
    )
    (project / "models" / "stg_srcm__cust.sql").write_text(f"select * from {schema}.cust")
    for name in ("dim_cust", "dim_cust__scd2_input"):
        (project / "models" / f"{name}.sql").write_text(files[name])
    (project / "snapshots" / "snp_dim_cust.sql").write_text(files["snp_dim_cust"])

    def build(rows: list[tuple[int, str]]) -> list[tuple[Any, ...]]:
        _create(conn, "cust", "id number(10), city varchar2(50)", rows)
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
        rows = _fetch(
            conn,
            "select cust_id, city, current_record, extract(year from end_dt) "
            "from dim_cust order by 1, 2",
        )
        return [(i, city, flag, year == 2400) for i, city, flag, year in rows]

    try:
        assert build([(1, "oslo"), (2, "rome")]) == [
            (1, "OSLO", 1, True),
            (2, "ROME", 1, True),
        ]
        assert build([(1, "paris"), (2, "rome")]) == [
            (1, "OSLO", 0, False),
            (1, "PARIS", 1, True),
            (2, "ROME", 1, True),
        ]
    finally:
        with conn.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS snapshots_fld.snp_dim_cust")
