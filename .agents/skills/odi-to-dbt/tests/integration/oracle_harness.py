from __future__ import annotations

import functools
import importlib
import os
import re
import subprocess
import time
import uuid
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
import yaml

_DECIMAL_RE = re.compile(r"^DECIMAL\((\d+)\s*,\s*(\d+)\)$", re.IGNORECASE)
_TRUTHY_ENV = frozenset({"1", "true", "yes", "on"})
_APP_PASSWORD = "DbtParity123"


@dataclass(frozen=True)
class OracleConfig:
    dsn: str
    user: str
    password: str
    database: str
    dbt_executable: str


def oracle_dbt_env() -> dict[str, str]:
    return {
        **os.environ,
        "DO_NOT_TRACK": "1",
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DBT_VERSION_CHECK": "false",
        "DBT_DISABLE_VERSION_CHECK": "true",
        "ORA_PYTHON_DRIVER_TYPE": "thin",
    }


def _import_oracledb() -> Any:
    try:
        oracledb = importlib.import_module("oracledb")
    except ImportError as exc:
        pytest.fail(
            "Oracle parity requested, but Python package 'oracledb' is not installed in the "
            f"test environment ({exc}). Install 'oracledb' or run in an Oracle test venv."
        )
    if not oracledb.is_thin_mode():
        pytest.fail("Expected python-oracledb thin mode (no Instant Client), got thick mode.")
    return oracledb


@functools.lru_cache(maxsize=4)
def _verify_oracle_environment(
    dsn: str,
    user: str,
    password: str,
    dbt_exe: str,
) -> None:
    proc = subprocess.run(
        [dbt_exe, "--version"],
        env=oracle_dbt_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    version_out = (proc.stdout or "") + "\n" + (proc.stderr or "")
    if proc.returncode != 0 or "oracle:" not in version_out.lower():
        pytest.fail(
            "Oracle parity requested, but dbt-oracle plugin is missing from "
            f"'{dbt_exe} --version' (rc={proc.returncode}):\n{version_out}"
        )

    oracledb = _import_oracledb()
    try:
        conn = oracledb.connect(user=user, password=password, dsn=dsn)
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM DUAL")
                row = cur.fetchone()
                if row != (1,):
                    pytest.fail(f"Unexpected Oracle healthcheck result: {row!r}")
        finally:
            conn.close()
    except Exception as exc:
        pytest.fail(f"Could not connect to Oracle Free at '{dsn}' as '{user}': {exc}")


def resolve_oracle_config(require_dbt_fn: Callable[[], str]) -> OracleConfig:
    require = os.environ.get("REQUIRE_ORACLE_PARITY", "").strip().lower() in _TRUTHY_ENV
    dsn = os.environ.get("ORACLE_DSN", "").strip()
    if not dsn:
        host = os.environ.get("ORACLE_HOST", "").strip()
        if host:
            port = os.environ.get("ORACLE_PORT", "1521").strip() or "1521"
            service = os.environ.get("ORACLE_SERVICE", "FREEPDB1").strip() or "FREEPDB1"
            dsn = f"{host}:{port}/{service}"

    if not require and not dsn:
        pytest.skip(
            "Oracle Free parity skipped (set ORACLE_DSN + ORACLE_PASSWORD, "
            "or REQUIRE_ORACLE_PARITY=1)"
        )

    if not dsn:
        pytest.fail(
            "REQUIRE_ORACLE_PARITY=1 is set, but ORACLE_DSN (or ORACLE_HOST) is not configured."
        )

    password = (
        os.environ.get("ORACLE_PASSWORD") or os.environ.get("ORACLE_PWD") or ""
    ).strip()
    if not password:
        pytest.fail(
            "Oracle parity requested, but ORACLE_PASSWORD (or ORACLE_PWD) is not configured."
        )

    user = (os.environ.get("ORACLE_USER") or "system").strip() or "system"
    default_db = dsn.rsplit("/", 1)[-1].split("?", 1)[0] if "/" in dsn else "FREEPDB1"
    database = (os.environ.get("ORACLE_DATABASE") or default_db).strip() or "FREEPDB1"
    dbt_exe = require_dbt_fn()

    _verify_oracle_environment(dsn, user, password, dbt_exe)
    return OracleConfig(
        dsn=dsn,
        user=user,
        password=password,
        database=database,
        dbt_executable=dbt_exe,
    )


def _ensure_user(cur: Any, username: str, *, grant_select_any: bool = False) -> None:
    ident = username.upper()
    cur.execute("SELECT COUNT(*) FROM all_users WHERE username = :u", u=ident)
    if cur.fetchone()[0] == 0:
        cur.execute(f'CREATE USER "{ident}" IDENTIFIED BY "{_APP_PASSWORD}"')
    privs = (
        "CREATE SESSION, CREATE TABLE, CREATE VIEW, CREATE SEQUENCE, "
        "CREATE PROCEDURE, UNLIMITED TABLESPACE"
    )
    if grant_select_any:
        privs += ", SELECT ANY TABLE"
    cur.execute(f'GRANT {privs} TO "{ident}"')


def _drop_user_cascade(cur: Any, username: str) -> None:
    ident = username.upper()
    for attempt in range(3):
        try:
            cur.execute(f'DROP USER "{ident}" CASCADE')
            return
        except Exception as exc:
            if "ORA-01918" in str(exc):
                return
            if "ORA-01940" in str(exc) and attempt < 2:
                time.sleep(0.5)
                continue
            raise


def recreate_oracle_table(conn: Any, schema: str, table: str, columns_ddl: str) -> None:
    s = schema.upper()
    t = table.upper()
    with conn.cursor() as cur:
        try:
            cur.execute(f'DROP TABLE "{s}"."{t}" PURGE')
        except Exception as exc:
            if "ORA-00942" not in str(exc):
                raise
        cur.execute(f'CREATE TABLE "{s}"."{t}" ({columns_ddl})')


@contextmanager
def oracle_parity_session(
    cfg: OracleConfig,
    source_schemas: Sequence[str],
) -> Iterator[tuple[Any, str, str]]:
    oracledb = _import_oracledb()
    conn = oracledb.connect(user=cfg.user, password=cfg.password, dsn=cfg.dsn)
    conn.autocommit = True
    target_schema = f"DBT_T_{uuid.uuid4().hex[:8].upper()}"
    try:
        with conn.cursor() as cur:
            for schema in source_schemas:
                _ensure_user(cur, schema, grant_select_any=False)
            _ensure_user(cur, target_schema, grant_select_any=True)
        yield conn, target_schema, _APP_PASSWORD
    finally:
        try:
            with conn.cursor() as cur:
                _drop_user_cascade(cur, target_schema)
        finally:
            conn.close()


def query_oracle_sysdate(conn: Any) -> datetime:
    with conn.cursor() as cur:
        cur.execute("SELECT SYSDATE FROM DUAL")
        val = cur.fetchone()[0]
    assert isinstance(val, datetime), f"Expected datetime from SYSDATE, got {val!r}"
    return val


def run_dbt_build_oracle(
    dbt_dir: Path,
    cfg: OracleConfig,
    target_schema: str,
    target_password: str,
    profiles_dir: Path,
    *,
    error_cls: type[AssertionError],
    select: str | None = None,
    exclude: str | None = None,
) -> None:
    profiles_dir.mkdir(parents=True, exist_ok=True)
    proj = yaml.safe_load((dbt_dir / "dbt_project.yml").read_text(encoding="utf-8"))
    profile_name = proj["profile"]
    (profiles_dir / "profiles.yml").write_text(
        yaml.safe_dump(
            {
                profile_name: {
                    "target": "dev",
                    "outputs": {
                        "dev": {
                            "type": "oracle",
                            "user": target_schema,
                            "password": target_password,
                            "database": cfg.database,
                            "schema": target_schema,
                            "connection_string": cfg.dsn,
                            "threads": 1,
                        }
                    },
                }
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    env = oracle_dbt_env()
    deps = subprocess.run(
        [
            cfg.dbt_executable,
            "deps",
            "--project-dir",
            str(dbt_dir),
            "--profiles-dir",
            str(profiles_dir),
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert deps.returncode == 0, f"dbt deps failed:\n{deps.stdout}\n{deps.stderr}"

    build_cmd = [
        cfg.dbt_executable,
        "build",
        "--project-dir",
        str(dbt_dir),
        "--profiles-dir",
        str(profiles_dir),
    ]
    if select:
        build_cmd.extend(["--select", select])
    if exclude:
        build_cmd.extend(["--exclude", exclude])
    build = subprocess.run(
        build_cmd,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if build.returncode != 0:
        raise error_cls(
            f"dbt build (oracle) failed (rc={build.returncode}):\n{build.stdout}\n{build.stderr}"
        )


def _decimal_output_type_handler(cursor: Any, metadata: Any) -> Any:
    oracledb = _import_oracledb()
    if metadata.type_code == oracledb.DB_TYPE_NUMBER:
        return cursor.var(
            oracledb.DB_TYPE_VARCHAR,
            arraysize=cursor.arraysize,
            outconverter=Decimal,
        )
    return None


def describe_and_fetch_oracle(
    conn: Any,
    schema: str,
    table_name: str,
    sort_by: Sequence[str],
) -> tuple[list[tuple[str, str, int | None, int | None]], list[tuple[Any, ...]]]:
    s = schema.upper()
    t = table_name.upper()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT column_name, data_type, data_precision, data_scale
            FROM all_tab_columns
            WHERE owner = :owner AND table_name = :tbl
            ORDER BY column_id
            """,
            owner=s,
            tbl=t,
        )
        meta = [
            (
                str(r[0]),
                str(r[1]),
                int(r[2]) if r[2] is not None else None,
                int(r[3]) if r[3] is not None else None,
            )
            for r in cur.fetchall()
        ]

    order_clause = ", ".join(f'"{c.upper()}"' for c in sort_by)
    with conn.cursor() as cur:
        cur.outputtypehandler = _decimal_output_type_handler
        cur.execute(f'SELECT * FROM "{s}"."{t}" ORDER BY {order_clause}')
        rows = [tuple(r) for r in cur.fetchall()]
    return meta, rows


def assert_oracle_type_matches(
    table_name: str,
    col_name: str,
    expected_duckdb_type: str,
    ora_type: str,
    ora_prec: int | None,
    ora_scale: int | None,
) -> None:
    exp_t = expected_duckdb_type.strip().upper()
    got_t = ora_type.strip().upper()
    if exp_t == "VARCHAR":
        assert got_t in {"VARCHAR2", "CHAR", "NVARCHAR2", "NCHAR"}, (
            f"{table_name}.{col_name}: expected Oracle string type for {exp_t}, got {got_t}"
        )
        return
    if exp_t in {"INTEGER", "BIGINT"}:
        assert got_t == "NUMBER" and ora_scale in (0, None), (
            f"{table_name}.{col_name}: expected Oracle integer NUMBER(*,0) for {exp_t}, "
            f"got {got_t}({ora_prec},{ora_scale})"
        )
        return
    if exp_t == "TIMESTAMP":
        assert got_t == "DATE" or got_t.startswith("TIMESTAMP"), (
            f"{table_name}.{col_name}: expected Oracle DATE/TIMESTAMP for {exp_t}, got {got_t}"
        )
        return
    m = _DECIMAL_RE.match(exp_t)
    if m:
        exp_p, exp_s = int(m.group(1)), int(m.group(2))
        assert got_t == "NUMBER" and ora_prec == exp_p and ora_scale == exp_s, (
            f"{table_name}.{col_name}: expected NUMBER({exp_p},{exp_s}) for {exp_t}, "
            f"got {got_t}({ora_prec},{ora_scale})"
        )
        return
    raise AssertionError(f"Unhandled expected_duckdb_type {expected_duckdb_type!r} for {col_name}")


def format_oracle_cell(value: object, expected_duckdb_type: str) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, Decimal):
        exp_t = expected_duckdb_type.strip().upper()
        m = _DECIMAL_RE.match(exp_t)
        if m:
            scale = int(m.group(2))
            if scale == 0:
                assert value == int(value), f"Non-integer value {value!r} for {exp_t}"
                return str(int(value))
            return str(value.quantize(Decimal(10) ** -scale))
        if exp_t in {"INTEGER", "BIGINT"}:
            assert value == int(value), f"Non-integer value {value!r} for {exp_t}"
            return str(int(value))
        return str(value)
    return str(value)
