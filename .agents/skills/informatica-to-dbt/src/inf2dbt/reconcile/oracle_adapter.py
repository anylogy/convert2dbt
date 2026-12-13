"""Oracle Exadata 19c in-database pushdown adapter for billion-row reconciliation."""

from __future__ import annotations

import importlib.util
import os
from dataclasses import dataclass, field
from typing import Any

from inf2dbt.convert.egress_guard import sanitize_diagnostic_text
from inf2dbt.convert.expr_translator import normalize_dialect

MAX_ORACLE_PARALLEL_DEGREE = 128
DEFAULT_ORACLE_ARRAYSIZE = 10000


class OracleDriverUnavailableError(RuntimeError):
    """Raised when python-oracledb is not installed in the environment."""


class OracleReconcileError(RuntimeError):
    """Sanitized Oracle connection or query execution failure (never leaks credentials/PII)."""


def is_oracledb_available() -> bool:
    """Return True when the optional python-oracledb driver can be imported."""
    return importlib.util.find_spec("oracledb") is not None


def oracle_parallel_hint(parallel_degree: int | None, dialect: str = "oracle") -> str:
    """Return a validated Oracle Exadata PARALLEL hint prefix or empty string.

    Only applies to the Oracle dialect with degree >= 2 (degree 1 means serial).
    Bounds degree to [1, 128] so untrusted config values cannot inject arbitrary hint text.
    """
    if parallel_degree is None:
        return ""
    if isinstance(parallel_degree, bool) or not isinstance(parallel_degree, int):
        raise ValueError(f"parallel_degree must be an integer, got {parallel_degree!r}.")
    if parallel_degree < 1 or parallel_degree > MAX_ORACLE_PARALLEL_DEGREE:
        raise ValueError(
            f"parallel_degree must be between 1 and {MAX_ORACLE_PARALLEL_DEGREE}, "
            f"got {parallel_degree}."
        )
    if normalize_dialect(dialect) != "oracle" or parallel_degree < 2:
        return ""
    return f"/*+ PARALLEL({parallel_degree}) */ "


@dataclass(frozen=True)
class OracleConnectionConfig:
    """Resolved Oracle Exadata 19c connection parameters (password omitted from repr)."""

    dsn: str
    user: str | None = None
    password: str | None = field(default=None, repr=False)
    wallet_dir: str | None = None
    client_lib_dir: str | None = None
    arraysize: int = DEFAULT_ORACLE_ARRAYSIZE
    parallel_degree: int | None = None
    pin_utc: bool = True

    def safe_dsn(self) -> str:
        """Return a credential-scrubbed DSN safe for logs and diagnostics."""
        return sanitize_diagnostic_text(self.dsn)


def resolve_oracle_connection_config(
    *,
    dsn: str | None = None,
    side: str | None = None,
    user: str | None = None,
    password_env: str | None = None,
    wallet_dir: str | None = None,
    parallel_degree: int | None = None,
    arraysize: int = DEFAULT_ORACLE_ARRAYSIZE,
) -> OracleConnectionConfig | None:
    """Resolve Oracle Exadata connection config from explicit values and environment variables.

    Credentials are read from environment variables or Oracle Wallet (never CLI argv).
    Returns None when no DSN is configured so callers fail closed as NOT_RUN.
    """
    side_upper = (side or "").strip().upper()
    dsn_candidates: list[str | None] = [dsn]
    if side_upper in ("SOURCE", "TARGET"):
        dsn_candidates.extend(
            [
                os.environ.get(f"INF2DBT_ORACLE_{side_upper}_DSN"),
                os.environ.get(f"ORACLE_{side_upper}_DSN"),
            ]
        )
    dsn_candidates.extend(
        [
            os.environ.get("INF2DBT_ORACLE_DSN"),
            os.environ.get("ORACLE_DSN"),
        ]
    )
    resolved_dsn = next((v.strip() for v in dsn_candidates if v and v.strip()), None)
    if not resolved_dsn:
        return None

    user_candidates: list[str | None] = [user]
    if side_upper in ("SOURCE", "TARGET"):
        user_candidates.extend(
            [
                os.environ.get(f"INF2DBT_ORACLE_{side_upper}_USER"),
                os.environ.get(f"ORACLE_{side_upper}_USER"),
            ]
        )
    user_candidates.extend(
        [
            os.environ.get("INF2DBT_ORACLE_USER"),
            os.environ.get("ORACLE_USER"),
        ]
    )
    resolved_user = next((v.strip() for v in user_candidates if v and v.strip()), None)

    pw_env_names: list[str] = []
    if password_env and password_env.strip():
        pw_env_names.append(password_env.strip())
    if side_upper in ("SOURCE", "TARGET"):
        pw_env_names.extend(
            [f"INF2DBT_ORACLE_{side_upper}_PASSWORD", f"ORACLE_{side_upper}_PASSWORD"]
        )
    pw_env_names.extend(["INF2DBT_ORACLE_PASSWORD", "ORACLE_PASSWORD"])
    resolved_password = next(
        (os.environ[k] for k in pw_env_names if k in os.environ and os.environ[k]),
        None,
    )

    wallet_candidates = [
        wallet_dir,
        os.environ.get("INF2DBT_ORACLE_WALLET_DIR"),
        os.environ.get("TNS_ADMIN"),
    ]
    resolved_wallet = next((v.strip() for v in wallet_candidates if v and v.strip()), None)

    lib_candidates = [
        os.environ.get("INF2DBT_ORACLE_CLIENT_LIB_DIR"),
        os.environ.get("ORACLE_CLIENT_LIB_DIR"),
    ]
    resolved_lib = next((v.strip() for v in lib_candidates if v and v.strip()), None)

    return OracleConnectionConfig(
        dsn=resolved_dsn,
        user=resolved_user,
        password=resolved_password,
        wallet_dir=resolved_wallet,
        client_lib_dir=resolved_lib,
        arraysize=max(1, int(arraysize)),
        parallel_degree=parallel_degree,
    )


@dataclass
class OracleExecutor:
    """SqlExecutor over an Oracle 19c DB-API 2.0 connection with credential/PII scrubbing."""

    connection: Any
    dialect: str = "oracle"
    arraysize: int = DEFAULT_ORACLE_ARRAYSIZE
    owns_connection: bool = False

    def __post_init__(self) -> None:
        self.dialect = "oracle"

    def init_session(
        self,
        *,
        parallel_degree: int | None = None,
        pin_utc: bool = True,
    ) -> None:
        """Apply best-effort Exadata session settings (UTC timezone and parallel query)."""
        stmts: list[str] = []
        if pin_utc:
            stmts.append("ALTER SESSION SET TIME_ZONE = 'UTC'")
        if parallel_degree is not None and parallel_degree >= 2:
            stmts.append("ALTER SESSION ENABLE PARALLEL QUERY")
        for stmt in stmts:
            cur = self.connection.cursor()
            try:
                cur.execute(stmt)
            except Exception:
                pass
            finally:
                cur.close()

    def fetch(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        """Execute Oracle SQL and return (column names, rows); scrub any driver error."""
        cur = self.connection.cursor()
        try:
            if hasattr(cur, "arraysize"):
                cur.arraysize = self.arraysize
            cur.execute(sql)
            headers = [str(d[0]) for d in cur.description or []]
            return headers, [tuple(r) for r in cur.fetchall()]
        except Exception as exc:
            safe_err = sanitize_diagnostic_text(str(exc))[:400]
            raise OracleReconcileError(f"Oracle query failed: {safe_err}") from None
        finally:
            cur.close()

    def close(self) -> None:
        if self.owns_connection and hasattr(self.connection, "close"):
            self.connection.close()

    def __enter__(self) -> OracleExecutor:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


def connect_oracle(cfg: OracleConnectionConfig) -> OracleExecutor:
    """Open a python-oracledb connection and wrap it in an OracleExecutor."""
    if not is_oracledb_available():
        raise OracleDriverUnavailableError(
            "python-oracledb is not installed; install 'oracledb' in the Oracle runtime "
            "environment to use --engine oracle."
        )

    import oracledb  # type: ignore[import-not-found]

    if cfg.client_lib_dir:
        try:
            oracledb.init_oracle_client(lib_dir=cfg.client_lib_dir)
        except Exception as exc:
            msg = str(exc)
            if "already" not in msg.lower():
                raise OracleReconcileError(
                    f"Oracle client init failed: {sanitize_diagnostic_text(msg)[:400]}"
                ) from None

    kwargs: dict[str, Any] = {"dsn": cfg.dsn}
    if cfg.user:
        kwargs["user"] = cfg.user
    if cfg.password:
        kwargs["password"] = cfg.password
    if cfg.wallet_dir:
        kwargs["config_dir"] = cfg.wallet_dir
        kwargs["wallet_location"] = cfg.wallet_dir
        if not cfg.user and not cfg.password:
            kwargs["externalauth"] = True

    try:
        conn = oracledb.connect(**kwargs)
    except Exception as exc:
        safe_err = sanitize_diagnostic_text(str(exc))[:400]
        raise OracleReconcileError(
            f"Oracle connection to '{cfg.safe_dsn()}' failed: {safe_err}"
        ) from None

    ex = OracleExecutor(conn, arraysize=cfg.arraysize, owns_connection=True)
    ex.init_session(parallel_degree=cfg.parallel_degree, pin_utc=cfg.pin_utc)
    return ex


def build_oracle_partition_metadata_query(
    table_name: str,
    *,
    owner_schema: str | None = None,
) -> str:
    """Build an Oracle 19c catalog query returning partition key columns and partition counts."""
    from inf2dbt.reconcile.query_builder import (
        _split_table_name,
        safe_table_ref,
        sql_string_literal,
    )

    safe_table_ref(table_name, "oracle")
    schema, tbl, schema_quoted, tbl_quoted = _split_table_name(table_name)
    eff_schema = owner_schema or schema
    owner_lit = "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')"
    if eff_schema:
        owner_lit = sql_string_literal(
            eff_schema if (schema_quoted and not owner_schema) else eff_schema.upper(),
            "oracle",
        )
    tbl_lit = sql_string_literal(tbl if tbl_quoted else tbl.upper(), "oracle")
    return (
        "SELECT k.column_name, k.column_position, p.partition_count\n"
        "FROM all_part_key_columns k\n"
        "LEFT JOIN (\n"
        "    SELECT table_owner, table_name, COUNT(*) AS partition_count\n"
        "    FROM all_tab_partitions\n"
        "    GROUP BY table_owner, table_name\n"
        ") p ON p.table_owner = k.owner AND p.table_name = k.name\n"
        f"WHERE k.object_type = 'TABLE' AND k.owner = {owner_lit} AND k.name = {tbl_lit}\n"
        "ORDER BY k.column_position"
    )
