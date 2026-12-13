"""SQL query builders for hardened 4-tier reconciliation (count/agg, row hash, keyed diff).

Every user-supplied fragment is validated and re-rendered by sqlglot:
- table names must be 1-3 part identifiers (no subquery, alias, or function) and are quoted;
- where_filter / source_filter / target_filter must be one boolean expression (no statement,
  subquery, DDL/DML, ';', or unknown function) and are re-generated from their parse tree;
- partition_key must be a plain column name (never wrapped in a function, preserving Oracle
  Exadata partition pruning and Storage Index pruning).
"""

from __future__ import annotations

import calendar
import hashlib
import json
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Literal

import sqlglot
from pydantic import BaseModel, ConfigDict
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError

from odi2dbt.convert.egress_guard import redact_credentials_in_text
from odi2dbt.reconcile.canonicalizer import (
    ColumnSpec,
    HashAlgorithm,
    canonical_column_expr,
    canonical_row_hash_expr,
    check_dialect,
    quote_ident,
)
from odi2dbt.reconcile.oracle_adapter import oracle_parallel_hint

PartitionGranularity = Literal["none", "hour", "day", "week", "month"]
PartitionKeyKind = Literal["auto", "date", "timestamp", "int", "string"]
MAX_PARTITION_SLICES = 1000

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?$")
_INT_LIT_RE = re.compile(r"^-?\d+$")


class UnsafeReconcileConfigError(ValueError):
    """A reconcile table name, partition window, or filter is not a safe SQL fragment."""


DEFAULT_MAX_PCT_TOL = 1.0
PCT_TOL_CEILING = 10.0


@dataclass(frozen=True)
class ThresholdRule:
    abs_tol: float | None = None
    pct_tol: float | None = None


@dataclass(frozen=True)
class ReconcileConfigDigest:
    """Canonical form of a reconcile_config.yml and its SHA-256, recorded with each run.

    canonical_json is the parsed YAML mapping as JSON with sorted keys and no whitespace, so
    comments, key order, and formatting do not change the hash, but every value does.
    """

    canonical_json: str
    sha256: str


_SECRET_KEY_RE = re.compile(r"(?:password|passwd|pwd|secret|token|api_?key)$", re.IGNORECASE)
_CONNECTION_KEY_RE = re.compile(r"(?:uri|url|dsn|connection)$", re.IGNORECASE)


def _redact_config_secrets(value: Any, key: str = "") -> Any:
    if isinstance(value, dict):
        return {k: _redact_config_secrets(v, str(k)) for k, v in value.items()}
    if isinstance(value, list):
        return [_redact_config_secrets(v, key) for v in value]
    if isinstance(value, str):
        if _SECRET_KEY_RE.search(key):
            return "<redacted>"
        if _CONNECTION_KEY_RE.search(key):
            return redact_credentials_in_text(value)
    return value


def reconcile_config_digest_of(data: Any) -> ReconcileConfigDigest:
    """Digest of an already parsed reconcile config mapping.

    Passwords and credentials in connection strings (DSN, URI) are redacted first, so the
    stored content holds no secret and a password rotation does not change the hash.
    """
    canonical = json.dumps(
        _redact_config_secrets(data),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    )
    return ReconcileConfigDigest(
        canonical_json=canonical,
        sha256=hashlib.sha256(canonical.encode("utf-8")).hexdigest(),
    )


class PartitionWindow(BaseModel):
    """Half-open [start, end) partition pruning range for billion-row table reconciliation."""

    model_config = ConfigDict(extra="forbid")

    start: str
    end: str
    granularity: PartitionGranularity = "none"
    kind: PartitionKeyKind = "auto"

    @property
    def label(self) -> str:
        return f"{self.start}..{self.end}"


_FORBIDDEN_FILTER_NODES: tuple[type[exp.Expression], ...] = (
    exp.Query,
    exp.Subquery,
    exp.Command,
    exp.Create,
    exp.Drop,
    exp.Insert,
    exp.Update,
    exp.Delete,
    exp.Merge,
    exp.Alter,
    exp.Into,
    exp.Anonymous,
    exp.Placeholder,
    exp.Parameter,
)
_FORBIDDEN_FUNC_RE = re.compile(
    r"^(?:READ_|SCAN_|PARQUET_|ICEBERG_|DELTA_|SNIFF_|GLOB|QUERY|GETENV|GETVARIABLE|CURRENT_SETTING|"
    r"SET_?|PRAGMA|LOAD|INSTALL|ATTACH|COPY|EXPORT|SYSTEM|UTL_|DBMS_|XP_)",
    re.IGNORECASE,
)


def _has_comment(tokens: list[object]) -> bool:
    return any(getattr(t, "comments", None) for t in tokens)


def _unquote_ident(ident: str) -> str:
    s = ident.strip()
    if len(s) >= 2 and (
        (s[0] == '"' and s[-1] == '"')
        or (s[0] == "[" and s[-1] == "]")
        or (s[0] == "`" and s[-1] == "`")
    ):
        return s[1:-1]
    return s


def sql_string_literal(value: str, dialect: str = "duckdb") -> str:
    """Quote text as a SQL string literal in the dialect (Spark/Hive also escape backslash)."""
    text = value.replace("'", "''")
    if check_dialect(dialect) in ("spark", "hive"):
        text = text.replace("\\", "\\\\")
    return f"'{text}'"


def _split_table_name(table_name: str) -> tuple[str | None, str, bool, bool]:
    parts = [p.strip() for p in table_name.split(".")]
    tbl_raw = parts[-1]
    sch_raw = parts[-2] if len(parts) >= 2 else None

    def _quoted(p: str) -> bool:
        return _unquote_ident(p) != p

    return (
        _unquote_ident(sch_raw) if sch_raw else None,
        _unquote_ident(tbl_raw),
        bool(sch_raw) and _quoted(sch_raw or ""),
        _quoted(tbl_raw),
    )


def safe_table_ref(name: str, dialect: str = "duckdb") -> str:
    """Return the quoted form of a 1-3 part table identifier, or raise UnsafeReconcileConfigError."""
    d = check_dialect(dialect)
    raw = (name or "").strip()
    if not raw:
        raise UnsafeReconcileConfigError("table name is empty")
    try:
        tokens = sqlglot.tokenize(raw, read=d)
        parsed = sqlglot.parse_one(raw, into=exp.Table, read=d)
    except (ParseError, TokenError, ValueError) as exc:
        raise UnsafeReconcileConfigError(
            f"table name '{raw}' is not a plain identifier: {exc}"
        ) from exc
    if any(t.token_type.name in ("SEMICOLON", "L_PAREN", "R_PAREN") for t in tokens):
        raise UnsafeReconcileConfigError(f"table name '{raw}' contains ';' or parentheses")
    if _has_comment(tokens):
        raise UnsafeReconcileConfigError(f"table name '{raw}' contains a SQL comment")
    if not isinstance(parsed, exp.Table):
        raise UnsafeReconcileConfigError(f"table name '{raw}' is not a table identifier")
    allowed = {"this", "db", "catalog"}
    extra = [k for k, v in parsed.args.items() if v and k not in allowed]
    parts = [
        parsed.args.get(k) for k in ("catalog", "db", "this") if parsed.args.get(k) is not None
    ]
    if extra or not parts or not all(isinstance(p, exp.Identifier) for p in parts):
        raise UnsafeReconcileConfigError(
            f"table name '{raw}' must be a plain [catalog.][schema.]table identifier"
        )
    names = []
    for p in parts:
        text = p.name
        if d == "oracle" and not p.quoted:
            text = text.upper()
        names.append(quote_ident(text, d))
    return ".".join(names)


def safe_column_ref(name: str, dialect: str = "duckdb", *, preserve_case: bool = False) -> str:
    """Validate and quote a plain single-part column identifier (never an expression)."""
    d = check_dialect(dialect)
    raw = (name or "").strip()
    if not raw:
        raise UnsafeReconcileConfigError("partition_key is empty")
    try:
        tokens = sqlglot.tokenize(raw, read=d)
        parsed = sqlglot.parse_one(raw, read=d)
    except (ParseError, TokenError, ValueError) as exc:
        raise UnsafeReconcileConfigError(
            f"partition_key '{raw}' is not a plain column identifier: {exc}"
        ) from exc
    if any(t.token_type.name in ("SEMICOLON", "L_PAREN", "R_PAREN", "DOT") for t in tokens):
        raise UnsafeReconcileConfigError(
            f"partition_key '{raw}' must be a plain column name (no functions, dots, or ';')"
        )
    if _has_comment(tokens):
        raise UnsafeReconcileConfigError(f"partition_key '{raw}' contains a SQL comment")
    if isinstance(parsed, exp.Column) and parsed.table == "" and isinstance(
        parsed.this, exp.Identifier
    ):
        ident = parsed.this
    elif isinstance(parsed, exp.Identifier):
        ident = parsed
    else:
        raise UnsafeReconcileConfigError(
            f"partition_key '{raw}' must be a plain column identifier (expressions disable "
            "Oracle partition pruning and Exadata Storage Indexes)"
        )
    text = ident.name
    if d == "oracle" and not ident.quoted and not preserve_case:
        text = text.upper()
    return quote_ident(text, d)


def safe_where_filter(where_filter: str | None, dialect: str = "duckdb") -> str | None:
    """Parse where_filter as one boolean expression and re-render it; None when empty."""
    if where_filter is None or not where_filter.strip():
        return None
    d = check_dialect(dialect)
    raw = where_filter.strip()
    try:
        tokens = sqlglot.tokenize(raw, read=d)
    except (TokenError, ValueError) as exc:
        raise UnsafeReconcileConfigError(f"where_filter does not tokenize: {exc}") from exc
    if any(t.token_type.name == "SEMICOLON" for t in tokens):
        raise UnsafeReconcileConfigError("where_filter must not contain ';' (one expression only)")
    if _has_comment(tokens):
        raise UnsafeReconcileConfigError("where_filter must not contain a SQL comment")
    try:
        tree = sqlglot.parse_one(raw, read=d, into=exp.Condition)
    except (ParseError, TokenError, ValueError) as exc:
        raise UnsafeReconcileConfigError(
            f"where_filter is not one SQL expression: {exc}"
        ) from exc
    for node in tree.walk():
        if isinstance(node, _FORBIDDEN_FILTER_NODES):
            raise UnsafeReconcileConfigError(
                f"where_filter contains a forbidden construct ({type(node).__name__}): "
                "only column predicates and built-in functions are allowed"
            )
        if isinstance(node, exp.Func) and _FORBIDDEN_FUNC_RE.match(node.sql_name()):
            raise UnsafeReconcileConfigError(
                f"where_filter calls a forbidden function ({node.sql_name()}): file, setting, and "
                "environment access is not allowed"
            )
    if isinstance(tree, (exp.Column, exp.Literal, exp.Identifier)):
        raise UnsafeReconcileConfigError("where_filter must be a boolean predicate")
    return tree.sql(dialect=d)


def _infer_bound_kind(value: str) -> Literal["date", "timestamp", "int", "string"]:
    s = value.strip()
    if _ISO_DATE_RE.match(s):
        return "date"
    if _ISO_TS_RE.match(s):
        return "timestamp"
    if _INT_LIT_RE.match(s):
        return "int"
    return "string"


def _parse_iso_date(value: str) -> date:
    try:
        return date.fromisoformat(value.strip())
    except ValueError as exc:
        raise UnsafeReconcileConfigError(
            f"partition_window date '{value}' is not a valid ISO-8601 date: {exc}"
        ) from exc


def _parse_iso_timestamp(value: str) -> datetime:
    normalized = value.strip().replace(" ", "T")
    try:
        return datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise UnsafeReconcileConfigError(
            f"partition_window timestamp '{value}' is not a valid ISO-8601 timestamp: {exc}"
        ) from exc


def _resolve_window_kind(
    start: str, end: str, declared: PartitionKeyKind
) -> Literal["date", "timestamp", "int", "string"]:
    if declared != "auto":
        return declared
    sk = _infer_bound_kind(start)
    ek = _infer_bound_kind(end)
    if sk != ek:
        if {sk, ek} == {"date", "timestamp"}:
            return "timestamp"
        raise UnsafeReconcileConfigError(
            f"partition_window bounds '{start}' ({sk}) and '{end}' ({ek}) have mismatched types"
        )
    return sk


def _format_ts(dt: datetime) -> str:
    if dt.microsecond:
        return dt.strftime("%Y-%m-%d %H:%M:%S.%f")
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def _validate_partition_window(win: PartitionWindow) -> PartitionWindow:
    start = (win.start or "").strip()
    end = (win.end or "").strip()
    if not start or not end:
        raise UnsafeReconcileConfigError("partition_window requires non-empty start and end bounds")
    kind = _resolve_window_kind(start, end, win.kind)
    if kind == "date":
        sd = _parse_iso_date(start)
        ed = _parse_iso_date(end)
        if sd >= ed:
            raise UnsafeReconcileConfigError(
                f"partition_window start ({start}) must be strictly earlier than end ({end})"
            )
        norm_start, norm_end = sd.isoformat(), ed.isoformat()
    elif kind == "timestamp":
        st = _parse_iso_timestamp(f"{start} 00:00:00" if _ISO_DATE_RE.match(start) else start)
        et = _parse_iso_timestamp(f"{end} 00:00:00" if _ISO_DATE_RE.match(end) else end)
        if st >= et:
            raise UnsafeReconcileConfigError(
                f"partition_window start ({start}) must be strictly earlier than end ({end})"
            )
        norm_start, norm_end = _format_ts(st), _format_ts(et)
    elif kind == "int":
        try:
            si, ei = int(start), int(end)
        except ValueError as exc:
            raise UnsafeReconcileConfigError(
                f"partition_window int bounds must be integers: {exc}"
            ) from exc
        if si >= ei:
            raise UnsafeReconcileConfigError(
                f"partition_window start ({start}) must be strictly less than end ({end})"
            )
        norm_start, norm_end = str(si), str(ei)
    else:
        if any(ord(ch) < 32 for ch in start + end):
            raise UnsafeReconcileConfigError(
                "partition_window string bounds must not contain control characters"
            )
        if start >= end:
            raise UnsafeReconcileConfigError(
                f"partition_window start ({start}) must sort strictly before end ({end})"
            )
        norm_start, norm_end = start, end

    return PartitionWindow(
        start=norm_start,
        end=norm_end,
        granularity=win.granularity,
        kind=kind,
    )


def parse_partition_window(
    raw: PartitionWindow | dict[str, Any] | str | None,
    *,
    granularity: PartitionGranularity | None = None,
    kind: PartitionKeyKind | None = None,
) -> PartitionWindow | None:
    """Parse a PartitionWindow from YAML dict, model, 'START..END', or single ISO date."""
    if raw is None:
        return None
    if isinstance(raw, PartitionWindow):
        win = raw
    elif isinstance(raw, dict):
        try:
            win = PartitionWindow.model_validate(raw)
        except Exception as exc:
            raise UnsafeReconcileConfigError(f"Invalid partition_window config: {exc}") from exc
    elif isinstance(raw, str):
        text = raw.strip()
        if not text:
            return None
        if ".." in text:
            parts = text.split("..")
            if len(parts) != 2:
                raise UnsafeReconcileConfigError(
                    f"partition_window '{text}' must use 'START..END' format"
                )
            win = PartitionWindow(start=parts[0].strip(), end=parts[1].strip())
        elif _ISO_DATE_RE.match(text):
            d = _parse_iso_date(text)
            win = PartitionWindow(
                start=d.isoformat(),
                end=(d + timedelta(days=1)).isoformat(),
                kind="date",
            )
        else:
            raise UnsafeReconcileConfigError(
                f"partition_window '{text}' must be 'START..END' or an ISO date 'YYYY-MM-DD'"
            )
    else:
        raise UnsafeReconcileConfigError(
            f"Unsupported partition_window type: {type(raw).__name__}"
        )

    updates: dict[str, Any] = {}
    if granularity is not None:
        updates["granularity"] = granularity
    if kind is not None:
        updates["kind"] = kind
    if updates:
        win = win.model_copy(update=updates)
    return _validate_partition_window(win)


def _add_one_month(d: date) -> date:
    year = d.year + (1 if d.month == 12 else 0)
    month = 1 if d.month == 12 else d.month + 1
    day = min(d.day, calendar.monthrange(year, month)[1])
    return date(year, month, day)


def _add_one_month_dt(dt: datetime) -> datetime:
    nxt = _add_one_month(dt.date())
    return dt.replace(year=nxt.year, month=nxt.month, day=nxt.day)


def expand_partition_windows(window: PartitionWindow) -> list[PartitionWindow]:
    """Expand a PartitionWindow into contiguous half-open slices according to granularity."""
    valid = _validate_partition_window(window)
    if valid.granularity == "none":
        return [valid]

    if valid.kind not in ("date", "timestamp"):
        raise UnsafeReconcileConfigError(
            f"partition_window granularity '{valid.granularity}' requires date or timestamp "
            f"bounds (got kind='{valid.kind}')"
        )

    slices: list[PartitionWindow] = []
    if valid.kind == "date" and valid.granularity != "hour":
        cur = _parse_iso_date(valid.start)
        end = _parse_iso_date(valid.end)
        while cur < end:
            if len(slices) >= MAX_PARTITION_SLICES:
                raise UnsafeReconcileConfigError(
                    f"partition_window expands to more than {MAX_PARTITION_SLICES} slices; "
                    "narrow the window or choose a coarser granularity"
                )
            if valid.granularity == "day":
                nxt = cur + timedelta(days=1)
            elif valid.granularity == "week":
                nxt = cur + timedelta(days=7)
            else:
                nxt = _add_one_month(cur)
            slice_end = min(nxt, end)
            slices.append(
                PartitionWindow(
                    start=cur.isoformat(),
                    end=slice_end.isoformat(),
                    granularity="none",
                    kind="date",
                )
            )
            cur = slice_end
        return slices

    cur_dt = _parse_iso_timestamp(
        f"{valid.start} 00:00:00" if _ISO_DATE_RE.match(valid.start) else valid.start
    )
    end_dt = _parse_iso_timestamp(
        f"{valid.end} 00:00:00" if _ISO_DATE_RE.match(valid.end) else valid.end
    )
    while cur_dt < end_dt:
        if len(slices) >= MAX_PARTITION_SLICES:
            raise UnsafeReconcileConfigError(
                f"partition_window expands to more than {MAX_PARTITION_SLICES} slices; "
                "narrow the window or choose a coarser granularity"
            )
        if valid.granularity == "hour":
            nxt_dt = cur_dt + timedelta(hours=1)
        elif valid.granularity == "day":
            nxt_dt = cur_dt + timedelta(days=1)
        elif valid.granularity == "week":
            nxt_dt = cur_dt + timedelta(days=7)
        else:
            nxt_dt = _add_one_month_dt(cur_dt)
        slice_end_dt = min(nxt_dt, end_dt)
        slices.append(
            PartitionWindow(
                start=_format_ts(cur_dt),
                end=_format_ts(slice_end_dt),
                granularity="none",
                kind="timestamp",
            )
        )
        cur_dt = slice_end_dt
    return slices


def build_partition_predicate(
    partition_key: str,
    window: PartitionWindow | dict[str, Any] | str,
    *,
    dialect: str = "duckdb",
    preserve_case: bool = False,
) -> str:
    """Build a sargable half-open partition pruning predicate: key >= start AND key < end.

    Never wraps the partition key in a function, preserving Oracle PARTITION RANGE pruning
    and Exadata Storage Index min/max pruning.
    """
    d = check_dialect(dialect)
    valid = parse_partition_window(window)
    if valid is None:
        raise UnsafeReconcileConfigError("partition_window is empty")
    q_col = safe_column_ref(partition_key, d, preserve_case=preserve_case)
    if valid.kind == "date":
        if d == "tsql":
            lo = f"CAST('{valid.start}' AS DATE)"
            hi = f"CAST('{valid.end}' AS DATE)"
        else:
            lo = f"DATE '{valid.start}'"
            hi = f"DATE '{valid.end}'"
    elif valid.kind == "timestamp":
        if d == "tsql":
            lo = f"CAST('{valid.start}' AS DATETIME2)"
            hi = f"CAST('{valid.end}' AS DATETIME2)"
        else:
            lo = f"TIMESTAMP '{valid.start}'"
            hi = f"TIMESTAMP '{valid.end}'"
    elif valid.kind == "int":
        lo, hi = valid.start, valid.end
    else:
        lo = sql_string_literal(valid.start, d)
        hi = sql_string_literal(valid.end, d)
    return f"{q_col} >= {lo} AND {q_col} < {hi}"


def combine_filters(
    *filters: str | None,
    dialect: str = "duckdb",
    partition_predicate: str | None = None,
) -> str | None:
    """Validate and AND-combine zero or more SQL filter predicates plus a partition predicate."""
    parts: list[str] = []
    if partition_predicate and partition_predicate.strip():
        parts.append(partition_predicate.strip())
    for flt in filters:
        safe = safe_where_filter(flt, dialect)
        if safe:
            parts.append(safe)
    if not parts:
        return None
    if len(parts) == 1:
        return parts[0]
    return " AND ".join(f"({p})" for p in parts)


def _where(where_filter: str | None) -> str:
    return f" WHERE {where_filter}" if where_filter else ""


def _q(name: str, dialect: str) -> str:
    return quote_ident(name, dialect)


def _top_and_limit(dialect: str, limit: int) -> tuple[str, str]:
    d = check_dialect(dialect)
    n = max(0, int(limit))
    if d in ("teradata", "tsql"):
        return f"TOP {n} ", ""
    if d == "oracle":
        return "", f"\nFETCH FIRST {n} ROWS ONLY"
    return "", f"\nLIMIT {n}"


def build_schema_introspection_sql(table_name: str, dialect: str = "duckdb") -> str:
    """Build Tier 1 catalog introspection SQL returning (column_name, data_type, nullable)."""
    d = check_dialect(dialect)
    safe_tbl = safe_table_ref(table_name, d)
    if d == "duckdb":
        return f"DESCRIBE {safe_tbl}"
    if d in ("spark", "hive"):
        return f"DESCRIBE TABLE {safe_tbl}"
    schema, tbl, schema_quoted, tbl_quoted = _split_table_name(table_name)
    if d == "oracle":
        owner_lit = "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')"
        if schema:
            owner_lit = sql_string_literal(schema if schema_quoted else schema.upper(), d)
        tbl_lit = sql_string_literal(tbl if tbl_quoted else tbl.upper(), d)
        return (
            "SELECT column_name, data_type || CASE "
            "WHEN data_type = 'NUMBER' AND data_precision IS NOT NULL "
            "THEN '(' || data_precision || ',' || NVL(data_scale, 0) || ')' "
            "WHEN data_type = 'NUMBER' AND data_scale = 0 THEN '(38,0)' "
            "ELSE '' END AS data_type, nullable\n"
            "FROM all_tab_columns\n"
            f"WHERE owner = {owner_lit} AND table_name = {tbl_lit}\n"
            "ORDER BY column_id"
        )
    if d == "teradata":
        db_lit = sql_string_literal(schema, d) if schema else "DATABASE"
        return (
            "SELECT TRIM(ColumnName) AS column_name, TRIM(ColumnType) AS data_type, "
            "Nullable AS is_nullable\n"
            "FROM DBC.ColumnsV\n"
            f"WHERE DatabaseName = {db_lit} AND TableName = {sql_string_literal(tbl, d)}\n"
            "ORDER BY ColumnId"
        )
    where = f"table_name = {sql_string_literal(tbl, d)}"
    if schema:
        where = f"table_schema = {sql_string_literal(schema, d)} AND {where}"
    data_type = "data_type"
    if d == "postgres":
        data_type = (
            "CASE WHEN data_type IN ('numeric', 'decimal') AND numeric_precision IS NOT NULL "
            "THEN data_type || '(' || numeric_precision || ',' || numeric_scale || ')' "
            "ELSE data_type END AS data_type"
        )
    return (
        f"SELECT column_name, {data_type}, is_nullable\n"
        "FROM information_schema.columns\n"
        f"WHERE {where}\n"
        "ORDER BY ordinal_position"
    )


def build_count_and_agg_sql(
    table_ref: str,
    columns: list[ColumnSpec],
    *,
    where_filter: str | None = None,
    dialect: str = "duckdb",
    parallel_degree: int | None = None,
) -> tuple[str, list[tuple[str, str]]]:
    """Tier 2 query; returns (sql, [(metric label, positional alias)]).

    Aggregates use the native column type (exact for DECIMAL); float sums use fsum on DuckDB.
    Aliases are positional so no column name text reaches an alias position.
    """
    d = check_dialect(dialect)
    hint = oracle_parallel_hint(parallel_degree, d)
    exprs = [f"COUNT(*) AS {_q('__row_count', d)}"]
    labels: list[tuple[str, str]] = []
    for i, c in enumerate(sorted(columns, key=lambda x: x.logical_name.lower())):
        q = _q(c.physical_name, d)
        lname = c.logical_name.lower()
        alias = f"__nulls_{i}"
        exprs.append(f"SUM(CASE WHEN {q} IS NULL THEN 1 ELSE 0 END) AS {_q(alias, d)}")
        labels.append((f"nulls_{lname}", alias))
        if c.family in ("numeric", "float"):
            sum_fn = "FSUM" if (c.family == "float" and d == "duckdb") else "SUM"
            for metric, fn in (("sum", sum_fn), ("min", "MIN"), ("max", "MAX")):
                alias = f"__{metric}_{i}"
                exprs.append(f"{fn}({q}) AS {_q(alias, d)}")
                labels.append((f"{metric}_{lname}", alias))
    return f"SELECT {hint}{', '.join(exprs)} FROM {table_ref}{_where(where_filter)}", labels


def build_row_hash_diff_sql(
    source_table: str,
    target_table: str,
    source_cols: list[ColumnSpec],
    target_cols: list[ColumnSpec],
    *,
    dialect: str = "duckdb",
    where_filter: str | None = None,
    source_filter: str | None = None,
    target_filter: str | None = None,
    algorithm: HashAlgorithm = "md5",
    parallel_degree: int | None = None,
) -> str:
    """Tier 3 multiset row-hash diff pushed down completely in-database (zero bulk transfer).

    Uses derived-table GROUP BY (no positional GROUP BY 1) so Oracle 19c executes natively.
    Returns one summary row: (mismatched_rows, mismatched_hashes, source_rows, target_rows).
    """
    d = check_dialect(dialect)
    src_where = _where(source_filter if source_filter is not None else where_filter)
    tgt_where = _where(target_filter if target_filter is not None else where_filter)
    src_hash = canonical_row_hash_expr(source_cols, dialect=d, algorithm=algorithm)
    tgt_hash = canonical_row_hash_expr(target_cols, dialect=d, algorithm=algorithm)
    hint = oracle_parallel_hint(parallel_degree, d)
    rh = _q("row_hash", d)
    cnt = _q("cnt", d)
    return (
        "WITH src_h AS (\n"
        f"    SELECT {rh}, COUNT(*) AS {cnt}\n"
        "    FROM (\n"
        f"        SELECT {hint}{src_hash} AS {rh}\n"
        f"        FROM {source_table}{src_where}\n"
        "    ) h\n"
        f"    GROUP BY {rh}\n"
        "),\n"
        "tgt_h AS (\n"
        f"    SELECT {rh}, COUNT(*) AS {cnt}\n"
        "    FROM (\n"
        f"        SELECT {hint}{tgt_hash} AS {rh}\n"
        f"        FROM {target_table}{tgt_where}\n"
        "    ) h\n"
        f"    GROUP BY {rh}\n"
        ")\n"
        "SELECT\n"
        f"    COALESCE(SUM(ABS(COALESCE(s.{cnt}, 0) - COALESCE(t.{cnt}, 0))), 0) "
        f"AS {_q('mismatched_rows', d)},\n"
        f"    COALESCE(SUM(CASE WHEN COALESCE(s.{cnt}, 0) <> COALESCE(t.{cnt}, 0) "
        f"THEN 1 ELSE 0 END), 0) AS {_q('mismatched_hashes', d)},\n"
        f"    COALESCE(SUM(s.{cnt}), 0) AS {_q('source_rows', d)},\n"
        f"    COALESCE(SUM(t.{cnt}), 0) AS {_q('target_rows', d)}\n"
        "FROM src_h s\n"
        f"FULL OUTER JOIN tgt_h t ON s.{rh} = t.{rh}"
    )


def build_duplicate_key_sql(
    table_ref: str,
    key_cols: list[ColumnSpec],
    *,
    dialect: str = "duckdb",
    where_filter: str | None = None,
    parallel_degree: int | None = None,
) -> str:
    """Count key values that occur more than once (NULL keys group together)."""
    d = check_dialect(dialect)
    hint = oracle_parallel_hint(parallel_degree, d)
    key_aliases = [_q(f"__k_{i}", d) for i in range(len(key_cols))]
    key_selects = ", ".join(
        f"{canonical_column_expr(c, dialect=d)} AS {alias}"
        for c, alias in zip(key_cols, key_aliases, strict=True)
    )
    group_cols = ", ".join(key_aliases)
    return (
        f"SELECT COUNT(*) AS {_q('dup_keys', d)}, COALESCE(SUM(n), 0) AS {_q('dup_rows', d)} FROM ("
        f"SELECT COUNT(*) AS n FROM ("
        f"SELECT {hint}{key_selects} FROM {table_ref}{_where(where_filter)}"
        f") k GROUP BY {group_cols} HAVING COUNT(*) > 1) d"
    )


def _column_mismatch_predicate(
    s_col: ColumnSpec,
    t_col: ColumnSpec,
    threshold: ThresholdRule | None,
    *,
    dialect: str = "duckdb",
) -> str:
    numeric = {"numeric", "float"}
    if threshold is not None and s_col.family in numeric and t_col.family in numeric:
        s_ref = f"s.{_q(s_col.physical_name, dialect)}"
        t_ref = f"t.{_q(t_col.physical_name, dialect)}"
        # Avoid comparing SQL booleans with <> (invalid in Oracle 19c).
        null_mismatch = (
            f"(({s_ref} IS NULL AND {t_ref} IS NOT NULL) "
            f"OR ({s_ref} IS NOT NULL AND {t_ref} IS NULL))"
        )
        both_non_null = f"({s_ref} IS NOT NULL AND {t_ref} IS NOT NULL)"
        tol_checks: list[str] = []
        if threshold.abs_tol is not None:
            tol_checks.append(f"(ABS({s_ref} - {t_ref}) > {float(threshold.abs_tol)!r})")
        if threshold.pct_tol is not None:
            # Avoid boolean expressions inside CASE THEN/ELSE (invalid in Oracle 19c).
            tol_checks.append(
                f"(({s_ref} = 0 AND {t_ref} <> 0) OR "
                f"({s_ref} <> 0 AND (ABS({s_ref} - {t_ref}) / NULLIF(ABS({s_ref}), 0)) * 100.0 "
                f"> {float(threshold.pct_tol)!r}))"
            )
        if not tol_checks:
            tol_checks.append(f"({s_ref} <> {t_ref})")
        val_mismatch = " OR ".join(tol_checks)
        return f"({null_mismatch} OR ({both_non_null} AND ({val_mismatch})))"

    s_canon = canonical_column_expr(s_col, dialect=dialect, table_alias="s")
    t_canon = canonical_column_expr(t_col, dialect=dialect, table_alias="t")
    return f"({s_canon} <> {t_canon})"


def build_keyed_diff_sql(
    source_table: str,
    target_table: str,
    source_cols: list[ColumnSpec],
    target_cols: list[ColumnSpec],
    join_columns: list[str],
    *,
    thresholds: dict[str, ThresholdRule] | None = None,
    dialect: str = "duckdb",
    where_filter: str | None = None,
    source_filter: str | None = None,
    target_filter: str | None = None,
    sample_limit: int = 50,
    parallel_degree: int | None = None,
) -> tuple[str, str]:
    """Build (count_sql, samples_sql) for the NULL-safe keyed diff with deterministic order.

    Compatible with Oracle Exadata 19c (qualified wildcards, FETCH FIRST N ROWS ONLY,
    no SQL BOOLEAN expressions, optional /*+ PARALLEL(n) */ hint) and DuckDB.
    Callers must reject duplicate keys first (build_duplicate_key_sql).
    """
    if not join_columns:
        raise UnsafeReconcileConfigError("keyed diff needs at least one join column")
    d = check_dialect(dialect)
    src_by_l = {c.logical_name.lower(): c for c in source_cols}
    tgt_by_l = {c.logical_name.lower(): c for c in target_cols}
    src_where = _where(source_filter if source_filter is not None else where_filter)
    tgt_where = _where(target_filter if target_filter is not None else where_filter)
    vc = "VARCHAR2(4000)" if d == "oracle" else "VARCHAR"
    hint = oracle_parallel_hint(parallel_degree, d)

    join_preds: list[str] = []
    key_selects: list[str] = []
    order_exprs: list[str] = []
    join_set = {k.lower() for k in join_columns}
    for k in join_columns:
        kl = k.lower()
        sc = src_by_l[kl]
        tc = tgt_by_l[kl]
        s_key = canonical_column_expr(sc, dialect=d, table_alias="s")
        t_key = canonical_column_expr(tc, dialect=d, table_alias="t")
        join_preds.append(f"({s_key} = {t_key})")
        alias = _q(f"key_{kl}", d)
        key_selects.append(
            f"COALESCE(CAST(s.{_q(sc.physical_name, d)} AS {vc}), "
            f"CAST(t.{_q(tc.physical_name, d)} AS {vc})) AS {alias}"
        )
        nulls_last = "" if d in ("tsql", "teradata") else " NULLS LAST"
        order_exprs.append(f"{alias} ASC{nulls_last}")

    th_lower = {k.lower(): v for k, v in (thresholds or {}).items()}
    present_col = _q("__present", d)
    mismatch_preds: list[str] = [f"(s.{present_col} IS NULL OR t.{present_col} IS NULL)"]
    for kl in sorted(src_by_l.keys()):
        if kl in join_set:
            continue
        mismatch_preds.append(
            _column_mismatch_predicate(src_by_l[kl], tgt_by_l[kl], th_lower.get(kl), dialect=d)
        )

    diff_kind = _q("diff_kind", d)
    # Qualify wildcards (src_base.* / tgt_base.*): Oracle rejects `SELECT 1 AS x, * FROM tbl`.
    base_cte = (
        "WITH s AS (\n"
        f"    SELECT {hint}1 AS {present_col}, src_base.* FROM {source_table} src_base{src_where}\n"
        "),\n"
        "t AS (\n"
        f"    SELECT {hint}1 AS {present_col}, tgt_base.* FROM {target_table} tgt_base{tgt_where}\n"
        "),\n"
        "mismatches AS (\n"
        "    SELECT\n"
        f"        {', '.join(key_selects)},\n"
        "        CASE\n"
        f"            WHEN s.{present_col} IS NULL THEN 'TARGET_ONLY'\n"
        f"            WHEN t.{present_col} IS NULL THEN 'SOURCE_ONLY'\n"
        "            ELSE 'VALUE_DIFF'\n"
        f"        END AS {diff_kind}\n"
        "    FROM s\n"
        f"    FULL OUTER JOIN t ON {' AND '.join(join_preds)}\n"
        f"    WHERE {' OR '.join(mismatch_preds)}\n"
        ")"
    )

    count_sql = f"{base_cte}\nSELECT COUNT(*) AS {_q('total_mismatches', d)} FROM mismatches"
    top, limit = _top_and_limit(d, sample_limit)
    samples_sql = (
        f"{base_cte}\nSELECT {top}* FROM mismatches\n"
        f"ORDER BY {', '.join(order_exprs)}, {diff_kind} ASC{limit}"
    )
    return count_sql, samples_sql
