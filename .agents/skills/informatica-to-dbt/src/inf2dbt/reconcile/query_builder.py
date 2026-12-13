"""Four-tier reconciliation config models and SQL query builders."""

from __future__ import annotations

import calendar
import hashlib
import json
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import sqlglot
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError

from inf2dbt.convert.egress_guard import redact_credentials_in_text
from inf2dbt.convert.expr_translator import normalize_dialect
from inf2dbt.core.strict_yaml import load_yaml_strict
from inf2dbt.reconcile.canonicalizer import (
    ColumnSpec,
    HashAlgorithm,
    build_key_encoding_expression,
    build_row_hash_expression,
    quote_identifier,
    sort_canonical_columns,
    unquote_identifier,
)
from inf2dbt.reconcile.oracle_adapter import oracle_parallel_hint

ReconcileTier = Literal["all", "schema", "count", "row", "data"]
ReconcileEngine = Literal["audit-helper-ext", "reladiff", "duckdb", "oracle"]
PartitionGranularity = Literal["none", "hour", "day", "week", "month"]
PartitionKeyKind = Literal["auto", "date", "timestamp", "int", "string"]
MAX_PARTITION_SLICES = 1000
DEFAULT_MAX_PCT_TOL = 1.0
PCT_TOL_CEILING = 10.0
HASH_PAYLOAD_PLACEHOLDER = "{payload}"

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?$")
_INT_LIT_RE = re.compile(r"^-?\d+$")


class UnsafeReconcileConfigError(ValueError):
    """A reconcile table name or filter is not a safe, single SQL fragment."""


class ThresholdRule(BaseModel):
    """Numeric tolerance for one column. Negative and non-finite values are rejected."""

    model_config = ConfigDict(extra="forbid")

    abs_tol: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    pct_tol: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    reason: str | None = None

    @property
    def is_nonzero(self) -> bool:
        return bool(self.abs_tol) or bool(self.pct_tol)

    def describe(self) -> str:
        parts = []
        if self.abs_tol is not None:
            parts.append(f"abs_tol={self.abs_tol:.15g}")
        if self.pct_tol is not None:
            parts.append(f"pct_tol={self.pct_tol:.15g}%")
        text = ", ".join(parts) or "exact"
        return f"{text} (reason: {self.reason.strip()})" if self.reason else text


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


def _infer_bound_kind(value: str) -> Literal["date", "timestamp", "int", "string"]:
    s = value.strip()
    if _ISO_DATE_RE.match(s):
        return "date"
    if _ISO_TS_RE.match(s):
        return "timestamp"
    if _INT_LIT_RE.match(s):
        return "int"
    return "string"


def _parse_iso_timestamp(value: str) -> datetime:
    normalized = value.strip().replace(" ", "T")
    try:
        return datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise UnsafeReconcileConfigError(
            f"partition_window timestamp '{value}' is not a valid ISO-8601 timestamp: {exc}"
        ) from exc


def _parse_iso_date(value: str) -> date:
    try:
        return date.fromisoformat(value.strip())
    except ValueError as exc:
        raise UnsafeReconcileConfigError(
            f"partition_window date '{value}' is not a valid ISO-8601 date: {exc}"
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


def safe_column_ref(name: str, dialect: str = "duckdb", *, preserve_case: bool = False) -> str:
    """Validate and quote a plain single-part column identifier (never an expression)."""
    d = normalize_dialect(dialect)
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
    return quote_identifier(text, d)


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
    d = normalize_dialect(dialect)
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
    user_filter: str | None,
    partition_predicate: str | None,
    *,
    dialect: str = "duckdb",
) -> str | None:
    """Combine a validated user filter and partition pruning predicate with safe precedence."""
    safe_user = safe_where_filter(user_filter, dialect)
    part = (partition_predicate or "").strip() or None
    if part and safe_user:
        return f"({part}) AND ({safe_user})"
    return part or safe_user


def _resolve_physical_column(name: str, columns: list[ColumnSpec] | None) -> tuple[str, bool]:
    """Resolve column name against introspected ColumnSpecs (case-insensitive)."""
    if not columns:
        return name, False
    want = unquote_identifier(name).lower()
    for c in columns:
        if unquote_identifier(c.name).lower() == want:
            return c.name, True
    return name, False


def resolve_effective_filters(
    spec: TableReconcileSpec,
    *,
    source_dialect: str | None = None,
    target_dialect: str | None = None,
    source_columns: list[ColumnSpec] | None = None,
    target_columns: list[ColumnSpec] | None = None,
    partition_key_override: str | None = None,
    window_override: PartitionWindow | dict[str, Any] | str | None = None,
) -> tuple[str | None, str | None]:
    """Resolve (source_filter, target_filter) including sargable partition pruning predicates."""
    src_d = normalize_dialect(source_dialect or spec.source_dialect)
    tgt_d = normalize_dialect(target_dialect or spec.target_dialect)
    p_key = (partition_key_override or spec.partition_key or "").strip() or None
    raw_win = window_override if window_override is not None else spec.partition_window
    win = parse_partition_window(raw_win)
    if win is not None and not p_key:
        raise UnsafeReconcileConfigError(
            f"Model '{spec.model_name}': partition_window requires partition_key to be configured."
        )

    src_part: str | None = None
    tgt_part: str | None = None
    if p_key and win is not None:
        col_map_lower = {k.lower(): v for k, v in spec.column_mapping.items()}
        tgt_key_logical = col_map_lower.get(unquote_identifier(p_key).lower(), p_key)
        src_phys, src_found = _resolve_physical_column(p_key, source_columns)
        tgt_phys, tgt_found = _resolve_physical_column(tgt_key_logical, target_columns)
        src_part = build_partition_predicate(src_phys, win, dialect=src_d, preserve_case=src_found)
        tgt_part = build_partition_predicate(tgt_phys, win, dialect=tgt_d, preserve_case=tgt_found)

    return (
        combine_filters(spec.source_filter, src_part, dialect=src_d),
        combine_filters(spec.target_filter, tgt_part, dialect=tgt_d),
    )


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


def safe_table_ref(name: str, dialect: str = "duckdb") -> str:
    """Return quoted 1-3 part table identifier, or raise UnsafeReconcileConfigError."""
    d = normalize_dialect(dialect)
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
        names.append(quote_identifier(text, d))
    return ".".join(names)


def safe_where_filter(filter_sql: str | None, dialect: str = "duckdb") -> str | None:
    """Parse filter_sql as one boolean expression and re-render it; None when empty."""
    if filter_sql is None or not filter_sql.strip():
        return None
    d = normalize_dialect(dialect)
    raw = filter_sql.strip()
    try:
        tokens = sqlglot.tokenize(raw, read=d)
    except (TokenError, ValueError) as exc:
        raise UnsafeReconcileConfigError(f"where filter does not tokenize: {exc}") from exc
    if any(t.token_type.name == "SEMICOLON" for t in tokens):
        raise UnsafeReconcileConfigError("where filter must not contain ';' (one expression only)")
    if _has_comment(tokens):
        raise UnsafeReconcileConfigError("where filter must not contain a SQL comment")
    try:
        tree = sqlglot.parse_one(raw, read=d, into=exp.Condition)
    except (ParseError, TokenError, ValueError) as exc:
        raise UnsafeReconcileConfigError(
            f"where filter is not one SQL expression: {exc}"
        ) from exc
    for node in tree.walk():
        if isinstance(node, _FORBIDDEN_FILTER_NODES):
            raise UnsafeReconcileConfigError(
                f"where filter contains a forbidden construct ({type(node).__name__}): "
                "only column predicates and built-in functions are allowed"
            )
        if isinstance(node, exp.Func) and _FORBIDDEN_FUNC_RE.match(node.sql_name()):
            raise UnsafeReconcileConfigError(
                f"where filter calls a forbidden function ({node.sql_name()}): file, setting, and "
                "environment access is not allowed"
            )
    if isinstance(tree, (exp.Column, exp.Literal, exp.Identifier)):
        raise UnsafeReconcileConfigError("where filter must be a boolean predicate")
    return tree.sql(dialect=d)


_PAYLOAD_PROBE_COLUMN = "__recon_payload__"


def check_hash_expression_override(override: str, dialect: str = "duckdb") -> None:
    """Raise UnsafeReconcileConfigError unless override is one safe SQL expression of {payload}.

    The placeholder must appear exactly once as an expression operand (not inside a string
    literal or a comment). Subqueries, statements, and file, setting, or environment functions
    are rejected. Unknown functions are allowed, because hash UDFs are the reason for the
    override. A constant expression is caught later by a probe on the engine (runner).
    """
    d = normalize_dialect(dialect)
    if override.count(HASH_PAYLOAD_PLACEHOLDER) != 1:
        raise UnsafeReconcileConfigError(
            f"hash_expression_override must contain {HASH_PAYLOAD_PLACEHOLDER} exactly once"
        )
    probe = override.strip().replace(HASH_PAYLOAD_PLACEHOLDER, _PAYLOAD_PROBE_COLUMN)
    try:
        tokens = sqlglot.tokenize(probe, read=d)
        tree = sqlglot.parse_one(probe, read=d)
    except (ParseError, TokenError, ValueError) as exc:
        raise UnsafeReconcileConfigError(
            f"hash_expression_override is not one SQL expression: {exc}"
        ) from exc
    if any(t.token_type.name == "SEMICOLON" for t in tokens) or _has_comment(tokens):
        raise UnsafeReconcileConfigError(
            "hash_expression_override must not contain ';' or a SQL comment"
        )
    for node in tree.walk():
        if isinstance(node, _FORBIDDEN_FILTER_NODES) and not isinstance(node, exp.Anonymous):
            raise UnsafeReconcileConfigError(
                "hash_expression_override contains a forbidden construct "
                f"({type(node).__name__}): only functions of {HASH_PAYLOAD_PLACEHOLDER} are allowed"
            )
        fn_name = node.name if isinstance(node, exp.Anonymous) else None
        if isinstance(node, exp.Func) and not isinstance(node, exp.Anonymous):
            fn_name = node.sql_name()
        if fn_name and _FORBIDDEN_FUNC_RE.match(fn_name):
            raise UnsafeReconcileConfigError(
                f"hash_expression_override calls a forbidden function ({fn_name})"
            )
    uses = [
        c for c in tree.find_all(exp.Column) if c.name.lower() == _PAYLOAD_PROBE_COLUMN
    ]
    if len(uses) != 1:
        raise UnsafeReconcileConfigError(
            f"hash_expression_override must use {HASH_PAYLOAD_PLACEHOLDER} as an expression, "
            "not inside a string literal"
        )


class TableReconcileSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    model_name: str
    source_table: str
    target_table: str
    source_dialect: str = "duckdb"
    target_dialect: str = "duckdb"
    join_columns: list[str] = Field(default_factory=list)
    drop_columns: list[str] = Field(default_factory=list)
    column_mapping: dict[str, str] = Field(default_factory=dict)
    threshold_columns: dict[str, ThresholdRule] = Field(default_factory=dict)
    source_filter: str | None = None
    target_filter: str | None = None
    partition_key: str | None = None
    partition_window: PartitionWindow | str | None = None
    hash_algorithm: HashAlgorithm = "sha256"
    hash_expression_override: str | None = None
    parallel_degree: int | None = Field(default=None, ge=1, le=128)
    sample_limit: int = 50
    oracle_empty_as_null: bool = False
    dual_run_cycles_required: int = Field(default=2, ge=1)
    source_connection: str | None = None
    target_connection: str | None = None
    expected_empty: bool = False
    expected_empty_reason: str | None = None

    @model_validator(mode="after")
    def _check_evidence_options(self) -> TableReconcileSpec:
        reason = (self.expected_empty_reason or "").strip()
        if self.expected_empty and not reason:
            raise ValueError(
                f"Model '{self.model_name}': expected_empty: true needs expected_empty_reason "
                "(why an empty table is the correct result)."
            )
        if reason and not self.expected_empty:
            raise ValueError(
                f"Model '{self.model_name}': expected_empty_reason is set but expected_empty "
                "is not true."
            )
        for col, rule in self.threshold_columns.items():
            if rule.abs_tol and not (rule.reason or "").strip():
                raise ValueError(
                    f"Model '{self.model_name}': threshold_columns.{col} has a non-zero "
                    "abs_tol without a reason; abs_tol has no relative bound, so state why "
                    "it is safe."
                )
        override = self.hash_expression_override
        if override is not None and override.count(HASH_PAYLOAD_PLACEHOLDER) != 1:
            raise ValueError(
                f"Model '{self.model_name}': hash_expression_override must contain "
                f"{HASH_PAYLOAD_PLACEHOLDER} exactly once; without the row payload every "
                "row hashes to the same value and the comparison proves nothing."
            )
        return self


class ReconcileSuiteConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    engine: ReconcileEngine = "duckdb"
    tier: ReconcileTier = "all"
    duckdb_path: str | None = None
    oracle_dsn: str | None = None
    oracle_source_dsn: str | None = None
    oracle_target_dsn: str | None = None
    oracle_user: str | None = None
    oracle_password_env: str | None = None
    oracle_wallet_dir: str | None = None
    parallel_degree: int | None = Field(default=None, ge=1, le=128)
    partition_key: str | None = None
    partition_window: PartitionWindow | str | None = None
    dual_run_cycles_required: int = Field(default=2, ge=1)
    max_pct_tol: float = Field(
        default=DEFAULT_MAX_PCT_TOL, ge=0, le=PCT_TOL_CEILING, allow_inf_nan=False
    )
    tables: list[TableReconcileSpec] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check_tolerance_bounds(self) -> ReconcileSuiteConfig:
        for tbl in self.tables:
            for col, rule in tbl.threshold_columns.items():
                if rule.pct_tol is not None and rule.pct_tol > self.max_pct_tol:
                    raise ValueError(
                        f"Model '{tbl.model_name}': threshold_columns.{col}.pct_tol "
                        f"{rule.pct_tol:g} exceeds max_pct_tol {self.max_pct_tol:g}; raise "
                        f"max_pct_tol (at most {PCT_TOL_CEILING:g}) only after review."
                    )
        return self

    def configured_required_cycles_for(self, model_name: str) -> int | None:
        """Return explicitly configured dual_run_cycles_required (table overrides suite)."""
        want = model_name.strip().lower()
        for tbl in self.tables:
            if tbl.model_name.strip().lower() == want:
                if "dual_run_cycles_required" in tbl.model_fields_set:
                    return tbl.dual_run_cycles_required
                break
        if "dual_run_cycles_required" in self.model_fields_set:
            return self.dual_run_cycles_required
        return None

    def required_cycles_for(self, model_name: str) -> int:
        """Return effective dual_run_cycles_required for model_name (defaults to 2)."""
        configured = self.configured_required_cycles_for(model_name)
        return configured if configured is not None else 2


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
    """Copy of a parsed config with passwords and connection-string credentials removed."""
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


def _read_reconcile_yaml(config_path: Path) -> Any:
    path = config_path.expanduser().resolve()
    if not path.is_file():
        raise FileNotFoundError(f"Reconcile config file not found: {config_path}")
    return load_yaml_strict(path) or {}


def reconcile_config_digest(config_path: Path) -> ReconcileConfigDigest:
    """Canonical content and SHA-256 of a reconcile_config.yml (what sign-off binds to)."""
    return reconcile_config_digest_of(_read_reconcile_yaml(config_path))


def load_reconcile_config_with_digest(
    config_path: Path,
) -> tuple[ReconcileSuiteConfig, ReconcileConfigDigest]:
    """Load reconcile_config.yml once and return the suite with the digest of that content."""
    data = _read_reconcile_yaml(config_path)
    return ReconcileSuiteConfig.model_validate(data), reconcile_config_digest_of(data)


def load_reconcile_config(config_path: Path) -> ReconcileSuiteConfig:
    """Load declarative reconcile_config.yml into ReconcileSuiteConfig."""
    return ReconcileSuiteConfig.model_validate(_read_reconcile_yaml(config_path))


def _where_clause(filter_sql: str | None, dialect: str = "duckdb") -> str:
    safe_flt = safe_where_filter(filter_sql, dialect)
    if safe_flt:
        return f"\nWHERE {safe_flt}"
    return ""


_BOOLEAN_DIALECTS = frozenset({"duckdb", "postgres", "spark", "trino"})


def _double_type(dialect: str) -> str:
    d = normalize_dialect(dialect)
    if d in ("postgres", "oracle"):
        return "DOUBLE PRECISION"
    if d == "teradata":
        return "FLOAT"
    if d == "tsql":
        return "FLOAT"
    return "DOUBLE"


def _qi(name: str, dialect: str) -> str:
    return quote_identifier(name, dialect)


def _true_predicate(dialect: str) -> str:
    return "TRUE" if normalize_dialect(dialect) in _BOOLEAN_DIALECTS else "1 = 1"


def _top_and_limit(dialect: str, limit: int) -> tuple[str, str]:
    """Return (prefix after SELECT, suffix after ORDER BY) that cap a result at limit rows."""
    d = normalize_dialect(dialect)
    n = max(0, int(limit))
    if d in ("teradata", "tsql"):
        return f"TOP {n} ", ""
    if d == "oracle":
        return "", f"\nFETCH FIRST {n} ROWS ONLY"
    return "", f"\nLIMIT {n}"


def _nulls_first(dialect: str) -> str:
    # T-SQL has no NULLS FIRST; it (and Teradata) already sort NULL first in ASC order.
    return "" if normalize_dialect(dialect) in ("tsql", "teradata") else " NULLS FIRST"


def sql_string_literal(value: str, dialect: str = "duckdb") -> str:
    """Quote text as a SQL string literal in the dialect (Spark also escapes backslash)."""
    text = value.replace("'", "''")
    if normalize_dialect(dialect) == "spark":
        text = text.replace("\\", "\\\\")
    return f"'{text}'"


def threshold_match_predicate(
    src_expr: str,
    tgt_expr: str,
    rule: ThresholdRule,
    dialect: str = "duckdb",
) -> str:
    """Never-NULL SQL predicate: TRUE when two numeric values agree within the tolerance rule.

    Both NULL matches. Exactly one NULL never matches (NULL is not 0). Equal values (also
    NaN = NaN and equal infinities on engines that order NaN as equal) match. When both
    abs_tol and pct_tol are set, both must hold; when only one is set, only that tolerance
    applies; when neither is set, exact equality is required. Mirrors runner._within_tolerance.
    Dialects without a BOOLEAN type get a 1/0 CASE.
    """
    boolean = normalize_dialect(dialect) in _BOOLEAN_DIALECTS
    yes, no = ("TRUE", "FALSE") if boolean else ("1", "0")
    delta = f"ABS({src_expr} - {tgt_expr})"
    branches = [
        f"WHEN {src_expr} IS NULL AND {tgt_expr} IS NULL THEN {yes}",
        f"WHEN {src_expr} IS NULL OR {tgt_expr} IS NULL THEN {no}",
        f"WHEN {src_expr} = {tgt_expr} THEN {yes}",
    ]
    checks: list[str] = []
    if rule.abs_tol is not None:
        checks.append(f"{delta} <= {float(rule.abs_tol)!r}")
    if rule.pct_tol is not None:
        branches.append(f"WHEN {src_expr} = 0 THEN {no}")
        checks.append(
            f"({delta} / NULLIF(ABS({src_expr}), 0)) * 100.0 <= {float(rule.pct_tol)!r}"
        )
    if checks:
        branches.append(f"WHEN {' AND '.join(checks)} THEN {yes}")
    case = "(CASE " + " ".join(branches) + f" ELSE {no} END)"
    return case if boolean else f"({case} = 1)"


def _aligned_pairs(
    source_columns: list[ColumnSpec],
    target_columns: list[ColumnSpec],
    drop_columns: list[str] | None,
) -> list[tuple[ColumnSpec, ColumnSpec]] | None:
    """Return (source, target) pairs sorted by source name, or None when lists are unaligned.

    Lists of equal length are treated as positionally aligned (the runner aligns them after
    schema comparison and column_mapping). Sorting the pairs by source name keeps source and
    target concatenation order identical even when a mapped target name sorts differently.
    """
    if len(source_columns) != len(target_columns):
        return None
    drop_lower = {unquote_identifier(c).lower() for c in (drop_columns or [])}
    pairs = [
        (s, t)
        for s, t in zip(source_columns, target_columns, strict=True)
        if unquote_identifier(s.name).lower() not in drop_lower
    ]
    return sorted(pairs, key=lambda p: unquote_identifier(p[0].name).lower())


def threshold_column_pairs(
    spec: TableReconcileSpec,
    source_columns: list[ColumnSpec],
    target_columns: list[ColumnSpec],
) -> list[tuple[str, str, ThresholdRule]]:
    """Resolve (source_col, target_col, rule) for every threshold column that is compared."""
    rules = {unquote_identifier(k).lower(): v for k, v in spec.threshold_columns.items()}
    drop_lower = {unquote_identifier(c).lower() for c in spec.drop_columns}
    out: list[tuple[str, str, ThresholdRule]] = []
    pairs = _aligned_pairs(source_columns, target_columns, spec.drop_columns)
    if pairs is not None:
        for s, t in pairs:
            rule = rules.get(unquote_identifier(s.name).lower())
            if rule is not None:
                out.append((s.name, t.name, rule))
        return out
    col_map_lower = {k.lower(): v for k, v in spec.column_mapping.items()}
    for name in sorted(spec.threshold_columns, key=str.lower):
        if unquote_identifier(name).lower() in drop_lower:
            continue
        out.append((name, col_map_lower.get(name.lower(), name), spec.threshold_columns[name]))
    return out


def filter_hash_columns(
    columns: list[ColumnSpec],
    *,
    drop_columns: list[str] | None = None,
    threshold_columns: dict[str, ThresholdRule] | None = None,
) -> list[ColumnSpec]:
    """Remove dropped audit columns and threshold columns from the exact-match hash.

    Threshold columns are not ignored: Tier 3 and Tier 4 compare them separately with
    threshold_match_predicate (see build_row_hash_threshold_diff_query and
    build_keyed_diff_query).
    """
    drop_lower = {unquote_identifier(c).lower() for c in (drop_columns or [])}
    thresh_lower = {unquote_identifier(c).lower() for c in (threshold_columns or {})}
    return [
        c
        for c in columns
        if unquote_identifier(c.name).lower() not in drop_lower
        and unquote_identifier(c.name).lower() not in thresh_lower
    ]


def _split_table_name(table_name: str) -> tuple[str | None, str, bool, bool]:
    """Return (schema, table, schema_quoted, table_quoted) of a [schema.]table reference."""
    parts = [p.strip() for p in table_name.split(".")]
    tbl_raw = parts[-1]
    sch_raw = parts[-2] if len(parts) >= 2 else None

    def _quoted(p: str) -> bool:
        return unquote_identifier(p) != p

    return (
        unquote_identifier(sch_raw) if sch_raw else None,
        unquote_identifier(tbl_raw),
        bool(sch_raw) and _quoted(sch_raw or ""),
        _quoted(tbl_raw),
    )


def build_schema_introspection_query(table_name: str, dialect: str = "duckdb") -> str:
    """Build Tier 1 schema inspection SQL in the dialect.

    Every variant returns rows of (column_name, data_type, nullable) in column order. The
    data type text carries precision and scale where the catalog has them, so
    normalize_logical_type can tell DECIMAL(p,0) from DECIMAL(p,s). Spark returns
    (col_name, data_type, comment); its nullability is not reported and counts as nullable.
    """
    d = normalize_dialect(dialect)
    safe_tbl = safe_table_ref(table_name, d)
    if d == "duckdb":
        return f"DESCRIBE {safe_tbl}"
    if d == "spark":
        return f"DESCRIBE TABLE {safe_tbl}"
    schema, tbl, schema_quoted, tbl_quoted = _split_table_name(table_name)
    if d == "oracle":
        # Unquoted Oracle identifiers are stored in upper case.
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
        digits = "TRIM(DecimalTotalDigits) || ',' || TRIM(DecimalFractionalDigits) || ')'"
        type_case = (
            "CASE TRIM(ColumnType) "
            "WHEN 'I' THEN 'INTEGER' WHEN 'I1' THEN 'BYTEINT' WHEN 'I2' THEN 'SMALLINT' "
            "WHEN 'I8' THEN 'BIGINT' "
            f"WHEN 'D' THEN 'DECIMAL(' || {digits} "
            f"WHEN 'N' THEN 'NUMBER(' || {digits} "
            "WHEN 'F' THEN 'FLOAT' WHEN 'CF' THEN 'CHAR' WHEN 'CV' THEN 'VARCHAR' "
            "WHEN 'DA' THEN 'DATE' WHEN 'TS' THEN 'TIMESTAMP' "
            "WHEN 'SZ' THEN 'TIMESTAMP WITH TIME ZONE' WHEN 'AT' THEN 'TIME' "
            "ELSE TRIM(ColumnType) END"
        )
        return (
            f"SELECT TRIM(ColumnName) AS column_name, {type_case} AS data_type, "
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


def _key_specs(
    key_names: list[str],
    columns: list[ColumnSpec],
) -> list[ColumnSpec]:
    """ColumnSpec of each key (typed when the key is a compared column, else STRING)."""
    by_name = {unquote_identifier(c.name).lower(): c for c in columns}
    return [
        by_name.get(unquote_identifier(k).lower(), ColumnSpec(name=k, logical_type="STRING"))
        for k in key_names
    ]


def build_count_and_aggregates_query(
    table_name: str,
    columns: list[ColumnSpec],
    *,
    dialect: str = "duckdb",
    join_columns: list[str] | None = None,
    drop_columns: list[str] | None = None,
    filter_sql: str | None = None,
    parallel_degree: int | None = None,
) -> str:
    """Build Tier 2 row count, distinct key count, null count, and numeric aggregate query.

    The distinct key count uses the canonical key encoding, so a composite key cannot
    collide through its delimiter and a NULL key part counts as its own value. Output
    aliases are quoted, so result column names are exactly _row_count, _distinct_key_count,
    _nulls__<col>, _min__<col>, _max__<col>, _sum__<col> and _avg__<col> (col in lower case).
    """
    d = normalize_dialect(dialect)
    drop_lower = {unquote_identifier(c).lower() for c in (drop_columns or [])}
    active = sort_canonical_columns(
        c for c in columns if unquote_identifier(c.name).lower() not in drop_lower
    )
    dbl = _double_type(d)
    hint = oracle_parallel_hint(parallel_degree, d)

    select_exprs: list[str] = [f"COUNT(*) AS {_qi('_row_count', d)}"]
    if join_columns:
        key_enc = build_key_encoding_expression(_key_specs(join_columns, columns), d)
        select_exprs.append(f"COUNT(DISTINCT {key_enc}) AS {_qi('_distinct_key_count', d)}")

    for col in active:
        q = quote_identifier(col.name, d)
        safe = unquote_identifier(col.name).lower()
        select_exprs.append(
            f"SUM(CASE WHEN {q} IS NULL THEN 1 ELSE 0 END) AS {_qi(f'_nulls__{safe}', d)}"
        )
        if col.logical_type in ("INTEGER", "DECIMAL", "FLOAT"):
            for agg in ("min", "max", "sum", "avg"):
                select_exprs.append(
                    f"{agg.upper()}(CAST({q} AS {dbl})) AS {_qi(f'_{agg}__{safe}', d)}"
                )

    safe_tbl = safe_table_ref(table_name, d)
    select_head = f"SELECT {hint.rstrip()}\n    " if hint else "SELECT\n    "
    return (
        select_head
        + ",\n    ".join(select_exprs)
        + f"\nFROM {safe_tbl}"
        + _where_clause(filter_sql, d)
    )


def build_row_hash_multiset_query(
    table_name: str,
    columns: list[ColumnSpec],
    *,
    dialect: str = "duckdb",
    drop_columns: list[str] | None = None,
    threshold_columns: dict[str, ThresholdRule] | None = None,
    filter_sql: str | None = None,
    algorithm: HashAlgorithm = "sha256",
    hash_expression_override: str | None = None,
    oracle_empty_as_null: bool = False,
    preserve_order: bool = False,
    parallel_degree: int | None = None,
) -> str:
    """Build Tier 3 keyless row-hash multiset query (exact columns only).

    Returns (_row_hash, _hash_cnt) rows. When both tables share an engine (such as Oracle
    Exadata 19c or DuckDB), prefer build_row_hash_multiset_diff_query so the FULL OUTER JOIN
    runs entirely in-database with zero bulk hash transfer.
    """
    d = normalize_dialect(dialect)
    hash_cols = filter_hash_columns(
        columns,
        drop_columns=drop_columns,
        threshold_columns=threshold_columns,
    )
    hash_expr = build_row_hash_expression(
        hash_cols,
        dialect=d,
        algorithm=algorithm,
        hash_expression_override=hash_expression_override,
        oracle_empty_as_null=oracle_empty_as_null,
        preserve_order=preserve_order,
    )
    safe_tbl = safe_table_ref(table_name, d)
    rh = _qi("_row_hash", d)
    hint = oracle_parallel_hint(parallel_degree, d)
    # A derived table instead of GROUP BY 1: Oracle and T-SQL have no positional GROUP BY.
    return (
        f"SELECT {rh}, COUNT(*) AS {_qi('_hash_cnt', d)}\n"
        "FROM (\n"
        f"    SELECT {hint}{hash_expr} AS {rh}\n"
        f"    FROM {safe_tbl}{_where_clause(filter_sql, d)}\n"
        ") h\n"
        f"GROUP BY {rh}"
    )


def _row_hash_multiset_ctes(
    spec: TableReconcileSpec,
    source_columns: list[ColumnSpec],
    target_columns: list[ColumnSpec],
    *,
    dialect: str,
    source_filter_override: str | None = None,
    target_filter_override: str | None = None,
    parallel_degree: int | None = None,
) -> str:
    d = normalize_dialect(dialect)
    src_flt = (
        source_filter_override
        if source_filter_override is not None
        else resolve_effective_filters(
            spec,
            source_dialect=d,
            target_dialect=d,
            source_columns=source_columns,
            target_columns=target_columns,
        )[0]
    )
    tgt_flt = (
        target_filter_override
        if target_filter_override is not None
        else resolve_effective_filters(
            spec,
            source_dialect=d,
            target_dialect=d,
            source_columns=source_columns,
            target_columns=target_columns,
        )[1]
    )
    eff_dop = parallel_degree if parallel_degree is not None else spec.parallel_degree
    src_hash, tgt_hash = _paired_hash_expressions(spec, source_columns, target_columns, d, d)
    rh = _qi("_row_hash", d)
    cnt = _qi("_hash_cnt", d)
    hint = oracle_parallel_hint(eff_dop, d)
    src_tbl = safe_table_ref(spec.source_table, d)
    tgt_tbl = safe_table_ref(spec.target_table, d)
    return (
        "WITH src_h AS (\n"
        f"    SELECT {rh}, COUNT(*) AS {cnt}\n"
        "    FROM (\n"
        f"        SELECT {hint}{src_hash} AS {rh}\n"
        f"        FROM {src_tbl}{_where_clause(src_flt, d)}\n"
        "    ) h\n"
        f"    GROUP BY {rh}\n"
        "),\n"
        "tgt_h AS (\n"
        f"    SELECT {rh}, COUNT(*) AS {cnt}\n"
        "    FROM (\n"
        f"        SELECT {hint}{tgt_hash} AS {rh}\n"
        f"        FROM {tgt_tbl}{_where_clause(tgt_flt, d)}\n"
        "    ) h\n"
        f"    GROUP BY {rh}\n"
        ")"
    )


def build_row_hash_multiset_diff_query(
    spec: TableReconcileSpec,
    source_columns: list[ColumnSpec],
    target_columns: list[ColumnSpec],
    *,
    dialect: str | None = None,
    source_filter_override: str | None = None,
    target_filter_override: str | None = None,
    parallel_degree: int | None = None,
) -> str:
    """Build in-database Tier 3 multiset diff returning one summary row (zero bulk transfer).

    Returns (_source_rows, _target_rows, _mismatched_rows, _mismatched_hashes).
    """
    d = _resolve_joined_dialect(spec, dialect)
    ctes = _row_hash_multiset_ctes(
        spec,
        source_columns,
        target_columns,
        dialect=d,
        source_filter_override=source_filter_override,
        target_filter_override=target_filter_override,
        parallel_degree=parallel_degree,
    )
    rh = _qi("_row_hash", d)
    cnt = _qi("_hash_cnt", d)
    return (
        f"{ctes}\n"
        "SELECT\n"
        f"    COALESCE(SUM(s.{cnt}), 0) AS {_qi('_source_rows', d)},\n"
        f"    COALESCE(SUM(t.{cnt}), 0) AS {_qi('_target_rows', d)},\n"
        f"    COALESCE(SUM(ABS(COALESCE(s.{cnt}, 0) - COALESCE(t.{cnt}, 0))), 0) "
        f"AS {_qi('_mismatched_rows', d)},\n"
        f"    COALESCE(SUM(CASE WHEN COALESCE(s.{cnt}, 0) <> COALESCE(t.{cnt}, 0) "
        f"THEN 1 ELSE 0 END), 0) AS {_qi('_mismatched_hashes', d)}\n"
        "FROM src_h s\n"
        f"FULL OUTER JOIN tgt_h t ON s.{rh} = t.{rh}"
    )


def build_row_hash_multiset_samples_query(
    spec: TableReconcileSpec,
    source_columns: list[ColumnSpec],
    target_columns: list[ColumnSpec],
    *,
    dialect: str | None = None,
    source_filter_override: str | None = None,
    target_filter_override: str | None = None,
    parallel_degree: int | None = None,
) -> str:
    """Build in-database Tier 3 sample query returning up to sample_limit mismatched hashes."""
    d = _resolve_joined_dialect(spec, dialect)
    ctes = _row_hash_multiset_ctes(
        spec,
        source_columns,
        target_columns,
        dialect=d,
        source_filter_override=source_filter_override,
        target_filter_override=target_filter_override,
        parallel_degree=parallel_degree,
    )
    rh = _qi("_row_hash", d)
    cnt = _qi("_hash_cnt", d)
    top, limit = _top_and_limit(d, spec.sample_limit)
    return (
        f"{ctes}\n"
        f"SELECT {top}\n"
        f"    COALESCE(s.{rh}, t.{rh}) AS {rh},\n"
        f"    COALESCE(s.{cnt}, 0) AS {_qi('_source_count', d)},\n"
        f"    COALESCE(t.{cnt}, 0) AS {_qi('_target_count', d)}\n"
        "FROM src_h s\n"
        f"FULL OUTER JOIN tgt_h t ON s.{rh} = t.{rh}\n"
        f"WHERE COALESCE(s.{cnt}, 0) <> COALESCE(t.{cnt}, 0)\n"
        f"ORDER BY 1{limit}"
    )


def build_duplicate_key_query(
    table_name: str,
    key_columns: list[ColumnSpec],
    *,
    dialect: str = "duckdb",
    filter_sql: str | None = None,
    parallel_degree: int | None = None,
) -> str:
    """Count canonical join-key values occurring more than once (NULL keys group together)."""
    d = normalize_dialect(dialect)
    safe_tbl = safe_table_ref(table_name, d)
    key_enc = build_key_encoding_expression(key_columns, d)
    enc_col = _qi("_key_enc", d)
    n_col = _qi("_n", d)
    hint = oracle_parallel_hint(parallel_degree, d)
    return (
        f"SELECT COUNT(*) AS {_qi('_dup_keys', d)}, "
        f"COALESCE(SUM({n_col}), 0) AS {_qi('_dup_rows', d)}\n"
        "FROM (\n"
        f"    SELECT {enc_col}, COUNT(*) AS {n_col}\n"
        "    FROM (\n"
        f"        SELECT {hint}{key_enc} AS {enc_col}\n"
        f"        FROM {safe_tbl}{_where_clause(filter_sql, d)}\n"
        "    ) k\n"
        f"    GROUP BY {enc_col}\n"
        "    HAVING COUNT(*) > 1\n"
        ") d"
    )


Side = Literal["source", "target"]


def _paired_hash_expressions(
    spec: TableReconcileSpec,
    source_columns: list[ColumnSpec],
    target_columns: list[ColumnSpec],
    source_dialect: str,
    target_dialect: str,
) -> tuple[str, str]:
    """Source and target exact-column row hash expressions in one shared column order."""
    pairs = _aligned_pairs(source_columns, target_columns, spec.drop_columns)
    if pairs is not None:
        src_in: list[ColumnSpec] = [s for s, _ in pairs]
        tgt_in: list[ColumnSpec] = [t for _, t in pairs]
        preserve = True
    else:
        src_in, tgt_in, preserve = source_columns, target_columns, False
    hashes = []
    for cols, dialect in ((src_in, source_dialect), (tgt_in, target_dialect)):
        hashes.append(
            build_row_hash_expression(
                filter_hash_columns(
                    cols,
                    drop_columns=spec.drop_columns,
                    threshold_columns=spec.threshold_columns,
                ),
                dialect=dialect,
                algorithm=spec.hash_algorithm,
                hash_expression_override=spec.hash_expression_override,
                oracle_empty_as_null=spec.oracle_empty_as_null,
                preserve_order=preserve,
            )
        )
    return hashes[0], hashes[1]


def _side_table_and_filter(spec: TableReconcileSpec, side: Side) -> tuple[str, str | None]:
    if side == "source":
        return spec.source_table, spec.source_filter
    return spec.target_table, spec.target_filter


def _resolve_joined_dialect(spec: TableReconcileSpec, dialect: str | None) -> str:
    """Dialect of a query that reads both tables in one engine."""
    if dialect:
        return normalize_dialect(dialect)
    src_d = normalize_dialect(spec.source_dialect)
    tgt_d = normalize_dialect(spec.target_dialect)
    if src_d != tgt_d:
        raise ValueError(
            f"Model '{spec.model_name}': source_dialect '{src_d}' and target_dialect "
            f"'{tgt_d}' differ, so one query cannot read both tables. Build per-side "
            "extracts (build_*_side_query) and compare them in one engine "
            "(build_*_compare_query), or pass the dialect of an engine that reaches both."
        )
    return src_d


def key_column_pairs(
    spec: TableReconcileSpec,
    source_columns: list[ColumnSpec],
    target_columns: list[ColumnSpec],
) -> list[tuple[ColumnSpec, ColumnSpec]]:
    """(source key spec, target key spec) per join column, with target names mapped."""
    col_map_lower = {k.lower(): v for k, v in spec.column_mapping.items()}
    tgt_names = [col_map_lower.get(k.lower(), k) for k in spec.join_columns]
    pairs = _aligned_pairs(source_columns, target_columns, None)
    if pairs is not None:
        by_src = {unquote_identifier(s.name).lower(): (s, t) for s, t in pairs}
        out: list[tuple[ColumnSpec, ColumnSpec]] = []
        for k, tk in zip(spec.join_columns, tgt_names, strict=True):
            pair = by_src.get(unquote_identifier(k).lower())
            if pair is None:
                pair = (
                    ColumnSpec(name=k, logical_type="STRING"),
                    ColumnSpec(name=tk, logical_type="STRING"),
                )
            out.append(pair)
        return out
    return list(
        zip(
            _key_specs(spec.join_columns, source_columns),
            _key_specs(tgt_names, target_columns),
            strict=True,
        )
    )


def _finalize_side_select_query(
    spec: TableReconcileSpec,
    side: str,
    select: list[str],
    *,
    dialect: str,
    source_columns: list[ColumnSpec],
    target_columns: list[ColumnSpec],
    filter_sql_override: str | None,
    parallel_degree: int | None,
) -> str:
    table, _raw_flt = _side_table_and_filter(spec, side)
    if filter_sql_override is not None:
        flt: str | None = filter_sql_override
    else:
        s_flt, t_flt = resolve_effective_filters(
            spec,
            source_dialect=dialect,
            target_dialect=dialect,
            source_columns=source_columns,
            target_columns=target_columns,
        )
        flt = s_flt if side == "source" else t_flt
    safe_tbl = safe_table_ref(table, dialect)
    eff_dop = parallel_degree if parallel_degree is not None else spec.parallel_degree
    hint = oracle_parallel_hint(eff_dop, dialect)
    return f"SELECT {hint}{', '.join(select)}\nFROM {safe_tbl}{_where_clause(flt, dialect)}"


def build_threshold_side_query(
    spec: TableReconcileSpec,
    source_columns: list[ColumnSpec],
    target_columns: list[ColumnSpec],
    side: Side,
    *,
    dialect: str | None = None,
    filter_sql_override: str | None = None,
    parallel_degree: int | None = None,
) -> str:
    """Tier 3 per-side extract: (_row_hash, _thr_0.._thr_n) in the side's dialect."""
    d = normalize_dialect(
        dialect or (spec.source_dialect if side == "source" else spec.target_dialect)
    )
    src_hash, tgt_hash = _paired_hash_expressions(spec, source_columns, target_columns, d, d)
    thr = threshold_column_pairs(spec, source_columns, target_columns)
    dbl = _double_type(d)
    select = [f"{src_hash if side == 'source' else tgt_hash} AS {_qi('_row_hash', d)}"]
    for i, (s_name, t_name, _rule) in enumerate(thr):
        col = s_name if side == "source" else t_name
        select.append(f"CAST({quote_identifier(col, d)} AS {dbl}) AS {_qi(f'_thr_{i}', d)}")
    return _finalize_side_select_query(
        spec,
        side,
        select,
        dialect=d,
        source_columns=source_columns,
        target_columns=target_columns,
        filter_sql_override=filter_sql_override,
        parallel_degree=parallel_degree,
    )


def build_threshold_compare_query(
    spec: TableReconcileSpec,
    source_columns: list[ColumnSpec],
    target_columns: list[ColumnSpec],
    source_relation: str,
    target_relation: str,
    *,
    dialect: str = "duckdb",
) -> str:
    """Tier 3 keyless compare of two build_threshold_side_query relations in one engine.

    Rows are grouped by the exact-column hash. Inside each hash bucket, source and target
    rows are paired by rank of their threshold values, and a pair matches only when every
    threshold column agrees within tolerance (NULL never equals a value). Unpaired rows are
    ONLY_IN_SOURCE / ONLY_IN_TARGET. Each output row carries _total_mismatches.
    """
    d = normalize_dialect(dialect)
    thr = threshold_column_pairs(spec, source_columns, target_columns)
    aliases = [_qi(f"_thr_{i}", d) for i in range(len(thr))]
    rh, rn_col = _qi("_row_hash", d), _qi("_rn", d)

    rank_order = ", ".join(f"{a} ASC{_nulls_first(d)}" for a in aliases) or rh
    rn = f"ROW_NUMBER() OVER (PARTITION BY {rh} ORDER BY {rank_order}) AS {rn_col}"
    match = " AND ".join(
        threshold_match_predicate(f"s.{a}", f"t.{a}", rule, d)
        for a, (_s, _t, rule) in zip(aliases, thr, strict=True)
    ) or _true_predicate(d)
    out_vals = [
        f"s.{a} AS {_qi(f'_src__{s_name}', d)}, t.{a} AS {_qi(f'_tgt__{s_name}', d)}"
        for a, (s_name, _t, _r) in zip(aliases, thr, strict=True)
    ]
    out_cols = ",\n    ".join(
        [
            f"COALESCE(s.{rh}, t.{rh}) AS {rh}",
            f"CASE WHEN t.{rn_col} IS NULL THEN 'ONLY_IN_SOURCE' "
            f"WHEN s.{rn_col} IS NULL THEN 'ONLY_IN_TARGET' "
            f"ELSE 'VALUE_MISMATCH' END AS {_qi('_diff_status', d)}",
            *out_vals,
            f"COUNT(*) OVER () AS {_qi('_total_mismatches', d)}",
        ]
    )
    top, limit = _top_and_limit(d, spec.sample_limit)
    # Table aliases without AS: Oracle rejects AS before a table alias.
    return (
        f"WITH src AS (\n    {source_relation}\n),\n"
        f"tgt AS (\n    {target_relation}\n),\n"
        f"src_n AS (SELECT src.*, {rn} FROM src),\n"
        f"tgt_n AS (SELECT tgt.*, {rn} FROM tgt)\n"
        f"SELECT {top}\n"
        f"    {out_cols}\n"
        "FROM src_n s\n"
        f"FULL OUTER JOIN tgt_n t ON s.{rh} = t.{rh} AND s.{rn_col} = t.{rn_col}\n"
        f"WHERE s.{rn_col} IS NULL OR t.{rn_col} IS NULL OR NOT ({match})\n"
        f"ORDER BY 1, 2, COALESCE(s.{rn_col}, t.{rn_col})"
        f"{limit}"
    )


def build_row_hash_threshold_diff_query(
    spec: TableReconcileSpec,
    source_columns: list[ColumnSpec],
    target_columns: list[ColumnSpec],
    *,
    dialect: str | None = None,
    source_filter_override: str | None = None,
    target_filter_override: str | None = None,
    parallel_degree: int | None = None,
) -> str:
    """Build Tier 3 keyless diff that hashes exact columns and compares threshold columns.

    Both tables must be readable by one engine; dialect defaults to the spec's shared
    source/target dialect. See build_threshold_compare_query for the pairing rules.
    """
    d = _resolve_joined_dialect(spec, dialect)
    return build_threshold_compare_query(
        spec,
        source_columns,
        target_columns,
        build_threshold_side_query(
            spec,
            source_columns,
            target_columns,
            "source",
            dialect=d,
            filter_sql_override=source_filter_override,
            parallel_degree=parallel_degree,
        ),
        build_threshold_side_query(
            spec,
            source_columns,
            target_columns,
            "target",
            dialect=d,
            filter_sql_override=target_filter_override,
            parallel_degree=parallel_degree,
        ),
        dialect=d,
    )


def build_keyed_side_query(
    spec: TableReconcileSpec,
    source_columns: list[ColumnSpec],
    target_columns: list[ColumnSpec],
    side: Side,
    *,
    dialect: str | None = None,
    filter_sql_override: str | None = None,
    parallel_degree: int | None = None,
) -> str:
    """Tier 4 per-side extract in the side's dialect.

    Columns: _key_0.._key_n (raw key values), _key_enc (canonical key text, never NULL),
    _thr_0.._thr_n (threshold values as double) and _row_hash (exact-column hash).
    """
    if not spec.join_columns:
        raise ValueError(
            f"Tier 4 keyed diff requires non-empty join_columns for model '{spec.model_name}'."
        )
    d = normalize_dialect(
        dialect or (spec.source_dialect if side == "source" else spec.target_dialect)
    )
    src_hash, tgt_hash = _paired_hash_expressions(spec, source_columns, target_columns, d, d)
    pairs = key_column_pairs(spec, source_columns, target_columns)
    keys = [src_k if side == "source" else tgt_k for src_k, tgt_k in pairs]
    select = [
        f"{quote_identifier(k.name, d)} AS {_qi(f'_key_{i}', d)}" for i, k in enumerate(keys)
    ]
    select.append(f"{build_key_encoding_expression(keys, d)} AS {_qi('_key_enc', d)}")
    dbl = _double_type(d)
    for i, (s_name, t_name, _rule) in enumerate(
        threshold_column_pairs(spec, source_columns, target_columns)
    ):
        col = s_name if side == "source" else t_name
        select.append(f"CAST({quote_identifier(col, d)} AS {dbl}) AS {_qi(f'_thr_{i}', d)}")
    select.append(f"{src_hash if side == 'source' else tgt_hash} AS {_qi('_row_hash', d)}")
    return _finalize_side_select_query(
        spec,
        side,
        select,
        dialect=d,
        source_columns=source_columns,
        target_columns=target_columns,
        filter_sql_override=filter_sql_override,
        parallel_degree=parallel_degree,
    )


def build_keyed_compare_query(
    spec: TableReconcileSpec,
    source_columns: list[ColumnSpec],
    target_columns: list[ColumnSpec],
    source_relation: str,
    target_relation: str,
    *,
    dialect: str = "duckdb",
) -> str:
    """Tier 4 keyed compare of two build_keyed_side_query relations in one engine.

    Keys join on their canonical encoding (an equi-join that matches NULL key parts and
    INTEGER/DECIMAL key types). Samples are ordered by key and capped at sample_limit;
    every output row carries _key_enc and _total_mismatches (the uncapped mismatch count).
    """
    d = normalize_dialect(dialect)
    thr = threshold_column_pairs(spec, source_columns, target_columns)
    key_aliases = [_qi(f"_key_{i}", d) for i in range(len(spec.join_columns))]
    thr_aliases = [_qi(f"_thr_{i}", d) for i in range(len(thr))]
    enc, rh = _qi("_key_enc", d), _qi("_row_hash", d)

    out_keys = [
        f"COALESCE(s.{a}, t.{a}) AS {quote_identifier(k, d)}"
        for k, a in zip(spec.join_columns, key_aliases, strict=True)
    ]
    mismatch_preds = [f"s.{enc} IS NULL", f"t.{enc} IS NULL", f"s.{rh} <> t.{rh}"]
    for alias, (_s, _t, rule) in zip(thr_aliases, thr, strict=True):
        mismatch_preds.append(
            f"NOT {threshold_match_predicate(f's.{alias}', f't.{alias}', rule, d)}"
        )
    order_by = ", ".join(str(i + 1) for i in range(len(out_keys)))
    top, limit = _top_and_limit(d, spec.sample_limit)
    return (
        f"WITH src AS (\n    {source_relation}\n),\n"
        f"tgt AS (\n    {target_relation}\n)\n"
        f"SELECT {top}\n"
        f"    {', '.join(out_keys)},\n"
        "    CASE\n"
        f"        WHEN t.{enc} IS NULL THEN 'ONLY_IN_SOURCE'\n"
        f"        WHEN s.{enc} IS NULL THEN 'ONLY_IN_TARGET'\n"
        "        ELSE 'VALUE_MISMATCH'\n"
        f"    END AS {_qi('_diff_status', d)},\n"
        f"    s.{rh} AS {_qi('_src_hash', d)},\n"
        f"    t.{rh} AS {_qi('_tgt_hash', d)},\n"
        f"    COALESCE(s.{enc}, t.{enc}) AS {enc},\n"
        f"    COUNT(*) OVER () AS {_qi('_total_mismatches', d)}\n"
        "FROM src s\n"
        f"FULL OUTER JOIN tgt t ON s.{enc} = t.{enc}\n"
        f"WHERE {' OR '.join(mismatch_preds)}\n"
        f"ORDER BY {order_by}, {_qi('_diff_status', d)}"
        f"{limit}"
    )


def build_keyed_diff_query(
    spec: TableReconcileSpec,
    source_columns: list[ColumnSpec],
    target_columns: list[ColumnSpec],
    *,
    dialect: str | None = None,
    source_filter_override: str | None = None,
    target_filter_override: str | None = None,
    parallel_degree: int | None = None,
) -> str:
    """Build Tier 4 keyed FULL OUTER JOIN hash + threshold diff query.

    Both tables must be readable by one engine; dialect defaults to the spec's shared
    source/target dialect. See build_keyed_compare_query for the join and sample rules.
    """
    d = _resolve_joined_dialect(spec, dialect)
    return build_keyed_compare_query(
        spec,
        source_columns,
        target_columns,
        build_keyed_side_query(
            spec,
            source_columns,
            target_columns,
            "source",
            dialect=d,
            filter_sql_override=source_filter_override,
            parallel_degree=parallel_degree,
        ),
        build_keyed_side_query(
            spec,
            source_columns,
            target_columns,
            "target",
            dialect=d,
            filter_sql_override=target_filter_override,
            parallel_degree=parallel_degree,
        ),
        dialect=d,
    )


def build_key_lookup_query(
    table_name: str,
    columns: list[ColumnSpec],
    key_columns: list[ColumnSpec],
    key_encoding: str,
    *,
    dialect: str = "duckdb",
    filter_sql: str | None = None,
    parallel_degree: int | None = None,
) -> str:
    """Select one row whose canonical key encoding equals key_encoding (partition-pruned)."""
    d = normalize_dialect(dialect)
    safe_tbl = safe_table_ref(table_name, d)
    top, limit = _top_and_limit(d, 1)
    select = ", ".join(quote_identifier(c.name, d) for c in columns)
    key_expr = build_key_encoding_expression(key_columns, d)
    key_pred = f"{key_expr} = {sql_string_literal(key_encoding, d)}"
    safe_flt = safe_where_filter(filter_sql, d)
    where_pred = f"({safe_flt}) AND {key_pred}" if safe_flt else key_pred
    hint = oracle_parallel_hint(parallel_degree, d)
    return f"SELECT {hint}{top}{select}\nFROM {safe_tbl}\nWHERE {where_pred}{limit}"


@dataclass(frozen=True)
class ReconcileSqlPlan:
    """All SQL for one model, each side in its configured dialect.

    joined_dialect is set when source and target share a dialect: then row_hash_diff_sql,
    row_diff_sql and keyed_diff_sql read both tables in that engine. Otherwise those are
    None and the *_side_sql extracts must be compared in one local engine (see runner).
    """

    model_name: str
    source_dialect: str
    target_dialect: str
    joined_dialect: str | None
    source_schema_sql: str
    target_schema_sql: str
    source_count_sql: str
    target_count_sql: str
    source_row_hash_sql: str
    target_row_hash_sql: str
    source_threshold_side_sql: str | None = None
    target_threshold_side_sql: str | None = None
    source_keyed_side_sql: str | None = None
    target_keyed_side_sql: str | None = None
    row_diff_sql: str | None = None
    keyed_diff_sql: str | None = None
    row_hash_diff_sql: str | None = None
    effective_source_filter: str | None = None
    effective_target_filter: str | None = None


def build_reconcile_sql_plan(
    spec: TableReconcileSpec,
    source_columns: list[ColumnSpec],
    target_columns: list[ColumnSpec],
    *,
    window_override: PartitionWindow | dict[str, Any] | str | None = None,
    partition_key_override: str | None = None,
    parallel_degree_override: int | None = None,
) -> ReconcileSqlPlan:
    """Render every tier's SQL for one model using spec.source_dialect / target_dialect.

    source_columns and target_columns must be aligned pair by pair (as after Tier 1).
    """
    src_d = normalize_dialect(spec.source_dialect)
    tgt_d = normalize_dialect(spec.target_dialect)
    joined = src_d if src_d == tgt_d else None
    col_map_lower = {k.lower(): v for k, v in spec.column_mapping.items()}
    tgt_join = [col_map_lower.get(k.lower(), k) for k in spec.join_columns]
    has_thr = bool(threshold_column_pairs(spec, source_columns, target_columns))
    eff_dop = (
        parallel_degree_override if parallel_degree_override is not None else spec.parallel_degree
    )
    eff_src_flt, eff_tgt_flt = resolve_effective_filters(
        spec,
        source_dialect=src_d,
        target_dialect=tgt_d,
        source_columns=source_columns,
        target_columns=target_columns,
        partition_key_override=partition_key_override,
        window_override=window_override,
    )

    def _multiset(side: Side) -> str:
        table = spec.source_table if side == "source" else spec.target_table
        flt = eff_src_flt if side == "source" else eff_tgt_flt
        return build_row_hash_multiset_query(
            table,
            source_columns if side == "source" else target_columns,
            dialect=src_d if side == "source" else tgt_d,
            drop_columns=spec.drop_columns,
            threshold_columns=spec.threshold_columns,
            filter_sql=flt,
            algorithm=spec.hash_algorithm,
            hash_expression_override=spec.hash_expression_override,
            oracle_empty_as_null=spec.oracle_empty_as_null,
            preserve_order=True,
            parallel_degree=eff_dop,
        )

    def _side(builder: Any, side: Side) -> str:
        return builder(
            spec,
            source_columns,
            target_columns,
            side,
            filter_sql_override=eff_src_flt if side == "source" else eff_tgt_flt,
            parallel_degree=eff_dop,
        )

    return ReconcileSqlPlan(
        model_name=spec.model_name,
        source_dialect=src_d,
        target_dialect=tgt_d,
        joined_dialect=joined,
        source_schema_sql=build_schema_introspection_query(spec.source_table, src_d),
        target_schema_sql=build_schema_introspection_query(spec.target_table, tgt_d),
        source_count_sql=build_count_and_aggregates_query(
            spec.source_table,
            source_columns,
            dialect=src_d,
            join_columns=spec.join_columns,
            drop_columns=spec.drop_columns,
            filter_sql=eff_src_flt,
            parallel_degree=eff_dop,
        ),
        target_count_sql=build_count_and_aggregates_query(
            spec.target_table,
            target_columns,
            dialect=tgt_d,
            join_columns=tgt_join,
            drop_columns=spec.drop_columns,
            filter_sql=eff_tgt_flt,
            parallel_degree=eff_dop,
        ),
        source_row_hash_sql=_multiset("source"),
        target_row_hash_sql=_multiset("target"),
        source_threshold_side_sql=(
            _side(build_threshold_side_query, "source") if has_thr else None
        ),
        target_threshold_side_sql=(
            _side(build_threshold_side_query, "target") if has_thr else None
        ),
        source_keyed_side_sql=(
            _side(build_keyed_side_query, "source") if spec.join_columns else None
        ),
        target_keyed_side_sql=(
            _side(build_keyed_side_query, "target") if spec.join_columns else None
        ),
        row_diff_sql=(
            build_row_hash_threshold_diff_query(
                spec,
                source_columns,
                target_columns,
                dialect=joined,
                source_filter_override=eff_src_flt,
                target_filter_override=eff_tgt_flt,
                parallel_degree=eff_dop,
            )
            if joined and has_thr
            else None
        ),
        keyed_diff_sql=(
            build_keyed_diff_query(
                spec,
                source_columns,
                target_columns,
                dialect=joined,
                source_filter_override=eff_src_flt,
                target_filter_override=eff_tgt_flt,
                parallel_degree=eff_dop,
            )
            if joined and spec.join_columns
            else None
        ),
        row_hash_diff_sql=(
            build_row_hash_multiset_diff_query(
                spec,
                source_columns,
                target_columns,
                dialect=joined,
                source_filter_override=eff_src_flt,
                target_filter_override=eff_tgt_flt,
                parallel_degree=eff_dop,
            )
            if joined and not has_thr
            else None
        ),
        effective_source_filter=eff_src_flt,
        effective_target_filter=eff_tgt_flt,
    )
