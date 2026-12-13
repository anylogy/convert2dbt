"""Cross-dialect canonical column serialization and deterministic row hashing.

Encoding contract (identical in every dialect, so source and target hash the same):

* NULL serializes to NULL_SENTINEL.
* A non-NULL value serializes to ``'v:' + escape(text)``, so no real value can equal the
  sentinel. ``escape`` maps ``^`` to ``^^`` and ``|`` to ``^p``, so the ``|`` row delimiter
  never occurs inside a value and the concatenated payload is injective.
* DECIMAL uses an exact fixed-scale decimal cast (never DOUBLE). Negative zero folds to zero.
* VARCHAR text is kept exact. Only blank-padded CHAR columns lose trailing pad (RTRIM).
* Zone-aware timestamps render as their UTC wall clock; plain timestamps render as stored.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Literal

from inf2dbt.convert.expr_translator import normalize_dialect

NULL_SENTINEL = "_null_recon_"
VALUE_PREFIX = "v:"
HashAlgorithm = Literal["sha256", "md5", "ora_hash"]

_PRECISION_SCALE_RE = re.compile(r"\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)")
_FIXED_CHAR_TYPES = frozenset(
    {"CHAR", "NCHAR", "CHARACTER", "NATIONAL CHARACTER", "NATIONAL CHAR", "BPCHAR"}
)


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    logical_type: str
    scale: int | None = None
    nullable: bool = True
    raw_type: str = ""


def unquote_identifier(identifier: str) -> str:
    """Strip SQL identifier quotes (\"\", [], ``) for unnormalized sorting."""
    s = identifier.strip()
    if len(s) >= 2 and (
        (s[0] == '"' and s[-1] == '"')
        or (s[0] == "[" and s[-1] == "]")
        or (s[0] == "`" and s[-1] == "`")
    ):
        return s[1:-1]
    return s


def quote_identifier(identifier: str, dialect: str = "duckdb") -> str:
    """Safely quote an identifier for the target SQL dialect."""
    raw = unquote_identifier(identifier)
    d = normalize_dialect(dialect)
    if d == "spark":
        return f"`{raw.replace('`', '``')}`"
    return f'"{raw.replace(chr(34), chr(34) * 2)}"'


def normalize_logical_type(raw_type: str) -> tuple[str, int | None]:
    """Map database-specific datatype names into canonical reconciliation logical types."""
    cleaned = (raw_type or "").strip().upper()
    scale: int | None = None
    ps_match = _PRECISION_SCALE_RE.search(cleaned)
    if ps_match and ps_match.group(2) is not None:
        scale = int(ps_match.group(2))

    base = _PRECISION_SCALE_RE.sub("", cleaned).strip()

    if any(k in base for k in ("TIMESTAMP", "DATETIME")):
        return "TIMESTAMP", None
    if base == "DATE":
        return "DATE", None
    if any(k in base for k in ("BOOL",)):
        return "BOOLEAN", None
    if any(k in base for k in ("ARRAY", "LIST")):
        return "ARRAY", None
    if "JSON" in base:
        return "JSON", None
    if any(k in base for k in ("FLOAT", "DOUBLE", "REAL", "BINARY_DOUBLE", "BINARY_FLOAT")):
        return "FLOAT", scale
    if any(k in base for k in ("DECIMAL", "NUMERIC", "NUMBER", "DEC")):
        if scale == 0 and ps_match is not None and ps_match.group(2) is not None:
            return "INTEGER", 0
        return "DECIMAL", scale
    if any(k in base for k in ("INT", "BIGINT", "SMALLINT", "TINYINT", "HUGEINT", "BYTEINT")):
        return "INTEGER", 0
    return "STRING", None


def sort_canonical_columns(columns: Iterable[ColumnSpec]) -> list[ColumnSpec]:
    """Sort columns by unnormalized, case-insensitive identifier name (Lakebridge #2195)."""
    return sorted(columns, key=lambda c: unquote_identifier(c.name).lower())


def _varchar_type(d: str) -> str:
    """Return a string cast target that is valid in the dialect."""
    if d == "spark":
        return "STRING"
    if d == "oracle":
        return "VARCHAR2(4000)"
    if d in ("teradata", "tsql", "db2"):
        return "VARCHAR(4000)"
    return "VARCHAR"


def _is_fixed_char(raw_type: str) -> bool:
    """True for blank-padded CHAR/NCHAR/CHARACTER/BPCHAR types (not VARCHAR or CHAR VARYING)."""
    base = _PRECISION_SCALE_RE.sub("", (raw_type or "").strip().upper()).strip()
    return "VAR" not in base and base in _FIXED_CHAR_TYPES


def _decimal_zero_literal(scale: int) -> str:
    return "0" if scale <= 0 else "0." + "0" * scale


def _exact_decimal_text(ref: str, d: str, scale: int) -> str:
    """Exact fixed-scale decimal text (half away from zero rounding), -0 folded to 0."""
    scale = max(0, min(scale, 37))
    zero = _decimal_zero_literal(scale)
    if d == "oracle":
        num = f"CAST({ref} AS NUMBER(38, {scale}))"
        mask = "FM" + "9" * (37 - scale) + "0" + ("." + "0" * scale if scale else "")
        text = f"TO_CHAR({num}, '{mask}')"
    else:
        dec_type = "NUMERIC" if d == "postgres" else "DECIMAL"
        num = f"CAST({ref} AS {dec_type}(38, {scale}))"
        text = f"CAST({num} AS {_varchar_type(d)})"
        if d == "teradata":
            # Teradata pads numeric-to-character casts with leading blanks.
            text = f"TRIM({text})"
    return f"CASE WHEN {num} = 0 THEN '{zero}' ELSE {text} END"


def _float_text(ref: str, d: str, scale: int) -> str:
    """Fixed-scale text for approximate FLOAT/DOUBLE values, -0 folded to 0."""
    scale = max(0, min(scale, 37))
    zero = _decimal_zero_literal(scale)
    if d == "duckdb":
        x = f"CAST({ref} AS DOUBLE)"
        r = f"ROUND({x}, {scale})"
        return (
            f"CASE WHEN ISNAN({x}) THEN 'NaN' "
            f"WHEN ISINF({x}) THEN CASE WHEN {x} > 0 THEN 'Infinity' ELSE '-Infinity' END "
            f"WHEN {r} = 0 THEN '{zero}' "
            f"ELSE PRINTF('%.{scale}f', {r}) END"
        )
    if d == "postgres":
        r = f"ROUND(CAST({ref} AS NUMERIC), {scale})"
        return f"CASE WHEN {r} = 0 THEN '{zero}' ELSE CAST({r} AS VARCHAR) END"
    return _exact_decimal_text(ref, d, scale)


def _encode_value(value_text: str, null_condition: str, d: str) -> str:
    """Encode one column value so the '|'-joined row payload is injective.

    A non-backslash escape keeps the SQL literal identical in every dialect (Spark and MySQL
    treat backslash as an escape inside string literals).
    """
    replace_fn = "OREPLACE" if d == "teradata" else "REPLACE"
    escaped = f"{replace_fn}({replace_fn}({value_text}, '^', '^^'), '|', '^p')"
    if d == "tsql":
        prefixed = f"CONCAT('{VALUE_PREFIX}', {escaped})"
    else:
        prefixed = f"'{VALUE_PREFIX}' || {escaped}"
    return f"CASE WHEN {null_condition} THEN '{NULL_SENTINEL}' ELSE {prefixed} END"


_TZ_AWARE_MARKERS = (
    "WITH TIME ZONE",
    "WITH LOCAL TIME ZONE",
    "TIMESTAMPTZ",
    "TIMESTAMP_TZ",
    "TIMESTAMP_LTZ",
    "DATETIMEOFFSET",
)
_TS_FMT_ISO = "YYYY-MM-DD HH24:MI:SS"


def is_tz_aware_type(raw_type: str, dialect: str = "duckdb") -> bool:
    """True when a TIMESTAMP column stores an instant (zone-aware), not a wall-clock value.

    Spark's plain TIMESTAMP is session-local (LTZ); only TIMESTAMP_NTZ is a wall-clock value.
    """
    t = " ".join((raw_type or "").upper().split())
    if any(m in t for m in _TZ_AWARE_MARKERS):
        return True
    return (
        normalize_dialect(dialect) == "spark" and t.startswith("TIMESTAMP") and "NTZ" not in t
    )


def _timestamp_text(ref: str, d: str, tz_aware: bool) -> str:
    """Text 'YYYY-MM-DD HH:MM:SS.ffffff' of a timestamp.

    Zone-aware values (TIMESTAMPTZ and equivalents) render as their UTC wall clock, so the
    session time zone never changes the text. Plain timestamps render as stored, with no
    zone conversion (a conversion would shift them by the session time zone).
    """
    if d == "duckdb":
        if tz_aware:
            return f"STRFTIME(TIMEZONE('UTC', CAST({ref} AS TIMESTAMPTZ)), '%Y-%m-%d %H:%M:%S.%f')"
        return f"STRFTIME(CAST({ref} AS TIMESTAMP), '%Y-%m-%d %H:%M:%S.%f')"
    if d == "postgres":
        value = f"({ref} AT TIME ZONE 'UTC')" if tz_aware else f"CAST({ref} AS TIMESTAMP)"
        return f"TO_CHAR({value}, '{_TS_FMT_ISO}.US')"
    if d == "oracle":
        value = f"SYS_EXTRACT_UTC({ref})" if tz_aware else f"CAST({ref} AS TIMESTAMP(6))"
        return f"TO_CHAR({value}, '{_TS_FMT_ISO}.FF6')"
    if d == "teradata":
        value = f"({ref} AT TIME ZONE 'GMT')" if tz_aware else f"CAST({ref} AS TIMESTAMP(6))"
        return f"TO_CHAR({value}, '{_TS_FMT_ISO}.FF6')"
    if d == "spark":
        value = f"TO_UTC_TIMESTAMP({ref}, CURRENT_TIMEZONE())" if tz_aware else ref
        return f"DATE_FORMAT({value}, 'yyyy-MM-dd HH:mm:ss.SSSSSS')"
    if d == "trino":
        value = f"AT_TIMEZONE({ref}, 'UTC')" if tz_aware else f"CAST({ref} AS TIMESTAMP(6))"
        return f"DATE_FORMAT({value}, '%Y-%m-%d %H:%i:%s.%f')"
    if d == "tsql":
        value = f"SWITCHOFFSET({ref}, '+00:00')" if tz_aware else ref
        return f"FORMAT({value}, 'yyyy-MM-dd HH:mm:ss.ffffff')"
    return f"CAST({ref} AS {_varchar_type(d)})"


def _value_text(col: ColumnSpec, ref: str, d: str, default_decimal_scale: int) -> str:
    """Dialect-specific deterministic text of a non-NULL column value."""
    ltype = col.logical_type.upper()
    vc = _varchar_type(d)

    if ltype == "STRING":
        text = f"CAST({ref} AS {vc})"
        return f"RTRIM({text})" if _is_fixed_char(col.raw_type) else text

    if ltype == "INTEGER":
        if d == "oracle":
            return f"TO_CHAR({ref})"
        return f"CAST({ref} AS {vc})"

    if ltype == "DECIMAL":
        scale = col.scale if col.scale is not None else default_decimal_scale
        return _exact_decimal_text(ref, d, scale)

    if ltype == "FLOAT":
        scale = col.scale if col.scale is not None else default_decimal_scale
        return _float_text(ref, d, scale)

    if ltype == "DATE":
        if d == "duckdb":
            return f"STRFTIME(CAST({ref} AS DATE), '%Y-%m-%d')"
        if d in ("postgres", "oracle", "teradata"):
            return f"TO_CHAR(CAST({ref} AS DATE), 'YYYY-MM-DD')"
        if d in ("spark", "trino"):
            return f"DATE_FORMAT(CAST({ref} AS DATE), 'yyyy-MM-dd')"
        return f"CAST(CAST({ref} AS DATE) AS {vc})"

    if ltype == "TIMESTAMP":
        return _timestamp_text(ref, d, is_tz_aware_type(col.raw_type, d))

    if ltype == "BOOLEAN":
        return f"CASE WHEN {ref} THEN 'true' ELSE 'false' END"

    if ltype == "ARRAY":
        if d == "duckdb":
            return f"CAST(LIST_SORT({ref}) AS VARCHAR)"
        if d == "spark":
            return f"TO_JSON(ARRAY_SORT({ref}))"
        if d == "trino":
            return f"JSON_FORMAT(CAST(ARRAY_SORT({ref}) AS JSON))"
        return f"CAST({ref} AS {vc})"

    if ltype == "JSON":
        if d == "duckdb":
            return f"CAST(CAST({ref} AS JSON) AS VARCHAR)"
        return f"TRIM(CAST({ref} AS {vc}))"

    return f"CAST({ref} AS {vc})"


def canonicalize_column_expr(
    col: ColumnSpec,
    dialect: str = "duckdb",
    *,
    table_alias: str | None = None,
    oracle_empty_as_null: bool = False,
    default_decimal_scale: int = 6,
) -> str:
    """Build a dialect-specific, never-NULL SQL expression that serializes one column."""
    d = normalize_dialect(dialect)
    q_col = quote_identifier(col.name, d)
    ref = f"{table_alias}.{q_col}" if table_alias else q_col
    text = _value_text(col, ref, d, default_decimal_scale)
    null_condition = f"{ref} IS NULL"
    if oracle_empty_as_null and col.logical_type.upper() == "STRING":
        null_condition = f"({ref} IS NULL OR {text} = '')"
    return _encode_value(text, null_condition, d)


def _concat_parts(parts: list[str], d: str) -> str:
    if d in ("oracle", "teradata"):
        return " || '|' || ".join(parts)
    return f"CONCAT_WS('|', {', '.join(parts)})"


def build_key_encoding_expression(
    columns: Iterable[ColumnSpec],
    dialect: str = "duckdb",
    *,
    table_alias: str | None = None,
) -> str:
    """Never-NULL, injective text of a (possibly composite) key, in the given column order.

    Uses the same escaped value encoding and NULL marker as the row hash, so ('a|b', 'c')
    and ('a', 'b|c') differ, a NULL key part is a distinct value, and source and target
    engines produce identical text for equal keys.
    """
    d = normalize_dialect(dialect)
    parts = [canonicalize_column_expr(c, d, table_alias=table_alias) for c in columns]
    if not parts:
        return f"'{NULL_SENTINEL}'"
    if len(parts) == 1:
        return parts[0]
    return _concat_parts(parts, d)


def build_row_hash_expression(
    columns: Iterable[ColumnSpec],
    dialect: str = "duckdb",
    *,
    table_alias: str | None = None,
    algorithm: HashAlgorithm = "sha256",
    hash_expression_override: str | None = None,
    oracle_empty_as_null: bool = False,
    preserve_order: bool = False,
) -> str:
    """Build deterministic cross-dialect row hash SQL over canonicalized columns.

    Columns are sorted by name unless preserve_order is set. Set preserve_order when source
    and target column lists are already aligned pair by pair (for example after a
    column_mapping rename), so both sides concatenate in the same order.
    """
    d = normalize_dialect(dialect)
    ordered = list(columns) if preserve_order else sort_canonical_columns(columns)
    if not ordered:
        return f"'{NULL_SENTINEL}'"

    parts = [
        canonicalize_column_expr(
            c,
            d,
            table_alias=table_alias,
            oracle_empty_as_null=oracle_empty_as_null,
        )
        for c in ordered
    ]

    concat_expr = _concat_parts(parts, d)

    if hash_expression_override:
        return hash_expression_override.replace("{payload}", concat_expr)

    if algorithm == "ora_hash":
        if d != "oracle":
            raise ValueError(
                f"Hash algorithm 'ora_hash' is only supported for dialect 'oracle' (got '{d}')."
            )
        return f"ORA_HASH({concat_expr})"

    if d == "duckdb":
        fn = "sha256" if algorithm == "sha256" else "md5"
        return f"{fn}({concat_expr})"
    if d == "postgres":
        if algorithm == "md5":
            return f"md5({concat_expr})"
        return f"encode(digest({concat_expr}, 'sha256'), 'hex')"
    if d == "spark":
        if algorithm == "md5":
            return f"md5({concat_expr})"
        return f"sha2({concat_expr}, 256)"
    if d == "trino":
        fn = "sha256" if algorithm == "sha256" else "md5"
        # to_hex returns upper case; every other engine returns lower-case hex.
        return f"LOWER(to_hex({fn}(to_utf8({concat_expr}))))"
    if d == "oracle":
        alg = "SHA256" if algorithm == "sha256" else "MD5"
        return f"LOWER(RAWTOHEX(STANDARD_HASH({concat_expr}, '{alg}')))"
    if d == "teradata":
        return f"HASHROW({concat_expr})"
    return f"md5({concat_expr})"
