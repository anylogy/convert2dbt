"""Injection-proof, scale-aware cross-dialect canonical column serialization.

Encoding contract: NULL serializes to 'N'; a non-NULL value serializes to 'V:' + escaped text
('\\' -> '\\\\', '|' -> '\\|'), so the '|'-joined row payload is injective.

Exact numbers (DECIMAL / INTEGER) are cast to DECIMAL(38, scale) with the column's real scale
(callers unify the scale of a source/target pair), never to a fixed 10 decimal places.
Approximate numbers (FLOAT / DOUBLE) serialize exactly (shortest round-trip text); compare
them with a configured threshold when approximate equality is wanted.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Literal

ColumnFamily = Literal["numeric", "float", "char", "varchar", "boolean", "date", "timestamp", "other"]
HashAlgorithm = Literal["sha256", "md5", "ora_hash"]

SUPPORTED_DIALECTS = frozenset({"duckdb", "postgres", "oracle", "teradata", "spark", "hive", "trino", "tsql"})
_PRECISION_SCALE_RE = re.compile(r"\(\s*(\d+)\s*(?:,\s*(-?\d+)\s*)?\)")
_INTEGER_TYPES = ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "UBIGINT", "UINTEGER",
                  "USMALLINT", "UTINYINT", "UHUGEINT", "INT", "INT2", "INT4", "INT8", "BYTEINT")


@dataclass(frozen=True)
class ColumnSpec:
    logical_name: str
    physical_name: str
    raw_type: str
    family: ColumnFamily
    scale: int | None = None


def classify_type_family(raw_type: str) -> ColumnFamily:
    dt = " ".join((raw_type or "").strip().upper().split())
    if not dt:
        return "other"
    if dt.endswith("]") or any(k in dt for k in ("INTERVAL", "ARRAY", "LIST", "STRUCT", "MAP(", "UNION(", "JSON")):
        return "other"
    if "BOOL" in dt:
        return "boolean"
    if "TIMESTAMP" in dt or "DATETIME" in dt:
        return "timestamp"
    if dt == "DATE":
        return "date"
    if any(k in dt for k in ("FLOAT", "DOUBLE", "REAL", "BINARY_DOUBLE", "BINARY_FLOAT")):
        return "float"
    base = _PRECISION_SCALE_RE.sub("", dt).strip()
    if any(k in base for k in ("DEC", "NUM")) or base in _INTEGER_TYPES:
        return "numeric"
    if dt.startswith("CHAR") or dt.startswith("NCHAR") or dt.startswith("BPCHAR"):
        return "varchar" if "VARYING" in dt else "char"
    if any(k in dt for k in ("VARCHAR", "TEXT", "STRING", "CLOB")):
        return "varchar"
    return "other"


def numeric_scale(raw_type: str) -> int | None:
    """Declared scale of an exact numeric type: 0 for integers, s of DECIMAL(p, s), else None."""
    dt = " ".join((raw_type or "").strip().upper().split())
    base = _PRECISION_SCALE_RE.sub("", dt).strip()
    if base in _INTEGER_TYPES:
        return 0
    m = _PRECISION_SCALE_RE.search(dt)
    if m and any(k in base for k in ("DEC", "NUM")):
        return max(0, int(m.group(2) or 0))
    return None


def compatible_families(f1: ColumnFamily, f2: ColumnFamily) -> bool:
    if f1 == f2:
        return True
    return {f1, f2} == {"char", "varchar"}


def check_dialect(dialect: str) -> str:
    d = (dialect or "").strip().lower()
    if d not in SUPPORTED_DIALECTS:
        raise ValueError(f"Unsupported reconcile dialect '{dialect}'; use one of {sorted(SUPPORTED_DIALECTS)}.")
    return d


def quote_ident(ident: str, dialect: str = "duckdb") -> str:
    """Quote one identifier for the dialect, escaping embedded quote characters."""
    d = check_dialect(dialect)
    raw = str(ident)
    if d in ("spark", "hive"):
        return "`" + raw.replace("`", "``") + "`"
    if d == "tsql":
        return "[" + raw.replace("]", "]]") + "]"
    return '"' + raw.replace('"', '""') + '"'


_quote_ident = quote_ident


def _varchar_type(d: str) -> str:
    if d in ("spark", "hive"):
        return "STRING"
    if d == "oracle":
        return "VARCHAR2(4000)"
    if d in ("teradata", "tsql"):
        return "VARCHAR(4000)"
    return "VARCHAR"


def _escape_value_expr(str_expr: str, dialect: str) -> str:
    d = dialect.lower()
    if d == "tsql":
        escaped = f"REPLACE(REPLACE({str_expr}, '\\', '\\\\'), '|', '\\|')"
        return f"'V:' + {escaped}"
    if d in ("spark", "hive"):
        escaped = f"REPLACE(REPLACE({str_expr}, '\\\\', '\\\\\\\\'), '|', '\\\\|')"
        return f"CONCAT('V:', {escaped})"
    escaped = f"REPLACE(REPLACE({str_expr}, '\\', '\\\\'), '|', '\\|')"
    return f"'V:' || {escaped}"


def _canonical_numeric_str(col_ref: str, dialect: str, scale: int) -> str:
    d = dialect.lower()
    scale = max(0, min(int(scale), 37))
    dec_type = f"NUMBER(38, {scale})" if d == "oracle" else f"DECIMAL(38, {scale})"
    zero_norm = (
        f"CASE WHEN CAST({col_ref} AS {dec_type}) = 0 THEN CAST(0 AS {dec_type}) "
        f"ELSE CAST({col_ref} AS {dec_type}) END"
    )
    if d == "oracle":
        mask = "FM" + "9" * (37 - scale) + "0" + ("." + "9" * scale if scale else "")
        return f"RTRIM(TO_CHAR({zero_norm}, '{mask}'), '.')"
    vc = _varchar_type(d)
    as_str = f"TRIM(CAST({zero_norm} AS {vc}))" if d == "teradata" else f"CAST({zero_norm} AS {vc})"
    if scale == 0:
        return as_str
    return f"RTRIM(RTRIM({as_str}, '0'), '.')"


def _canonical_float_str(col_ref: str, dialect: str) -> str:
    d = dialect.lower()
    if d == "oracle":
        return f"CASE WHEN {col_ref} = 0 THEN '0' ELSE TO_CHAR({col_ref}, 'TM9') END"
    vc = _varchar_type(d)
    return f"CASE WHEN {col_ref} = 0 THEN '0' ELSE CAST({col_ref} AS {vc}) END"


def canonical_column_expr(
    col: ColumnSpec,
    *,
    dialect: str = "duckdb",
    table_alias: str | None = None,
    numeric_scale: int | None = None,
) -> str:
    """Build an injection-proof canonical SQL expression ('N' for NULL, 'V:<escaped>' otherwise).

    numeric_scale overrides the column's own scale (used to unify a source/target pair).
    """
    d = check_dialect(dialect)
    ident = quote_ident(col.physical_name, d)
    col_ref = f"{table_alias}.{ident}" if table_alias else ident
    vc = _varchar_type(d)

    if col.family == "boolean":
        return f"CASE WHEN {col_ref} IS NULL THEN 'N' WHEN {col_ref} THEN 'V:true' ELSE 'V:false' END"

    if col.family == "numeric":
        scale = numeric_scale if numeric_scale is not None else col.scale
        if scale is None:
            scale = _default_scale(col.raw_type)
        val_str = _canonical_numeric_str(col_ref, d, scale)
    elif col.family == "float":
        val_str = _canonical_float_str(col_ref, d)
    elif col.family == "char":
        val_str = f"RTRIM(CAST({col_ref} AS {vc}))"
    elif col.family == "date":
        if d == "oracle":
            # Oracle DATE carries a time of day: keep it.
            val_str = f"TO_CHAR({col_ref}, 'YYYY-MM-DD HH24:MI:SS')"
        elif d == "duckdb":
            val_str = f"STRFTIME({col_ref}, '%Y-%m-%d')"
        elif d == "postgres":
            val_str = f"TO_CHAR({col_ref}, 'YYYY-MM-DD')"
        elif d == "tsql":
            val_str = f"CONVERT(VARCHAR(10), {col_ref}, 23)"
        elif d in ("spark", "hive"):
            val_str = f"DATE_FORMAT({col_ref}, 'yyyy-MM-dd')"
        else:
            val_str = f"CAST({col_ref} AS {vc})"
    elif col.family == "timestamp":
        tz_aware = any(m in col.raw_type.upper() for m in ("TIME ZONE", "TIMESTAMPTZ", "TIMESTAMP_TZ", "TIMESTAMP_LTZ"))
        if d == "duckdb":
            val_str = (
                f"STRFTIME(TIMEZONE('UTC', CAST({col_ref} AS TIMESTAMPTZ)), '%Y-%m-%d %H:%M:%S.%f')"
                if tz_aware
                else f"STRFTIME(CAST({col_ref} AS TIMESTAMP), '%Y-%m-%d %H:%M:%S.%f')"
            )
        elif d == "postgres":
            value = f"({col_ref} AT TIME ZONE 'UTC')" if tz_aware else f"CAST({col_ref} AS TIMESTAMP)"
            val_str = f"TO_CHAR({value}, 'YYYY-MM-DD HH24:MI:SS.US')"
        elif d == "oracle":
            value = f"SYS_EXTRACT_UTC({col_ref})" if tz_aware else f"CAST({col_ref} AS TIMESTAMP(6))"
            val_str = f"TO_CHAR({value}, 'YYYY-MM-DD HH24:MI:SS.FF6')"
        elif d in ("spark", "hive"):
            val_str = f"DATE_FORMAT({col_ref}, 'yyyy-MM-dd HH:mm:ss.SSSSSS')"
        else:
            val_str = f"CAST({col_ref} AS {vc})"
    else:
        val_str = f"CAST({col_ref} AS {vc})"

    tagged = _escape_value_expr(val_str, d)
    return f"CASE WHEN {col_ref} IS NULL THEN 'N' ELSE {tagged} END"


def _default_scale(raw_type: str) -> int:
    scale = numeric_scale(raw_type)
    return 18 if scale is None else scale


def canonical_row_payload_expr(
    columns: list[ColumnSpec],
    *,
    dialect: str = "duckdb",
    table_alias: str | None = None,
) -> str:
    """Concatenate sorted logical columns with '|' after per-column framing/escaping."""
    ordered = sorted(columns, key=lambda c: c.logical_name.lower())
    parts = [canonical_column_expr(c, dialect=dialect, table_alias=table_alias) for c in ordered]
    if not parts:
        return "''"
    d = dialect.lower()
    if d == "tsql":
        return " + '|' + ".join(parts)
    if d in ("spark", "hive"):
        return f"CONCAT_WS('|', {', '.join(parts)})"
    return " || '|' || ".join(parts)


def canonical_row_hash_expr(
    columns: list[ColumnSpec],
    *,
    dialect: str = "duckdb",
    table_alias: str | None = None,
    algorithm: HashAlgorithm = "md5",
) -> str:
    """Deterministic row hash over the canonical row payload (sha256, md5, or Oracle ora_hash)."""
    payload = canonical_row_payload_expr(columns, dialect=dialect, table_alias=table_alias)
    d = check_dialect(dialect)
    if algorithm == "ora_hash":
        if d != "oracle":
            raise ValueError(
                f"Hash algorithm 'ora_hash' is only supported for dialect 'oracle' (got '{d}')."
            )
        return f"ORA_HASH({payload})"
    if d == "oracle":
        alg = "SHA256" if algorithm == "sha256" else "MD5"
        return f"LOWER(RAWTOHEX(STANDARD_HASH({payload}, '{alg}')))"
    if d == "duckdb":
        fn = "SHA256" if algorithm == "sha256" else "MD5"
        return f"{fn}({payload})"
    if d == "postgres":
        if algorithm == "sha256":
            return f"ENCODE(DIGEST({payload}, 'sha256'), 'hex')"
        return f"MD5({payload})"
    if d in ("spark", "hive"):
        if algorithm == "sha256":
            return f"SHA2({payload}, 256)"
        return f"MD5({payload})"
    if d == "tsql":
        if algorithm == "sha256":
            return f"CONVERT(VARCHAR(64), HASHBYTES('SHA2_256', {payload}), 2)"
        return f"CONVERT(VARCHAR(32), HASHBYTES('MD5', {payload}), 2)"
    if d == "trino":
        if algorithm == "sha256":
            return f"LOWER(TO_HEX(SHA256(TO_UTF8({payload}))))"
        return f"TO_HEX(MD5(TO_UTF8({payload})))"
    if d == "teradata":
        return f"HASHROW({payload})"
    return f"MD5({payload})"
