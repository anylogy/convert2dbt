"""Custom sqlglot Parser and Generator dialects for Oracle Data Integrator 12c.

Owns:
- OdiOracleDialect(Oracle): source parser extending Oracle legacy type keywords
  (LONG, NCLOB, ROWID, UROWID, XMLTYPE, SDO_GEOMETRY, ANYDATA) while preserving
  Oracle (+) outer-join marks (Column(..., join_mark=True)).
- OracleExadata19c(Oracle): single target generator for Oracle Exadata 19c SQL
  (STANDARD_HASH MD5, sized VARCHAR2(4000), XMLTYPE, SDO_GEOMETRY, ANYDATA).
- DuckDBLocal(DuckDB): single target generator for local development and parity
  testing on DuckDB.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import TYPE_CHECKING

from sqlglot import Dialect, exp
from sqlglot.dialects.duckdb import DuckDB
from sqlglot.dialects.oracle import Oracle
from sqlglot.tokens import TokenType

from odi2dbt.core.strict_yaml import normalize_dialect

if TYPE_CHECKING:
    from odi2dbt.models.ir import AttributeIR

_NUMERIC_DT_RE = re.compile(
    r"^(NUMBER|NUMERIC|DECIMAL|DEC)(?:\s*\(\s*(\*|\d+)\s*(?:,\s*(-?\d+)\s*)?\))?$"
)
_PAREN_INT_RE = re.compile(r"\(\s*(\d+)\s*\)")
_TZ_TIMESTAMP_ALIASES = frozenset({"TIMESTAMPTZ", "TIMESTAMP_TZ", "DATETIMEOFFSET"})
_LTZ_TIMESTAMP_ALIASES = frozenset({"TIMESTAMP_LTZ", "TIMESTAMPLTZ"})


@dataclass(frozen=True)
class TargetTypeResolution:
    """Result of mapping an ODI attribute datatype to a target SQL dialect."""

    sql_type: str | None
    lossy_reason: str | None = None
    overridden: bool = False


def _norm_dialect(dialect: str | None) -> str:
    return normalize_dialect(dialect)


def resolve_target_datatype(
    attr: AttributeIR,
    target_dialect: str,
    *,
    source_dialect: str = "oracle",
    override_type: str | None = None,
    allow_lossy_fallback: bool = False,
) -> TargetTypeResolution:
    """Resolve the target SQL datatype for an ODI attribute, flagging lossy conversions.

    Lossless mappings return ``TargetTypeResolution(sql_type=..., lossy_reason=None)``.
    Lossy conversions (such as ``TIMESTAMP WITH [LOCAL] TIME ZONE`` off-Oracle or
    unconstrained ``NUMBER`` on fixed-scale targets like DuckDB/Snowflake/Spark) return
    ``sql_type=None`` with a ``lossy_reason`` hinting ``type_overrides`` unless an
    explicit ``override_type`` is provided or ``allow_lossy_fallback=True`` (used only
    for non-cast source stub metadata in ``sources.yml``).
    """
    if override_type is not None:
        return TargetTypeResolution(sql_type=override_type.strip(), overridden=True)

    raw = attr.datatype
    if not raw:
        return TargetTypeResolution(None)

    dt = " ".join(raw.upper().split())
    tgt = _norm_dialect(target_dialect)
    src = _norm_dialect(source_dialect)
    length, scale = attr.length, attr.scale

    if any(k in dt for k in ("CLOB", "TEXT", "LONG", "XML")):
        return TargetTypeResolution(
            {"oracle": "clob", "spark": "string", "hive": "string"}.get(tgt, "varchar")
        )

    if "CHAR" in dt or "STRING" in dt:
        if length is None:
            m_len = _PAREN_INT_RE.search(dt)
            if m_len:
                length = int(m_len.group(1))
        base_dt = dt.split("(")[0].strip()
        fixed = base_dt in ("CHAR", "NCHAR")
        if tgt in ("spark", "hive"):
            return TargetTypeResolution("string")
        if tgt == "oracle":
            base = "char" if fixed else "varchar2"
            return TargetTypeResolution(f"{base}({length})" if length else base)
        base = "char" if fixed else "varchar"
        return TargetTypeResolution(f"{base}({length})" if length else "varchar")

    num_match = _NUMERIC_DT_RE.match(dt)
    if num_match:
        prec_tok, scale_tok = num_match.group(2), num_match.group(3)
        inline_len = int(prec_tok) if (prec_tok and prec_tok != "*") else None
        inline_scale = int(scale_tok) if scale_tok is not None else None
        eff_len = inline_len if inline_len is not None else length
        eff_scale = inline_scale if inline_scale is not None else scale

        if eff_scale is not None and eff_scale < 0:
            if allow_lossy_fallback:
                fb = "number" if tgt == "oracle" else ("numeric" if tgt == "postgres" else "decimal(38, 0)")
                return TargetTypeResolution(fb)
            return TargetTypeResolution(
                None,
                lossy_reason=(
                    f"'{raw}' has negative scale ({eff_scale}) which cannot be cast portably "
                    f"on {target_dialect}; set type_overrides in overrides.yml"
                ),
            )

        if tgt == "oracle":
            if eff_len is not None:
                return TargetTypeResolution(f"number({eff_len}, {eff_scale or 0})")
            if eff_scale is not None:
                if eff_scale <= 38:
                    return TargetTypeResolution(f"number(38, {eff_scale})")
                if allow_lossy_fallback:
                    return TargetTypeResolution("number")
                return TargetTypeResolution(
                    None,
                    lossy_reason=(
                        f"'{raw}' scale ({eff_scale}) exceeds 38 digits; "
                        "set type_overrides in overrides.yml"
                    ),
                )
            return TargetTypeResolution("number")

        if tgt == "postgres":
            if eff_len is None and eff_scale is None:
                return TargetTypeResolution("numeric")
            if eff_len is None and eff_scale is not None:
                if eff_scale <= 38:
                    return TargetTypeResolution(f"decimal(38, {eff_scale})")
                if allow_lossy_fallback:
                    return TargetTypeResolution("numeric")
                return TargetTypeResolution(
                    None,
                    lossy_reason=(
                        f"'{raw}' scale ({eff_scale}) exceeds 38 digits; "
                        "set type_overrides in overrides.yml"
                    ),
                )
            assert eff_len is not None
            if eff_scale is not None and eff_scale > eff_len:
                if allow_lossy_fallback:
                    return TargetTypeResolution("numeric")
                return TargetTypeResolution(
                    None,
                    lossy_reason=(
                        f"'{raw}' scale ({eff_scale}) exceeds precision ({eff_len}); "
                        "set type_overrides in overrides.yml"
                    ),
                )
            return TargetTypeResolution(f"decimal({eff_len}, {eff_scale or 0})")

        if eff_len is None and eff_scale is None:
            if allow_lossy_fallback:
                return TargetTypeResolution("decimal(38, 10)")
            return TargetTypeResolution(
                None,
                lossy_reason=(
                    f"unconstrained '{raw}' has no precision/scale and cannot be mapped losslessly "
                    f"to {target_dialect} (decimal(38, 10) cuts fractional digits past 10 and caps "
                    "integers at 28 digits); set type_overrides in overrides.yml "
                    "(for example 'decimal(38, 10)', 'decimal(18, 0)', or 'double')"
                ),
            )
        if eff_len is None and eff_scale is not None:
            if eff_scale <= 38:
                return TargetTypeResolution(f"decimal(38, {eff_scale})")
            if allow_lossy_fallback:
                return TargetTypeResolution("decimal(38, 10)")
            return TargetTypeResolution(
                None,
                lossy_reason=(
                    f"'{raw}' scale ({eff_scale}) exceeds {target_dialect} 38-digit decimal limit; "
                    "set type_overrides in overrides.yml"
                ),
            )
        assert eff_len is not None
        if eff_len > 38:
            if allow_lossy_fallback:
                return TargetTypeResolution(f"decimal(38, {min(eff_scale or 0, 38)})")
            return TargetTypeResolution(
                None,
                lossy_reason=(
                    f"'{raw}' precision ({eff_len}) exceeds {target_dialect} 38-digit decimal limit; "
                    "set type_overrides in overrides.yml"
                ),
            )
        if eff_scale is not None and eff_scale > eff_len:
            if allow_lossy_fallback:
                return TargetTypeResolution("decimal(38, 10)")
            return TargetTypeResolution(
                None,
                lossy_reason=(
                    f"'{raw}' scale ({eff_scale}) exceeds precision ({eff_len}), which "
                    f"{target_dialect} rejects; set type_overrides in overrides.yml"
                ),
            )
        return TargetTypeResolution(f"decimal({eff_len}, {eff_scale or 0})")

    if dt in ("INTEGER", "INT", "SMALLINT", "BIGINT", "TINYINT"):
        return TargetTypeResolution(
            "number" if tgt == "oracle" else ("bigint" if dt == "BIGINT" else "integer")
        )

    if dt in ("FLOAT", "DOUBLE", "BINARY_DOUBLE", "BINARY_FLOAT", "REAL", "DOUBLE PRECISION"):
        return TargetTypeResolution("binary_double" if tgt == "oracle" else "double")

    if (
        dt.startswith("TIMESTAMP")
        or dt in _TZ_TIMESTAMP_ALIASES
        or dt in _LTZ_TIMESTAMP_ALIASES
    ):
        frac_match = _PAREN_INT_RE.search(dt)
        frac = int(frac_match.group(1)) if frac_match else None

        if "LOCAL TIME ZONE" in dt or dt in _LTZ_TIMESTAMP_ALIASES:
            if tgt == "oracle":
                ts = (
                    f"timestamp({frac}) with local time zone"
                    if frac is not None
                    else "timestamp with local time zone"
                )
                return TargetTypeResolution(ts)
            if src == tgt == "snowflake":
                return TargetTypeResolution(
                    f"timestamp_ltz({frac})" if frac is not None else "timestamp_ltz"
                )
            if allow_lossy_fallback:
                return TargetTypeResolution("timestamptz")
            return TargetTypeResolution(
                None,
                lossy_reason=(
                    f"'{raw}' depends on database/session local time zone semantics that are lost "
                    f"on {target_dialect} (plain timestamp drops time zone); set type_overrides in "
                    "overrides.yml (for example 'timestamptz' if UTC-normalized instants are intended)"
                ),
            )

        if "WITHOUT TIME ZONE" not in dt and ("TIME ZONE" in dt or dt in _TZ_TIMESTAMP_ALIASES):
            if tgt == "oracle":
                ts = (
                    f"timestamp({frac}) with time zone"
                    if frac is not None
                    else "timestamp with time zone"
                )
                return TargetTypeResolution(ts)
            if src == tgt and tgt in ("postgres", "duckdb"):
                return TargetTypeResolution(
                    f"timestamptz({frac})"
                    if (frac is not None and tgt == "postgres")
                    else "timestamptz"
                )
            if src == tgt == "snowflake":
                return TargetTypeResolution(
                    f"timestamp_tz({frac})" if frac is not None else "timestamp_tz"
                )
            if src == tgt == "trino":
                return TargetTypeResolution(
                    f"timestamp({frac}) with time zone"
                    if frac is not None
                    else "timestamp with time zone"
                )
            if allow_lossy_fallback:
                return TargetTypeResolution("timestamptz")
            return TargetTypeResolution(
                None,
                lossy_reason=(
                    f"'{raw}' preserves per-row time zone offset/region that is lost on "
                    f"{target_dialect} (plain timestamp drops the zone and timestamptz normalizes "
                    "to UTC); set type_overrides in overrides.yml (for example 'timestamptz' if "
                    "UTC-normalized instants are intended)"
                ),
            )

        if tgt == "oracle":
            return TargetTypeResolution(f"timestamp({frac})" if frac is not None else "timestamp")
        if frac is not None and frac > 6 and tgt in ("duckdb", "postgres", "bigquery"):
            if allow_lossy_fallback:
                return TargetTypeResolution("timestamp")
            return TargetTypeResolution(
                None,
                lossy_reason=(
                    f"'{raw}' has {frac} fractional second digits that {target_dialect} plain "
                    "timestamp truncates to 6 digits; set type_overrides in overrides.yml "
                    "(for example 'timestamp_ns' or 'timestamp')"
                ),
            )
        return TargetTypeResolution("timestamp")

    if dt == "DATE":
        # Oracle DATE has a time of day.
        if src == "oracle" and tgt != "oracle":
            return TargetTypeResolution("timestamp")
        return TargetTypeResolution("date")

    if dt in ("BOOLEAN", "BOOL"):
        return TargetTypeResolution("boolean")

    return TargetTypeResolution(None)


def sql_datatype(
    attr: AttributeIR,
    target_dialect: str,
    *,
    source_dialect: str = "oracle",
    override_type: str | None = None,
    allow_lossy_fallback: bool = False,
) -> str | None:
    """Target column type for an ODI attribute; None when unknown or lossy without override."""
    return resolve_target_datatype(
        attr,
        target_dialect,
        source_dialect=source_dialect,
        override_type=override_type,
        allow_lossy_fallback=allow_lossy_fallback,
    ).sql_type


class OdiOracleDialect(Oracle):
    """Oracle source dialect for ODI 12c expressions with legacy Oracle type keywords."""

    class Tokenizer(Oracle.Tokenizer):
        KEYWORDS = {
            **Oracle.Tokenizer.KEYWORDS,
            # Oracle LONG is a legacy character LOB, not a 64-bit integer.
            "LONG": TokenType.TEXT,
            "NCLOB": TokenType.TEXT,
            "ROWID": TokenType.VARCHAR,
            "UROWID": TokenType.VARCHAR,
            "XMLTYPE": TokenType.XML,
            "SDO_GEOMETRY": TokenType.GEOMETRY,
            "ANYDATA": TokenType.VARIANT,
        }


def _oracle_md5_sql(gen: Oracle.Generator, expression: exp.MD5) -> str:
    arg = gen.sql(expression, "this")
    return f"LOWER(RAWTOHEX(STANDARD_HASH({arg}, 'MD5')))"


class OracleExadata19c(Oracle):
    """Single owner for Oracle Exadata 19c SQL emission."""

    class Generator(Oracle.Generator):
        TYPE_MAPPING = {
            **Oracle.Generator.TYPE_MAPPING,
            exp.DataType.Type.XML: "XMLTYPE",
            exp.DataType.Type.GEOMETRY: "SDO_GEOMETRY",
            exp.DataType.Type.VARIANT: "ANYDATA",
        }

        TRANSFORMS = {
            **Oracle.Generator.TRANSFORMS,
            exp.MD5: _oracle_md5_sql,
        }

        def datatype_sql(self, expression: exp.DataType) -> str:
            if expression.this == exp.DataType.Type.VARCHAR and not expression.expressions:
                # Oracle 19c rejects lengthless CAST(... AS VARCHAR2) with ORA-00906.
                return "VARCHAR2(4000)"
            if expression.this == exp.DataType.Type.TIMESTAMPLTZ:
                # Oracle 19c rejects TIMESTAMPLTZ (ORA-00902); exact syntax is TIMESTAMP[(p)] WITH LOCAL TIME ZONE.
                params = self.expressions(expression, flat=True)
                return (
                    f"TIMESTAMP({params}) WITH LOCAL TIME ZONE"
                    if params
                    else "TIMESTAMP WITH LOCAL TIME ZONE"
                )
            return super().datatype_sql(expression)


def _duckdb_to_number_sql(gen: DuckDB.Generator, expression: exp.ToNumber) -> str:
    if expression.args.get("format") is None and expression.args.get("nlsparam") is None:
        return f"CAST({gen.sql(expression, 'this')} AS DECIMAL(38, 10))"
    return gen.tonumber_sql(expression)


class DuckDBLocal(DuckDB):
    """Single owner for DuckDB local development and parity-test SQL emission."""

    class Generator(DuckDB.Generator):
        TRANSFORMS = {
            **DuckDB.Generator.TRANSFORMS,
            exp.ToNumber: _duckdb_to_number_sql,
        }

        def datatype_sql(self, expression: exp.DataType) -> str:
            if expression.this == exp.DataType.Type.DECIMAL:
                params = expression.expressions
                if not params:
                    # DuckDB bare DECIMAL defaults to DECIMAL(18, 3); unconstrained
                    # Oracle NUMBER maps to DECIMAL(38, 10) to avoid silent rounding.
                    return "DECIMAL(38, 10)"
                if isinstance(params[0], exp.DataTypeParam) and isinstance(
                    params[0].this, exp.Star
                ):
                    if len(params) == 1:
                        return "DECIMAL(38, 10)"
                    return f"DECIMAL(38, {self.sql(params[1])})"
            return super().datatype_sql(expression)


def source_read_dialect(dialect: str) -> str | type[Dialect]:
    """Return the sqlglot read dialect for a normalized source dialect name."""
    if dialect == "oracle":
        return OdiOracleDialect
    return dialect


def target_write_dialect(dialect: str) -> str | type[Dialect]:
    """Return the sqlglot write dialect for a normalized target dialect name."""
    if dialect == "oracle":
        return OracleExadata19c
    if dialect == "duckdb":
        return DuckDBLocal
    return dialect
