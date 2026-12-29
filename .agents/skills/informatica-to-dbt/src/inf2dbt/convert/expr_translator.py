"""Informatica PowerCenter expression and SQL override translator powered by sqlglot."""

from __future__ import annotations

import re
from collections.abc import Collection, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation

import sqlglot
from sqlglot import exp
from sqlglot.errors import ErrorLevel, ParseError, TokenError, UnsupportedError

from inf2dbt.convert.dialects import (
    SECONDS_PER_UNIT,
    UNLOWERED_INFA_NODES,
    InfaAddToDate,
    InfaAddToDateOp,
    InfaCondAgg,
    InfaDateDiff,
    InfaDateDiffOp,
    InfaFirstLastOp,
    InfaPrefixIn,
    InfaReplaceChr,
    InfaReplaceChrOp,
    InfaReplaceStr,
    InfaReplaceStrOp,
    InfaSystimestamp,
    InformaticaDialect,
    target_write_dialect,
)
from inf2dbt.convert.empty_strings import EmptyStringError, rewrite_empty_strings
from inf2dbt.core import escaping
from inf2dbt.core.redaction import redact_secrets
from inf2dbt.models.diagnostics import ConversionDiagnostic

_DIALECT_ALIASES: dict[str, str] = {
    "oracle": "oracle",
    "teradata": "teradata",
    "postgresql": "postgres",
    "postgres": "postgres",
    "duckdb": "duckdb",
    "spark": "spark",
    "sparksql": "spark",
    "trino": "trino",
    "presto": "trino",
    "microsoft sql server": "tsql",
    "sql server": "tsql",
    "tsql": "tsql",
    "db2": "db2",
    "flat file": "oracle",
    "vsam": "oracle",
}

_DATE_PART_MAP: dict[str, str] = {
    "YYYY": "YEAR",
    "YYY": "YEAR",
    "YY": "YEAR",
    "Y": "YEAR",
    "MM": "MONTH",
    "MON": "MONTH",
    "MONTH": "MONTH",
    "DD": "DAY",
    "HH": "HOUR",
    "HH24": "HOUR",
    "MI": "MINUTE",
    "SS": "SECOND",
}

_INFA_TYPE_MAP: dict[str, dict[str, str]] = {
    "postgres": {
        "ntext": "text",
        "string": "varchar",
        "nstring": "varchar",
        "varchar": "varchar",
        "varchar2": "varchar",
        "nvarchar2": "varchar",
        "char": "char",
        "text": "text",
        "integer": "integer",
        "small integer": "smallint",
        "bigint": "bigint",
        "decimal": "numeric",
        "number": "numeric",
        "number(p,s)": "numeric",
        "double": "double precision",
        "float": "double precision",
        "real": "real",
        "date/time": "timestamp",
        # Source DATE (Oracle) carries time of day: keep it.
        "date": "timestamp",
        "datetime": "timestamp",
        "datetime2": "timestamp",
        "smalldatetime": "timestamp",
        "timestamp": "timestamp",
        "binary": "bytea",
    },
    "duckdb": {
        "ntext": "varchar",
        "string": "varchar",
        "nstring": "varchar",
        "varchar": "varchar",
        "varchar2": "varchar",
        "nvarchar2": "varchar",
        "char": "varchar",
        "text": "varchar",
        "integer": "integer",
        "small integer": "smallint",
        "bigint": "bigint",
        "decimal": "decimal",
        "number": "decimal",
        "number(p,s)": "decimal",
        "double": "double",
        "float": "double",
        "real": "float",
        "date/time": "timestamp",
        # Source DATE (Oracle) carries time of day: keep it.
        "date": "timestamp",
        "datetime": "timestamp",
        "datetime2": "timestamp",
        "smalldatetime": "timestamp",
        "timestamp": "timestamp",
        "binary": "blob",
    },
    "oracle": {
        "ntext": "nclob",
        "string": "varchar2(4000)",
        "nstring": "nvarchar2(2000)",
        "varchar": "varchar2(4000)",
        "varchar2": "varchar2(4000)",
        "nvarchar2": "nvarchar2(2000)",
        "text": "clob",
        "char": "char(1)",
        "integer": "number(10)",
        "small integer": "number(5)",
        "bigint": "number(19)",
        "decimal": "number",
        "number": "number",
        "number(p,s)": "number",
        "double": "binary_double",
        "float": "binary_double",
        "real": "binary_float",
        "date/time": "timestamp",
        "date": "date",
        "datetime": "date",
        "datetime2": "timestamp",
        "smalldatetime": "date",
        "timestamp": "timestamp",
        "binary": "blob",
    },
    "teradata": {
        "ntext": "clob character set unicode",
        "string": "varchar(4000)",
        "nstring": "varchar(4000)",
        "varchar": "varchar(4000)",
        "varchar2": "varchar(4000)",
        "nvarchar2": "varchar(4000) character set unicode",
        "char": "char(1)",
        "text": "clob",
        "integer": "integer",
        "small integer": "smallint",
        "bigint": "bigint",
        "decimal": "decimal",
        "number": "decimal",
        "number(p,s)": "decimal",
        "double": "float",
        "float": "float",
        "real": "float",
        "date/time": "timestamp(6)",
        # Source DATE (Oracle) carries time of day: keep it.
        "date": "timestamp(6)",
        "datetime": "timestamp(6)",
        "datetime2": "timestamp(6)",
        "smalldatetime": "timestamp(6)",
        "timestamp": "timestamp(6)",
        "binary": "varbyte(64000)",
    },
    "spark": {
        "ntext": "string",
        "string": "string",
        "nstring": "string",
        "varchar": "string",
        "varchar2": "string",
        "nvarchar2": "string",
        "text": "string",
        "char": "string",
        "integer": "int",
        "small integer": "smallint",
        "bigint": "bigint",
        "decimal": "decimal",
        "number": "decimal",
        "number(p,s)": "decimal",
        "double": "double",
        "float": "double",
        "real": "float",
        "date/time": "timestamp",
        # Source DATE (Oracle) carries time of day: keep it.
        "date": "timestamp",
        "datetime": "timestamp",
        "datetime2": "timestamp",
        "smalldatetime": "timestamp",
        "timestamp": "timestamp",
        "binary": "binary",
    },
    "trino": {
        "ntext": "varchar",
        "string": "varchar",
        "nstring": "varchar",
        "varchar": "varchar",
        "varchar2": "varchar",
        "nvarchar2": "varchar",
        "text": "varchar",
        "char": "varchar",
        "integer": "integer",
        "small integer": "smallint",
        "bigint": "bigint",
        "decimal": "decimal",
        "number": "decimal",
        "number(p,s)": "decimal",
        "double": "double",
        "float": "double",
        "real": "real",
        "date/time": "timestamp",
        # Source DATE (Oracle) carries time of day: keep it.
        "date": "timestamp",
        "datetime": "timestamp",
        "datetime2": "timestamp",
        "smalldatetime": "timestamp",
        "timestamp": "timestamp",
        "binary": "varbinary",
    },
    "tsql": {
        "ntext": "nvarchar(max)",
        "string": "nvarchar(4000)",
        "nstring": "nvarchar(4000)",
        "varchar": "varchar(8000)",
        "varchar2": "varchar(8000)",
        "nvarchar2": "nvarchar(4000)",
        "char": "char(1)",
        "text": "nvarchar(max)",
        "integer": "int",
        "small integer": "smallint",
        "bigint": "bigint",
        "decimal": "decimal",
        "number": "decimal",
        "number(p,s)": "decimal",
        "double": "float",
        "float": "float",
        "real": "real",
        "date/time": "datetime2",
        "date": "datetime2",
        "datetime": "datetime2",
        "datetime2": "datetime2",
        "smalldatetime": "datetime2",
        "timestamp": "datetime2",
        "binary": "varbinary(max)",
    },
}

TODO_MARKER = "TODO(inf2dbt)"
TODO_MARKER_RE = re.compile(r"TODO\(inf2dbt\)", re.IGNORECASE)

_UNCONNECTED_LKP_RE = re.compile(r":LKP\.[A-Za-z_][A-Za-z0-9_]*\s*\(", re.IGNORECASE)
_INFA_VAR_RE = re.compile(r"\$\$([A-Za-z_][A-Za-z0-9_]*)")
_INFA_PM_VAR_RE = re.compile(r"\$(PM[A-Za-z0-9_]+|Param[A-Za-z0-9_]+)", re.IGNORECASE)
_SESSSTARTTIME_RE = re.compile(r"\bSESSSTARTTIME\b", re.IGNORECASE)
_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")

RUN_ID_SQL = "'{{ invocation_id }}'"
RUN_ID_VAR_RE = re.compile(r"\$PMWorkflowRunId\b", re.IGNORECASE)
_RUN_ID_VAR_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_RUN_ID_VAR: ContextVar[str | None] = ContextVar("_RUN_ID_VAR", default=None)


def _validate_run_id_var(run_id_var: str | None) -> str | None:
    if run_id_var is None:
        return None
    cleaned = run_id_var.strip()
    if not cleaned or not _RUN_ID_VAR_NAME_RE.match(cleaned):
        raise ValueError(
            "run_id_var must be a valid dbt var identifier "
            f"(matching [A-Za-z_][A-Za-z0-9_]*), got '{run_id_var}'"
        )
    return cleaned


_SESSION_TIMEZONE: ContextVar[str | None] = ContextVar("_SESSION_TIMEZONE", default=None)


@contextmanager
def use_session_timezone(name: str | None) -> Iterator[None]:
    """Scope the PowerCenter node's time zone, which SESSSTARTTIME needs."""
    token = _SESSION_TIMEZONE.set(name)
    try:
        yield
    finally:
        _SESSION_TIMEZONE.reset(token)


def get_run_id_var() -> str | None:
    """Return the active opt-in numeric run-id dbt var name, or None."""
    return _RUN_ID_VAR.get()


@contextmanager
def use_run_id_var(run_id_var: str | None) -> Iterator[None]:
    """Scope an opt-in numeric run-id dbt var name for $PMWorkflowRunId lowering."""
    token = _RUN_ID_VAR.set(_validate_run_id_var(run_id_var))
    try:
        yield
    finally:
        _RUN_ID_VAR.reset(token)


def run_id_var_sql(run_id_var: str, dialect: str = "postgres") -> str:
    """Return numeric-cast SQL referencing the configured dbt var for $PMWorkflowRunId."""
    var_name = _validate_run_id_var(run_id_var)
    assert var_name is not None
    norm = normalize_dialect(dialect)
    cast_type = "NUMBER(19)" if norm == "oracle" else "BIGINT"
    return f"CAST({{{{ var('{var_name}') }}}} AS {cast_type})"

DEFAULT_INFA_DATE_FORMAT = "MM/DD/YYYY HH24:MI:SS"

_DATE_DIFF_UNITS: dict[str, str] = {
    **dict.fromkeys(("Y", "YY", "YYY", "YYYY"), "YEAR"),
    **dict.fromkeys(("MM", "MON", "MONTH"), "MONTH"),
    **dict.fromkeys(("D", "DD", "DDD", "DY", "DAY"), "DAY"),
    **dict.fromkeys(("HH", "HH12", "HH24"), "HOUR"),
    "MI": "MINUTE",
    "SS": "SECOND",
    "MS": "MILLISECOND",
    "US": "MICROSECOND",
    "NS": "NANOSECOND",
}

_SYSTIMESTAMP_PRECISION = {"SS": 0, "MS": 3, "US": 6, "NS": 9}
_NULL_SKIPPING_CONCAT_DIALECTS = frozenset({"postgres", "duckdb", "tsql"})
_DEFAULT_DECIMAL_SCALE = 10
_REGEX_META = frozenset("\\^$.|?*+()[]{}")
_TRANSLATE_DIALECTS = frozenset({"postgres", "duckdb", "spark", "trino"})

_COND_AGG_CLASSES: dict[str, type[exp.Expression]] = {
    "SUM": exp.Sum,
    "COUNT": exp.Count,
    "AVG": exp.Avg,
    "MIN": exp.Min,
    "MAX": exp.Max,
}

_INFORMATICA_ONLY_FUNCTIONS = frozenset(
    {
        "ABORT", "ADD_TO_DATE", "DECODE", "ERROR", "FIRST", "GET_DATE_PART", "IIF",
        "IN", "IS_DATE", "IS_NUMBER", "IS_SPACES", "ISNULL", "LAST", "REG_EXTRACT",
        "REG_MATCH", "REG_REPLACE", "REPLACECHR", "REPLACESTR", "SETVARIABLE",
        "SET_DATE_PART", "SYSTIMESTAMP", "TO_BIGINT", "TO_DECIMAL", "TO_FLOAT", "TO_INTEGER",
    }
)


@dataclass
class TranslationResult:
    sql: str
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)
    used_macros: list[str] = field(default_factory=list)


class UnknownDatatypeError(ValueError):
    """An Informatica datatype (or target dialect) the converter has no exact mapping for."""


class _ExpressionTranslationError(Exception):
    """Raise when an Informatica construct cannot be translated without data loss.

    code: INF-PRS-002 when no exact translation is implemented, INF-GEN-006 when the
    construct has no faithful SQL form and the mapping must be reviewed.
    """

    def __init__(self, message: str, code: str = "INF-PRS-002") -> None:
        super().__init__(message)
        self.code = code


def has_todo_marker(text: str) -> bool:
    """Return True if text contains any unresolved TODO(inf2dbt) placeholder marker."""
    return bool(TODO_MARKER_RE.search(text))


def normalize_dialect(dialect: str | None) -> str:
    """Normalize Informatica DATABASETYPE or CLI dialect name into a sqlglot dialect."""
    if not dialect:
        return "postgres"
    return _DIALECT_ALIASES.get(dialect.strip().lower(), dialect.strip().lower())


def strip_ansi(text: str) -> str:
    """Remove ANSI terminal escape sequences (sqlglot highlights parse errors with them)."""
    return _ANSI_ESCAPE_RE.sub("", text)


_DECIMAL_KEYS = frozenset({"decimal", "number", "number(p,s)"})
_UNBOUNDED_DECIMAL_DIALECTS = frozenset({"postgres", "oracle"})


def map_informatica_datatype(
    infa_type: str,
    target_dialect: str = "postgres",
    *,
    precision: int | None = None,
    scale: int | None = None,
    datatype_overrides: dict[str, str] | None = None,
) -> str:
    """Map an Informatica datatype to the target SQL datatype.

    Raises UnknownDatatypeError for a datatype or dialect without an exact mapping,
    including unsized decimal/number types on dialects without an unbounded decimal.
    """
    key = infa_type.strip().lower()
    if datatype_overrides:
        lower_map = {k.lower(): v for k, v in datatype_overrides.items()}
        if key in lower_map:
            return lower_map[key]

    dialect = normalize_dialect(target_dialect)
    table = _INFA_TYPE_MAP.get(dialect)
    if table is None:
        raise UnknownDatatypeError(f"no datatype map for target dialect '{target_dialect}'")
    base = table.get(key)
    if base is None:
        raise UnknownDatatypeError(
            f"Informatica datatype '{infa_type}' has no mapping for dialect '{dialect}'; "
            "set datatype_overrides in overrides.yml"
        )

    if key in _DECIMAL_KEYS:
        if precision is not None and precision > 0:
            p = min(precision, 38)
            s = min(max(scale or 0, 0), p)
            return f"{base}({p}, {s})"
        if dialect in _UNBOUNDED_DECIMAL_DIALECTS:
            return base
        raise UnknownDatatypeError(
            f"Informatica datatype '{infa_type}' without precision cannot be mapped to "
            f"dialect '{dialect}' without guessing precision/scale; "
            "set datatype_overrides in overrides.yml"
        )
    sized = _sized_string_type(key, base, precision, dialect)
    return sized or base


_VAR_STRING_KEYS = frozenset({"string", "nstring", "varchar", "varchar2", "nvarchar2", "text"})
_FIXED_STRING_KEYS = frozenset({"char", "nchar"})
_NATIONAL_KEYS = frozenset({"nstring", "nvarchar2", "nchar"})


def _sized_string_type(key: str, base: str, precision: int | None, dialect: str) -> str | None:
    """Keep the declared string length, so the schema contract matches the legacy target.

    DuckDB and Spark ignore lengths on VARCHAR, so they keep their unsized type.
    """
    if not precision or precision <= 0:
        return None
    if key not in _VAR_STRING_KEYS | _FIXED_STRING_KEYS or dialect in ("duckdb", "spark"):
        return None
    fixed = key in _FIXED_STRING_KEYS
    national = key in _NATIONAL_KEYS
    if dialect == "oracle":
        limit = 2000 if fixed else 4000
        kw = ("nchar" if fixed else "nvarchar2") if national else ("char" if fixed else "varchar2")
        return f"{kw}({min(precision, limit)})"
    if dialect == "tsql":
        national = national or key == "string"
        limit = 4000 if national else 8000
        kw = ("nchar" if fixed else "nvarchar") if national else ("char" if fixed else "varchar")
        if precision > limit:
            return f"{kw}(max)" if not fixed else f"{kw}({limit})"
        return f"{kw}({precision})"
    if dialect in ("postgres", "teradata", "trino", "redshift", "snowflake"):
        return f"{'char' if fixed else 'varchar'}({precision})"
    return None


def _find_matching_paren(text: str, open_idx: int) -> int:
    depth = 0
    in_single = False
    i = open_idx
    n = len(text)
    while i < n:
        ch = text[i]
        if in_single:
            if ch == "'":
                if i + 1 < n and text[i + 1] == "'":
                    i += 2
                    continue
                in_single = False
        else:
            if ch == "'":
                in_single = True
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    return i
        i += 1
    return -1


def _session_start_sql(dialect: str) -> str:
    """SESSSTARTTIME as a timestamp literal of the dbt run start, in session_timezone.

    PowerCenter uses the clock of its own node, and dbt's run_started_at is in UTC.
    """
    zone = _SESSION_TIMEZONE.get()
    if zone is None:
        raise _ExpressionTranslationError(
            "SESSSTARTTIME is the local time of the PowerCenter node, and dbt records the run "
            "start in UTC. Set session_timezone in overrides.yml to the time zone of the "
            "PowerCenter node, for example Europe/Istanbul",
            code="INF-GEN-006",
        )
    local = f'run_started_at.astimezone(modules.pytz.timezone("{zone}"))'
    stamp = f"""{{{{ {local}.strftime("%Y-%m-%d %H:%M:%S.%f") }}}}"""
    if dialect == "tsql":
        return f"CAST('{stamp}' AS DATETIME2)"
    return f"TIMESTAMP '{stamp}'"


def _quoted_var_jinja(name: str, default: str | None = None) -> str:
    """Return Jinja that renders a dbt var escaped for embedding inside single quotes."""
    default_arg = f", {default!r}" if default is not None else ""
    return f"""{{{{ var("{name}"{default_arg}) | string | replace("'", "''") }}}}"""


def _string_var_literal(name: str, default: str | None) -> str:
    """Return Jinja that renders a dbt var as a quote-escaped SQL string literal."""
    return f"'{_quoted_var_jinja(name, default)}'"


def _substitute_quoted_native_vars(
    body: str,
    sentinels: dict[str, str],
    pm_builtins: dict[str, str],
    run_id_var: str | None = None,
) -> str:
    """Expand $$VAR and $PM*/$Param* inside single-quoted native SQL string literals.

    PowerCenter performs textual macro expansion inside SQL overrides and Source Filters
    before sending SQL to the source database, including inside single-quoted strings
    such as ``WHERE CITY = '$$PRM_CITY'`` or ``TO_DATE('$$RUN_DT', 'YYYY-MM-DD')``.
    """

    def _rep_q_infa_var(m: re.Match[str]) -> str:
        name = m.group(1).lower()
        tok = f"__infa_qvar_{name}__"
        sentinels[tok] = _quoted_var_jinja(name)
        return tok

    def _rep_q_pm_var(m: re.Match[str]) -> str:
        name = m.group(1).lower()
        if name == "pmworkflowrunid" and run_id_var:
            tok = "__infa_qrun_id_var__"
            sentinels[tok] = _quoted_var_jinja(run_id_var)
            return tok
        tok = f"__infa_qpm_{name}__"
        if name == "pmworkflowrunid":
            sentinels[tok] = "{{ invocation_id }}"
        elif name in pm_builtins:
            sentinels[tok] = escaping.jinja_text(pm_builtins[name].replace("'", "''"))
        else:
            sentinels[tok] = _quoted_var_jinja(name)
        return tok

    seg = _INFA_VAR_RE.sub(_rep_q_infa_var, body)
    return _INFA_PM_VAR_RE.sub(_rep_q_pm_var, seg)


def _substitute_segment_vars(
    segment: str,
    sentinels: dict[str, str],
    string_vars: frozenset[str],
    pm_builtins: dict[str, str],
    dialect: str,
    native_sql: bool,
    run_id_var: str | None = None,
) -> str:
    def _rep_infa_var(m: re.Match[str]) -> str:
        name = m.group(1).lower()
        tok = f"__infa_var_{name}__"
        sentinels[tok] = (
            _string_var_literal(name, None)
            if name in string_vars
            else f"{{{{ var('{name}') }}}}"
        )
        return tok

    def _rep_pm_var(m: re.Match[str]) -> str:
        name = m.group(1).lower()
        if name == "pmworkflowrunid" and run_id_var:
            tok = "__infa_run_id_var__"
            sentinels[tok] = run_id_var_sql(run_id_var, dialect)
            return tok
        tok = f"__infa_pm_{name}__"
        if name == "pmworkflowrunid" and not native_sql:
            sentinels[tok] = RUN_ID_SQL
        elif name in pm_builtins:
            value = escaping.jinja_text(pm_builtins[name].replace("'", "''"))
            sentinels[tok] = value if native_sql else f"'{value}'"
        elif native_sql:
            sentinels[tok] = f"{{{{ var('{name}') }}}}"
        else:
            sentinels[tok] = _string_var_literal(name, None)
        return tok

    def _rep_sessstart(_m: re.Match[str]) -> str:
        tok = "__infa_sessstarttime__"
        sentinels[tok] = _session_start_sql(dialect)
        return tok

    seg = _INFA_VAR_RE.sub(_rep_infa_var, segment)
    seg = _INFA_PM_VAR_RE.sub(_rep_pm_var, seg)
    return _SESSSTARTTIME_RE.sub(_rep_sessstart, seg)


def escape_with_placeholders(sql: str, placeholders: Mapping[str, str]) -> str:
    """Escape export text in generated SQL for dbt, then splice in the generator's own Jinja.

    `sql` holds export text (literals, identifiers, SQL) and placeholder tokens; each one maps
    to generator Jinja such as `{{ var('x') }}`. Every stretch of text between tokens goes
    through escaping.jinja_text on its own, so a `{` of export text at its end is escaped and
    cannot join the `{{` of the Jinja that follows. Tokens match case-insensitively, as SQL
    generators may change their case. Placeholder values must be escaped already.
    """
    if not placeholders:
        return escaping.jinja_text(sql)
    by_lower = {ph.lower(): value for ph, value in placeholders.items()}
    pattern = re.compile(
        "|".join(re.escape(ph) for ph in sorted(placeholders, key=len, reverse=True)),
        re.IGNORECASE,
    )
    out: list[str] = []
    pos = 0
    for match in pattern.finditer(sql):
        out.append(escaping.jinja_text(sql[pos : match.start()]))
        out.append(by_lower[match.group(0).lower()])
        pos = match.end()
    out.append(escaping.jinja_text(sql[pos:]))
    return "".join(out)


def _mask_template_tokens(
    text: str,
    *,
    string_vars: frozenset[str] = frozenset(),
    pm_builtins: Mapping[str, str] | None = None,
    dialect: str = "postgres",
    native_sql: bool = False,
    source_artifact: str = "",
    node_name: str | None = None,
    diagnostics: list[ConversionDiagnostic] | None = None,
    run_id_var: str | None = None,
) -> tuple[str, dict[str, str]]:
    """Mask non-SQL Informatica template syntax outside strings and SQL comments.

    Leaves SQL comments intact for sqlglot's lexer while preventing commented-out
    `:LKP.` calls or `$$VAR` tokens from triggering diagnostics or substitutions.
    """
    sentinels: dict[str, str] = {}
    pm_map = {k.lstrip("$").lower(): v for k, v in (pm_builtins or {}).items()}
    effective_run_id_var = (
        _validate_run_id_var(run_id_var) if run_id_var is not None else _RUN_ID_VAR.get()
    )
    out: list[str] = []
    code_buf: list[str] = []
    lkp_counter = 0
    i = 0
    n = len(text)

    def _flush_code() -> None:
        if not code_buf:
            return
        seg = "".join(code_buf)
        code_buf.clear()
        out.append(
            _substitute_segment_vars(
                seg,
                sentinels,
                string_vars,
                pm_map,
                dialect,
                native_sql,
                effective_run_id_var,
            )
        )

    while i < n:
        ch = text[i]
        # Single-quoted string literals: untouched in PowerCenter expressions, but
        # PowerCenter textually expands $$VAR / $PM* inside native SQL overrides/filters.
        if ch == "'":
            _flush_code()
            start = i
            i += 1
            while i < n:
                if text[i] == "'":
                    if i + 1 < n and text[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            if native_sql and i - start >= 2 and text[i - 1] == "'":
                body = _substitute_quoted_native_vars(
                    text[start + 1 : i - 1],
                    sentinels,
                    pm_map,
                    effective_run_id_var,
                )
                out.append(f"'{body}'")
            else:
                out.append(text[start:i])
            continue
        if ch == "-" and i + 1 < n and text[i + 1] == "-":
            _flush_code()
            start = i
            while i < n and text[i] != "\n":
                i += 1
            out.append(text[start:i])
            continue
        if ch == "/" and i + 1 < n and text[i + 1] == "*":
            _flush_code()
            start = i
            i += 2
            while i + 1 < n and not (text[i] == "*" and text[i + 1] == "/"):
                i += 1
            i = min(n, i + 2)
            out.append(text[start:i])
            continue
        if not native_sql and ch == ":":
            match = _UNCONNECTED_LKP_RE.match(text, i)
            if match:
                close_idx = _find_matching_paren(text, match.end() - 1)
                if close_idx != -1:
                    _flush_code()
                    lkp_counter += 1
                    raw_call = text[i : close_idx + 1]
                    safe_call = escaping.sql_comment(redact_secrets(raw_call))
                    token = f"__infa_unconn_lkp_{lkp_counter}__"
                    sentinels[token] = f"NULL /* {TODO_MARKER}: hoist {safe_call} */"
                    if diagnostics is not None:
                        diagnostics.append(
                            ConversionDiagnostic.from_code(
                                "INF-GEN-001",
                                source_artifact=source_artifact,
                                node_name=node_name,
                                message=(
                                    f"Unconnected lookup '{raw_call}' lowered to NULL "
                                    "placeholder; hoist to LEFT JOIN CTE in hybrid refinement."
                                ),
                            )
                        )
                    out.append(token)
                    i = close_idx + 1
                    continue
        code_buf.append(ch)
        i += 1

    _flush_code()
    return "".join(out), sentinels


def _extract_str_literal(node: exp.Expression | None) -> str | None:
    if isinstance(node, exp.Literal) and node.is_string:
        return node.this
    return None


def _is_true_literal(node: exp.Expression | None) -> bool:
    if isinstance(node, exp.Boolean) and node.this is True:
        return True
    if isinstance(node, exp.Column) and node.name.upper() == "TRUE":
        return True
    return False


def _int_literal_value(node: exp.Expression | None) -> int | None:
    """Return the integer value of a (possibly negated) integer literal, else None."""
    if isinstance(node, exp.Paren):
        return _int_literal_value(node.this)
    if isinstance(node, exp.Neg):
        inner = _int_literal_value(node.this)
        return -inner if inner is not None else None
    if isinstance(node, exp.Literal) and not node.is_string:
        try:
            return int(node.this)
        except ValueError:
            return None
    return None


def _is_caseless(text: str) -> bool:
    return text.lower() == text.upper()


def _case_sensitive_flag(node: exp.Expression, fname: str) -> bool:
    """Return True when an Informatica CaseFlag literal asks for case-sensitive matching."""
    if isinstance(node, exp.Null):
        return False
    value = _int_literal_value(node)
    if value is None:
        raise _ExpressionTranslationError(
            f"{fname} CaseFlag must be a numeric literal to translate exactly"
        )
    return value != 0


def _literal_or_null(node: exp.Expression, what: str) -> str | None:
    """Return a string literal value, None for NULL, else raise."""
    if isinstance(node, exp.Null):
        return None
    value = _extract_str_literal(node)
    if value is None:
        raise _ExpressionTranslationError(f"{what} must be a string literal to translate exactly")
    return value


def _to_decimal_type(
    dialect: str, scale_arg: int | None, result_scale: int | None
) -> exp.DataType:
    """Return the CAST target type for TO_DECIMAL that keeps the fractional part."""
    scale = scale_arg if scale_arg is not None else result_scale
    if scale is not None:
        return exp.DataType.build(f"DECIMAL(38, {max(0, min(scale, 38))})")
    if dialect in ("postgres", "oracle"):
        return exp.DataType.build("DECIMAL")
    return exp.DataType.build(f"DECIMAL(38, {_DEFAULT_DECIMAL_SCALE})")


def _varchar_datatype(dialect: str) -> exp.DataType:
    """Return a dialect-valid VARCHAR target type for CAST() expressions."""
    if dialect == "teradata":
        return exp.DataType.build("VARCHAR(4000)", dialect="teradata")
    if dialect == "tsql":
        return exp.DataType.build("NVARCHAR(4000)", dialect="tsql")
    return exp.DataType.build("VARCHAR")


def _flatten_concat_ops(node: exp.Expression) -> list[exp.Expression]:
    """Flatten nested || and CONCAT() (including post-order lowered chains) into operands."""
    if node.meta.get("infa_concat_ops"):
        return [o.copy() for o in node.meta["infa_concat_ops"]]
    if isinstance(node, exp.Paren) and (
        node.this.meta.get("infa_concat_ops") or isinstance(node.this, (exp.DPipe, exp.Concat))
    ):
        return _flatten_concat_ops(node.this)
    if isinstance(node, exp.DPipe):
        return [*_flatten_concat_ops(node.this), *_flatten_concat_ops(node.expression)]
    if isinstance(node, exp.Concat):
        out: list[exp.Expression] = []
        for e in node.expressions:
            out.extend(_flatten_concat_ops(e))
        return out
    return [node]


def _null_safe_concat(ops: list[exp.Expression], dialect: str) -> exp.Expression:
    """Build Informatica || semantics: NULL operands act as '', all-NULL operands give NULL."""
    if len(ops) == 1:
        return ops[0]
    if dialect in _NULL_SKIPPING_CONCAT_DIALECTS:
        body: exp.Expression = exp.Anonymous(this="CONCAT", expressions=ops)
    elif dialect == "spark":
        body = exp.Anonymous(this="CONCAT_WS", expressions=[exp.Literal.string(""), *ops])
    else:
        coalesced = [
            o
            if isinstance(o, exp.Literal)
            else exp.Coalesce(this=o, expressions=[exp.Literal.string("")])
            for o in ops
        ]
        body = coalesced[0]
        for o in coalesced[1:]:
            body = exp.DPipe(this=body, expression=o, safe=True)
    if any(isinstance(n, exp.Literal) for n in ops):
        body.meta["infa_concat_ops"] = [o.copy() for o in ops]
        return body
    all_null: exp.Expression = exp.Is(this=ops[0].copy(), expression=exp.Null())
    for o in ops[1:]:
        all_null = exp.And(this=all_null, expression=exp.Is(this=o.copy(), expression=exp.Null()))
    res = exp.Case(ifs=[exp.If(this=all_null, true=exp.Null())], default=body)
    res.meta["infa_concat_ops"] = [o.copy() for o in ops]
    return res


def _char_length(s: exp.Expression, dialect: str) -> exp.Expression:
    if dialect == "tsql":
        return exp.Sub(
            this=exp.Anonymous(
                this="LEN",
                expressions=[exp.Add(this=s.copy(), expression=exp.Literal.string("x"))],
            ),
            expression=exp.Literal.number(1),
        )
    return exp.Length(this=s.copy())


def _infa_substr(node: exp.Substring, dialect: str) -> exp.Expression:
    """Translate SUBSTR(s, start[, len]) with Informatica position and length rules."""
    s = node.this
    start = node.args.get("start")
    length = node.args.get("length")
    if dialect == "oracle" or start is None:
        return node
    empty = exp.Literal.string("")
    guards: list[exp.Expression] = []
    len_value = _int_literal_value(length) if length is not None else None
    if length is not None and len_value is not None and len_value <= 0:
        return exp.Case(
            ifs=[exp.If(this=exp.Is(this=s.copy(), expression=exp.Null()), true=exp.Null())],
            default=empty,
        )
    if length is not None and len_value is None:
        guards.append(exp.LTE(this=length.copy(), expression=exp.Literal.number(0)))

    start_value = _int_literal_value(start)
    if start_value is not None and start_value > 0:
        pos: exp.Expression = start
    elif start_value == 0:
        pos = exp.Literal.number(1)
    elif start_value is not None:
        offset = start_value + 1
        pos = (
            exp.Sub(this=_char_length(s, dialect), expression=exp.Literal.number(-offset))
            if offset < 0
            else exp.Add(this=_char_length(s, dialect), expression=exp.Literal.number(offset))
        )
        guards.append(
            exp.LT(this=_char_length(s, dialect), expression=exp.Literal.number(-start_value))
        )
    else:
        from_end = exp.Add(
            this=exp.Add(this=_char_length(s, dialect), expression=start.copy()),
            expression=exp.Literal.number(1),
        )
        pos = exp.Case(
            ifs=[
                exp.If(
                    this=exp.GT(this=start.copy(), expression=exp.Literal.number(0)),
                    true=start.copy(),
                ),
                exp.If(
                    this=exp.EQ(this=start.copy(), expression=exp.Literal.number(0)),
                    true=exp.Literal.number(1),
                ),
            ],
            default=from_end,
        )
        guards.append(
            exp.LT(
                this=exp.Add(this=_char_length(s, dialect), expression=start.copy()),
                expression=exp.Literal.number(0),
            )
        )
    if length is None and dialect == "tsql":
        length = _char_length(s, dialect)
    sub = exp.Substring(this=s.copy(), start=pos, length=length.copy() if length else None)
    if not guards:
        return sub
    return exp.Case(ifs=[exp.If(this=g, true=empty.copy()) for g in guards], default=sub)


def _cast_ts(
    node: exp.Expression, ts_type: str = "TIMESTAMP", dialect: str | None = None
) -> exp.Cast:
    return exp.Cast(this=node.copy(), to=exp.DataType.build(ts_type, dialect=dialect))


def _stock_seconds_between_ast(
    d1: exp.Expression, d2: exp.Expression, dialect: str
) -> exp.Expression:
    """Pure sqlglot AST for d1 - d2 in fractional seconds on non-Oracle/non-DuckDB dialects."""
    if dialect == "postgres":
        return exp.Extract(
            this=exp.Var(this="EPOCH"),
            expression=exp.Paren(this=exp.Sub(this=_cast_ts(d1), expression=_cast_ts(d2))),
        )
    if dialect == "tsql":
        diff = exp.Anonymous(
            this="DATEDIFF_BIG",
            expressions=[
                exp.Var(this="MICROSECOND"),
                _cast_ts(d2, "DATETIME2", "tsql"),
                _cast_ts(d1, "DATETIME2", "tsql"),
            ],
        )
        return exp.Paren(this=exp.Div(this=diff, expression=exp.Literal.number("1000000.0")))
    if dialect == "spark":
        u1 = exp.Anonymous(this="UNIX_MICROS", expressions=[_cast_ts(d1)])
        u2 = exp.Anonymous(this="UNIX_MICROS", expressions=[_cast_ts(d2)])
        return exp.Paren(
            this=exp.Div(
                this=exp.Paren(this=exp.Sub(this=u1, expression=u2)),
                expression=exp.Literal.number("1000000.0"),
            )
        )
    if dialect == "trino":
        diff = exp.Anonymous(
            this="DATE_DIFF",
            expressions=[exp.Literal.string("millisecond"), _cast_ts(d2), _cast_ts(d1)],
        )
        return exp.Paren(this=exp.Div(this=diff, expression=exp.Literal.number("1000.0")))

    def _tod(d: exp.Expression) -> exp.Expression:
        h = exp.Mul(
            this=exp.Extract(this=exp.Var(this="HOUR"), expression=d.copy()),
            expression=exp.Literal.number(3600),
        )
        mi = exp.Mul(
            this=exp.Extract(this=exp.Var(this="MINUTE"), expression=d.copy()),
            expression=exp.Literal.number(60),
        )
        s = exp.Extract(this=exp.Var(this="SECOND"), expression=d.copy())
        return exp.Paren(this=exp.Add(this=exp.Add(this=h, expression=mi), expression=s))

    day_diff = exp.Mul(
        this=exp.Paren(this=exp.Sub(this=_cast_ts(d1, "DATE"), expression=_cast_ts(d2, "DATE"))),
        expression=exp.Literal.number(86400),
    )
    return exp.Paren(
        this=exp.Sub(this=exp.Add(this=day_diff, expression=_tod(d1)), expression=_tod(d2))
    )


def _stock_month_index_ast(d: exp.Expression, dialect: str) -> exp.Expression | None:
    """Pure sqlglot AST for year * 12 + month + elapsed fraction on stock dialects."""
    if dialect == "postgres":
        x = _cast_ts(d)
        ms = exp.DateTrunc(unit=exp.Literal.string("MONTH"), this=x.copy())
        ym = exp.Add(
            this=exp.Mul(
                this=exp.Extract(this=exp.Var(this="YEAR"), expression=x.copy()),
                expression=exp.Literal.number(12),
            ),
            expression=exp.Extract(this=exp.Var(this="MONTH"), expression=x.copy()),
        )
        num = exp.Extract(
            this=exp.Var(this="EPOCH"),
            expression=exp.Paren(this=exp.Sub(this=x.copy(), expression=ms.copy())),
        )
        den = exp.Extract(
            this=exp.Var(this="EPOCH"),
            expression=exp.Paren(
                this=exp.Sub(
                    this=exp.Add(
                        this=ms.copy(),
                        expression=exp.Interval(
                            this=exp.Literal.string("1"), unit=exp.Var(this="MONTH")
                        ),
                    ),
                    expression=ms.copy(),
                )
            ),
        )
        return exp.Paren(this=exp.Add(this=ym, expression=exp.Div(this=num, expression=den)))

    if dialect == "tsql":
        x = _cast_ts(d, "DATETIME2", "tsql")
        day_x = exp.Anonymous(this="DAY", expressions=[x.copy()])
        ms = exp.Anonymous(
            this="DATEADD",
            expressions=[
                exp.Var(this="DAY"),
                exp.Sub(this=exp.Literal.number(1), expression=day_x),
                _cast_ts(_cast_ts(x, "DATE", "tsql"), "DATETIME2", "tsql"),
            ],
        )
        ym = exp.Add(
            this=exp.Mul(
                this=exp.Anonymous(this="YEAR", expressions=[x.copy()]),
                expression=exp.Literal.number(12),
            ),
            expression=exp.Anonymous(this="MONTH", expressions=[x.copy()]),
        )
        num = exp.Anonymous(
            this="DATEDIFF_BIG",
            expressions=[exp.Var(this="MICROSECOND"), ms, x.copy()],
        )
        den = exp.Paren(
            this=exp.Mul(
                this=exp.Literal.number("86400000000.0"),
                expression=exp.Anonymous(
                    this="DAY",
                    expressions=[exp.Anonymous(this="EOMONTH", expressions=[x.copy()])],
                ),
            )
        )
        return exp.Paren(this=exp.Add(this=ym, expression=exp.Div(this=num, expression=den)))

    if dialect == "spark":
        x = _cast_ts(d)
        ym = exp.Add(
            this=exp.Mul(
                this=exp.Anonymous(this="YEAR", expressions=[x.copy()]),
                expression=exp.Literal.number(12),
            ),
            expression=exp.Anonymous(this="MONTH", expressions=[x.copy()]),
        )
        ms = exp.DateTrunc(unit=exp.Literal.string("MONTH"), this=x.copy())
        num = exp.Paren(
            this=exp.Sub(
                this=exp.Anonymous(this="UNIX_MICROS", expressions=[x.copy()]),
                expression=exp.Anonymous(this="UNIX_MICROS", expressions=[ms]),
            )
        )
        den = exp.Paren(
            this=exp.Mul(
                this=exp.Literal.number("86400000000.0"),
                expression=exp.Anonymous(
                    this="DAY",
                    expressions=[exp.Anonymous(this="LAST_DAY", expressions=[x.copy()])],
                ),
            )
        )
        return exp.Paren(this=exp.Add(this=ym, expression=exp.Div(this=num, expression=den)))

    if dialect == "trino":
        x = _cast_ts(d)
        ym = exp.Add(
            this=exp.Mul(
                this=exp.Anonymous(this="YEAR", expressions=[x.copy()]),
                expression=exp.Literal.number(12),
            ),
            expression=exp.Anonymous(this="MONTH", expressions=[x.copy()]),
        )
        ms = exp.DateTrunc(unit=exp.Literal.string("month"), this=x.copy())
        num = exp.Anonymous(
            this="DATE_DIFF",
            expressions=[exp.Literal.string("millisecond"), ms, x.copy()],
        )
        den = exp.Paren(
            this=exp.Mul(
                this=exp.Literal.number("86400000.0"),
                expression=exp.Anonymous(
                    this="DAY",
                    expressions=[exp.Anonymous(this="LAST_DAY_OF_MONTH", expressions=[x.copy()])],
                ),
            )
        )
        return exp.Paren(this=exp.Add(this=ym, expression=exp.Div(this=num, expression=den)))

    return None


def _lower_date_diff(args: list[exp.Expression], dialect: str) -> exp.Expression:
    """Validate and lower DATE_DIFF(date1, date2, format) without raw string splices."""
    if len(args) != 3:
        raise _ExpressionTranslationError(
            f"DATE_DIFF needs 3 arguments (date1, date2, format), got {len(args)}"
        )
    fmt = _extract_str_literal(args[2])
    if fmt is None:
        raise _ExpressionTranslationError(
            f"DATE_DIFF format must be a string literal, got '{args[2].sql(dialect=dialect)}'"
        )
    unit = _DATE_DIFF_UNITS.get(fmt.strip().upper())
    if unit is None:
        raise _ExpressionTranslationError(
            f"DATE_DIFF format '{fmt}' is not a valid Informatica format string "
            f"(valid: {', '.join(sorted(_DATE_DIFF_UNITS))})"
        )
    if dialect in ("oracle", "duckdb"):
        return InfaDateDiffOp(this=args[0], expression=args[1], unit=exp.Var(this=unit))
    d1, d2 = args[0], args[1]
    if unit in ("MONTH", "YEAR"):
        if dialect == "teradata":
            months: exp.Expression = exp.Anonymous(this="MONTHS_BETWEEN", expressions=[d1, d2])
        else:
            mi1 = _stock_month_index_ast(d1, dialect)
            mi2 = _stock_month_index_ast(d2, dialect)
            if mi1 is None or mi2 is None:
                raise _ExpressionTranslationError(
                    f"DATE_DIFF month/year difference is not implemented for dialect '{dialect}'"
                )
            months = exp.Paren(this=exp.Sub(this=mi1, expression=mi2))
        if unit == "MONTH":
            return months
        return exp.Paren(this=exp.Div(this=months, expression=exp.Literal.number("12.0")))
    secs = _stock_seconds_between_ast(d1, d2, dialect)
    return exp.Paren(
        this=exp.Div(this=secs, expression=exp.Literal.number(SECONDS_PER_UNIT[unit]), typed=True)
    )


def _lower_add_to_date(args: list[exp.Expression], dialect: str) -> exp.Expression:
    """Validate and lower ADD_TO_DATE(date, format, amount) without raw string splices."""
    if len(args) != 3:
        raise _ExpressionTranslationError(
            f"ADD_TO_DATE needs 3 arguments (date, format, amount), got {len(args)}"
        )
    fmt = _extract_str_literal(args[1])
    if fmt is None:
        raise _ExpressionTranslationError(
            f"ADD_TO_DATE format must be a string literal, got '{args[1].sql(dialect=dialect)}'"
        )
    unit = _DATE_DIFF_UNITS.get(fmt.strip().upper())
    if unit is None:
        raise _ExpressionTranslationError(
            f"ADD_TO_DATE format '{fmt}' is not a valid Informatica format string "
            f"(valid: {', '.join(sorted(_DATE_DIFF_UNITS))})"
        )
    unsupported = {
        "postgres": {"NANOSECOND"},
        "duckdb": {"NANOSECOND"},
        "spark": {"NANOSECOND"},
        "trino": {"MICROSECOND", "NANOSECOND"},
        "teradata": {"NANOSECOND"},
    }.get(dialect, set())
    if unit in unsupported:
        raise _ExpressionTranslationError(
            f"ADD_TO_DATE unit '{fmt}' ({unit.lower()}) is finer than the {dialect} "
            "timestamp precision or interval arithmetic"
        )
    d, n = args[0], args[2]
    if dialect in ("oracle", "duckdb"):
        return InfaAddToDateOp(this=d, amount=n, unit=exp.Var(this=unit))
    if dialect == "postgres":
        iv = exp.Interval(this=exp.Literal.string("1"), unit=exp.Var(this=unit))
        scaled = exp.Mul(this=exp.Paren(this=n), expression=iv)
        return exp.Paren(this=exp.Add(this=d, expression=scaled))
    if dialect == "tsql":
        return exp.Anonymous(this="DATEADD", expressions=[exp.Var(this=unit), n, d])
    if dialect == "trino":
        return exp.Anonymous(this="DATE_ADD", expressions=[exp.Literal.string(unit.lower()), n, d])
    if dialect == "spark":
        return exp.Anonymous(this="TIMESTAMPADD", expressions=[exp.Var(this=unit), n, d])
    if dialect == "teradata":
        if unit in ("YEAR", "MONTH"):
            months = (
                exp.Mul(this=exp.Paren(this=n), expression=exp.Literal.number(12))
                if unit == "YEAR"
                else n
            )
            return exp.Anonymous(this="ADD_MONTHS", expressions=[d, months])
        if unit == "MILLISECOND":
            scaled = exp.Div(this=exp.Paren(this=n), expression=exp.Literal.number("1000.000000"))
            iv_type = exp.DataType(
                this=exp.DataType.Type.INTERVAL, expressions=[exp.Var(this="SECOND(4, 6)")]
            )
            return exp.Paren(this=exp.Add(this=d, expression=exp.Cast(this=scaled, to=iv_type)))
        if unit == "MICROSECOND":
            scaled = exp.Div(
                this=exp.Paren(this=n), expression=exp.Literal.number("1000000.000000")
            )
            iv_type = exp.DataType(
                this=exp.DataType.Type.INTERVAL, expressions=[exp.Var(this="SECOND(4, 6)")]
            )
            return exp.Paren(this=exp.Add(this=d, expression=exp.Cast(this=scaled, to=iv_type)))
        precision = "(4, 6)" if unit == "SECOND" else "(4)"
        iv_type = exp.DataType(
            this=exp.DataType.Type.INTERVAL, expressions=[exp.Var(this=f"{unit}{precision}")]
        )
        return exp.Paren(this=exp.Add(this=d, expression=exp.Cast(this=n, to=iv_type)))
    raise _ExpressionTranslationError(f"ADD_TO_DATE is not implemented for dialect '{dialect}'")


def _lower_first_last(
    node: exp.First | exp.Last, dialect: str, order_by: str | None
) -> exp.Expression:
    """Validate and lower Aggregator FIRST/LAST without raw string splices."""
    fname = "FIRST" if isinstance(node, exp.First) else "LAST"
    if not order_by:
        raise _ExpressionTranslationError(
            f"Blocked for review: {fname}() returns the {fname.lower()} row of the "
            "Aggregator input order, and SQL rows have no stable order. Supply a "
            "deterministic order key (the sorted-input key plus a unique row key, in "
            "overrides.yml row_order) to translate it; MIN/MAX would give different results.",
            code="INF-GEN-006",
        )
    if dialect not in ("duckdb", "oracle", "postgres", "trino"):
        raise _ExpressionTranslationError(
            f"Blocked for review: {fname}() with an order key is not implemented for "
            f"dialect '{dialect}'",
            code="INF-GEN-006",
        )
    order_clause = sqlglot.parse_one(f"SELECT 1 ORDER BY {order_by}", read=dialect).args["order"]
    val = node.this
    cond = node.args.get("expression")
    if dialect in ("duckdb", "oracle"):
        return InfaFirstLastOp(
            this=val,
            order_by=order_clause,
            cond=cond,
            fname=exp.Var(this=fname),
        )
    filt: exp.Expression = exp.Is(this=val.copy(), expression=exp.Null(), negate=True)
    if cond is not None:
        filt = exp.And(this=filt, expression=exp.Paren(this=cond.copy()))
    order_exprs = [e.copy() for e in order_clause.expressions]
    agg = exp.Filter(
        this=exp.ArrayAgg(this=exp.Order(this=val.copy(), expressions=order_exprs)),
        expression=exp.Where(this=filt),
    )
    if dialect == "postgres":
        if fname == "FIRST":
            return exp.Bracket(
                this=exp.Paren(this=agg),
                expressions=[exp.Literal.number(1)],
                offset=1,
            )
        return exp.Bracket(
            this=exp.Paren(this=agg),
            expressions=[exp.Anonymous(this="CARDINALITY", expressions=[agg.copy()])],
            offset=0,
        )
    idx: exp.Expression = (
        exp.Literal.number(1) if fname == "FIRST" else exp.Neg(this=exp.Literal.number(1))
    )
    return exp.Anonymous(this="ELEMENT_AT", expressions=[agg, idx])


def _lower_replacechr(args: list[exp.Expression], dialect: str) -> exp.Expression:
    """Validate and lower REPLACECHR(case_flag, input, old_char_set, new_char)."""
    if len(args) != 4:
        raise _ExpressionTranslationError(
            "REPLACECHR needs 4 arguments (CaseFlag, InputString, OldCharSet, NewChar), "
            f"got {len(args)}"
        )
    sensitive = _case_sensitive_flag(args[0], "REPLACECHR")
    old = _literal_or_null(args[2], "REPLACECHR OldCharSet") or ""
    new = (_literal_or_null(args[3], "REPLACECHR NewChar") or "")[:1]
    if not old:
        return args[1]
    chars: list[str] = []
    for ch in old:
        variants = [ch] if sensitive else [ch, ch.lower(), ch.upper()]
        chars.extend(v for v in variants if len(v) == 1 and v not in chars)
    from_set = "".join(chars)
    if dialect in ("oracle", "duckdb"):
        return InfaReplaceChrOp(
            this=args[1],
            from_set=exp.Literal.string(from_set),
            new_char=exp.Literal.string(new),
        )
    if dialect in _TRANSLATE_DIALECTS:
        return exp.Anonymous(
            this="TRANSLATE",
            expressions=[
                args[1],
                exp.Literal.string(from_set),
                exp.Literal.string(new * len(chars)),
            ],
        )
    raise _ExpressionTranslationError(
        f"REPLACECHR is not implemented for dialect '{dialect}' (character matching "
        "depends on the column collation)"
    )


def _lower_replacestr(args: list[exp.Expression], dialect: str) -> exp.Expression:
    """Validate and lower REPLACESTR(case_flag, input, old1[, old2, ...], new)."""
    if len(args) < 4:
        raise _ExpressionTranslationError(
            "REPLACESTR needs at least 4 arguments (CaseFlag, InputString, OldString, "
            f"NewString), got {len(args)}"
        )
    sensitive = _case_sensitive_flag(args[0], "REPLACESTR")
    olds = [o for o in (_literal_or_null(a, "REPLACESTR OldString") for a in args[2:-1]) if o]
    if not olds:
        return args[1]
    if all(_is_caseless(o) for o in olds):
        sensitive = True
    if dialect == "tsql":
        raise _ExpressionTranslationError(
            "REPLACESTR is not implemented for dialect 'tsql' (REPLACE matching depends on "
            "the column collation)"
        )
    new_node = args[-1]
    if sensitive and len(olds) == 1 and dialect != "teradata":
        if isinstance(new_node, exp.Null):
            new_ast: exp.Expression = exp.Literal.string("")
        elif _extract_str_literal(new_node) is not None:
            new_ast = new_node
        else:
            new_ast = exp.Coalesce(this=new_node.copy(), expressions=[exp.Literal.string("")])
        return exp.Anonymous(
            this="REPLACE", expressions=[args[1], exp.Literal.string(olds[0]), new_ast]
        )
    new = _literal_or_null(new_node, "REPLACESTR NewString") or ""
    if "\\" in new or "$" in new:
        raise _ExpressionTranslationError(
            "REPLACESTR NewString with '\\' or '$' cannot be used as a regex replacement"
        )
    folded = olds if sensitive else [o.casefold() for o in olds]
    for i, a in enumerate(folded):
        for j, b in enumerate(folded):
            if i != j and b.startswith(a):
                raise _ExpressionTranslationError(
                    f"REPLACESTR old strings '{olds[i]}' and '{olds[j]}' can match at the "
                    "same position; the one-pass match order cannot be reproduced exactly"
                )
    pattern = "|".join("".join(f"\\{c}" if c in _REGEX_META else c for c in o) for o in olds)
    if dialect in ("oracle", "duckdb"):
        return InfaReplaceStrOp(
            this=args[1],
            pattern=exp.Literal.string(pattern),
            replacement=exp.Literal.string(new),
            sensitive=exp.Boolean(this=sensitive),
        )
    if dialect == "postgres":
        flags = "g" if sensitive else "gi"
        return exp.Anonymous(
            this="REGEXP_REPLACE",
            expressions=[
                args[1],
                exp.Literal.string(pattern),
                exp.Literal.string(new),
                exp.Literal.string(flags),
            ],
        )
    if dialect == "teradata":
        flag = "c" if sensitive else "i"
        return exp.Anonymous(
            this="REGEXP_REPLACE",
            expressions=[
                args[1],
                exp.Literal.string(pattern),
                exp.Literal.string(new),
                exp.Literal.number(1),
                exp.Literal.number(0),
                exp.Literal.string(flag),
            ],
        )
    if dialect in ("spark", "trino"):
        pat = pattern if sensitive else f"(?i){pattern}"
        return exp.Anonymous(
            this="REGEXP_REPLACE",
            expressions=[args[1], exp.Literal.string(pat), exp.Literal.string(new)],
        )
    raise _ExpressionTranslationError(f"REPLACESTR is not implemented for dialect '{dialect}'")


def _lower_systimestamp(args: list[exp.Expression], dialect: str) -> exp.Expression:
    """Translate SYSTIMESTAMP([format]) to the current timestamp at SS, MS, US, or NS."""
    if len(args) > 1:
        raise _ExpressionTranslationError(
            f"SYSTIMESTAMP takes at most 1 argument (format), got {len(args)}"
        )
    fmt = _extract_str_literal(args[0]) if args else "US"
    precision = _SYSTIMESTAMP_PRECISION.get((fmt or "").strip().upper())
    if precision is None:
        raise _ExpressionTranslationError(
            "SYSTIMESTAMP format must be one of the string literals 'SS', 'MS', 'US', 'NS'"
        )
    now: exp.Expression = (
        exp.Systimestamp() if dialect == "oracle" else exp.CurrentTimestamp(sysdate=True)
    )
    if precision >= 6:
        return now
    if dialect in ("postgres", "duckdb", "spark", "trino"):
        unit = "SECOND" if precision == 0 else "MILLISECOND"
        return exp.TimestampTrunc(this=now, unit=exp.Var(this=unit))
    type_name = "DATETIME2" if dialect == "tsql" else "TIMESTAMP"
    return exp.Cast(this=now, to=exp.DataType.build(f"{type_name}({precision})", dialect=dialect))


_TSQL_DATE_STYLES: dict[str, int] = {
    "YYYYMMDD": 112,
    "MM/DD/YYYY": 101,
    "MM/DD/YYYY HH24:MI:SS": 101,
    "YYYY.MM.DD": 102,
    "DD/MM/YYYY": 103,
    "DD.MM.YYYY": 104,
    "DD-MM-YYYY": 105,
    "MM-DD-YYYY": 110,
    "YYYY/MM/DD": 111,
    "YYYY-MM-DD": 23,
    "YYYY-MM-DD HH24:MI:SS": 120,
    "MM/DD/YY": 1,
    "YYMMDD": 12,
}

_PG_DATE_TOKENS: tuple[tuple[str, str], ...] = (
    ("YYYY", r"[0-9]{4}"),
    ("HH24", r"([01][0-9]|2[0-3])"),
    ("HH12", r"(0[1-9]|1[0-2])"),
    ("MON", r"[A-Za-z]{3}"),
    ("YY", r"[0-9]{2}"),
    ("RR", r"[0-9]{2}"),
    ("MM", r"(0[1-9]|1[0-2])"),
    ("DD", r"(0[1-9]|[12][0-9]|3[01])"),
    ("HH", r"(0[1-9]|1[0-2])"),
    ("MI", r"[0-5][0-9]"),
    ("SS", r"[0-5][0-9]"),
    ("AM", r"(AM|PM|am|pm)"),
    ("PM", r"(AM|PM|am|pm)"),
    ("US", r"[0-9]{1,6}"),
    ("MS", r"[0-9]{1,3}"),
    ("NS", r"[0-9]{1,9}"),
)
_PG_MD_PAIR_RE = re.compile(r"^(MM)([/\-.]?)(DD)", re.IGNORECASE)
_PG_DM_PAIR_RE = re.compile(r"^(DD)([/\-.]?)(MM)", re.IGNORECASE)
_PG_FF_RE = re.compile(r"^FF([1-9])?", re.IGNORECASE)


def _postgres_date_format_regex(raw_fmt: str) -> str:
    """Build an anchored POSIX regex for an Informatica date format on PostgreSQL."""
    parts: list[str] = ["^"]
    i = 0
    n = len(raw_fmt)
    while i < n:
        rest = raw_fmt[i:]
        upper = rest.upper()
        md = _PG_MD_PAIR_RE.match(rest)
        if md is not None:
            sep = re.escape(md.group(2))
            parts.append(
                f"((0[13578]|1[02]){sep}(0[1-9]|[12][0-9]|3[01])"
                f"|(0[469]|11){sep}(0[1-9]|[12][0-9]|30)"
                f"|02{sep}(0[1-9]|1[0-9]|2[0-9]))"
            )
            i += len(md.group(0))
            continue
        dm = _PG_DM_PAIR_RE.match(rest)
        if dm is not None:
            sep = re.escape(dm.group(2))
            parts.append(
                f"((0[1-9]|[12][0-9]|3[01]){sep}(0[13578]|1[02])"
                f"|(0[1-9]|[12][0-9]|30){sep}(0[469]|11)"
                f"|(0[1-9]|1[0-9]|2[0-9]){sep}02)"
            )
            i += len(dm.group(0))
            continue
        ff = _PG_FF_RE.match(rest)
        if ff is not None:
            digits = ff.group(1)
            parts.append(rf"[0-9]{{{digits}}}" if digits else r"[0-9]{1,9}")
            i += len(ff.group(0))
            continue
        matched_tok = False
        for tok, regex in _PG_DATE_TOKENS:
            if upper.startswith(tok):
                parts.append(regex)
                i += len(tok)
                matched_tok = True
                break
        if matched_tok:
            continue
        ch = raw_fmt[i]
        if ch.isalpha():
            raise _ExpressionTranslationError(
                f"IS_DATE format '{raw_fmt}' cannot be validated safely in dialect 'postgres'"
            )
        parts.append(re.escape(ch))
        i += 1
    parts.append("$")
    return "".join(parts)


def _dialect_time_format_literal(fmt_node: exp.Expression, dialect: str) -> exp.Literal:
    """Render a sqlglot canonical time format node as a dialect-specific string literal."""
    gen = sqlglot.Dialect.get_or_raise(dialect).generator()
    rendered = gen.format_time(exp.StrToTime(this=exp.column("x"), format=fmt_node.copy()))
    parsed = sqlglot.parse_one(rendered, read=dialect)
    if isinstance(parsed, exp.Literal) and parsed.is_string:
        return parsed
    return exp.Literal.string(rendered.strip("'"))


_SUPPORTED_IS_PREDICATE_DIALECTS = frozenset(
    {"postgres", "duckdb", "oracle", "teradata", "spark", "trino", "tsql"}
)
_POSIX_SPACES_RE = r"^[[:space:]]*$"
_JAVA_SPACES_RE = r"\A\s*\z"
_POSIX_NUMBER_RE = (
    r"^[[:space:]]*[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?[[:space:]]*$"
)
_JAVA_NUMBER_RE = r"\A\s*[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?\s*\z"


def _tsql_nonspace_patindex(str_arg: exp.Expression) -> exp.Expression:
    """Return T-SQL PATINDEX finding the first non-whitespace character (0 if blank/spaces)."""
    ws_pat: exp.Expression = exp.Literal.string("%[^ ")
    for code in (9, 10, 11, 12, 13):
        ws_pat = exp.Add(
            this=ws_pat,
            expression=exp.Anonymous(this="CHAR", expressions=[exp.Literal.number(code)]),
        )
    ws_pat = exp.Add(this=ws_pat, expression=exp.Literal.string("]%"))
    return exp.Anonymous(this="PATINDEX", expressions=[ws_pat, str_arg])


def _lower_is_spaces(args: list[exp.Expression], dialect: str) -> exp.Expression:
    """Lower IS_SPACES(x) with PowerCenter semantics: NULL -> NULL, ''/whitespace -> TRUE."""
    if len(args) != 1:
        raise _ExpressionTranslationError(f"IS_SPACES needs 1 argument, got {len(args)}")
    if dialect not in _SUPPORTED_IS_PREDICATE_DIALECTS:
        raise _ExpressionTranslationError(f"IS_SPACES is not implemented for dialect '{dialect}'")

    str_arg = exp.Cast(this=args[0].copy(), to=_varchar_datatype(dialect))
    if dialect == "tsql":
        case_expr = exp.Case(
            ifs=[
                exp.If(
                    this=exp.Is(this=args[0].copy(), expression=exp.Null()),
                    true=exp.Null(),
                ),
                exp.If(
                    this=exp.EQ(
                        this=_tsql_nonspace_patindex(str_arg),
                        expression=exp.Literal.number(0),
                    ),
                    true=exp.Literal.number(1),
                ),
            ],
            default=exp.Literal.number(0),
        )
        return exp.Paren(this=exp.EQ(this=case_expr, expression=exp.Literal.number(1)))
    if dialect == "teradata":
        sim = exp.Anonymous(
            this="REGEXP_SIMILAR",
            expressions=[str_arg, exp.Literal.string(_POSIX_SPACES_RE)],
        )
        return exp.Paren(this=exp.EQ(this=sim, expression=exp.Literal.number(1)))
    pattern = _JAVA_SPACES_RE if dialect in ("spark", "trino") else _POSIX_SPACES_RE
    return exp.Paren(this=exp.RegexpLike(this=str_arg, expression=exp.Literal.string(pattern)))


def _lower_is_number(args: list[exp.Expression], dialect: str) -> exp.Expression:
    """Lower IS_NUMBER(x) with PowerCenter semantics (NULL -> NULL, signs/dots/exponents)."""
    if len(args) != 1:
        raise _ExpressionTranslationError(f"IS_NUMBER needs 1 argument, got {len(args)}")
    if dialect not in _SUPPORTED_IS_PREDICATE_DIALECTS:
        raise _ExpressionTranslationError(f"IS_NUMBER is not implemented for dialect '{dialect}'")

    str_arg = exp.Cast(this=args[0].copy(), to=_varchar_datatype(dialect))
    if dialect == "tsql":
        # T-SQL TRY_CAST('' / '   ' AS FLOAT) returns 0.0, so blank/spaces must yield 0 first.
        case_expr = exp.Case(
            ifs=[
                exp.If(
                    this=exp.Is(this=args[0].copy(), expression=exp.Null()),
                    true=exp.Null(),
                ),
                exp.If(
                    this=exp.EQ(
                        this=_tsql_nonspace_patindex(str_arg.copy()),
                        expression=exp.Literal.number(0),
                    ),
                    true=exp.Literal.number(0),
                ),
                exp.If(
                    this=exp.Is(
                        this=exp.TryCast(
                            this=str_arg,
                            to=exp.DataType.build("FLOAT", dialect="tsql"),
                        ),
                        expression=exp.Null(),
                        negate=True,
                    ),
                    true=exp.Literal.number(1),
                ),
            ],
            default=exp.Literal.number(0),
        )
        return exp.Paren(this=exp.EQ(this=case_expr, expression=exp.Literal.number(1)))
    if dialect == "teradata":
        sim = exp.Anonymous(
            this="REGEXP_SIMILAR",
            expressions=[str_arg, exp.Literal.string(_POSIX_NUMBER_RE)],
        )
        return exp.Paren(this=exp.EQ(this=sim, expression=exp.Literal.number(1)))
    pattern = _JAVA_NUMBER_RE if dialect in ("spark", "trino") else _POSIX_NUMBER_RE
    return exp.Paren(this=exp.RegexpLike(this=str_arg, expression=exp.Literal.string(pattern)))


def _lower_is_date(
    args: list[exp.Expression],
    dialect: str,
    default_format: str,
) -> exp.Expression:
    """Lower IS_DATE(value[, format]) to a dialect-safe date validation predicate."""
    if len(args) not in (1, 2):
        raise _ExpressionTranslationError(
            f"IS_DATE needs 1 or 2 arguments (value[, format]), got {len(args)}"
        )
    if len(args) == 2:
        raw_fmt = _extract_str_literal(args[1])
        if raw_fmt is None:
            raise _ExpressionTranslationError(
                f"IS_DATE format must be a string literal, got '{args[1].sql(dialect=dialect)}'"
            )
    else:
        raw_fmt = default_format
    raw_fmt = raw_fmt.strip()
    if not raw_fmt:
        raise _ExpressionTranslationError("IS_DATE format string must not be empty")

    safe_fmt = raw_fmt.replace("'", "''")
    fmt_node = sqlglot.parse_one(f"TO_DATE(x, '{safe_fmt}')", read="oracle").args["format"]
    str_arg = exp.Cast(this=args[0].copy(), to=_varchar_datatype(dialect))

    if dialect == "duckdb":
        duck_fmt = _dialect_time_format_literal(fmt_node, "duckdb")
        parsed_dt = exp.Anonymous(this="TRY_STRPTIME", expressions=[str_arg, duck_fmt])
        return exp.Paren(this=exp.Is(this=parsed_dt, expression=exp.Null(), negate=True))

    if dialect == "oracle":
        # Oracle VALIDATE_CONVERSION returns 1 for NULL, so guard IS NOT NULL explicitly.
        target_type = "TIMESTAMP" if "FF" in raw_fmt.upper() else "DATE"
        valid = exp.EQ(
            this=exp.Anonymous(
                this="VALIDATE_CONVERSION",
                expressions=[
                    exp.Alias(this=str_arg, alias=exp.Var(this=target_type)),
                    exp.Literal.string(raw_fmt),
                ],
            ),
            expression=exp.Literal.number(1),
        )
        return exp.Paren(
            this=exp.And(
                this=exp.Is(this=args[0].copy(), expression=exp.Null(), negate=True),
                expression=valid,
            )
        )

    if dialect == "trino":
        tried = exp.Try(this=exp.StrToTime(this=str_arg, format=fmt_node))
        return exp.Paren(this=exp.Is(this=tried, expression=exp.Null(), negate=True))

    if dialect == "spark":
        spark_fmt = _dialect_time_format_literal(fmt_node, "spark")
        parsed_ts = exp.Anonymous(this="TRY_TO_TIMESTAMP", expressions=[str_arg, spark_fmt])
        return exp.Paren(this=exp.Is(this=parsed_ts, expression=exp.Null(), negate=True))

    if dialect == "teradata":
        upper_fmt = raw_fmt.upper()
        has_time = any(tok in upper_fmt for tok in ("HH", "MI", "SS"))
        td_type = exp.DataType.build(
            "TIMESTAMP(6)" if has_time else "DATE", dialect="teradata"
        )
        tried_td = exp.TryCast(
            this=str_arg, to=td_type, format=exp.Literal.string(raw_fmt)
        )
        return exp.Paren(this=exp.Is(this=tried_td, expression=exp.Null(), negate=True))

    if dialect == "tsql":
        style = _TSQL_DATE_STYLES.get(raw_fmt.upper())
        if style is None:
            raise _ExpressionTranslationError(
                f"IS_DATE format '{raw_fmt}' has no exact TRY_CONVERT style code for dialect 'tsql'"
            )
        tried_tsql = exp.Anonymous(
            this="TRY_CONVERT",
            expressions=[
                exp.DataType.build("DATETIME2", dialect="tsql"),
                str_arg,
                exp.Literal.number(style),
            ],
        )
        return exp.Paren(this=exp.Is(this=tried_tsql, expression=exp.Null(), negate=True))

    if dialect == "postgres":
        pattern = _postgres_date_format_regex(raw_fmt)
        matches = exp.RegexpLike(
            this=exp.Trim(this=str_arg),
            expression=exp.Literal.string(pattern),
        )
        return exp.Paren(
            this=exp.And(
                this=exp.Is(this=args[0].copy(), expression=exp.Null(), negate=True),
                expression=matches,
            )
        )

    raise _ExpressionTranslationError(f"IS_DATE is not implemented for dialect '{dialect}'")


def _lower_to_date(node: exp.StrToDate, dialect: str, default_format: str) -> exp.Expression:
    """Translate TO_DATE(string[, format]) to a timestamp that keeps the time of day."""
    fmt = node.args.get("format")
    if fmt is None:
        safe = default_format.replace("'", "''")
        fmt = sqlglot.parse_one(f"TO_DATE(x, '{safe}')", read="oracle").args["format"]
    if dialect == "oracle":
        return exp.StrToDate(this=node.this, format=fmt)
    if dialect not in ("postgres", "duckdb", "spark", "trino"):
        raise _ExpressionTranslationError(
            f"TO_DATE format conversion is not implemented for dialect '{dialect}'"
        )
    parsed: exp.Expression = exp.StrToTime(this=node.this, format=fmt)
    if dialect == "postgres":
        parsed = exp.Cast(this=parsed, to=exp.DataType.build("TIMESTAMP"))
    return parsed


_TO_INTEGER_TYPES = {"TO_INTEGER": "INTEGER", "TO_BIGINT": "BIGINT"}

_NATIVE_TO_CHAR_DIALECTS = frozenset({"oracle", "postgres", "teradata"})
_STRFTIME_TO_CHAR_DIALECTS = frozenset({"duckdb", "spark", "trino"})
# PowerCenter date format elements that DuckDB STRFTIME, Spark DATE_FORMAT and Trino
# DATE_FORMAT render exactly as PowerCenter does, as sqlglot canonical strftime codes.
# MON, MONTH, DY and DAY differ in letter case, DDD in padding (Spark), D in the first day
# of the week, and Y, YYY, RR, J, Q, W, WW, SSSSS, AM/PM, MS, US and NS have no exact code,
# so a format that uses them blocks on these dialects.
_PC_DATE_FORMAT_CODES = {
    "YYYY": "%Y",
    "YY": "%y",
    "MM": "%m",
    "DD": "%d",
    "HH24": "%H",
    "HH12": "%I",
    "HH": "%I",
    "MI": "%M",
    "SS": "%S",
}
_PC_DATE_FORMAT_TOKEN_RE = re.compile(r"HH24|HH12|HH|YYYY|YY|MM|DD|MI|SS|[ /\-:.,]")

_STRING_SUBJECT_NODES = (
    exp.Substring,
    exp.Pad,
    exp.Trim,
    exp.Upper,
    exp.Lower,
    exp.Initcap,
    exp.Length,
    exp.StrPosition,
    exp.Reverse,
    exp.Soundex,
)

_NUMBER_TEXT_TRAILING_ZEROS_RE = "([.][0-9]*[1-9])0+$|[.]0+$"
_NUMBER_TEXT_DIALECTS = frozenset({"oracle", "postgres", "duckdb", "spark", "trino"})
_DOLLAR_GROUP_DIALECTS = frozenset({"spark", "trino"})


def _to_integer_truncates(flag: exp.Expression, fname: str) -> bool:
    """Return True when a TO_INTEGER / TO_BIGINT flag literal asks to truncate.

    PowerCenter truncates the decimal portion when the flag is TRUE or a non-zero number,
    and rounds when it is FALSE or 0. The flag must be TRUE, FALSE or an integer literal.
    """
    node = flag
    while isinstance(node, exp.Paren):
        node = node.this
    if isinstance(node, exp.Boolean):
        return bool(node.this)
    if isinstance(node, exp.Column) and not node.table and node.name.upper() in ("TRUE", "FALSE"):
        return node.name.upper() == "TRUE"
    value = _int_literal_value(node)
    if value is None:
        raise _ExpressionTranslationError(
            f"{fname} flag must be TRUE, FALSE or an integer literal to translate exactly: "
            "it selects truncation (TRUE or non-zero) or rounding (FALSE or 0)"
        )
    return value != 0


def _exact_number(value: exp.Expression, dialect: str) -> exp.Expression:
    """Cast a number or a numeric string to an exact decimal, so rounding rules are exact.

    Oracle NUMBER and Postgres NUMERIC hold the value exactly. Other dialects get
    DECIMAL(38, 18): 20 integer digits hold every INTEGER and BIGINT value.
    """
    if dialect == "oracle":
        return exp.Cast(this=value, to=exp.DataType.build("NUMBER", dialect="oracle"))
    if dialect == "postgres":
        return exp.Cast(this=value, to=exp.DataType.build("DECIMAL"))
    return exp.Cast(this=value, to=exp.DataType.build("DECIMAL(38, 18)"))


def _lower_to_integer(
    fname: str, args: list[exp.Expression], dialect: str, kind: str
) -> exp.Expression:
    """Translate TO_INTEGER / TO_BIGINT(value[, flag]) with the PowerCenter flag rule.

    The flag truncates toward zero (TRUE or non-zero) or rounds half away from zero
    (FALSE, 0 or omitted), for example 15.68 gives 15 or 16 and -15.68 gives -15 or -16.
    A plain CAST cannot do this: it ignores the flag, DuckDB casts DOUBLE half to even,
    and Spark casts by truncation.
    """
    if len(args) not in (1, 2):
        raise _ExpressionTranslationError(
            f"{fname} takes a value and an optional flag, not {len(args)} argument(s)"
        )
    if kind in ("temporal", "boolean", "binary"):
        raise _ExpressionTranslationError(f"{fname} of a {kind} value has no exact translation")
    truncate = _to_integer_truncates(args[1], fname) if len(args) == 2 else False
    number = _exact_number(args[0], dialect)
    whole: exp.Expression
    if truncate:
        whole = exp.Trunc(this=number)
    elif dialect == "teradata":
        whole = _teradata_round_half_away(number, 0)
    else:
        # ROUND of an exact decimal rounds half away from zero on Oracle (NUMBER), Postgres
        # (numeric), DuckDB (DECIMAL), Spark (HALF_UP), Trino and SQL Server.
        whole = exp.Round(this=number)
    return exp.Cast(this=whole, to=exp.DataType.build(_TO_INTEGER_TYPES[fname]))


def _teradata_round_half_away(number: exp.Expression, scale: int) -> exp.Expression:
    """Round an exact Teradata DECIMAL half away from zero to `scale` fraction digits.

    Teradata ROUND and DECIMAL casts round halfway values by the RoundHalfwayMagUp DBS
    Control field (half to even unless it is TRUE). Adding half a unit of the last kept
    digit with the sign of the value, then truncating, rounds half away from zero on every
    setting: TRUNC(n + SIGN(n) * 0.005, 2).
    """
    half = exp.Literal.number(format(Decimal(5).scaleb(-(scale + 1)), "f"))
    shifted = exp.Add(
        this=number, expression=exp.Mul(this=exp.Sign(this=number.copy()), expression=half)
    )
    if scale == 0:
        return exp.Trunc(this=shifted)
    return exp.Trunc(this=shifted, decimals=exp.Literal.number(scale))


def _lower_to_decimal(
    args: list[exp.Expression], dialect: str, result_scale: int | None
) -> exp.Expression:
    """Translate TO_DECIMAL(value[, scale]); the cast rounds half away from zero.

    PowerCenter requires the scale to be an integer literal from 0 to 28. Oracle, Postgres,
    DuckDB, Spark and Trino casts to DECIMAL round half away from zero; Teradata gets an
    explicit rounding, because its casts follow the RoundHalfwayMagUp setting.
    """
    if len(args) not in (1, 2):
        raise _ExpressionTranslationError(
            f"TO_DECIMAL takes a value and an optional scale, not {len(args)} argument(s)"
        )
    scale_arg: int | None = None
    if len(args) == 2:
        scale_arg = _int_literal_value(args[1])
        if scale_arg is None or not 0 <= scale_arg <= 28:
            raise _ExpressionTranslationError(
                "TO_DECIMAL scale must be an integer literal from 0 to 28 to translate exactly"
            )
    target = _to_decimal_type(dialect, scale_arg, result_scale)
    if dialect != "teradata":
        return exp.Cast(this=args[0], to=target)
    scale_node = target.expressions[1] if len(target.expressions) == 2 else None
    scale = int(scale_node.name) if scale_node is not None else _DEFAULT_DECIMAL_SCALE
    if scale > 36:
        raise _ExpressionTranslationError(
            f"TO_DECIMAL with scale {scale} has no exact rounding on dialect 'teradata'"
        )
    number = exp.Cast(
        this=args[0], to=exp.DataType.build(f"DECIMAL(38, {max(18, scale + 1)})")
    )
    return exp.Cast(this=_teradata_round_half_away(number, scale), to=target)


def _strftime_date_format(fmt: str) -> str | None:
    """Return the strftime codes for a PowerCenter date format, or None if not exact."""
    upper = fmt.upper()
    out: list[str] = []
    pos = 0
    while pos < len(upper):
        match = _PC_DATE_FORMAT_TOKEN_RE.match(upper, pos)
        if match is None:
            return None
        out.append(_PC_DATE_FORMAT_CODES.get(match.group(0), match.group(0)))
        pos = match.end()
    return "".join(out) or None


def _date_to_text(value: exp.Expression, fmt: str, dialect: str, what: str) -> exp.Expression:
    """Format a date/time as text with a PowerCenter date format string."""
    if dialect in _NATIVE_TO_CHAR_DIALECTS:
        return exp.ToChar(this=value, format=exp.Literal.string(fmt))
    if dialect in _STRFTIME_TO_CHAR_DIALECTS:
        codes = _strftime_date_format(fmt)
        if codes is None:
            raise _ExpressionTranslationError(
                f"{what}: the date format '{fmt}' has no exact form on dialect '{dialect}'; "
                "only YYYY, YY, MM, DD, HH24, HH12, HH, MI, SS and the separators "
                "space / - : . , are translated"
            )
        return exp.TimeToStr(this=value, format=exp.Literal.string(codes))
    raise _ExpressionTranslationError(
        f"{what}: date to text conversion is not implemented for dialect '{dialect}'"
    )


def _number_literal_text(node: exp.Expression) -> str | None:
    """Return PowerCenter's text for a numeric literal (plain notation, no trailing zeros)."""
    if not isinstance(node, exp.Literal) or node.is_string:
        return None
    try:
        value = Decimal(node.this)
    except InvalidOperation:
        return None
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text


def _number_to_text(value: exp.Expression, dialect: str, what: str) -> exp.Expression:
    """Render a number as PowerCenter text: plain decimal notation, a leading zero before
    the point, no trailing fraction zeros, and '.' as the decimal separator (0.50 -> '0.5').

    PowerCenter TO_CHAR(number) returns decimal notation for values in [1e-16, 1e16) and
    drops trailing zeros (Transformation Language Reference, TO_CHAR (Numbers)). Sessions
    without high precision process Decimal ports as Double, which has no trailing zeros.
    """
    literal = _number_literal_text(value)
    if literal is not None:
        return exp.Literal.string(literal)
    if dialect not in _NUMBER_TEXT_DIALECTS:
        raise _ExpressionTranslationError(
            f"{what}: the PowerCenter text form of a number (plain decimal, leading zero, "
            f"no trailing zeros) is not implemented for dialect '{dialect}'"
        )
    if dialect == "oracle":
        # Oracle TO_CHAR(n, 'TM9') is the text minimum: fixed notation up to 64 characters
        # and no trailing zeros, but no leading zero ('.5'). The nlsparam pins '.', which
        # the session NLS_NUMERIC_CHARACTERS would otherwise choose.
        text: exp.Expression = exp.ToChar(
            this=exp.Cast(this=value, to=exp.DataType.build("NUMBER", dialect="oracle")),
            format=exp.Literal.string("TM9"),
            nlsparam=exp.Literal.string("NLS_NUMERIC_CHARACTERS='.,'"),
        )
        # Oracle replace strings take back references \1 to \9 only, so '\10.' is \1 + '0.'.
        return exp.RegexpReplace(
            this=text,
            expression=exp.Literal.string("^(-?)[.]"),
            replacement=exp.Literal.string("\\10."),
        )
    if dialect == "postgres":
        # NUMERIC text never uses an exponent; a double precision value becomes NUMERIC
        # with 15 significant digits.
        value = exp.Cast(this=value, to=exp.DataType.build("DECIMAL"))
    # DuckDB, Spark 3 and Trino cast DECIMAL to plain text with the scale's trailing zeros.
    text = exp.Cast(this=value, to=_varchar_datatype(dialect))
    group = "$1" if dialect in _DOLLAR_GROUP_DIALECTS else "\\1"
    return exp.RegexpReplace(
        this=text,
        expression=exp.Literal.string(_NUMBER_TEXT_TRAILING_ZEROS_RE),
        replacement=exp.Literal.string(group),
    )


def _value_to_text(
    value: exp.Expression,
    *,
    kind: str,
    dialect: str,
    date_format: str,
    what: str,
) -> exp.Expression:
    """Convert a value to text the way PowerCenter converts it implicitly or in TO_CHAR.

    Numbers become plain decimal text, dates use the session date format, and text and
    NULL stay as they are. An unknown datatype blocks: SQL would pick its own text form.
    """
    if kind in ("text", "null"):
        return value
    if kind == "numeric":
        return _number_to_text(value, dialect, what)
    if kind == "temporal":
        return _date_to_text(value, date_format, dialect, what)
    shown = value.sql()[:60]
    if kind == "unknown":
        raise _ExpressionTranslationError(
            f"{what}: PowerCenter converts a number to plain decimal text and a date to "
            f"text with the session date format ({date_format}), but the datatype of "
            f"'{shown}' is unknown; set the port datatype or convert the value explicitly"
        )
    raise _ExpressionTranslationError(
        f"{what}: '{shown}' is a {kind} value, which has no exact text conversion"
    )


_TEXT_VALUE_SLOT = "inf2dbt_text_value_slot"
_PLAIN_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_$#]*(?:\.[A-Za-z_][A-Za-z0-9_$#]*)?")


class TextConversionError(ValueError):
    """No exact PowerCenter text form exists for a value on the target dialect."""


def value_to_text_sql(
    sql: str,
    *,
    kind: str,
    target_dialect: str,
    what: str,
    date_format: str = DEFAULT_INFA_DATE_FORMAT,
) -> str:
    """Wrap translated SQL so it gives PowerCenter's text for a number or date value.

    PowerCenter converts a number or date implicitly when a port or target column of a
    string datatype receives it: plain decimal text for numbers (0.50 -> '0.5') and the
    session date format for dates. A SQL engine picks its own text form instead, so the
    conversion must be explicit. Raises TextConversionError when the dialect has none.
    """
    dialect = normalize_dialect(target_dialect)
    try:
        node = _value_to_text(
            exp.column(_TEXT_VALUE_SLOT),
            kind=kind,
            dialect=dialect,
            date_format=date_format,
            what=what,
        )
        rendered = node.sql(
            dialect=target_write_dialect(dialect),
            comments=False,
            unsupported_level=ErrorLevel.RAISE,
        )
    except (UnsupportedError, _ExpressionTranslationError) as exc:
        raise TextConversionError(strip_ansi(str(exc))) from exc
    if rendered.count(_TEXT_VALUE_SLOT) != 1:
        raise TextConversionError(f"{what}: the text conversion does not use the value once")
    value = sql.strip()
    if not _PLAIN_IDENTIFIER_RE.fullmatch(value):
        value = f"({value})"
    return rendered.replace(_TEXT_VALUE_SLOT, value)


def _lower_to_char(
    value: exp.Expression,
    fmt: exp.Expression | None,
    *,
    kind: str,
    dialect: str,
    default_date_format: str,
) -> exp.Expression:
    """Translate PowerCenter TO_CHAR(value[, format]).

    PowerCenter TO_CHAR(numeric) takes no format, so a format means the value is a date.
    """
    if fmt is not None:
        if dialect in _NATIVE_TO_CHAR_DIALECTS:
            return exp.ToChar(this=value, format=fmt)
        fmt_text = _extract_str_literal(fmt)
        if fmt_text is None:
            raise _ExpressionTranslationError(
                f"TO_CHAR(date, format) needs a string literal format on dialect '{dialect}'"
            )
        return _date_to_text(value, fmt_text, dialect, "TO_CHAR(date, format)")
    if kind in ("text", "null"):
        return exp.Cast(this=value, to=_varchar_datatype(dialect))
    return _value_to_text(
        value,
        kind=kind,
        dialect=dialect,
        date_format=default_date_format,
        what="TO_CHAR(value) without a format",
    )


def _is_concat_node(node: exp.Expression) -> bool:
    if isinstance(node, exp.Paren):
        node = node.this
    return isinstance(node, (exp.DPipe, exp.Concat)) or bool(node.meta.get("infa_concat_ops"))


def _lower_concat(
    node: exp.DPipe | exp.Concat,
    *,
    dialect: str,
    default_date_format: str,
    col_type_map: Mapping[tuple[str | None, str], str],
    var_type_map: Mapping[str, str],
    string_vars: frozenset[str],
) -> exp.Expression:
    """Translate || and CONCAT(): PowerCenter converts number and date operands to text.

    Oracle keeps native || and CONCAT(), which already ignore NULL operands; nested
    concatenations were lowered first (post-order), so only direct operands are converted.
    """

    def _text(op: exp.Expression) -> exp.Expression:
        kind = _infer_expr_value_kind(
            op,
            col_type_map=col_type_map,
            var_type_map=var_type_map,
            string_vars=string_vars,
        )
        return _value_to_text(
            op,
            kind=kind,
            dialect=dialect,
            date_format=default_date_format,
            what="Concatenation (|| or CONCAT)",
        )

    if dialect != "oracle":
        return _null_safe_concat([_text(op) for op in _flatten_concat_ops(node)], dialect)
    if isinstance(node, exp.DPipe):
        for key in ("this", "expression"):
            child = node.args.get(key)
            if isinstance(child, exp.Expression) and not _is_concat_node(child):
                node.set(key, _text(child))
        return node
    node.set("expressions", [e if _is_concat_node(e) else _text(e) for e in node.expressions])
    return node


def _lower_md5(arg: exp.Expression, dialect: str) -> exp.Expression:
    """Lower MD5(x); OracleExadata19c owns Oracle STANDARD_HASH emission."""
    if dialect == "tsql":
        return exp.Lower(
            this=exp.Anonymous(
                this="CONVERT",
                expressions=[
                    exp.DataType.build("VARCHAR(32)", dialect="tsql"),
                    exp.Anonymous(
                        this="HASHBYTES",
                        expressions=[exp.Literal.string("MD5"), arg],
                    ),
                    exp.Literal.number(2),
                ],
            )
        )
    return exp.MD5(this=arg)


def _lower_prefix_in(node: InfaPrefixIn) -> exp.Expression:
    """Lower Informatica prefix IN(expr, v1, v2[, ..., case_flag]) to SQL (expr IN (...))."""
    args = list(node.expressions)
    if len(args) < 2:
        raise _ExpressionTranslationError(f"IN() needs at least 2 arguments, got {len(args)}")
    target = args[0]
    values = args[1:]
    if (
        len(values) >= 2
        and _int_literal_value(values[-1]) in (0, 1)
        and all(_extract_str_literal(v) is not None for v in values[:-1])
    ):
        flag = _int_literal_value(values[-1])
        values = values[:-1]
        if flag == 0 and not all(_is_caseless(_extract_str_literal(v) or "") for v in values):
            target = exp.Lower(this=target)
            lowered_values: list[exp.Expression] = []
            for v in values:
                lit = _extract_str_literal(v) or ""
                lowered_values.append(
                    exp.Literal.string(lit.lower()) if lit.isascii() else exp.Lower(this=v)
                )
            values = lowered_values
    return exp.Paren(this=exp.In(this=target, expressions=values))


def _simplify_coalesce_case(node: exp.Case) -> exp.Expression:
    """Optimize single-branch CASE WHEN (x IS NULL) THEN y ELSE x END -> COALESCE(x, y)."""
    ifs = node.args.get("ifs") or []
    default_expr = node.args.get("default")
    if node.this is None and len(ifs) == 1 and default_expr is not None:
        only_if = ifs[0]
        cond = only_if.this
        unwrapped = cond.this if isinstance(cond, exp.Paren) else cond
        if (
            isinstance(unwrapped, exp.Is)
            and isinstance(unwrapped.expression, exp.Null)
            and unwrapped.this == default_expr
        ):
            return exp.Coalesce(
                this=unwrapped.this.copy(),
                expressions=[only_if.args["true"].copy()],
            )
    return node


def _lower_decode_case(node: exp.DecodeCase) -> exp.Expression:
    """Lower sqlglot-parsed DECODE(...) (exp.DecodeCase) with Informatica TRUE and NULL rules."""
    args = list(node.expressions)
    if len(args) < 3:
        raise _ExpressionTranslationError(f"DECODE() needs at least 3 arguments, got {len(args)}")
    first = args[0]
    rest = args[1:]
    default_expr: exp.Expression | None = None
    if len(rest) % 2 == 1:
        default_expr = rest[-1]
        rest = rest[:-1]
    if _is_true_literal(first):
        ifs = [exp.If(this=rest[k], true=rest[k + 1]) for k in range(0, len(rest), 2)]
        return _simplify_coalesce_case(exp.Case(ifs=ifs, default=default_expr))
    if any(isinstance(rest[k], exp.Null) for k in range(0, len(rest), 2)):
        ifs = [
            exp.If(
                this=(
                    exp.Is(this=exp.Paren(this=first.copy()), expression=exp.Null())
                    if isinstance(rest[k], exp.Null)
                    else exp.EQ(this=exp.Paren(this=first.copy()), expression=rest[k])
                ),
                true=rest[k + 1],
            )
            for k in range(0, len(rest), 2)
        ]
        return _simplify_coalesce_case(exp.Case(ifs=ifs, default=default_expr))
    ifs = [exp.If(this=rest[k], true=rest[k + 1]) for k in range(0, len(rest), 2)]
    return exp.Case(this=first, ifs=ifs, default=default_expr)


_REG_MATCH_SUPPORTED_DIALECTS = frozenset(
    {"postgres", "duckdb", "oracle", "teradata", "spark", "trino"}
)
_LEADING_INLINE_FLAGS_RE = re.compile(r"^(\(\?[a-zA-Z]+\))(.*)$", re.DOTALL)
_REGEX_BACKREF_RE = re.compile(r"(?<!\\)\\[1-9]")

_IIF_TEXT_DATATYPES = frozenset(
    {
        "text",
        "string",
        "nstring",
        "varchar",
        "varchar2",
        "nvarchar2",
        "nvarchar",
        "char",
        "nchar",
        "character",
        "ntext",
        "clob",
        "nclob",
        "long",
        "xml",
    }
)
_IIF_NUMERIC_DATATYPES = frozenset(
    {
        "numeric",
        "integer",
        "int",
        "small integer",
        "smallint",
        "bigint",
        "tinyint",
        "decimal",
        "dec",
        "number",
        "number(p,s)",
        "double",
        "double precision",
        "float",
        "real",
        "binary_double",
        "binary_float",
    }
)
_IIF_TEMPORAL_DATATYPES = frozenset(
    {"temporal", "date/time", "date", "datetime", "datetime2", "smalldatetime", "timestamp", "time"}
)
_IIF_BOOLEAN_DATATYPES = frozenset({"boolean", "bool"})
_IIF_BINARY_DATATYPES = frozenset({"binary", "blob", "bytea", "varbinary", "raw", "varbyte"})

_IIF_ANON_TEXT_FUNCS = frozenset(
    {
        "CONCAT",
        "CONCAT_WS",
        "SUBSTR",
        "SUBSTRING",
        "TRIM",
        "LTRIM",
        "RTRIM",
        "UPPER",
        "LOWER",
        "INITCAP",
        "REPLACE",
        "REGEXP_REPLACE",
        "TRANSLATE",
        "LPAD",
        "RPAD",
        "CHR",
        "MD5",
        "STANDARD_HASH",
        "RAWTOHEX",
        "REVERSE",
        "LEFT",
        "RIGHT",
        "SOUNDEX",
        "REGEXP_SUBSTR",
        "REGEXP_EXTRACT",
        "TO_CHAR",
    }
)
_IIF_ANON_NUMERIC_FUNCS = frozenset(
    {
        "LENGTH",
        "LEN",
        "CHAR_LENGTH",
        "CHARACTER_LENGTH",
        "OCTET_LENGTH",
        "INSTR",
        "STRPOS",
        "POSITION",
        "ASCII",
        "ABS",
        "FLOOR",
        "CEIL",
        "CEILING",
        "MOD",
        "POWER",
        "POW",
        "SQRT",
        "LN",
        "LOG",
        "EXP",
        "SIGN",
        "SIN",
        "COS",
        "TAN",
        "TO_NUMBER",
        "MONTHS_BETWEEN",
        "UNIX_MICROS",
        "DATEDIFF",
        "DATEDIFF_BIG",
        "DATE_DIFF",
        "DAY",
        "MONTH",
        "YEAR",
        "DAYOFYEAR",
        "DAY_OF_YEAR",
        "TD_DAY_OF_YEAR",
        "DATEPART",
        "PATINDEX",
        "REGEXP_SIMILAR",
        "REGEXP_INSTR",
        "REGEXP_COUNT",
        "CARDINALITY",
    }
)
_IIF_ANON_TEMPORAL_FUNCS = frozenset(
    {
        "STRPTIME",
        "TRY_STRPTIME",
        "TO_DATE",
        "TO_TIMESTAMP",
        "TRY_TO_TIMESTAMP",
        "DATE_PARSE",
        "DATEADD",
        "DATE_ADD",
        "TIMESTAMPADD",
        "ADD_MONTHS",
        "LAST_DAY",
        "LAST_DAY_OF_MONTH",
        "EOMONTH",
        "NEXT_DAY",
        "SYSDATE",
        "SYSTIMESTAMP",
        "CURRENT_TIMESTAMP",
        "CURRENT_DATE",
    }
)
_IIF_ANON_BOOL_FUNCS = frozenset({"REGEXP_LIKE", "REGEXP_MATCHES", "REGEXP_FULL_MATCH"})


def _normalize_value_kind(raw: object) -> str:
    """Normalize a ValueInfo, ValueType, or Informatica/SQL datatype string into a kind."""
    if raw is None:
        return "unknown"
    kind_attr = getattr(raw, "kind", None)
    text = str(kind_attr if kind_attr is not None else raw).strip().lower()
    if text in ("text", "numeric", "temporal", "boolean", "binary", "null", "unknown"):
        return text
    if text in _IIF_NUMERIC_DATATYPES:
        return "numeric"
    base = text.split("(")[0].strip()
    if base in _IIF_TEXT_DATATYPES:
        return "text"
    if base in _IIF_NUMERIC_DATATYPES:
        return "numeric"
    if base in _IIF_TEMPORAL_DATATYPES or base.startswith(("timestamp", "datetime")):
        return "temporal"
    if base in _IIF_BOOLEAN_DATATYPES:
        return "boolean"
    if base in _IIF_BINARY_DATATYPES:
        return "binary"
    return "unknown"


def _normalize_col_type_map(
    col_types: Mapping[object, object] | None,
) -> dict[tuple[str | None, str], str]:
    """Build a normalized (table_or_none, lower_col) -> kind lookup table."""
    out: dict[tuple[str | None, str], str] = {}
    if not col_types:
        return out
    for key, val in col_types.items():
        kind = _normalize_value_kind(val)
        if isinstance(key, tuple) and len(key) == 2:
            tbl = str(key[0]).lower() if key[0] else None
            col = str(key[1]).lower()
            out[(tbl, col)] = kind
            if tbl is not None:
                out.setdefault((None, col), kind)
        else:
            out[(None, str(key).lower())] = kind
    return out


def _combine_known_kinds(kinds: list[str]) -> str:
    non_null = [k for k in kinds if k != "null"]
    if not non_null:
        return "null"
    if "unknown" in non_null:
        return "unknown"
    unique = set(non_null)
    return next(iter(unique)) if len(unique) == 1 else "unknown"


def _infer_expr_value_kind(
    node: exp.Expression | None,
    *,
    col_type_map: Mapping[tuple[str | None, str], str],
    var_type_map: Mapping[str, str],
    string_vars: frozenset[str],
) -> str:
    """Statically infer the datatype kind of an already-lowered expression AST."""
    if node is None:
        return "unknown"
    if isinstance(node, exp.Paren):
        return _infer_expr_value_kind(
            node.this,
            col_type_map=col_type_map,
            var_type_map=var_type_map,
            string_vars=string_vars,
        )
    if isinstance(node, exp.Null):
        return "null"
    if isinstance(node, exp.Boolean):
        return "boolean"
    if isinstance(node, exp.Literal):
        return "text" if node.is_string else "numeric"
    if isinstance(node, exp.Neg):
        return "numeric"
    if isinstance(node, exp.Column):
        col_lower = node.name.lower()
        if not node.table:
            if col_lower == "__infa_sessstarttime__":
                return "temporal"
            if col_lower == "__infa_run_id_var__":
                return "numeric"
            if col_lower.startswith("__infa_var_") and col_lower.endswith("__"):
                vname = col_lower[len("__infa_var_") : -2]
                if vname in string_vars:
                    return "text"
                return var_type_map.get(vname, "unknown")
            if col_lower.startswith("__infa_pm_") and col_lower.endswith("__"):
                return "text"
            if col_lower.startswith("__infa_unconn_lkp_"):
                return "unknown"
        tbl = node.table.lower() if node.table else None
        if tbl is not None and (tbl, col_lower) in col_type_map:
            return col_type_map[(tbl, col_lower)]
        return col_type_map.get((None, col_lower), "unknown")
    if isinstance(node, (exp.Cast, exp.TryCast)):
        dtype = node.to
        if dtype is None:
            return "unknown"
        if dtype.is_type(*exp.DataType.TEXT_TYPES):
            return "text"
        if dtype.is_type(*exp.DataType.NUMERIC_TYPES):
            return "numeric"
        if dtype.is_type(*exp.DataType.TEMPORAL_TYPES):
            return "temporal"
        if dtype.is_type(exp.DataType.Type.BOOLEAN):
            return "boolean"
        if dtype.is_type(exp.DataType.Type.BINARY, exp.DataType.Type.VARBINARY):
            return "binary"
        return _normalize_value_kind(dtype.sql())
    if isinstance(node, exp.ToNumber):
        return "numeric"
    if isinstance(node, (exp.ToChar, exp.TimeToStr)):
        return "text"
    if isinstance(
        node,
        (
            exp.StrToDate,
            exp.StrToTime,
            exp.CurrentTimestamp,
            exp.CurrentDate,
            exp.CurrentTime,
            exp.Systimestamp,
            exp.Localtime,
            exp.DateTrunc,
            exp.TimestampTrunc,
            exp.DateAdd,
            exp.DateSub,
            exp.AddMonths,
            exp.LastDay,
            InfaAddToDateOp,
        ),
    ):
        return "temporal"
    if isinstance(
        node,
        (
            exp.DPipe,
            exp.Concat,
            exp.ConcatWs,
            exp.Lower,
            exp.Upper,
            exp.Trim,
            exp.Substring,
            exp.Replace,
            exp.RegexpReplace,
            exp.MD5,
            exp.Initcap,
            exp.Pad,
            exp.Chr,
            exp.Hex,
            exp.Left,
            exp.Right,
            exp.Reverse,
            exp.Soundex,
            exp.Space,
            InfaReplaceChrOp,
            InfaReplaceStrOp,
        ),
    ):
        return "text"
    if isinstance(
        node,
        (
            exp.Extract,
            exp.Length,
            exp.StrPosition,
            exp.Count,
            exp.Ascii,
            exp.Sum,
            exp.Avg,
            exp.Abs,
            exp.Floor,
            exp.Ceil,
            exp.Pow,
            exp.Sqrt,
            exp.Ln,
            exp.Log,
            exp.Exp,
            exp.Sign,
            exp.DateDiff,
            exp.MonthsBetween,
            InfaDateDiffOp,
            exp.DayOfYear,
            exp.Mul,
            exp.Div,
            exp.IntDiv,
            exp.Mod,
        ),
    ):
        return "numeric"
    if isinstance(node, (exp.Add, exp.Sub)):
        left_k = _infer_expr_value_kind(
            node.left,
            col_type_map=col_type_map,
            var_type_map=var_type_map,
            string_vars=string_vars,
        )
        right_k = _infer_expr_value_kind(
            node.right,
            col_type_map=col_type_map,
            var_type_map=var_type_map,
            string_vars=string_vars,
        )
        if isinstance(node.left, exp.Interval) or isinstance(node.right, exp.Interval):
            return "temporal"
        if isinstance(node, exp.Add) and "temporal" in (left_k, right_k):
            return "temporal"
        if isinstance(node, exp.Sub) and left_k == "temporal" and right_k != "temporal":
            return "temporal"
        if left_k == "numeric" and right_k == "numeric":
            return "numeric"
        return "unknown"
    if isinstance(node, exp.Round):
        inner_k = _infer_expr_value_kind(
            node.this,
            col_type_map=col_type_map,
            var_type_map=var_type_map,
            string_vars=string_vars,
        )
        return inner_k if inner_k in ("numeric", "temporal") else "unknown"
    if isinstance(node, exp.Case):
        branches = [
            _infer_expr_value_kind(
                if_n.args.get("true"),
                col_type_map=col_type_map,
                var_type_map=var_type_map,
                string_vars=string_vars,
            )
            for if_n in (node.args.get("ifs") or [])
        ]
        if node.args.get("default") is not None:
            branches.append(
                _infer_expr_value_kind(
                    node.args.get("default"),
                    col_type_map=col_type_map,
                    var_type_map=var_type_map,
                    string_vars=string_vars,
                )
            )
        return _combine_known_kinds(branches)
    if isinstance(node, exp.Coalesce):
        items = [node.this, *node.expressions]
        return _combine_known_kinds(
            [
                _infer_expr_value_kind(
                    item,
                    col_type_map=col_type_map,
                    var_type_map=var_type_map,
                    string_vars=string_vars,
                )
                for item in items
            ]
        )
    if isinstance(node, (exp.Min, exp.Max, exp.First, exp.Last, InfaFirstLastOp)):
        return _infer_expr_value_kind(
            node.this,
            col_type_map=col_type_map,
            var_type_map=var_type_map,
            string_vars=string_vars,
        )
    if isinstance(
        node,
        (
            exp.And,
            exp.Or,
            exp.Not,
            exp.Is,
            exp.EQ,
            exp.NEQ,
            exp.GT,
            exp.GTE,
            exp.LT,
            exp.LTE,
            exp.In,
            exp.Between,
            exp.Like,
            exp.ILike,
            exp.RegexpLike,
            exp.RegexpFullMatch,
        ),
    ):
        return "boolean"
    if isinstance(node, exp.Anonymous):
        fname = node.name.upper()
        if fname in _IIF_ANON_TEXT_FUNCS:
            return "text"
        if fname in _IIF_ANON_NUMERIC_FUNCS:
            return "numeric"
        if fname in _IIF_ANON_TEMPORAL_FUNCS:
            return "temporal"
        if fname in _IIF_ANON_BOOL_FUNCS:
            return "boolean"
        if fname in ("NVL", "IFNULL", "COALESCE"):
            return _combine_known_kinds(
                [
                    _infer_expr_value_kind(
                        arg,
                        col_type_map=col_type_map,
                        var_type_map=var_type_map,
                        string_vars=string_vars,
                    )
                    for arg in node.expressions
                ]
            )
        if (
            fname in ("ANY_VALUE", "FIRST", "LAST", "FIRST_VALUE", "LAST_VALUE")
            and node.expressions
        ):
            return _infer_expr_value_kind(
                node.expressions[0],
                col_type_map=col_type_map,
                var_type_map=var_type_map,
                string_vars=string_vars,
            )
    return "unknown"


def _lower_get_date_part(args: list[exp.Expression], dialect: str) -> exp.Expression:
    """Lower GET_DATE_PART(date, format) with strict PowerCenter format validation."""
    if len(args) != 2:
        raise _ExpressionTranslationError(
            f"GET_DATE_PART needs 2 arguments (date, format), got {len(args)}"
        )
    raw_fmt = _extract_str_literal(args[1])
    if raw_fmt is None:
        raise _ExpressionTranslationError(
            f"GET_DATE_PART format must be a string literal, got '{args[1].sql(dialect=dialect)}'"
        )
    key = raw_fmt.strip().upper()
    if not key:
        raise _ExpressionTranslationError("GET_DATE_PART format string must not be empty")

    d = args[0]
    simple_unit = _DATE_PART_MAP.get(key)
    if simple_unit is not None:
        extracted = exp.Extract(this=exp.Var(this=simple_unit), expression=d)
        if simple_unit == "SECOND" and dialect in ("postgres", "oracle", "teradata"):
            # Postgres/Oracle/Teradata EXTRACT(SECOND) includes fractional seconds; PowerCenter
            # GET_DATE_PART(d, 'SS') returns an integer 0..59.
            return exp.Cast(this=exp.Floor(this=extracted), to=exp.DataType.build("INTEGER"))
        return extracted

    if key == "DDD":
        if dialect in ("postgres", "duckdb", "trino"):
            return exp.Extract(this=exp.Var(this="DOY"), expression=d)
        if dialect == "oracle":
            return exp.Cast(
                this=exp.Anonymous(this="TO_CHAR", expressions=[d, exp.Literal.string("DDD")]),
                to=exp.DataType.build("INTEGER"),
            )
        if dialect == "spark":
            return exp.Anonymous(this="DAYOFYEAR", expressions=[d])
        if dialect == "tsql":
            return exp.Anonymous(this="DATEPART", expressions=[exp.Var(this="DAYOFYEAR"), d])
        if dialect == "teradata":
            return exp.Anonymous(this="TD_DAY_OF_YEAR", expressions=[d])
        raise _ExpressionTranslationError(
            f"GET_DATE_PART format 'DDD' (day of year) is not implemented for dialect '{dialect}'"
        )

    if key == "MS":
        if dialect == "duckdb":
            return exp.Paren(
                this=exp.Mod(
                    this=exp.Extract(this=exp.Var(this="MILLISECOND"), expression=d),
                    expression=exp.Literal.number(1000),
                )
            )
        if dialect == "postgres":
            ms_int = exp.Cast(
                this=exp.Floor(
                    this=exp.Extract(this=exp.Var(this="MILLISECONDS"), expression=d)
                ),
                to=exp.DataType.build("INTEGER"),
            )
            return exp.Paren(this=exp.Mod(this=ms_int, expression=exp.Literal.number(1000)))
        if dialect == "trino":
            return exp.Extract(this=exp.Var(this="MILLISECOND"), expression=d)
        if dialect == "tsql":
            return exp.Anonymous(this="DATEPART", expressions=[exp.Var(this="MILLISECOND"), d])
        if dialect == "oracle":
            return exp.Cast(
                this=exp.Anonymous(
                    this="TO_CHAR",
                    expressions=[
                        exp.Cast(this=d, to=exp.DataType.build("TIMESTAMP")),
                        exp.Literal.string("FF3"),
                    ],
                ),
                to=exp.DataType.build("INTEGER"),
            )
        raise _ExpressionTranslationError(
            f"GET_DATE_PART format 'MS' (milliseconds) is not implemented for dialect '{dialect}'"
        )

    if key == "US":
        if dialect == "duckdb":
            return exp.Paren(
                this=exp.Mod(
                    this=exp.Extract(this=exp.Var(this="MICROSECOND"), expression=d),
                    expression=exp.Literal.number(1000000),
                )
            )
        if dialect == "postgres":
            us_int = exp.Cast(
                this=exp.Floor(
                    this=exp.Extract(this=exp.Var(this="MICROSECONDS"), expression=d)
                ),
                to=exp.DataType.build("BIGINT"),
            )
            return exp.Paren(this=exp.Mod(this=us_int, expression=exp.Literal.number(1000000)))
        if dialect == "tsql":
            return exp.Anonymous(this="DATEPART", expressions=[exp.Var(this="MICROSECOND"), d])
        if dialect == "oracle":
            return exp.Cast(
                this=exp.Anonymous(
                    this="TO_CHAR",
                    expressions=[
                        exp.Cast(this=d, to=exp.DataType.build("TIMESTAMP")),
                        exp.Literal.string("FF6"),
                    ],
                ),
                to=exp.DataType.build("INTEGER"),
            )
        raise _ExpressionTranslationError(
            f"GET_DATE_PART format 'US' (microseconds) is not implemented for dialect '{dialect}'"
        )

    if key == "NS":
        if dialect == "tsql":
            return exp.Anonymous(this="DATEPART", expressions=[exp.Var(this="NANOSECOND"), d])
        if dialect == "oracle":
            return exp.Cast(
                this=exp.Anonymous(
                    this="TO_CHAR",
                    expressions=[
                        exp.Cast(this=d, to=exp.DataType.build("TIMESTAMP(9)", dialect="oracle")),
                        exp.Literal.string("FF9"),
                    ],
                ),
                to=exp.DataType.build("INTEGER"),
            )
        raise _ExpressionTranslationError(
            f"GET_DATE_PART format 'NS' (nanoseconds) is finer than dialect '{dialect}' "
            "timestamp precision"
        )

    if key in ("D", "DY", "DAY"):
        raise _ExpressionTranslationError(
            f"GET_DATE_PART format '{raw_fmt}' is ambiguous across PowerCenter/SQL dialects "
            "(day-of-month vs day-of-week); use 'DD' for day of month or TO_CHAR(d, 'D') for "
            "day of week"
        )
    if key == "HH12":
        raise _ExpressionTranslationError(
            "GET_DATE_PART format 'HH12' (12-hour clock) is not implemented because midnight "
            "representation (0 vs 12) differs across dialects; use 'HH24' or explicit CASE"
        )

    valid = ", ".join(sorted([*_DATE_PART_MAP, "DDD", "MS", "US", "NS"]))
    raise _ExpressionTranslationError(
        f"GET_DATE_PART format '{raw_fmt}' is not a supported PowerCenter date part "
        f"(supported: {valid})"
    )


def _lower_reg_match(args: list[exp.Expression], dialect: str) -> exp.Expression:
    """Lower REG_MATCH(subject, pattern) with PowerCenter full-string anchoring."""
    if len(args) != 2:
        raise _ExpressionTranslationError(
            f"REG_MATCH needs 2 arguments (subject, pattern), got {len(args)}"
        )
    if dialect not in _REG_MATCH_SUPPORTED_DIALECTS:
        raise _ExpressionTranslationError(f"REG_MATCH is not implemented for dialect '{dialect}'")

    subject, pattern = args[0], args[1]
    if dialect == "duckdb":
        return exp.Anonymous(this="REGEXP_FULL_MATCH", expressions=[subject, pattern])
    if dialect == "teradata":
        # Teradata REGEXP_SIMILAR enforces a full-string match by default.
        sim = exp.Anonymous(this="REGEXP_SIMILAR", expressions=[subject, pattern])
        return exp.Paren(this=exp.EQ(this=sim, expression=exp.Literal.number(1)))
    if isinstance(pattern, exp.Null):
        return exp.RegexpLike(this=subject, expression=exp.Null())

    pat_lit = _extract_str_literal(pattern)
    if dialect == "postgres":
        if pat_lit is not None:
            flag_match = _LEADING_INLINE_FLAGS_RE.match(pat_lit)
            if flag_match:
                anchored = f"{flag_match.group(1)}^(?:{flag_match.group(2)})$"
            else:
                anchored = f"^(?:{pat_lit})$"
            return exp.RegexpLike(this=subject, expression=exp.Literal.string(anchored))
        dyn = exp.Paren(
            this=exp.DPipe(
                this=exp.DPipe(this=exp.Literal.string("^(?:"), expression=pattern),
                expression=exp.Literal.string(")$"),
            )
        )
        return exp.RegexpLike(this=subject, expression=dyn)

    if dialect == "spark":
        if pat_lit is not None:
            return exp.RegexpLike(
                this=subject, expression=exp.Literal.string(rf"\A(?:{pat_lit})\z")
            )
        dyn = exp.Anonymous(
            this="CONCAT",
            expressions=[exp.Literal.string(r"\A(?:"), pattern, exp.Literal.string(r")\z")],
        )
        return exp.RegexpLike(this=subject, expression=dyn)

    if dialect == "trino":
        if pat_lit is not None:
            return exp.RegexpLike(
                this=subject, expression=exp.Literal.string(rf"\A(?:{pat_lit})\z")
            )
        dyn = exp.Paren(
            this=exp.DPipe(
                this=exp.DPipe(this=exp.Literal.string(r"\A(?:"), expression=pattern),
                expression=exp.Literal.string(r")\z"),
            )
        )
        return exp.RegexpLike(this=subject, expression=dyn)

    # Oracle 19c REGEXP_LIKE supports Perl \A and \z anchors but lacks POSIX (?:...) groups.
    if pat_lit is None:
        raise _ExpressionTranslationError(
            "REG_MATCH with a non-literal pattern cannot be anchored safely on dialect 'oracle'"
        )
    if _REGEX_BACKREF_RE.search(pat_lit):
        raise _ExpressionTranslationError(
            "REG_MATCH pattern containing backreferences cannot be wrapped safely in Oracle "
            "REGEXP_LIKE (Oracle lacks non-capturing groups)"
        )
    return exp.RegexpLike(this=subject, expression=exp.Literal.string(rf"\A({pat_lit})\z"))


def _lower_infa_node(
    node: exp.Expression,
    *,
    dialect: str,
    used_macros: list[str],
    result_scale: int | None,
    order_by: str | None,
    default_date_format: str,
    is_case_when: bool,
    col_type_map: Mapping[tuple[str | None, str], str],
    var_type_map: Mapping[str, str],
    string_vars: frozenset[str],
) -> exp.Expression:
    """Lower one already-child-lowered AST node in a single post-order pass."""

    def _kind(value: exp.Expression) -> str:
        return _infer_expr_value_kind(
            value,
            col_type_map=col_type_map,
            var_type_map=var_type_map,
            string_vars=string_vars,
        )

    def _implicit_text_arg(value: exp.Expression, what: str) -> exp.Expression:
        kind = _kind(value)
        if kind not in ("numeric", "temporal"):
            return value
        return _value_to_text(
            value, kind=kind, dialect=dialect, date_format=default_date_format, what=what
        )

    # PowerCenter string functions convert a number or date argument to text implicitly.
    # SQL would convert it with its own rules (Oracle: '.5' and NLS_DATE_FORMAT).
    if isinstance(node, _STRING_SUBJECT_NODES) and isinstance(node.this, exp.Expression):
        node.set("this", _implicit_text_arg(node.this, "String function argument"))
    if isinstance(node, (InfaReplaceChr, InfaReplaceStr)) and len(node.expressions) > 1:
        args = list(node.expressions)
        args[1] = _implicit_text_arg(args[1], "REPLACECHR / REPLACESTR input string")
        node.set("expressions", args)

    if isinstance(node, InfaPrefixIn):
        return _lower_prefix_in(node)
    if isinstance(node, InfaCondAgg):
        agg_cls = _COND_AGG_CLASSES[node.args["agg"].name.upper()]
        return agg_cls(this=exp.Case(ifs=[exp.If(this=node.expression, true=node.this)]))
    if isinstance(node, InfaSystimestamp):
        return _lower_systimestamp(list(node.expressions), dialect)
    if isinstance(node, InfaDateDiff):
        return _lower_date_diff(list(node.expressions), dialect)
    if isinstance(node, InfaAddToDate):
        return _lower_add_to_date(list(node.expressions), dialect)
    if isinstance(node, InfaReplaceChr):
        return _lower_replacechr(list(node.expressions), dialect)
    if isinstance(node, InfaReplaceStr):
        return _lower_replacestr(list(node.expressions), dialect)
    if isinstance(node, exp.DecodeCase):
        return _lower_decode_case(node)

    if isinstance(node, exp.Column) and not node.table and node.name.upper() == "SYSDATE":
        return exp.CurrentTimestamp()
    if isinstance(node, exp.MD5):
        return _lower_md5(node.this, dialect)
    if isinstance(node, exp.StrToDate):
        return _lower_to_date(node, dialect, default_date_format)
    if isinstance(node, (exp.DPipe, exp.Concat)):
        return _lower_concat(
            node,
            dialect=dialect,
            default_date_format=default_date_format,
            col_type_map=col_type_map,
            var_type_map=var_type_map,
            string_vars=string_vars,
        )
    if isinstance(node, exp.Substring):
        return _infa_substr(node, dialect)
    if isinstance(node, (exp.First, exp.Last)):
        return _lower_first_last(node, dialect, order_by)

    # Standalone IIF(...) parses as exp.If; WHEN branches inside exp.Case keep is_case_when=True.
    if isinstance(node, exp.If) and not is_case_when:
        cond = node.this.copy() if node.this is not None else exp.Boolean(this=True)
        true_branch = (
            node.args["true"].copy() if node.args.get("true") is not None else exp.Null()
        )
        false_raw = node.args.get("false")
        if false_raw is not None:
            false_branch: exp.Expression = false_raw.copy()
        else:
            # PowerCenter 2-arg IIF(cond, value1) defaults FALSE/NULL condition by value1 datatype:
            # 0 for numeric, '' for string, NULL for date/time. Fail closed when type is unknown.
            val_kind = _infer_expr_value_kind(
                true_branch,
                col_type_map=col_type_map,
                var_type_map=var_type_map,
                string_vars=string_vars,
            )
            if val_kind == "numeric":
                false_branch = exp.Literal.number(0)
            elif val_kind == "text":
                false_branch = exp.Literal.string("")
            elif val_kind == "temporal":
                false_branch = exp.Null()
            elif val_kind == "boolean":
                false_branch = exp.Boolean(this=False)
            else:
                raise _ExpressionTranslationError(
                    "2-argument IIF(cond, value1) omits value2, whose PowerCenter default "
                    "depends on value1's datatype (0 for numeric, '' for string, NULL for "
                    f"date/time), but value1's datatype is '{val_kind}'; supply an explicit "
                    "third argument"
                )
        return _simplify_coalesce_case(
            exp.Case(ifs=[exp.If(this=cond, true=true_branch)], default=false_branch)
        )

    if isinstance(node, exp.Case):
        return _simplify_coalesce_case(node)

    if isinstance(node, exp.ToChar):
        if node.args.get("nlsparam") is not None:
            raise _ExpressionTranslationError("TO_CHAR takes at most two arguments")
        return _lower_to_char(
            node.this,
            node.args.get("format"),
            kind=_kind(node.this),
            dialect=dialect,
            default_date_format=default_date_format,
        )

    if (
        isinstance(node, exp.DateTrunc)
        and node.unit is None
        and dialect in ("postgres", "duckdb", "trino", "spark")
    ):
        return exp.DateTrunc(unit=exp.Literal.string("day"), this=node.this)

    if isinstance(node, exp.Anonymous):
        fname = node.name.upper()
        args = list(node.expressions)

        if fname == "ISNULL" and len(args) == 1:
            return exp.Paren(this=exp.Is(this=args[0], expression=exp.Null()))
        if fname == "SYSDATE":
            return exp.CurrentTimestamp()
        if fname == "GET_DATE_PART":
            return _lower_get_date_part(args, dialect)
        if fname == "IS_SPACES":
            return _lower_is_spaces(args, dialect)
        if fname == "MD5" and len(args) == 1:
            return _lower_md5(args[0], dialect)
        if fname == "IS_NUMBER":
            return _lower_is_number(args, dialect)
        if fname == "IS_DATE":
            if "infa_is_date" not in used_macros:
                used_macros.append("infa_is_date")
            return _lower_is_date(args, dialect, default_date_format)
        if fname == "REG_MATCH":
            return _lower_reg_match(args, dialect)
        if fname in _TO_INTEGER_TYPES:
            kind = _kind(args[0]) if args else "unknown"
            return _lower_to_integer(fname, args, dialect, kind)
        if fname == "TO_DECIMAL":
            return _lower_to_decimal(args, dialect, result_scale)
        if fname == "TO_FLOAT" and len(args) >= 1:
            return exp.Cast(this=args[0], to=exp.DataType.build("DOUBLE"))
        if fname == "TO_CHAR" and len(args) in (1, 2):
            return _lower_to_char(
                args[0],
                args[1] if len(args) == 2 else None,
                kind=_kind(args[0]),
                dialect=dialect,
                default_date_format=default_date_format,
            )
        if fname == "SETVARIABLE" and len(args) == 2:
            return args[1]
        if fname == "ABORT":
            raise _ExpressionTranslationError(
                "Blocked for review: ABORT() stops the PowerCenter session; SQL has no "
                "equivalent, and a NULL would let bad rows load silently. Replace it with a "
                "dbt test or an explicit error-row filter.",
                code="INF-GEN-006",
            )
        if fname == "ERROR":
            raise _ExpressionTranslationError(
                "Blocked for review: ERROR() skips/rejects the row with a transformation error "
                "in PowerCenter; SQL has no row-rejection equivalent, and a NULL would let bad "
                "rows load silently. Replace it with a dbt test or an explicit error-row filter.",
                code="INF-GEN-006",
            )
        if (
            fname == "TRUNC"
            and len(args) == 1
            and dialect in ("postgres", "duckdb", "trino", "spark")
        ):
            return exp.DateTrunc(unit=exp.Literal.string("day"), this=args[0])

    return node


def _lower_infa_tree(
    tree: exp.Expression,
    *,
    dialect: str,
    used_macros: list[str],
    result_scale: int | None,
    order_by: str | None,
    default_date_format: str,
    col_type_map: Mapping[tuple[str | None, str], str],
    var_type_map: Mapping[str, str],
    string_vars: frozenset[str],
) -> exp.Expression:
    """Lower an Informatica AST in a single bottom-up post-order walk."""

    def _walk(node: exp.Expression, is_case_when: bool = False) -> exp.Expression:
        for key, value in list(node.args.items()):
            child_is_when = isinstance(node, exp.Case) and key == "ifs"
            if isinstance(value, exp.Expression):
                node.set(key, _walk(value, is_case_when=child_is_when))
            elif isinstance(value, list):
                node.set(
                    key,
                    [
                        _walk(v, is_case_when=child_is_when) if isinstance(v, exp.Expression) else v
                        for v in value
                    ],
                )
        return _lower_infa_node(
            node,
            dialect=dialect,
            used_macros=used_macros,
            result_scale=result_scale,
            order_by=order_by,
            default_date_format=default_date_format,
            is_case_when=is_case_when,
            col_type_map=col_type_map,
            var_type_map=var_type_map,
            string_vars=string_vars,
        )

    return _walk(tree.copy())


def _check_no_informatica_functions(node: exp.Expression) -> None:
    """Raise when an Informatica-only function call or source AST node is left untranslated."""
    for n in node.walk():
        if isinstance(n, UNLOWERED_INFA_NODES):
            raise _ExpressionTranslationError(
                f"Informatica AST node {type(n).__name__} was not lowered"
            )
        if isinstance(n, exp.Anonymous):
            name = n.name.upper()
            if name in _INFORMATICA_ONLY_FUNCTIONS:
                raise _ExpressionTranslationError(
                    f"Informatica function {name}() with {len(n.expressions)} argument(s) "
                    "has no translation"
                )


def _parse_single_infa_expression(text: str) -> exp.Expression | None:
    """Parse one Informatica expression; return None for empty or comment-only input."""
    stmts = [s for s in sqlglot.parse(text, read=InformaticaDialect) if s is not None]
    if not stmts:
        return None
    if len(stmts) > 1:
        raise ParseError(f"Expected one expression, parsed {len(stmts)} statements")
    return stmts[0]


def _oracle_booleans(node: exp.Expression, *, is_condition: bool) -> exp.Expression:
    """Write each truth value as 1 or 0 and each number used as a condition as ``n <> 0``.

    Oracle 19c has no BOOLEAN type: a condition cannot be a column or a CASE result, and a
    number cannot be a condition. Oracle 23 accepts both, so only 19c would fail.
    """
    if isinstance(node, exp.Paren):
        node.set("this", _oracle_booleans(node.this, is_condition=is_condition))
        return node
    is_predicate = isinstance(node, (exp.Predicate, exp.Connector, exp.Not)) or (
        isinstance(node, exp.Anonymous) and node.name.upper() == "REGEXP_LIKE"
    )
    for key, value in list(node.args.items()):
        inner = isinstance(node, (exp.Connector, exp.Not)) or (
            isinstance(node, exp.If) and key == "this" and not _is_simple_case_when(node)
        )
        if isinstance(value, exp.Expression):
            node.set(key, _oracle_booleans(value, is_condition=inner))
        elif isinstance(value, list):
            node.set(
                key,
                [
                    _oracle_booleans(v, is_condition=inner) if isinstance(v, exp.Expression) else v
                    for v in value
                ],
            )
    if is_predicate and not is_condition:
        if isinstance(node, exp.Is):
            one, zero = exp.Literal.number(1), exp.Literal.number(0)
            return exp.Case(ifs=[exp.If(this=node, true=one)], default=zero)
        return exp.Case(
            ifs=[
                exp.If(this=node.copy(), true=exp.Literal.number(1)),
                exp.If(this=exp.Not(this=exp.paren(node)), true=exp.Literal.number(0)),
            ]
        )
    if is_condition and isinstance(node, (exp.Column, exp.Case, exp.Literal, exp.Coalesce)):
        return exp.NEQ(this=node, expression=exp.Literal.number(0))
    return node


def _is_simple_case_when(node: exp.If) -> bool:
    return isinstance(node.parent, exp.Case) and node.parent.this is not None


def _keep_empty_strings(
    parsed: exp.Expression,
    *,
    col_types: Mapping[object, object] | None,
    sentinels: Mapping[str, str],
    is_condition: bool,
    col_type_map: Mapping[tuple[str | None, str], str],
    var_type_map: Mapping[str, str],
    string_vars: frozenset[str],
) -> exp.Expression:
    """Rewrite tests that depend on '' or NULL for Oracle (see empty_strings.py)."""
    opaque = {
        str(key[1] if isinstance(key, tuple) else key).lower()
        for key, info in (col_types or {}).items()
        if getattr(info, "may_be_empty", False)
    }
    never_null = {token.lower() for token, sql in sentinels.items() if sql.startswith("'{{ var(")}

    def _is_text(node: exp.Expression) -> bool:
        try:
            lowered = _lower_infa_tree(
                node,
                dialect="oracle",
                used_macros=[],
                result_scale=None,
                order_by=None,
                default_date_format=DEFAULT_INFA_DATE_FORMAT,
                col_type_map=col_type_map,
                var_type_map=var_type_map,
                string_vars=string_vars,
            )
        except (_ExpressionTranslationError, EmptyStringError):
            return True
        kind = _infer_expr_value_kind(
            lowered,
            col_type_map=col_type_map,
            var_type_map=var_type_map,
            string_vars=string_vars,
        )
        return kind in ("text", "unknown")

    return rewrite_empty_strings(
        parsed,
        opaque=lambda column: column.name.lower() in opaque,
        never_null=lambda column: column.name.lower() in never_null,
        is_text=_is_text,
        is_condition=is_condition,
    )


def translate_expression(
    expression: str,
    *,
    target_dialect: str = "postgres",
    source_artifact: str = "",
    node_name: str | None = None,
    string_vars: Collection[str] = (),
    result_scale: int | None = None,
    order_by: str | None = None,
    default_date_format: str = DEFAULT_INFA_DATE_FORMAT,
    pm_builtins: Mapping[str, str] | None = None,
    col_types: Mapping[object, object] | None = None,
    var_types: Mapping[str, object] | None = None,
    run_id_var: str | None = None,
    is_condition: bool = False,
) -> TranslationResult:
    """Translate an Informatica expression into target-dialect SQL via sqlglot.

    pm_builtins: values of built-in variables known at conversion time, for example
        {"PMMappingName": "m_x"}; they render as string literals.
    string_vars: mapping parameter/variable names (without $$ or $, any case) of string type.
        They render as quote-escaped SQL string literals instead of bare Jinja.
    result_scale: scale of the output port. TO_DECIMAL(x) without a scale argument casts to
        DECIMAL(38, result_scale). None keeps every fraction digit (see _to_decimal_type).
    order_by: target-dialect SQL for a deterministic, unique order of the Aggregator input
        rows (for example the sorted-input keys plus a row key). Without it FIRST() and
        LAST() give an INF-GEN-006 placeholder.
    default_date_format: session DateTime Format String used by TO_DATE without a format.
    col_types: optional column -> datatype/ValueInfo mapping used to resolve 2-arg IIF defaults.
    var_types: optional mapping variable (without $$) -> datatype/ValueInfo mapping for 2-arg IIF.
    run_id_var: optional dbt var name carrying a numeric run id for $PMWorkflowRunId.
        When set (or active via use_run_id_var), $PMWorkflowRunId lowers to a numeric-cast
        dbt var instead of the invocation_id UUID string.
    is_condition: the expression is a filter, router or join condition, where NULL acts like
        FALSE. Oracle tests for an empty string are shorter there.
    """
    dialect = normalize_dialect(target_dialect)
    string_var_names = frozenset(v.lstrip("$").lower() for v in string_vars)
    col_type_map = _normalize_col_type_map(col_types)
    var_type_map = {
        k.lstrip("$").lower(): _normalize_value_kind(v) for k, v in (var_types or {}).items()
    }
    diagnostics: list[ConversionDiagnostic] = []
    used_macros: list[str] = []

    raw = (expression or "").strip()
    if not raw:
        return TranslationResult(sql="NULL", diagnostics=diagnostics)

    try:
        masked, all_sentinels = _mask_template_tokens(
            raw,
            string_vars=string_var_names,
            pm_builtins=pm_builtins,
            dialect=dialect,
            source_artifact=source_artifact,
            node_name=node_name,
            diagnostics=diagnostics,
            run_id_var=run_id_var,
        )
        parsed = _parse_single_infa_expression(masked)
        if parsed is None:
            return TranslationResult(sql="NULL", diagnostics=diagnostics)
        if dialect == "oracle":
            parsed = _keep_empty_strings(
                parsed,
                col_types=col_types,
                sentinels=all_sentinels,
                is_condition=is_condition,
                col_type_map=col_type_map,
                var_type_map=var_type_map,
                string_vars=string_var_names,
            )
        transformed = _lower_infa_tree(
            parsed,
            dialect=dialect,
            used_macros=used_macros,
            result_scale=result_scale,
            order_by=order_by,
            default_date_format=default_date_format,
            col_type_map=col_type_map,
            var_type_map=var_type_map,
            string_vars=string_var_names,
        )
        _check_no_informatica_functions(transformed)
        if dialect == "oracle":
            transformed = _oracle_booleans(transformed.copy(), is_condition=is_condition)
            constant = transformed.unnest()
            if isinstance(constant, exp.Boolean) and not is_condition:
                transformed = exp.Literal.number(1 if constant.this else 0)
        # The default copy also resets parent links, which the boolean rules read.
        rendered = transformed.sql(
            dialect=target_write_dialect(dialect),
            comments=False,
            unsupported_level=ErrorLevel.RAISE,
        )
    except (
        ParseError,
        TokenError,
        UnsupportedError,
        _ExpressionTranslationError,
        EmptyStringError,
    ) as exc:
        reason = (
            "Unable to translate"
            if isinstance(exc, (_ExpressionTranslationError, EmptyStringError))
            else "Unable to parse"
        )
        if isinstance(exc, EmptyStringError):
            code = "INF-GEN-006"
        else:
            code = exc.code if isinstance(exc, _ExpressionTranslationError) else "INF-PRS-002"
        diagnostics.append(
            ConversionDiagnostic.from_code(
                code,
                source_artifact=source_artifact,
                node_name=node_name,
                message=strip_ansi(f"{reason} Informatica expression '{raw[:120]}': {exc}"),
            )
        )
        safe_comment = escaping.sql_comment(escaping.one_line(redact_secrets(raw))[:120])
        placeholder_type = "VARCHAR2(4000)" if dialect == "oracle" else "VARCHAR"
        return TranslationResult(
            sql=f"CAST(NULL AS {placeholder_type}) /* {TODO_MARKER}: {code} {safe_comment} */",
            diagnostics=diagnostics,
            used_macros=used_macros,
        )

    rendered = escape_with_placeholders(rendered, all_sentinels)
    return TranslationResult(sql=rendered, diagnostics=diagnostics, used_macros=used_macros)


def transpile_sql_override(
    sql: str,
    *,
    source_dialect: str | None = None,
    target_dialect: str = "postgres",
    source_artifact: str = "",
    node_name: str | None = None,
    pm_builtins: Mapping[str, str] | None = None,
    run_id_var: str | None = None,
) -> TranslationResult:
    """Transpile a Source Qualifier or Lookup SQL override to target_dialect via sqlglot."""
    src = normalize_dialect(source_dialect or "oracle")
    dst = normalize_dialect(target_dialect)
    diagnostics: list[ConversionDiagnostic] = []

    raw = (sql or "").strip()
    if not raw:
        return TranslationResult(sql="", diagnostics=diagnostics)

    write_dialect = target_write_dialect(dst)
    try:
        masked, var_sentinels = _mask_template_tokens(
            raw,
            pm_builtins=pm_builtins,
            dialect=dst,
            native_sql=True,
            run_id_var=run_id_var,
        )
        parsed = [s for s in sqlglot.parse(masked, read=src) if s is not None]
        if not parsed:
            return TranslationResult(sql="", diagnostics=diagnostics)
        rendered = "\n".join(
            stmt.sql(
                dialect=write_dialect,
                pretty=True,
                comments=False,
                unsupported_level=ErrorLevel.RAISE,
            )
            for stmt in parsed
        ).strip()
    except (ParseError, TokenError, UnsupportedError, _ExpressionTranslationError) as exc:
        blocked = isinstance(exc, _ExpressionTranslationError)
        code = "INF-GEN-006" if blocked else "INF-PRS-001"
        reason = "Cannot convert" if blocked else "sqlglot parse error transpiling"
        diagnostics.append(
            ConversionDiagnostic.from_code(
                code,
                source_artifact=source_artifact,
                node_name=node_name,
                message=strip_ansi(
                    f"{reason} SQL override ({src} -> {dst}): {exc}"
                ),
            )
        )
        safe_comment = escaping.sql_comment(escaping.one_line(redact_secrets(raw))[:140])
        return TranslationResult(
            sql=(
                "SELECT NULL AS _todo_sql_override "
                f"/* {TODO_MARKER}: {code} {safe_comment} */"
            ),
            diagnostics=diagnostics,
        )

    rendered = escape_with_placeholders(rendered, var_sentinels)
    return TranslationResult(sql=rendered, diagnostics=diagnostics)


def strip_jinja_for_sqlglot(sql: str) -> str:
    """Replace dbt Jinja tags with valid SQL placeholders for offline sqlglot AST checks."""
    cleaned = re.sub(r"\{\{\s*config\s*\(.*?\)\s*\}\}", "", sql, flags=re.DOTALL)
    cleaned = re.sub(
        r"\{\{\s*source\s*\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}",
        r"\1.\2",
        cleaned,
    )
    cleaned = re.sub(
        r"\{\{\s*ref\s*\(\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}",
        r"\1",
        cleaned,
    )
    cleaned = re.sub(
        r"'\{\{\s*var\s*\(\s*['\"]([^'\"]+)['\"][^)]*\)\s*\|(?:(?!\}\}).)*\}\}'",
        r"'var_\1'",
        cleaned,
    )
    cleaned = re.sub(
        r"\{\{\s*var\s*\(\s*['\"]([^'\"]+)['\"][^)]*\)\s*\|(?:(?!\}\}).)*\}\}",
        r"var_\1",
        cleaned,
    )
    cleaned = re.sub(
        r"\{\{\s*var\s*\(\s*['\"]([^'\"]+)['\"][^)]*\)\s*\}\}",
        r"'var_\1'",
        cleaned,
    )
    cleaned = re.sub(r"\{\{\s*run_started_at\s*\}\}", "CURRENT_TIMESTAMP", cleaned)
    cleaned = re.sub(
        r"\{\{\s*dbt_utils\.generate_surrogate_key\s*\(.*?\)\s*\}\}",
        "MD5('surrogate_key')",
        cleaned,
        flags=re.DOTALL,
    )
    cleaned = re.sub(r"\{%.*?%\}", "", cleaned, flags=re.DOTALL)
    return cleaned.strip()
