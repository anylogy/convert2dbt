"""ODI 12c expression translator: SnpMapExprRef substitution, #VAR/odiRef lowering, sqlglot transpile.

Fail-closed policy: anything this module cannot translate with the same meaning becomes an
ERROR diagnostic and a ``null /* TODO(odi2dbt): ... */`` placeholder, never pass-through text.
``odi2dbt validate`` rejects every remaining placeholder.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field

import sqlglot
from sqlglot import exp
from sqlglot.errors import ErrorLevel, ParseError, TokenError, UnsupportedError

from odi2dbt.convert.dialects import source_read_dialect, target_write_dialect
from odi2dbt.core import escaping
from odi2dbt.core.redaction import redact_secrets
from odi2dbt.core.strict_yaml import normalize_dialect
from odi2dbt.models.diagnostics import ConversionDiagnostic

TODO_MARKER = "TODO(odi2dbt)"

_REF_TOKEN_RE = re.compile(r"@\{(R\d+)\}")
_ODI_VAR_RE = re.compile(
    r"(?<![A-Za-z0-9_'])#(?:([A-Za-z_][A-Za-z0-9_]*)\.)?([A-Za-z_][A-Za-z0-9_]*)"
)
_ODI_BIND_RE = re.compile(r"(?<![A-Za-z0-9_:]):(?:[A-Za-z_][A-Za-z0-9_]*\.)?[A-Za-z_][A-Za-z0-9_]*")
_ODI_REF_SESS_RE = re.compile(
    r"<%=\s*odiRef\.getSession\s*\(\s*[\"']SESS_NO[\"']\s*\)\s*%>",
    re.IGNORECASE,
)
_RUN_ID_VAR_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_RUN_ID_VAR: ContextVar[str | None] = ContextVar("_RUN_ID_VAR", default=None)
_ODI_REF_ANY_RE = re.compile(r"<[%?@].*?[%?@]>", re.DOTALL)
_DATASET_PREFIX_RE = re.compile(r"\bDefault\.([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)")
_NEXTVAL_RE = re.compile(r"[._](?:NEXTVAL|CURRVAL)\b", re.IGNORECASE)
_STRING_LITERAL_RE = re.compile(r"'(?:[^']|'')*'")

_ORACLE_ONLY_FUNCS: dict[str, frozenset[str]] = {
    "SYS_GUID": frozenset(),
    "USERENV": frozenset(),
    "SYS_CONTEXT": frozenset(),
    "DUMP": frozenset(),
    "VSIZE": frozenset(),
    "LNNVL": frozenset(),
    "NANVL": frozenset(),
    "BITAND": frozenset(),
    "NVL": frozenset({"spark", "hive"}),
    "NVL2": frozenset({"spark", "hive"}),
    "DECODE": frozenset(),
    "ADD_MONTHS": frozenset({"spark", "hive"}),
    "MONTHS_BETWEEN": frozenset({"spark", "hive"}),
    "NEXT_DAY": frozenset({"spark", "hive"}),
    "INSTR": frozenset({"spark", "hive"}),
    "REGEXP_SUBSTR": frozenset({"postgres", "snowflake"}),
    "TO_DATE": frozenset({"postgres", "spark", "hive", "snowflake", "teradata"}),
    "TO_CHAR": frozenset({"postgres", "snowflake", "teradata"}),
    "TO_NUMBER": frozenset({"duckdb", "snowflake", "teradata"}),
    "TRUNC": frozenset(),
    "SYSTIMESTAMP": frozenset(),
}
_ORACLE_ONLY_COLUMNS = {"ROWNUM", "ROWID", "LEVEL", "SYSDATE", "SYSTIMESTAMP", "UID"}


@dataclass
class TranslatedExpr:
    sql: str
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)

    @property
    def blocked(self) -> bool:
        return TODO_MARKER in self.sql or any(d.severity.value == "ERROR" for d in self.diagnostics)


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


def get_run_id_var() -> str | None:
    """Return the active opt-in numeric run-id dbt var name, or None."""
    return _RUN_ID_VAR.get()


@contextmanager
def use_run_id_var(run_id_var: str | None) -> Iterator[None]:
    """Scope an opt-in numeric run-id dbt var name for odiRef.getSession('SESS_NO') lowering."""
    token = _RUN_ID_VAR.set(_validate_run_id_var(run_id_var))
    try:
        yield
    finally:
        _RUN_ID_VAR.reset(token)


def run_id_var_sql(run_id_var: str, target_dialect: str = "oracle") -> str:
    """Return numeric-cast SQL referencing the configured dbt var for ODI SESS_NO."""
    var_name = _validate_run_id_var(run_id_var)
    assert var_name is not None
    tgt = _normalize_dialect(target_dialect)
    if tgt == "oracle":
        cast_type = "NUMBER(19)"
    elif tgt == "bigquery":
        cast_type = "INT64"
    else:
        cast_type = "BIGINT"
    return f"CAST({{{{ var('{var_name}') }}}} AS {cast_type})"


def odi_var_name(token: str) -> str:
    """dbt var name for an ODI variable reference such as '#PROJ.VAR' or 'PROJ.VAR'."""
    clean = token.strip().lstrip("#:").lower()
    return re.sub(r"[^a-z0-9_]+", "_", clean).strip("_")


def todo_placeholder(code: str, what: str) -> str:
    """SQL NULL with a TODO marker that validate rejects; `what` is sanitized for a comment."""
    safe = re.sub(r"[^A-Za-z0-9 _.,:()=<>#-]+", " ", redact_secrets(what))[:160].strip()
    return f"null /* {TODO_MARKER}: {code} {safe} */"


def _normalize_dialect(dialect: str | None) -> str:
    return normalize_dialect(dialect)


def escape_with_placeholders(sql: str, placeholders: dict[str, str]) -> str:
    """Escape export text in generated SQL for dbt, then splice in the generator's own Jinja.

    `sql` holds export text (literals, identifiers) and placeholder tokens; each placeholder
    maps to generator Jinja such as `{{ var('x') }}`. Every stretch of text between tokens goes
    through escaping.jinja_text on its own, so a `{` of export text at its end is escaped and
    cannot join the `{{` of the Jinja that follows. Tokens match case-insensitively, as SQL
    generators may change their case.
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


def outside_literals(text: str, fn: Callable[[str], str]) -> str:
    """Apply fn to the parts of text that are outside single-quoted SQL literals."""
    out: list[str] = []
    pos = 0
    for m in _STRING_LITERAL_RE.finditer(text):
        out.append(fn(text[pos : m.start()]))
        out.append(m.group(0))
        pos = m.end()
    out.append(fn(text[pos:]))
    return "".join(out)


def _code_only(text: str) -> str:
    return outside_literals(text, lambda s: s).replace("''", "")


_TEMPORAL_DTYPES = frozenset(
    {
        exp.DataType.Type.DATE,
        exp.DataType.Type.TIMESTAMP,
        exp.DataType.Type.TIMESTAMPNTZ,
        exp.DataType.Type.TIMESTAMPTZ,
        exp.DataType.Type.TIMESTAMPLTZ,
    }
)
_NUMERIC_DTYPES = frozenset(
    {
        exp.DataType.Type.DECIMAL,
        exp.DataType.Type.BIGDECIMAL,
        exp.DataType.Type.DECFLOAT,
        exp.DataType.Type.INT,
        exp.DataType.Type.BIGINT,
        exp.DataType.Type.SMALLINT,
        exp.DataType.Type.TINYINT,
        exp.DataType.Type.DOUBLE,
        exp.DataType.Type.FLOAT,
    }
)
_INTERVAL_ANON_FUNCS = frozenset(
    {"NUMTODSINTERVAL", "NUMTOYMINTERVAL", "TO_DSINTERVAL", "TO_YMINTERVAL"}
)
_TEMPORAL_EXPR_TYPES = (
    exp.CurrentTimestamp,
    exp.CurrentDate,
    exp.Localtime,
    exp.Localtimestamp,
    exp.StrToDate,
    exp.StrToTime,
    exp.DateStrToDate,
    exp.TsOrDsToDate,
    exp.TsOrDsToTimestamp,
    exp.DateTrunc,
    exp.TimestampTrunc,
    exp.AddMonths,
    exp.LastDay,
    exp.NextDay,
    exp.DateAdd,
    exp.DateSub,
)
_NUMERIC_EXPR_TYPES = (
    exp.Mul,
    exp.Div,
    exp.IntDiv,
    exp.Mod,
    exp.ToNumber,
    exp.Abs,
    exp.Floor,
    exp.Ceil,
    exp.Pow,
    exp.Sqrt,
    exp.Ln,
    exp.Log,
    exp.Exp,
    exp.Sign,
    exp.Length,
    exp.StrPosition,
    exp.Extract,
    exp.DateDiff,
    exp.MonthsBetween,
    exp.Count,
    exp.Sum,
    exp.Avg,
)


def _is_temporal_expr(node: exp.Expression) -> bool:
    """Return True when the AST proves `node` evaluates to an Oracle DATE/TIMESTAMP."""
    if node.meta.get("odi_temporal"):
        return True
    if isinstance(node, exp.Paren):
        return _is_temporal_expr(node.this)
    if isinstance(node, _TEMPORAL_EXPR_TYPES):
        return True
    if isinstance(node, (exp.Cast, exp.TryCast)):
        return isinstance(node.to, exp.DataType) and node.to.this in _TEMPORAL_DTYPES
    if isinstance(node, (exp.Coalesce, exp.Greatest, exp.Least)):
        args = [node.this, *node.expressions]
        return any(a is not None and _is_temporal_expr(a) for a in args)
    if isinstance(node, exp.Case):
        branches = [i.args.get("true") for i in (node.args.get("ifs") or [])]
        if node.args.get("default") is not None:
            branches.append(node.args.get("default"))
        return any(b is not None and _is_temporal_expr(b) for b in branches)
    return False


def _is_interval_expr(node: exp.Expression) -> bool:
    if isinstance(node, exp.Paren):
        return _is_interval_expr(node.this)
    if isinstance(node, exp.Interval):
        return True
    return isinstance(node, exp.Anonymous) and str(node.this).upper() in _INTERVAL_ANON_FUNCS


def _is_numeric_expr(node: exp.Expression) -> bool:
    """Return True when the AST proves `node` evaluates to a numeric value (never a date)."""
    if node.meta.get("odi_numeric"):
        return True
    if isinstance(node, exp.Paren):
        return _is_numeric_expr(node.this)
    if isinstance(node, exp.Literal):
        return not node.is_string
    if isinstance(node, exp.Column) and not node.table and node.name.lower() == "__odi_run_id_var__":
        return True
    if isinstance(node, exp.Neg):
        return _is_numeric_expr(node.this)
    if isinstance(node, _NUMERIC_EXPR_TYPES):
        return True
    if isinstance(node, (exp.Cast, exp.TryCast)):
        return isinstance(node.to, exp.DataType) and node.to.this in _NUMERIC_DTYPES
    if isinstance(node, (exp.Add, exp.Sub)):
        return _is_numeric_expr(node.this) and _is_numeric_expr(node.expression)
    if isinstance(node, exp.Round):
        decimals = node.args.get("decimals")
        return _is_numeric_expr(node.this) or (
            decimals is not None and _is_numeric_expr(decimals)
        )
    return False


def _days_interval(n: exp.Expression) -> exp.Expression:
    """Build a DuckDB interval expression representing `n` Oracle days (int or fractional)."""
    inner = n.this if isinstance(n, exp.Paren) else n
    if isinstance(inner, exp.Literal) and not inner.is_string and inner.this.isdigit():
        return exp.Interval(this=inner.copy(), unit=exp.var("DAY"))
    factor = (
        exp.Paren(this=n.copy())
        if isinstance(n, (exp.Add, exp.Sub, exp.Mul, exp.Div, exp.IntDiv, exp.Mod))
        else n.copy()
    )
    return exp.Paren(
        this=exp.Mul(
            this=factor,
            expression=exp.Interval(this=exp.Literal.string("1"), unit=exp.var("DAY")),
        )
    )


def _date_diff_days(left: exp.Expression, right: exp.Expression) -> exp.Expression:
    """Build a DuckDB float day-difference expression matching Oracle `left - right`."""
    diff = exp.DateDiff(
        this=left.copy(),
        expression=right.copy(),
        unit=exp.Literal.string("MICROSECOND"),
    )
    res = exp.Div(this=diff, expression=exp.Literal.number("86400000000.0"), typed=False)
    res.meta["odi_numeric"] = True
    return res


def _wrap_empty_as_null(node: exp.Expression) -> exp.Expression:
    return exp.Nullif(this=node, expression=exp.Literal.string(""))


def _normalize_oracle_replacement(node: exp.Expression) -> None:
    """Oracle REPLACE/REGEXP_REPLACE treat omitted or NULL replacement as empty string ''."""
    repl = node.args.get("replacement")
    if repl is None or isinstance(repl, exp.Null):
        node.set("replacement", exp.Literal.string(""))
    elif not (isinstance(repl, exp.Literal) and repl.is_string):
        node.set("replacement", exp.Coalesce(this=repl, expressions=[exp.Literal.string("")]))


_INTEGER_TEXT_TYPES = (exp.Length, exp.StrPosition, exp.Count, exp.Sign)


def _implicit_text_problem(node: exp.Expression) -> str | None:
    """Return why Oracle's implicit text of a `||` operand cannot be reproduced, or None.

    Oracle converts a DATE with the session NLS_DATE_FORMAT, and a NUMBER as TO_CHAR text
    minimum ('.5' for 0.5, no trailing zeros) with the session NLS decimal character, while
    a target CAST gives ISO dates and '0.50'. An operand of unknown type is not detected:
    the translator has no column datatypes.
    """
    inner = node
    while isinstance(inner, exp.Paren):
        inner = inner.this
    if _is_temporal_expr(inner):
        return "a date operand of || or CONCAT (Oracle uses the session NLS_DATE_FORMAT)"
    if isinstance(inner, exp.Literal) and not inner.is_string and inner.this.isdigit():
        return None
    if isinstance(inner, _INTEGER_TEXT_TYPES):
        return None
    if isinstance(inner, exp.Column) and inner.name.lower() == "__odi_run_id_var__":
        return None
    if any(
        isinstance(n, exp.Column) and n.name.lower() == "__odi_invocation_id__"
        for n in inner.walk()
    ):
        return None
    if _is_numeric_expr(inner):
        return (
            "a number operand of || or CONCAT (Oracle text drops the leading zero of 0.5 "
            "and uses the session NLS decimal character)"
        )
    return None


def _lower_oracle_concat(
    node: exp.Expression, *, include_concat: bool, problems: list[str]
) -> exp.Expression:
    """Lower Oracle `||` (and `CONCAT` on DuckDB) with NULL-as-empty and empty-as-NULL."""
    parts: list[exp.Expression] = []

    def _flatten(e: exp.Expression) -> None:
        if isinstance(e, exp.DPipe):
            _flatten(e.this)
            _flatten(e.expression)
        elif include_concat and isinstance(e, exp.Concat):
            for arg in e.expressions:
                _flatten(arg)
        else:
            parts.append(e)

    _flatten(node)
    pieces: list[exp.Expression] = []
    for p in parts:
        if p.meta.get("odi_concat_pieces"):
            pieces.extend(x.copy() for x in p.meta["odi_concat_pieces"])
        elif isinstance(p, exp.Literal) and p.is_string:
            pieces.append(p.copy())
        elif isinstance(p, exp.Null):
            continue
        else:
            problem = _implicit_text_problem(p)
            if problem:
                problems.append(problem)
            pieces.append(
                exp.Coalesce(
                    this=exp.Cast(this=p.copy(), to=exp.DataType.build("VARCHAR")),
                    expressions=[exp.Literal.string("")],
                )
            )
    if not pieces:
        return exp.Null()
    concat: exp.Expression = pieces[0]
    for p in pieces[1:]:
        concat = exp.DPipe(this=concat, expression=p, safe=True)
    result = exp.Nullif(this=exp.Paren(this=concat), expression=exp.Literal.string(""))
    result.meta["odi_concat_pieces"] = pieces
    return result


def _oracle_semantics(tree: exp.Expression, target: str) -> tuple[exp.Expression, list[str]]:
    """Rewrite Oracle semantics that sqlglot does not keep; return problems that must block."""
    problems: list[str] = []

    def _rewrite(node: exp.Expression) -> exp.Expression:
        # Oracle: '' is NULL.
        if isinstance(node, exp.Literal) and node.is_string and node.this == "":
            return exp.Null()
        if isinstance(node, exp.Concat) and target != "duckdb":
            problems.extend(filter(None, (_implicit_text_problem(a) for a in node.expressions)))
        if isinstance(node, exp.DPipe) or (target == "duckdb" and isinstance(node, exp.Concat)):
            return _lower_oracle_concat(
                node, include_concat=(target == "duckdb"), problems=problems
            )
        # Oracle GREATEST/LEAST propagate NULL if any argument is NULL (unlike DuckDB default).
        if target == "duckdb" and isinstance(node, (exp.Greatest, exp.Least)):
            node.set("ignore_nulls", False)
            return node
        # Oracle division is non-truncating numeric division.
        # On DuckDB `/` is already floating-point; setting typed=True would make sqlglot
        # emulate truncating integer division via CAST(TRUNC(...) AS BIGINT).
        if isinstance(node, exp.Div):
            node.set("typed", target != "duckdb")
            return node
        # Oracle DATE carries a time of day: keep it.
        if isinstance(node, exp.DataType) and node.this == exp.DataType.Type.DATE:
            return exp.DataType.build("TIMESTAMP")
        if isinstance(node, exp.DataType) and node.this in (
            exp.DataType.Type.TIMESTAMPTZ,
            exp.DataType.Type.TIMESTAMPLTZ,
        ):
            problems.append("TIMESTAMP WITH [LOCAL] TIME ZONE (time zone semantics)")
            return node
        if isinstance(node, exp.StrToDate):
            return exp.StrToTime(this=node.this, format=node.args.get("format"))
        # Oracle TO_NUMBER(x) is exact; sqlglot turns it into DOUBLE.
        if isinstance(node, exp.ToNumber):
            if node.args.get("format") is not None or node.args.get("nlsparam") is not None:
                problems.append("TO_NUMBER with a format mask")
                return node
            if target == "duckdb":
                return node
            num = "NUMERIC" if target == "postgres" else "DECIMAL(38, 10)"
            return exp.Cast(this=node.this, to=exp.DataType.build(num))
        # Oracle SUBSTR treats position 0 as 1; negative positions count from the end.
        if isinstance(node, exp.Substring):
            start = node.args.get("start")
            valid_start = True
            if start is not None:
                if isinstance(start, exp.Literal) and not start.is_string and start.this.isdigit():
                    if int(start.this) == 0:
                        node.set("start", exp.Literal.number(1))
                else:
                    valid_start = False
                    problems.append("SUBSTR with a non-literal or negative start position")
            if target == "duckdb" and valid_start:
                return _wrap_empty_as_null(node)
            return node
        # Oracle empty-string-producing functions return NULL instead of '' on DuckDB.
        if target == "duckdb" and isinstance(node, (exp.Trim, exp.Pad)):
            return _wrap_empty_as_null(node)
        if target == "duckdb" and isinstance(node, (exp.Replace, exp.RegexpReplace)):
            pattern = node.expression
            if isinstance(pattern, exp.Null):
                return _wrap_empty_as_null(node.this.copy())
            _normalize_oracle_replacement(node)
            if isinstance(pattern, exp.Literal) and pattern.is_string:
                return _wrap_empty_as_null(node)
            guarded = (
                exp.case()
                .when(_wrap_empty_as_null(pattern.copy()).is_(exp.null()), node.this.copy())
                .else_(node)
            )
            return _wrap_empty_as_null(guarded)
        if isinstance(node, exp.Anonymous) and str(node.this).upper() == "TRUNC":
            args = node.expressions
            if len(args) == 1 and isinstance(
                args[0], (exp.CurrentTimestamp, exp.CurrentDate, exp.StrToDate, exp.StrToTime)
            ):
                trunc_ts = exp.Cast(
                    this=exp.DateTrunc(this=args[0].copy(), unit=exp.Literal.string("DAY")),
                    to=exp.DataType.build("TIMESTAMP"),
                )
                trunc_ts.meta["odi_temporal"] = True
                return trunc_ts
            problems.append("TRUNC on a value of unknown type (date or number)")
            return node
        if isinstance(node, exp.CurrentTimestamp) and node.args.get("sysdate"):
            # SYSDATE: wall-clock time without a time zone conversion.
            local_ts = exp.var("LOCALTIMESTAMP")
            local_ts.meta["odi_temporal"] = True
            return local_ts
        if isinstance(node, exp.Systimestamp):
            problems.append("SYSTIMESTAMP (time zone semantics)")
            return node
        if target == "duckdb" and isinstance(node, exp.Add):
            left, right = node.this, node.expression
            lt, rt = _is_temporal_expr(left), _is_temporal_expr(right)
            if lt and rt:
                problems.append("invalid date + date arithmetic")
                return node
            if lt:
                if _is_interval_expr(right):
                    node.meta["odi_temporal"] = True
                    return node
                added = exp.Add(this=left, expression=_days_interval(right))
                added.meta["odi_temporal"] = True
                return added
            if rt:
                if _is_interval_expr(left):
                    node.meta["odi_temporal"] = True
                    return node
                added = exp.Add(this=right, expression=_days_interval(left))
                added.meta["odi_temporal"] = True
                return added
        if target == "duckdb" and isinstance(node, exp.Sub):
            left, right = node.this, node.expression
            lt, rt = _is_temporal_expr(left), _is_temporal_expr(right)
            if lt and rt:
                return _date_diff_days(left, right)
            if lt:
                if _is_interval_expr(right):
                    node.meta["odi_temporal"] = True
                    return node
                if _is_numeric_expr(right) or isinstance(right, exp.Null):
                    subbed = exp.Sub(this=left, expression=_days_interval(right))
                    subbed.meta["odi_temporal"] = True
                    return subbed
                problems.append(
                    "ambiguous date subtraction (cannot determine whether right operand is "
                    "a date or numeric day offset)"
                )
                return node
            if rt:
                if _is_numeric_expr(left) or _is_interval_expr(left):
                    problems.append("invalid numeric minus date arithmetic")
                    return node
                return _date_diff_days(left, right)
        if isinstance(node, exp.ToChar):
            problem = _to_char_problem(node)
            if problem:
                problems.append(problem)
        return node

    def _post_order(node: exp.Expression) -> exp.Expression:
        # Children first, so that rewrites of a parent never skip its children
        # (sqlglot's transform() does not visit the children of a replaced node).
        for key, value in list(node.args.items()):
            if isinstance(value, exp.Expression):
                node.set(key, _post_order(value))
            elif isinstance(value, list):
                node.set(
                    key, [_post_order(v) if isinstance(v, exp.Expression) else v for v in value]
                )
        return _rewrite(node)

    return _post_order(tree.copy()), problems


_NLS_DATE_TOKENS = re.compile(r"DAY|DY|MON|AM|PM|A\.M\.|P\.M\.|RM|DL|DS|TS|TZR|TZD|(?<!D)D(?!D)")
_NLS_NUMBER_TOKENS = re.compile(r"[LCGDU]")


def _to_char_problem(node: exp.ToChar) -> str | None:
    """Oracle TO_CHAR output that depends on session NLS settings cannot be reproduced exactly."""
    fmt = node.args.get("format")
    if fmt is None:
        return "TO_CHAR without a format (Oracle uses the session NLS default format)"
    if node.args.get("nlsparam") is not None:
        return "TO_CHAR with an NLS parameter"
    if not (isinstance(fmt, exp.Literal) and fmt.is_string):
        return "TO_CHAR with a non-literal format"
    mask = re.sub(r'"[^"]*"', "", fmt.this).upper()
    if re.search(r"[90]", mask):
        if _NLS_NUMBER_TOKENS.search(mask):
            return f"TO_CHAR number format '{fmt.this}' uses NLS-dependent elements (L, C, G, D, U)"
    elif _NLS_DATE_TOKENS.search(mask):
        return f"TO_CHAR date format '{fmt.this}' uses language- or territory-dependent elements"
    return None


def _unsupported_names(tree: exp.Expression, target: str) -> list[str]:
    found: list[str] = []
    for node in tree.walk():
        if isinstance(node, exp.Anonymous):
            name = str(node.this).upper()
            if name.startswith("__ODI_"):
                continue
            allowed = _ORACLE_ONLY_FUNCS.get(name)
            if allowed is None or target not in allowed:
                found.append(f"function {name}()")
        elif isinstance(node, exp.Func):
            name = node.sql_name().upper()
            allowed = _ORACLE_ONLY_FUNCS.get(name)
            if allowed is not None and target not in allowed:
                found.append(f"function {name}()")
        elif isinstance(node, exp.Column) and not node.table and isinstance(node.this, exp.Identifier):
            if not node.this.quoted and node.name.upper() in _ORACLE_ONLY_COLUMNS:
                found.append(node.name.upper())
    return sorted(set(found))


def translate_odi_expression(
    raw_expr: str | None,
    *,
    parsed_expr: str | None = None,
    expr_refs: dict[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
    source_dialect: str = "oracle",
    target_dialect: str = "oracle",
    source_artifact: str = "-",
    component_name: str | None = None,
    resolver: Callable[[str | None, str], tuple[str | None, str] | None] | None = None,
    run_id_var: str | None = None,
) -> TranslatedExpr:
    """Translate an ODI 12c expression into target-dialect dbt SQL via sqlglot.

    resolver(qualifier, name) maps every column reference (``COMP.ATTR`` or a bare name)
    to (relation, column) in the generated SQL; None means the reference is unknown,
    which blocks the expression.
    """
    diags: list[ConversionDiagnostic] = []
    what = f"{component_name or '-'}: {(raw_expr or parsed_expr or '')[:80]}"

    def _block(code: str, message: str) -> TranslatedExpr:
        diags.append(
            ConversionDiagnostic.from_code(
                code,
                source_artifact=source_artifact,
                component_name=component_name,
                message=message,
            )
        )
        return TranslatedExpr(sql=todo_placeholder(code, what), diagnostics=diags)

    text = (raw_expr or "").strip()
    if not text and parsed_expr:
        text = parsed_expr.strip()
    if not text:
        return TranslatedExpr(sql="NULL")

    if parsed_expr and expr_refs and "@{" in parsed_expr:
        missing: list[str] = []

        def _sub_ref(match: re.Match[str]) -> str:
            rkey = match.group(1)
            target = expr_refs.get(rkey)
            if target is None:
                missing.append(rkey)
                return rkey
            if "." in target:
                comp_part, col_part = target.rsplit(".", 1)
                comp_short = comp_part.rsplit(".", 1)[-1]
                mapped = (alias_map or {}).get(comp_short, comp_short)
                return f"{mapped}.{col_part}" if mapped else col_part
            return target

        text = _REF_TOKEN_RE.sub(_sub_ref, parsed_expr)
        if missing:
            return _block("ODI-PRS-001", f"Unresolved expression reference(s) {missing} in '{raw_expr}'.")
    elif alias_map is not None or _DATASET_PREFIX_RE.search(text):

        def _qualify(segment: str) -> str:
            def _sub_ds(match: re.Match[str]) -> str:
                comp_part, col_part = match.group(1), match.group(2)
                mapped = (alias_map or {}).get(comp_part, comp_part)
                return f"{mapped}.{col_part}" if mapped else col_part

            segment = _DATASET_PREFIX_RE.sub(_sub_ds, segment)
            for orig_comp, new_alias in sorted((alias_map or {}).items(), key=lambda kv: -len(kv[0])):
                if new_alias == orig_comp:
                    continue
                repl = rf"{new_alias}.\1" if new_alias else r"\1"
                segment = re.sub(rf"\b{re.escape(orig_comp)}\.([A-Za-z_][A-Za-z0-9_]*)\b", repl, segment)
            return segment

        text = outside_literals(text, _qualify)

    code = _code_only(text)
    if "@{" in code:
        return _block("ODI-PRS-001", f"Unresolved expression reference token in '{raw_expr}'.")

    if _NEXTVAL_RE.search(code):
        return _block(
            "ODI-GEN-005",
            f"Expression uses a database sequence ({text[:120]}); choose a surrogate key strategy.",
        )

    src_d = _normalize_dialect(source_dialect)
    tgt_d = _normalize_dialect(target_dialect)
    effective_run_id_var = (
        _validate_run_id_var(run_id_var) if run_id_var is not None else _RUN_ID_VAR.get()
    )
    jinja_placeholders: dict[str, str] = {}
    if _ODI_REF_SESS_RE.search(text):
        if effective_run_id_var:
            ph = "__odi_run_id_var__"
            jinja_placeholders[ph] = run_id_var_sql(effective_run_id_var, tgt_d)
            text = outside_literals(text, lambda seg: _ODI_REF_SESS_RE.sub(ph, seg))
            if _ODI_REF_SESS_RE.search(text):
                qph = "__odi_qrun_id_var__"
                jinja_placeholders[qph] = (
                    f"""{{{{ var("{effective_run_id_var}") | string | replace("'", "''") }}}}"""
                )
                text = _ODI_REF_SESS_RE.sub(qph, text)
        else:
            ph = "__odi_invocation_id__"
            jinja_placeholders[ph] = "'{{ invocation_id }}'"
            text = _ODI_REF_SESS_RE.sub(ph, text)
    remaining_odi_ref = _ODI_REF_ANY_RE.findall(text)
    if remaining_odi_ref:
        return _block(
            "ODI-PRS-003",
            f"Unresolved ODI Substitution API call(s) ({', '.join(r[:60] for r in remaining_odi_ref[:3])}).",
        )

    binds = _ODI_BIND_RE.findall(_code_only(text))
    if binds:
        return _block(
            "ODI-PRS-002",
            f"ODI bind variable(s) {binds[:3]} need a reviewed, typed dbt var().",
        )

    var_idx = 0

    def _mask_var(match: re.Match[str]) -> str:
        nonlocal var_idx
        var_idx += 1
        proj, name = match.group(1), match.group(2)
        ph = f"__odi_var_{var_idx}__"
        jinja_placeholders[ph] = "{{ var('" + odi_var_name(f"{proj}.{name}" if proj else name) + "') }}"
        return ph

    text = outside_literals(text, lambda seg: _ODI_VAR_RE.sub(_mask_var, seg))

    try:
        tree = sqlglot.parse_one(text, read=source_read_dialect(src_d))
    except (ParseError, TokenError, ValueError) as exc:
        return _block("ODI-PRS-001", f"sqlglot failed to parse ODI expression '{raw_expr}': {exc}")
    if tree is None:
        return _block("ODI-PRS-001", f"Empty expression after parsing '{raw_expr}'.")

    if resolver is not None:
        unresolved: list[str] = []

        def _resolve(node: exp.Expression) -> exp.Expression:
            if not isinstance(node, exp.Column) or isinstance(node.this, exp.Star):
                return node
            name = node.name
            if name.lower().startswith("__odi_"):
                return node
            qualifier = node.table or None
            hit = resolver(qualifier, name)
            if hit is None:
                unresolved.append(f"{qualifier}.{name}" if qualifier else name)
                return node
            rel, col = hit
            return exp.Column(
                this=exp.to_identifier(col),
                table=exp.to_identifier(rel) if rel else None,
                join_mark=node.args.get("join_mark"),
            )

        tree = tree.transform(_resolve)
        if unresolved:
            return _block(
                "ODI-GEN-007",
                f"Unresolved attribute reference(s) {sorted(set(unresolved))[:5]} in '{raw_expr}'.",
            )

    if any(node.args.get("join_mark") for node in tree.walk()):
        shown = raw_expr or parsed_expr or ""
        return _block(
            "ODI-PRS-002",
            f"Oracle outer-join operator (+) is not valid in a free expression ('{shown}'); "
            "rewrite the outer join in an ANSI JOIN condition.",
        )

    if src_d == "oracle" and tgt_d != "oracle":
        tree, problems = _oracle_semantics(tree, tgt_d)
        if problems:
            return _block(
                "ODI-PRS-002",
                f"Oracle semantics not reproduced exactly ({', '.join(sorted(set(problems)))}) "
                f"in '{raw_expr}'.",
            )
    if tgt_d != src_d:
        bad = _unsupported_names(tree, tgt_d)
        if bad:
            return _block(
                "ODI-PRS-002",
                f"{', '.join(bad)} has no exact {tgt_d} equivalent (Oracle-only, or a database UDF "
                f"that must be ported) in '{raw_expr}'.",
            )
    try:
        # The default copy also resets parent links, which the boolean rules read.
        transpiled = tree.sql(
            dialect=target_write_dialect(tgt_d),
            unsupported_level=ErrorLevel.RAISE,
        )
    except UnsupportedError as exc:
        return _block("ODI-PRS-002", f"{tgt_d} cannot express '{raw_expr}' exactly: {exc}")

    transpiled = escape_with_placeholders(transpiled, jinja_placeholders)
    if "__odi_" in transpiled.lower():
        return _block("ODI-PRS-001", f"Internal placeholder survived translation of '{raw_expr}'.")

    return TranslatedExpr(sql=transpiled, diagnostics=diags)
