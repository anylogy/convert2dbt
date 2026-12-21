"""Unified typed dataflow engine for implicit-conversion and session-number checks (odi2dbt).

Types every attribute across an ODI MappingIR by walking from source datatypes through
EXPRESSION, AGGREGATE, DISTINCT, SET, FILTER, JOIN, LOOKUP, DATASET, and TARGET
components, then validates every expression and condition through one AST rule set:
- Numeric use of odiRef.getSession("SESS_NO") (dbt invocation_id UUID) on all dialects
- Implicit string-to-numeric assignment or numeric operations on text (off-Oracle)
- Implicit string-to-date/timestamp assignment or temporal operations on text (off-Oracle)
- Mixed text-vs-numeric comparisons (=, <>, <, <=, >, >=, IN, BETWEEN, CASE/DECODE)
  (off-Oracle)
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from functools import lru_cache

import sqlglot
from sqlglot import exp

from odi2dbt.convert.dialects import target_write_dialect
from odi2dbt.convert.expr_translator import TODO_MARKER, odi_var_name, todo_placeholder
from odi2dbt.core import escaping
from odi2dbt.models.ir import MappingIR

SESSION_NO_SQL = "'{{ invocation_id }}'"
_SESSION_NO_TOKEN = "__odi2dbt_session_no__"
_VAR_PLACEHOLDER_PREFIX = "__odi2dbt_tf_var_"
_QUOTED_JINJA_RE = re.compile(r"'\{\{.*?\}\}'", re.DOTALL)
_BARE_VAR_RE = re.compile(
    r"\{\{\s*var\s*\(\s*['\"]([A-Za-z0-9_]+)['\"][^}]*\}\}",
    re.DOTALL,
)
_BARE_JINJA_RE = re.compile(r"\{\{.*?\}\}", re.DOTALL)

_TEXT_DATATYPES = frozenset(
    {
        "string",
        "nstring",
        "varchar",
        "varchar2",
        "nvarchar2",
        "nvarchar",
        "char",
        "nchar",
        "character",
        "text",
        "ntext",
        "clob",
        "nclob",
        "long",
        "xml",
        "xmltype",
        "alphanumeric",
        "rowid",
        "urowid",
    }
)
_NUMERIC_DATATYPES = frozenset(
    {
        "number",
        "numeric",
        "decimal",
        "dec",
        "integer",
        "int",
        "smallint",
        "bigint",
        "tinyint",
        "float",
        "double",
        "double precision",
        "binary_double",
        "binary_float",
        "real",
    }
)
_TEMPORAL_DATATYPES = frozenset(
    {
        "date",
        "datetime",
        "datetime2",
        "smalldatetime",
        "timestamp",
        "time",
    }
)
_BOOLEAN_DATATYPES = frozenset({"boolean", "bool"})
_BINARY_DATATYPES = frozenset({"binary", "blob", "bytea", "varbinary", "raw", "long raw"})

_ARITHMETIC_OPS = (exp.Add, exp.Sub, exp.Mul, exp.Div, exp.IntDiv, exp.Mod)
_BINARY_COMPARISONS = (
    exp.EQ,
    exp.NEQ,
    exp.GT,
    exp.GTE,
    exp.LT,
    exp.LTE,
    exp.NullSafeEQ,
    exp.NullSafeNEQ,
)
_NUMERIC_AGGS = (
    exp.Sum,
    exp.Avg,
    exp.Stddev,
    exp.StddevPop,
    exp.StddevSamp,
    exp.Variance,
    exp.VariancePop,
)
_NUMERIC_MATH_EXPS = (
    exp.Abs,
    exp.Floor,
    exp.Ceil,
    exp.Pow,
    exp.Sqrt,
    exp.Ln,
    exp.Log,
    exp.Exp,
    exp.Sign,
)
_STRING_RESULT_EXPS = (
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
)
_NUMERIC_RESULT_EXPS = (
    exp.Length,
    exp.StrPosition,
    exp.Count,
    exp.Ascii,
    exp.RowNumber,
    exp.Rank,
    exp.DenseRank,
)
_TEMPORAL_LITERAL_EXPS = (
    exp.CurrentTimestamp,
    exp.CurrentDate,
    exp.CurrentTime,
    exp.Systimestamp,
    exp.Localtime,
)
_PASSTHROUGH_AGGS = (exp.Min, exp.Max, exp.AnyValue, exp.First, exp.Last)

_ANON_TEXT_FUNCS = frozenset(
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
        "LISTAGG",
    }
)
_ANON_NUMERIC_FROM_ANY_FUNCS = frozenset(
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
        "REGEXP_INSTR",
        "REGEXP_COUNT",
        "CARDINALITY",
        "DAY",
        "MONTH",
        "YEAR",
        "MONTHS_BETWEEN",
        "UNIX_MICROS",
        "DATEDIFF",
        "DATEDIFF_BIG",
        "DATE_DIFF",
    }
)
_ANON_NUMERIC_ONLY_FUNCS = frozenset(
    {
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
        "MEDIAN",
        "STDDEV",
        "STDDEV_POP",
        "STDDEV_SAMP",
        "VARIANCE",
        "VARIANCE_POP",
        "VAR_POP",
        "VAR_SAMP",
    }
)
_ANON_EXPLICIT_NUMERIC_FUNCS = frozenset({"TO_NUMBER", "TO_INTEGER", "TO_DECIMAL", "TO_FLOAT"})
_ANON_EXPLICIT_TEMPORAL_FUNCS = frozenset(
    {
        "STRPTIME",
        "TO_DATE",
        "TO_TIMESTAMP",
        "DATE_PARSE",
        "PARSE_DATE",
        "PARSE_DATETIME",
        "PARSE_TIMESTAMP",
    }
)
_ANON_TEMPORAL_ZERO_ARG_FUNCS = frozenset(
    {"SYSDATE", "SYSTIMESTAMP", "LOCALTIMESTAMP", "CURRENT_TIMESTAMP", "CURRENT_DATE", "NOW"}
)
_ANON_TEMPORAL_FIRST_ARG_FUNCS = frozenset(
    {"ADD_MONTHS", "LAST_DAY", "LAST_DAY_OF_MONTH", "EOMONTH", "NEXT_DAY"}
)
_ANON_TEMPORAL_THIRD_ARG_FUNCS = frozenset({"DATEADD", "DATE_ADD", "TIMESTAMPADD"})
_ANON_BOOL_FUNCS = frozenset({"REGEXP_LIKE", "REGEXP_MATCHES"})
_ANON_PASSTHROUGH_FUNCS = frozenset({"ANY_VALUE", "FIRST", "LAST", "FIRST_VALUE", "LAST_VALUE"})


class ValueType(StrEnum):
    TEXT = "text"
    NUMERIC = "numeric"
    TEMPORAL = "temporal"
    BOOLEAN = "boolean"
    BINARY = "binary"
    NULL = "null"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class ValueInfo:
    kind: ValueType = ValueType.UNKNOWN
    is_run_id: bool = False
    is_fractional: bool = False


class ViolationKind(StrEnum):
    RUN_ID_AS_NUMBER = "run_id_as_number"
    STRING_INTO_NUMERIC = "string_into_numeric"
    STRING_INTO_TEMPORAL = "string_into_temporal"
    TEXT_NUMERIC_COMPARISON = "text_numeric_comparison"
    TEXT_IN_NUMERIC_OP = "text_in_numeric_op"
    TEXT_IN_TEMPORAL_OP = "text_in_temporal_op"


@dataclass(frozen=True)
class TypeViolation:
    kind: ViolationKind
    detail: str


def _sg_dialect(dialect: str) -> str:
    d = (dialect or "oracle").lower()
    return {"postgresql": "postgres", "sqlserver": "tsql"}.get(d, d)


def classify_datatype(datatype: str | None) -> ValueType:
    """Classify an ODI or SQL datatype string into a ValueType."""
    if not datatype:
        return ValueType.UNKNOWN
    raw = datatype.strip().lower()
    if raw in _NUMERIC_DATATYPES:
        return ValueType.NUMERIC
    base = raw.split("(")[0].strip()
    if base in _TEXT_DATATYPES or any(
        k in base for k in ("char", "string", "text", "clob", "nclob", "xml")
    ):
        return ValueType.TEXT
    if base in _NUMERIC_DATATYPES or base.startswith(("number", "numeric", "decimal")):
        return ValueType.NUMERIC
    if base in _TEMPORAL_DATATYPES or base.startswith(("timestamp", "datetime")):
        return ValueType.TEMPORAL
    if base in _BOOLEAN_DATATYPES:
        return ValueType.BOOLEAN
    if base in _BINARY_DATATYPES:
        return ValueType.BINARY
    return ValueType.UNKNOWN


_FLOAT_BASE_TYPES = frozenset(
    {"float", "binary_float", "binary_double", "double", "double precision", "real"}
)


def attribute_value_info(
    datatype: str | None, length: int | None = None, scale: int | None = None
) -> ValueInfo:
    """Return the ValueInfo of a declared attribute, marking types that hold fractions."""
    del length
    kind = classify_datatype(datatype)
    if kind != ValueType.NUMERIC or not datatype:
        return ValueInfo(kind)
    base = datatype.strip().lower().split("(")[0].strip()
    if base in _FLOAT_BASE_TYPES or (scale is not None and scale > 0):
        return ValueInfo(kind, is_fractional=True)
    return ValueInfo(kind)


def is_string_type(datatype: str | None) -> bool:
    return classify_datatype(datatype) == ValueType.TEXT


def is_numeric_type(datatype: str | None) -> bool:
    return classify_datatype(datatype) == ValueType.NUMERIC


def is_temporal_type(datatype: str | None) -> bool:
    return classify_datatype(datatype) == ValueType.TEMPORAL


def _classify_sqlglot_datatype(dtype: exp.DataType | None) -> ValueType:
    if dtype is None:
        return ValueType.UNKNOWN
    if dtype.is_type(*exp.DataType.TEXT_TYPES):
        return ValueType.TEXT
    if dtype.is_type(*exp.DataType.NUMERIC_TYPES):
        return ValueType.NUMERIC
    if dtype.is_type(*exp.DataType.TEMPORAL_TYPES):
        return ValueType.TEMPORAL
    if dtype.is_type(exp.DataType.Type.BOOLEAN):
        return ValueType.BOOLEAN
    if dtype.is_type(exp.DataType.Type.BINARY, exp.DataType.Type.VARBINARY):
        return ValueType.BINARY
    return classify_datatype(dtype.sql())


def combine_branch_types(infos: list[ValueInfo]) -> ValueInfo:
    """Combine candidate branch types (CASE / COALESCE / NVL / DECODE / SET).

    NULL branches do not alter the type. Mixing TEXT with NUMERIC or TEMPORAL preserves
    TEXT so downstream numeric/temporal assignments or comparisons fail closed.
    """
    any_run_id = any(i.is_run_id for i in infos)
    non_null = [i.kind for i in infos if i.kind != ValueType.NULL]
    if not non_null:
        return ValueInfo(ValueType.NULL, is_run_id=any_run_id)
    if ValueType.TEXT in non_null:
        return ValueInfo(ValueType.TEXT, is_run_id=any_run_id)
    known = [k for k in non_null if k != ValueType.UNKNOWN]
    if not known:
        return ValueInfo(ValueType.UNKNOWN, is_run_id=any_run_id)
    unique = set(known)
    if len(unique) == 1:
        only = next(iter(unique))
        if ValueType.UNKNOWN in non_null:
            return ValueInfo(ValueType.UNKNOWN, is_run_id=any_run_id)
        fractional = only == ValueType.NUMERIC and any(i.is_fractional for i in infos)
        return ValueInfo(only, is_run_id=any_run_id, is_fractional=fractional)
    return ValueInfo(ValueType.UNKNOWN, is_run_id=any_run_id)


def _sanitize_jinja(
    sql: str,
    var_types: Mapping[str, ValueInfo],
) -> tuple[str, dict[str, ValueInfo]]:
    """Replace dbt Jinja expressions with valid SQL tokens carrying known variable types."""
    extra_cols: dict[str, ValueInfo] = {}
    text = sql.replace(escaping.ESCAPED_JINJA_OPEN, "_")
    text = text.replace(SESSION_NO_SQL, f"'{_SESSION_NO_TOKEN}'")
    text = _QUOTED_JINJA_RE.sub("'__jinja_str__'", text)
    counter = 0

    def _sub_var(m: re.Match[str]) -> str:
        nonlocal counter
        counter += 1
        tok = f"{_VAR_PLACEHOLDER_PREFIX}{counter}__"
        vname = m.group(1).lower()
        extra_cols[tok] = var_types.get(vname, ValueInfo(ValueType.UNKNOWN))
        return tok

    text = _BARE_VAR_RE.sub(_sub_var, text)

    def _sub_bare(_m: re.Match[str]) -> str:
        nonlocal counter
        counter += 1
        tok = f"{_VAR_PLACEHOLDER_PREFIX}{counter}__"
        extra_cols[tok] = ValueInfo(ValueType.UNKNOWN)
        return tok

    text = _BARE_JINJA_RE.sub(_sub_bare, text)
    return text, extra_cols


def _implicit_text_load_problem(value: ValueInfo) -> str | None:
    """Return why Oracle's implicit text of a value loaded into a text column differs.

    Oracle converts a DATE with the session NLS_DATE_FORMAT and a NUMBER as TO_CHAR text
    minimum ('.5' for 0.5) with the session NLS decimal character, while a target CAST
    gives ISO dates and '0.50'.
    """
    if value.is_run_id:
        return None
    if value.kind == ValueType.TEMPORAL:
        return "a date value"
    if value.kind == ValueType.NUMERIC and value.is_fractional:
        return "a number with a fractional scale"
    return None


@lru_cache(maxsize=1024)
def _parse_one_cached(
    sanitized: str,
    read_dialect: str | type[sqlglot.Dialect],
) -> exp.Expression:
    return sqlglot.parse_one(sanitized, read=read_dialect)


def _check_comparison_pair(
    left: ValueInfo,
    right: ValueInfo,
    node: exp.Expression,
    *,
    allow_implicit: bool,
) -> TypeViolation | None:
    if left.is_run_id or right.is_run_id:
        return TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80])
    if allow_implicit:
        return None
    kinds = {left.kind, right.kind}
    if kinds == {ValueType.TEXT, ValueType.NUMERIC}:
        return TypeViolation(ViolationKind.TEXT_NUMERIC_COMPARISON, node.sql()[:80])
    return None


def check_assignment(
    value: ValueInfo,
    target_type: ValueType,
    detail: str,
    *,
    allow_implicit: bool = False,
) -> TypeViolation | None:
    """Check writing a value of type `value` into a destination of type `target_type`."""
    if value.is_run_id and target_type == ValueType.NUMERIC:
        return TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, detail)
    if allow_implicit:
        return None
    if value.kind == ValueType.TEXT and target_type == ValueType.NUMERIC:
        return TypeViolation(ViolationKind.STRING_INTO_NUMERIC, detail)
    if value.kind == ValueType.TEXT and target_type == ValueType.TEMPORAL:
        return TypeViolation(ViolationKind.STRING_INTO_TEMPORAL, detail)
    return None


def evaluate_sql(
    sql: str,
    *,
    dialect: str,
    col_types: Mapping[tuple[str | None, str], ValueInfo] = (),
    var_types: Mapping[str, ValueInfo] = (),
    target_type: ValueType = ValueType.UNKNOWN,
    allow_implicit: bool = False,
) -> tuple[ValueInfo, TypeViolation | None]:
    """Infer the ValueInfo of a translated SQL expression and return the first violation."""
    if TODO_MARKER in sql:
        return ValueInfo(ValueType.UNKNOWN), None

    col_map: dict[tuple[str | None, str], ValueInfo] = dict(col_types) if col_types else {}
    var_map: dict[str, ValueInfo] = dict(var_types) if var_types else {}
    has_raw_sess = SESSION_NO_SQL in sql

    if has_raw_sess and target_type == ValueType.NUMERIC:
        return (
            ValueInfo(ValueType.TEXT, is_run_id=True),
            TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, sql.strip()[:80]),
        )

    sanitized, extra_vars = _sanitize_jinja(sql, var_map)
    for tok, info in extra_vars.items():
        col_map[(None, tok.lower())] = info

    read_dialect = target_write_dialect(_sg_dialect(dialect))
    try:
        tree = _parse_one_cached(sanitized, read_dialect)
    except Exception:
        if has_raw_sess:
            return (
                ValueInfo(ValueType.TEXT, is_run_id=True),
                TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, sql.strip()[:80]),
            )
        return ValueInfo(ValueType.UNKNOWN), None

    violations: list[TypeViolation] = []

    def _record(v: TypeViolation | None) -> None:
        if v is not None:
            violations.append(v)

    def _lookup_col(node: exp.Column) -> ValueInfo:
        name = node.name.lower()
        table = node.table.lower() if node.table else None
        if table is not None:
            hit = col_map.get((table, name))
            if hit is not None:
                return hit
            hit_unq = col_map.get((None, name))
            if hit_unq is not None:
                return hit_unq
        else:
            hit = col_map.get((None, name))
            if hit is not None:
                return hit
            upper = node.name.upper()
            if upper in ("SYSDATE", "SYSTIMESTAMP", "LOCALTIMESTAMP", "CURRENT_TIMESTAMP"):
                return ValueInfo(ValueType.TEMPORAL)
            if upper == "CURRENT_DATE":
                return ValueInfo(ValueType.TEMPORAL)
            if upper in ("TRUE", "FALSE"):
                return ValueInfo(ValueType.BOOLEAN)
            if upper == "ROWNUM":
                return ValueInfo(ValueType.NUMERIC)
        return ValueInfo(ValueType.UNKNOWN)

    def _eval_children(node: exp.Expression) -> None:
        for child in node.iter_expressions():
            _eval(child)

    def _eval(node: exp.Expression | None) -> ValueInfo:
        if node is None:
            return ValueInfo(ValueType.UNKNOWN)

        if isinstance(node, exp.Paren):
            return _eval(node.this)

        if isinstance(node, exp.Null):
            return ValueInfo(ValueType.NULL)

        if isinstance(node, exp.Boolean):
            return ValueInfo(ValueType.BOOLEAN)

        if isinstance(node, exp.Literal):
            if node.is_string:
                if node.this == _SESSION_NO_TOKEN:
                    return ValueInfo(ValueType.TEXT, is_run_id=True)
                return ValueInfo(ValueType.TEXT)
            return ValueInfo(ValueType.NUMERIC)

        if isinstance(node, exp.Column):
            return _lookup_col(node)

        if isinstance(node, _TEMPORAL_LITERAL_EXPS):
            return ValueInfo(ValueType.TEMPORAL)

        if isinstance(node, exp.Interval):
            _eval_children(node)
            return ValueInfo(ValueType.UNKNOWN)

        if isinstance(node, exp.Cast | exp.TryCast):
            inner = _eval(node.this)
            to_kind = _classify_sqlglot_datatype(node.to)
            if inner.is_run_id and to_kind == ValueType.NUMERIC:
                _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
            return ValueInfo(
                to_kind,
                is_run_id=inner.is_run_id and to_kind == ValueType.TEXT,
            )

        if isinstance(node, exp.ToNumber):
            inner = _eval(node.this)
            if inner.is_run_id:
                _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
            return ValueInfo(ValueType.NUMERIC)

        if isinstance(node, exp.ToChar):
            inner = _eval(node.this)
            for k, val in node.args.items():
                if k != "this" and isinstance(val, exp.Expression):
                    _eval(val)
            return ValueInfo(
                ValueType.TEXT,
                is_run_id=inner.is_run_id and node.args.get("format") is None,
            )

        if isinstance(node, exp.StrToDate | exp.StrToTime):
            _eval_children(node)
            return ValueInfo(ValueType.TEMPORAL)

        if isinstance(node, exp.DPipe | exp.Concat | exp.ConcatWs):
            _eval_children(node)
            return ValueInfo(ValueType.TEXT, is_run_id=False)

        if isinstance(node, exp.Neg):
            inner = _eval(node.this)
            if inner.is_run_id:
                _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
            elif not allow_implicit and inner.kind == ValueType.TEXT:
                _record(TypeViolation(ViolationKind.TEXT_IN_NUMERIC_OP, node.sql()[:80]))
            return ValueInfo(ValueType.NUMERIC)

        if isinstance(node, _ARITHMETIC_OPS):
            left = _eval(node.left)
            right = _eval(node.right)
            if left.is_run_id or right.is_run_id:
                _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
            elif not allow_implicit and ValueType.TEXT in (left.kind, right.kind):
                _record(TypeViolation(ViolationKind.TEXT_IN_NUMERIC_OP, node.sql()[:80]))
            if isinstance(node, exp.Add) and ValueType.TEMPORAL in (left.kind, right.kind):
                return ValueInfo(ValueType.TEMPORAL)
            if (
                isinstance(node, exp.Sub)
                and left.kind == ValueType.TEMPORAL
                and right.kind != ValueType.TEMPORAL
            ):
                return ValueInfo(ValueType.TEMPORAL)
            return ValueInfo(ValueType.NUMERIC)

        if isinstance(node, _BINARY_COMPARISONS):
            left = _eval(node.left)
            right = _eval(node.right)
            _record(
                _check_comparison_pair(left, right, node, allow_implicit=allow_implicit)
            )
            return ValueInfo(ValueType.BOOLEAN)

        if isinstance(node, exp.Between):
            target = _eval(node.this)
            low = _eval(node.args.get("low"))
            high = _eval(node.args.get("high"))
            _record(_check_comparison_pair(target, low, node, allow_implicit=allow_implicit))
            _record(_check_comparison_pair(target, high, node, allow_implicit=allow_implicit))
            _record(_check_comparison_pair(low, high, node, allow_implicit=allow_implicit))
            return ValueInfo(ValueType.BOOLEAN)

        if isinstance(node, exp.In):
            lhs = _eval(node.this)
            if node.args.get("query") is not None:
                _eval(node.args.get("query"))
                if lhs.is_run_id:
                    _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
            for item in node.expressions:
                rhs = _eval(item)
                _record(_check_comparison_pair(lhs, rhs, node, allow_implicit=allow_implicit))
            return ValueInfo(ValueType.BOOLEAN)

        if isinstance(node, exp.Case):
            disc = _eval(node.this) if node.this is not None else None
            branch_infos: list[ValueInfo] = []
            for if_node in node.args.get("ifs") or []:
                when_info = _eval(if_node.this)
                if disc is not None:
                    _record(
                        _check_comparison_pair(
                            disc,
                            when_info,
                            node,
                            allow_implicit=allow_implicit,
                        )
                    )
                branch_infos.append(_eval(if_node.args.get("true")))
            if node.args.get("default") is not None:
                branch_infos.append(_eval(node.args.get("default")))
            return combine_branch_types(branch_infos)

        if isinstance(node, exp.DecodeCase):
            args = list(node.expressions)
            if not args:
                return ValueInfo(ValueType.UNKNOWN)
            disc = _eval(args[0])
            rest = args[1:]
            default_expr = None
            if len(rest) % 2 == 1:
                default_expr = rest[-1]
                rest = rest[:-1]
            branch_infos = []
            for idx in range(0, len(rest), 2):
                search_info = _eval(rest[idx])
                _record(
                    _check_comparison_pair(
                        disc, search_info, node, allow_implicit=allow_implicit
                    )
                )
                branch_infos.append(_eval(rest[idx + 1]))
            if default_expr is not None:
                branch_infos.append(_eval(default_expr))
            return combine_branch_types(branch_infos)

        if isinstance(node, exp.If):
            _eval(node.this)
            branches = [_eval(node.args.get("true"))]
            if node.args.get("false") is not None:
                branches.append(_eval(node.args.get("false")))
            return combine_branch_types(branches)

        if isinstance(node, exp.Coalesce):
            items = [_eval(node.this), *(_eval(e) for e in node.expressions)]
            return combine_branch_types(items)

        if isinstance(node, exp.Nvl2):
            _eval(node.this)
            branches = [_eval(node.args.get("true")), _eval(node.args.get("false"))]
            return combine_branch_types(branches)

        if isinstance(node, exp.Nullif):
            left = _eval(node.this)
            right = _eval(node.expression)
            _record(
                _check_comparison_pair(left, right, node, allow_implicit=allow_implicit)
            )
            return left

        if isinstance(node, exp.Greatest | exp.Least):
            items = [_eval(node.this), *(_eval(e) for e in node.expressions)]
            if any(i.is_run_id for i in items):
                _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
            elif not allow_implicit:
                kinds = {i.kind for i in items}
                if ValueType.TEXT in kinds and ValueType.NUMERIC in kinds:
                    _record(TypeViolation(ViolationKind.TEXT_NUMERIC_COMPARISON, node.sql()[:80]))
            return combine_branch_types(items)

        if isinstance(node, _NUMERIC_AGGS):
            inner = _eval(node.this)
            if inner.is_run_id:
                _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
            elif not allow_implicit and inner.kind == ValueType.TEXT:
                _record(TypeViolation(ViolationKind.TEXT_IN_NUMERIC_OP, node.sql()[:80]))
            return ValueInfo(ValueType.NUMERIC)

        if isinstance(node, _PASSTHROUGH_AGGS):
            return _eval(node.this)

        if isinstance(node, exp.Distinct):
            infos = [_eval(e) for e in node.expressions]
            return infos[0] if len(infos) == 1 else ValueInfo(ValueType.UNKNOWN)

        if isinstance(node, exp.Filter):
            agg_info = _eval(node.this)
            _eval(node.expression)
            return agg_info

        if isinstance(node, exp.Window):
            fn_info = _eval(node.this)
            for k, val in node.args.items():
                if k == "this":
                    continue
                if isinstance(val, exp.Expression):
                    _eval(val)
                elif isinstance(val, list):
                    for item in val:
                        if isinstance(item, exp.Expression):
                            _eval(item)
            return fn_info

        if isinstance(node, exp.Ordered):
            return _eval(node.this)

        if isinstance(node, exp.Round):
            first = _eval(node.this)
            dec = _eval(node.args.get("decimals")) if node.args.get("decimals") else None
            if first.is_run_id or (dec is not None and dec.is_run_id):
                _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
            elif not allow_implicit and (
                first.kind == ValueType.TEXT
                or (dec is not None and dec.kind == ValueType.TEXT)
            ):
                _record(TypeViolation(ViolationKind.TEXT_IN_NUMERIC_OP, node.sql()[:80]))
            if first.kind == ValueType.TEMPORAL:
                return ValueInfo(ValueType.TEMPORAL)
            return ValueInfo(ValueType.NUMERIC)

        if isinstance(node, _NUMERIC_MATH_EXPS):
            args = [_eval(c) for c in node.iter_expressions()]
            if any(a.is_run_id for a in args):
                _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
            elif not allow_implicit and any(a.kind == ValueType.TEXT for a in args):
                _record(TypeViolation(ViolationKind.TEXT_IN_NUMERIC_OP, node.sql()[:80]))
            return ValueInfo(ValueType.NUMERIC)

        if isinstance(node, exp.DateTrunc | exp.TimestampTrunc):
            target = _eval(node.this)
            if not allow_implicit and target.kind == ValueType.TEXT:
                _record(TypeViolation(ViolationKind.TEXT_IN_TEMPORAL_OP, node.sql()[:80]))
            return ValueInfo(ValueType.TEMPORAL)

        if isinstance(node, exp.Extract):
            target = _eval(node.expression)
            if not allow_implicit and target.kind == ValueType.TEXT:
                _record(TypeViolation(ViolationKind.TEXT_IN_TEMPORAL_OP, node.sql()[:80]))
            return ValueInfo(ValueType.NUMERIC)

        if isinstance(node, exp.DateDiff | exp.MonthsBetween):
            d1 = _eval(node.this)
            d2 = _eval(node.expression)
            if not allow_implicit and ValueType.TEXT in (d1.kind, d2.kind):
                _record(TypeViolation(ViolationKind.TEXT_IN_TEMPORAL_OP, node.sql()[:80]))
            return ValueInfo(ValueType.NUMERIC)

        if isinstance(node, exp.DateAdd | exp.DateSub | exp.AddMonths | exp.LastDay):
            target = _eval(node.this)
            amount = _eval(node.expression) if node.expression is not None else None
            if not allow_implicit and target.kind == ValueType.TEXT:
                _record(TypeViolation(ViolationKind.TEXT_IN_TEMPORAL_OP, node.sql()[:80]))
            if amount is not None:
                if amount.is_run_id:
                    _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
                elif not allow_implicit and amount.kind == ValueType.TEXT:
                    _record(TypeViolation(ViolationKind.TEXT_IN_NUMERIC_OP, node.sql()[:80]))
            return ValueInfo(ValueType.TEMPORAL)

        if isinstance(node, exp.Year | exp.Month | exp.Day):
            target = _eval(node.this)
            if not allow_implicit and target.kind == ValueType.TEXT:
                _record(TypeViolation(ViolationKind.TEXT_IN_TEMPORAL_OP, node.sql()[:80]))
            return ValueInfo(ValueType.NUMERIC)

        if isinstance(node, _STRING_RESULT_EXPS):
            _eval_children(node)
            return ValueInfo(ValueType.TEXT)

        if isinstance(node, _NUMERIC_RESULT_EXPS):
            _eval_children(node)
            return ValueInfo(ValueType.NUMERIC)

        if isinstance(
            node,
            exp.And | exp.Or | exp.Not | exp.Is | exp.Like | exp.ILike | exp.RegexpLike,
        ):
            _eval_children(node)
            return ValueInfo(ValueType.BOOLEAN)

        if isinstance(node, exp.Anonymous):
            return _eval_anonymous(node)

        _eval_children(node)
        return ValueInfo(ValueType.UNKNOWN)

    def _eval_anonymous(node: exp.Anonymous) -> ValueInfo:
        fname = node.name.upper()
        arg_infos = [_eval(a) for a in node.expressions]
        if fname in _ANON_EXPLICIT_NUMERIC_FUNCS:
            if arg_infos and arg_infos[0].is_run_id:
                _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
            return ValueInfo(ValueType.NUMERIC)
        if fname in _ANON_EXPLICIT_TEMPORAL_FUNCS:
            return ValueInfo(ValueType.TEMPORAL)
        if fname == "TO_CHAR":
            is_rid = bool(arg_infos and arg_infos[0].is_run_id and len(arg_infos) == 1)
            return ValueInfo(ValueType.TEXT, is_run_id=is_rid)
        if fname in _ANON_TEXT_FUNCS:
            return ValueInfo(ValueType.TEXT)
        if fname in _ANON_NUMERIC_ONLY_FUNCS:
            if any(a.is_run_id for a in arg_infos):
                _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
            elif not allow_implicit and any(a.kind == ValueType.TEXT for a in arg_infos):
                _record(TypeViolation(ViolationKind.TEXT_IN_NUMERIC_OP, node.sql()[:80]))
            return ValueInfo(ValueType.NUMERIC)
        if fname in ("ROUND", "TRUNC"):
            if any(a.is_run_id for a in arg_infos):
                _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
            elif not allow_implicit and arg_infos and arg_infos[0].kind == ValueType.TEXT:
                _record(TypeViolation(ViolationKind.TEXT_IN_NUMERIC_OP, node.sql()[:80]))
            if arg_infos and arg_infos[0].kind == ValueType.TEMPORAL:
                return ValueInfo(ValueType.TEMPORAL)
            return ValueInfo(ValueType.NUMERIC)
        if fname in _ANON_TEMPORAL_ZERO_ARG_FUNCS:
            return ValueInfo(ValueType.TEMPORAL)
        if fname in _ANON_TEMPORAL_FIRST_ARG_FUNCS:
            if not allow_implicit and arg_infos and arg_infos[0].kind == ValueType.TEXT:
                _record(TypeViolation(ViolationKind.TEXT_IN_TEMPORAL_OP, node.sql()[:80]))
            if fname == "ADD_MONTHS" and len(arg_infos) >= 2:
                if arg_infos[1].is_run_id:
                    _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
                elif not allow_implicit and arg_infos[1].kind == ValueType.TEXT:
                    _record(TypeViolation(ViolationKind.TEXT_IN_NUMERIC_OP, node.sql()[:80]))
            return ValueInfo(ValueType.TEMPORAL)
        if fname in _ANON_TEMPORAL_THIRD_ARG_FUNCS:
            if len(arg_infos) >= 2:
                if arg_infos[1].is_run_id:
                    _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
                elif not allow_implicit and arg_infos[1].kind == ValueType.TEXT:
                    _record(TypeViolation(ViolationKind.TEXT_IN_NUMERIC_OP, node.sql()[:80]))
            if not allow_implicit and len(arg_infos) >= 3 and arg_infos[2].kind == ValueType.TEXT:
                _record(TypeViolation(ViolationKind.TEXT_IN_TEMPORAL_OP, node.sql()[:80]))
            return ValueInfo(ValueType.TEMPORAL)
        if fname in ("NUMTODSINTERVAL", "NUMTOYMINTERVAL"):
            if arg_infos and arg_infos[0].is_run_id:
                _record(TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, node.sql()[:80]))
            elif not allow_implicit and arg_infos and arg_infos[0].kind == ValueType.TEXT:
                _record(TypeViolation(ViolationKind.TEXT_IN_NUMERIC_OP, node.sql()[:80]))
            return ValueInfo(ValueType.UNKNOWN)
        if fname in _ANON_NUMERIC_FROM_ANY_FUNCS:
            return ValueInfo(ValueType.NUMERIC)
        if fname in _ANON_BOOL_FUNCS:
            return ValueInfo(ValueType.BOOLEAN)
        if fname in ("NVL", "IFNULL", "COALESCE"):
            return combine_branch_types(arg_infos)
        if fname in _ANON_PASSTHROUGH_FUNCS and arg_infos:
            return arg_infos[0]
        return ValueInfo(ValueType.UNKNOWN)

    result = _eval(tree)

    run_id_v = next((v for v in violations if v.kind == ViolationKind.RUN_ID_AS_NUMBER), None)
    if run_id_v is not None:
        return result, run_id_v

    assign_v = check_assignment(
        result, target_type, sql.strip()[:80], allow_implicit=allow_implicit
    )
    if assign_v is not None and assign_v.kind == ViolationKind.RUN_ID_AS_NUMBER:
        return result, assign_v

    if violations:
        return result, violations[0]
    if assign_v is not None:
        return result, assign_v
    return result, None


@dataclass
class OdiTypeFlow:
    """Typed dataflow state tracked across an ODI 12c mapping conversion."""

    mapping: MappingIR
    source_dialect: str
    target_dialect: str
    attr_types: dict[tuple[str, str], ValueInfo] = field(default_factory=dict)
    var_types: dict[str, ValueInfo] = field(default_factory=dict)
    _declared_types: dict[tuple[str, str], ValueInfo] = field(default_factory=dict)
    _known_attrs: set[tuple[str, str]] = field(default_factory=set)

    @property
    def allow_implicit(self) -> bool:
        """Oracle-to-Oracle executes Oracle's own implicit conversions natively."""
        return (
            self.source_dialect.strip().lower() == "oracle"
            and self.target_dialect.strip().lower() == "oracle"
        )

    @classmethod
    def for_mapping(
        cls,
        mapping: MappingIR,
        *,
        source_dialect: str,
        target_dialect: str,
    ) -> OdiTypeFlow:
        var_types: dict[str, ValueInfo] = {}
        for v in mapping.variables:
            name = (v.get("name") or "").strip()
            if not name:
                continue
            info = ValueInfo(classify_datatype(v.get("datatype")))
            if info.kind == ValueType.UNKNOWN:
                continue
            var_types[odi_var_name(name)] = info
            scope = (v.get("scope") or "").strip()
            if scope:
                var_types[odi_var_name(f"{scope}.{name}")] = info

        known_attrs: set[tuple[str, str]] = set()
        attr_types: dict[tuple[str, str], ValueInfo] = {}
        declared_types: dict[tuple[str, str], ValueInfo] = {}
        for comp in mapping.components:
            cu = comp.name.upper()
            for attr in comp.attributes:
                key = (cu, attr.name.upper())
                known_attrs.add(key)
                info = attribute_value_info(attr.datatype, attr.length, attr.scale)
                if attr.datatype:
                    declared_types[key] = info
                if comp.role == "SOURCE":
                    attr_types[key] = info

        return cls(
            mapping=mapping,
            source_dialect=source_dialect,
            target_dialect=target_dialect,
            attr_types=attr_types,
            var_types=var_types,
            _declared_types=declared_types,
            _known_attrs=known_attrs,
        )

    def get_attr(self, comp_name: str, attr_name: str) -> ValueInfo:
        key = (comp_name.upper(), attr_name.upper())
        hit = self.attr_types.get(key)
        if hit is not None:
            return hit
        return self._declared_types.get(key, ValueInfo(ValueType.UNKNOWN))

    def record_attribute(
        self,
        comp_name: str,
        attr_name: str,
        info: ValueInfo,
        *,
        merge: bool = False,
    ) -> None:
        key = (comp_name.upper(), attr_name.upper())
        if merge and key in self.attr_types:
            self.attr_types[key] = combine_branch_types([self.attr_types[key], info])
        else:
            self.attr_types[key] = info

    def is_known_attribute(self, comp_name: str, attr_name: str) -> bool:
        return (comp_name.upper(), attr_name.upper()) in self._known_attrs

    def scope_col_types(
        self, scope: Mapping[tuple[str, str], tuple[str | None, str]]
    ) -> dict[tuple[str | None, str], ValueInfo]:
        col_types: dict[tuple[str | None, str], ValueInfo] = {}
        for (comp_u, attr_u), (rel, alias) in scope.items():
            info = self.get_attr(comp_u, attr_u)
            if info.kind == ValueType.UNKNOWN and not info.is_run_id:
                continue
            alias_l = alias.lower()
            if rel:
                col_types[(rel.lower(), alias_l)] = info
            col_types.setdefault((None, alias_l), info)
        return col_types

    def check_sql(
        self,
        sql: str,
        *,
        scope: Mapping[tuple[str, str], tuple[str | None, str]],
        component: str,
        raw_expr: str | None = None,
        datatype: str | None = None,
        is_target: bool = False,
    ) -> tuple[ValueInfo, tuple[str, str, str] | None]:
        """Validate a translated SQL expression against the typed scope.

        Returns (inferred_value_info, (diag_component, message, todo_sql) | None).
        """
        target_kind = classify_datatype(datatype)
        col_types = self.scope_col_types(scope)
        inferred, violation = evaluate_sql(
            sql,
            dialect=self.target_dialect,
            col_types=col_types,
            var_types=self.var_types,
            target_type=target_kind,
            allow_implicit=self.allow_implicit,
        )
        if violation is None:
            if is_target and target_kind == ValueType.TEXT and not self.allow_implicit:
                problem = _implicit_text_load_problem(inferred)
                if problem is not None:
                    shown = (raw_expr or "").strip()[:80]
                    attr_part = component.partition(".")[2]
                    msg = (
                        f"Blocked for review: target column {attr_part} ({datatype}) is loaded "
                        f"from {problem} ({shown or sql.strip()[:80]}): ODI lets Oracle "
                        "convert it to text implicitly with the session NLS settings, and a "
                        f"CAST on {self.target_dialect} gives other text; convert explicitly "
                        "with TO_CHAR(value, format) in the mapping or port the logic by hand."
                    )
                    placeholder = todo_placeholder(
                        "ODI-GEN-007", f"number or date into string {attr_part}"
                    )
                    return inferred, (component.partition(".")[0], msg, placeholder)
            return inferred, None

        shown = (raw_expr or "").strip()[:80]
        comp_part, _, attr_part = component.partition(".")

        if is_target and is_numeric_type(datatype) and violation.kind in (
            ViolationKind.RUN_ID_AS_NUMBER,
            ViolationKind.STRING_INTO_NUMERIC,
            ViolationKind.TEXT_IN_NUMERIC_OP,
        ):
            if violation.kind == ViolationKind.RUN_ID_AS_NUMBER:
                source_desc = (
                    "dbt invocation_id (a UUID string standing in for the ODI session number)"
                )
                why = (
                    "it cannot be converted to a number; set run_id_var in overrides.yml to "
                    "supply a numeric run id dbt var from the orchestrator, or keep it as text"
                )
            elif violation.kind == ViolationKind.TEXT_IN_NUMERIC_OP:
                source_desc = f"arithmetic on a string column ({shown or violation.detail})"
                why = (
                    "ODI lets Oracle convert it implicitly (TO_NUMBER with the session NLS "
                    f"settings; '' is NULL), and a CAST on {self.target_dialect} behaves "
                    "differently for empty, padded or non-numeric text; convert explicitly in "
                    "the mapping or port the logic by hand"
                )
            else:
                source_desc = f"an expression that returns a string ({shown or violation.detail})"
                why = (
                    "ODI lets Oracle convert it implicitly (TO_NUMBER with the session NLS "
                    f"settings; '' is NULL), and a CAST on {self.target_dialect} behaves "
                    "differently for empty, padded or non-numeric text; convert explicitly in "
                    "the mapping or port the logic by hand"
                )
            msg = (
                f"Blocked for review: target column {attr_part} ({datatype}) is loaded from "
                f"{source_desc}: {why}."
            )
            placeholder = todo_placeholder("ODI-GEN-007", f"string into numeric {attr_part}")
            return inferred, (comp_part, msg, placeholder)

        if is_target and is_temporal_type(datatype) and violation.kind == (
            ViolationKind.STRING_INTO_TEMPORAL
        ):
            msg = (
                f"Blocked for review: target column {attr_part} ({datatype}) is loaded from "
                f"a string expression ({shown or violation.detail}): ODI lets Oracle convert it "
                f"implicitly (TO_DATE with session NLS_DATE_FORMAT), which {self.target_dialect} "
                "does not reproduce; convert explicitly with TO_DATE(expr, format) or CAST."
            )
            placeholder = todo_placeholder("ODI-GEN-007", f"string into date {attr_part}")
            return inferred, (comp_part, msg, placeholder)

        if violation.kind == ViolationKind.RUN_ID_AS_NUMBER:
            msg = (
                f"Blocked for review: {component} uses the ODI session number "
                '(odiRef.getSession("SESS_NO")) as a number. ODI\'s session number is a number; '
                "its dbt stand-in, invocation_id, is a UUID string that no numeric conversion or "
                "comparison can reproduce. Set run_id_var in overrides.yml to supply a numeric "
                "run id dbt var from the orchestrator, or keep it as text."
            )
            placeholder = todo_placeholder("ODI-GEN-007", f"session number as number in {component}")
            return inferred, (component, msg, placeholder)

        if violation.kind == ViolationKind.STRING_INTO_NUMERIC:
            msg = (
                f"Blocked for review: {component} ({datatype}) writes a string value into a "
                f"numeric attribute ({shown or violation.detail}): ODI lets Oracle convert it "
                f"implicitly, which {self.target_dialect} does not reproduce; convert explicitly "
                "with TO_NUMBER / CAST or port the logic by hand."
            )
            placeholder = todo_placeholder("ODI-GEN-007", f"string into numeric {component}")
            return inferred, (component, msg, placeholder)

        if violation.kind == ViolationKind.STRING_INTO_TEMPORAL:
            msg = (
                f"Blocked for review: {component} ({datatype}) writes a string value into a "
                f"date/time attribute ({shown or violation.detail}): ODI lets Oracle convert it "
                f"implicitly, which {self.target_dialect} does not reproduce; convert explicitly "
                "with TO_DATE(expr, format) or CAST."
            )
            placeholder = todo_placeholder("ODI-GEN-007", f"string into date {component}")
            return inferred, (component, msg, placeholder)

        if violation.kind == ViolationKind.TEXT_NUMERIC_COMPARISON:
            msg = (
                f"Blocked for review: {component} compares a string value with a numeric value "
                f"({shown or violation.detail}): Oracle converts the string implicitly with "
                f"TO_NUMBER, which {self.target_dialect} does not reproduce safely; convert "
                "explicitly with TO_NUMBER / CAST or compare as strings."
            )
            placeholder = todo_placeholder(
                "ODI-GEN-007", f"text vs numeric comparison in {component}"
            )
            return inferred, (component, msg, placeholder)

        if violation.kind == ViolationKind.TEXT_IN_NUMERIC_OP:
            msg = (
                f"Blocked for review: {component} uses a string value in a numeric operation "
                f"({shown or violation.detail}): Oracle converts it implicitly with TO_NUMBER, "
                f"which {self.target_dialect} does not reproduce safely; convert explicitly with "
                "TO_NUMBER / CAST."
            )
            placeholder = todo_placeholder(
                "ODI-GEN-007", f"string in numeric operation in {component}"
            )
            return inferred, (component, msg, placeholder)

        msg = (
            f"Blocked for review: {component} uses a string value in a date/time operation "
            f"({shown or violation.detail}): convert explicitly with TO_DATE(expr, format) or CAST."
        )
        placeholder = todo_placeholder("ODI-GEN-007", f"string in date operation in {component}")
        return inferred, (component, msg, placeholder)
