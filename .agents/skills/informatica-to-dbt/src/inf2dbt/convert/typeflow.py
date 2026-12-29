"""Unified typed dataflow engine for implicit-conversion and run-id checks (inf2dbt).

Types every port across a MappingIR by walking the graph from source/lookup datatypes,
then evaluates every expression, condition, local variable, default value, and port
hand-off through one AST rule set:
- Numeric use of $PMWorkflowRunId (dbt invocation_id UUID) on all dialects
- Implicit string-to-numeric assignment or numeric operations on text
- Implicit string-to-date/timestamp assignment or temporal operations on text
- Mixed text-vs-numeric comparisons (=, <>, <, <=, >, >=, IN, BETWEEN, CASE/DECODE)
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from enum import StrEnum
from functools import lru_cache

import sqlglot
from sqlglot import exp

from inf2dbt.convert.dialects import target_write_dialect
from inf2dbt.convert.empty_strings import may_be_empty
from inf2dbt.convert.expr_translator import (
    RUN_ID_SQL,
    TextConversionError,
    normalize_dialect,
    value_to_text_sql,
)
from inf2dbt.core import escaping
from inf2dbt.models.diagnostics import ConversionDiagnostic
from inf2dbt.models.ir import MappingIR, PortIR

_RUN_ID_TOKEN = "__inf2dbt_run_id__"
_VAR_PLACEHOLDER_PREFIX = "__inf2dbt_tf_var_"
_QUOTED_JINJA_RE = re.compile(r"'\{\{(?:(?!\}\}).)*\}\}'", re.DOTALL)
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
    }
)
_NUMERIC_DATATYPES = frozenset(
    {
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
        "numeric",
        "double",
        "double precision",
        "float",
        "real",
        "binary_double",
        "binary_float",
    }
)
_TEMPORAL_DATATYPES = frozenset(
    {
        "date/time",
        "date",
        "datetime",
        "datetime2",
        "smalldatetime",
        "timestamp",
        "time",
    }
)
_BOOLEAN_DATATYPES = frozenset({"boolean", "bool"})
_BINARY_DATATYPES = frozenset({"binary", "blob", "bytea", "varbinary", "raw", "varbyte"})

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
        "REGEXP_EXTRACT",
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
_ANON_BOOL_FUNCS = frozenset({"REGEXP_LIKE", "REGEXP_MATCHES", "REGEXP_FULL_MATCH"})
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
    # Oracle only: PowerCenter can compute '' here, which Oracle stores as NULL.
    may_be_empty: bool = False


class ViolationKind(StrEnum):
    RUN_ID_AS_NUMBER = "run_id_as_number"
    STRING_INTO_NUMERIC = "string_into_numeric"
    STRING_INTO_TEMPORAL = "string_into_temporal"
    TEXT_NUMERIC_COMPARISON = "text_numeric_comparison"
    TEXT_IN_NUMERIC_OP = "text_in_numeric_op"
    TEXT_IN_TEMPORAL_OP = "text_in_temporal_op"
    NO_TEXT_FORM = "no_text_form"


_IMPLICIT_TEXT_KINDS = frozenset({ValueType.NUMERIC, ValueType.TEMPORAL})


@dataclass(frozen=True)
class TypeViolation:
    kind: ViolationKind
    detail: str


def classify_datatype(datatype: str | None) -> ValueType:
    """Classify an Informatica or SQL datatype string into a ValueType."""
    if not datatype:
        return ValueType.UNKNOWN
    raw = datatype.strip().lower()
    if raw in _NUMERIC_DATATYPES:
        return ValueType.NUMERIC
    base = raw.split("(")[0].strip()
    if base in _TEXT_DATATYPES:
        return ValueType.TEXT
    if base in _NUMERIC_DATATYPES:
        return ValueType.NUMERIC
    if base in _TEMPORAL_DATATYPES or base.startswith(("timestamp", "datetime")):
        return ValueType.TEMPORAL
    if base in _BOOLEAN_DATATYPES:
        return ValueType.BOOLEAN
    if base in _BINARY_DATATYPES:
        return ValueType.BINARY
    return ValueType.UNKNOWN


def is_string_datatype(datatype: str | None) -> bool:
    return classify_datatype(datatype) == ValueType.TEXT


def is_numeric_datatype(datatype: str | None) -> bool:
    return classify_datatype(datatype) == ValueType.NUMERIC


def is_temporal_datatype(datatype: str | None) -> bool:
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
    """Combine candidate branch types (CASE / COALESCE / NVL / DECODE / UNION).

    NULL branches do not alter the type. Mixing TEXT with NUMERIC or TEMPORAL preserves
    TEXT so downstream numeric/temporal assignments or comparisons fail closed.
    """
    any_run_id = any(i.is_run_id for i in infos)
    any_empty = any(i.may_be_empty for i in infos)
    non_null = [i.kind for i in infos if i.kind != ValueType.NULL]
    if not non_null:
        return ValueInfo(ValueType.NULL, is_run_id=any_run_id)
    if ValueType.TEXT in non_null:
        return ValueInfo(ValueType.TEXT, is_run_id=any_run_id, may_be_empty=any_empty)
    known = [k for k in non_null if k != ValueType.UNKNOWN]
    if not known:
        return ValueInfo(ValueType.UNKNOWN, is_run_id=any_run_id, may_be_empty=any_empty)
    unique = set(known)
    if len(unique) == 1:
        only = next(iter(unique))
        if ValueType.UNKNOWN in non_null:
            return ValueInfo(ValueType.UNKNOWN, is_run_id=any_run_id, may_be_empty=any_empty)
        return ValueInfo(only, is_run_id=any_run_id)
    return ValueInfo(ValueType.UNKNOWN, is_run_id=any_run_id, may_be_empty=any_empty)


def _sanitize_jinja(
    sql: str,
    var_types: Mapping[str, ValueInfo],
) -> tuple[str, dict[str, ValueInfo]]:
    """Replace dbt Jinja expressions with valid SQL tokens carrying known variable types."""
    extra_cols: dict[str, ValueInfo] = {}
    text = sql.replace(RUN_ID_SQL, f"'{_RUN_ID_TOKEN}'")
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


def _parse_dialect(dialect: str) -> str | type[sqlglot.Dialect]:
    norm = normalize_dialect(dialect)
    return target_write_dialect(norm)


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
    """Infer the ValueInfo of a SQL expression and return the first type violation, if any."""
    if "TODO(inf2dbt)" in sql:
        return ValueInfo(ValueType.UNKNOWN), None

    col_map: dict[tuple[str | None, str], ValueInfo] = dict(col_types) if col_types else {}
    var_map: dict[str, ValueInfo] = dict(var_types) if var_types else {}
    has_raw_run_id = RUN_ID_SQL in sql

    if has_raw_run_id and target_type == ValueType.NUMERIC:
        return (
            ValueInfo(ValueType.TEXT, is_run_id=True),
            TypeViolation(ViolationKind.RUN_ID_AS_NUMBER, sql.strip()[:80]),
        )

    sanitized, extra_vars = _sanitize_jinja(sql, var_map)
    for tok, info in extra_vars.items():
        col_map[(None, tok.lower())] = info

    try:
        tree = _parse_one_cached(sanitized, _parse_dialect(dialect))
    except Exception:
        if has_raw_run_id:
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
                if node.this == _RUN_ID_TOKEN:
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

        if isinstance(node, exp.TsOrDsToDate):
            if node.args.get("format") is not None or node.args.get("safe"):
                _eval_children(node)
                return ValueInfo(ValueType.TEMPORAL)
            return _eval(node.this)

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

        if isinstance(node, exp.Year | exp.Month | exp.Day | exp.DayOfYear):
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
            exp.And
            | exp.Or
            | exp.Not
            | exp.Is
            | exp.Like
            | exp.ILike
            | exp.RegexpLike
            | exp.RegexpFullMatch,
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
        if fname == "TD_DAY_OF_YEAR":
            if not allow_implicit and arg_infos and arg_infos[0].kind == ValueType.TEXT:
                _record(TypeViolation(ViolationKind.TEXT_IN_TEMPORAL_OP, node.sql()[:80]))
            return ValueInfo(ValueType.NUMERIC)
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
    if normalize_dialect(dialect) == "oracle":
        result = replace(
            result, may_be_empty=may_be_empty(tree, lambda c: _lookup_col(c).may_be_empty)
        )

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


def format_violation_message(
    violation: TypeViolation,
    *,
    what: str,
    datatype: str = "",
) -> str:
    """Format an INF-GEN-006 diagnostic message for a TypeViolation."""
    if violation.kind == ViolationKind.RUN_ID_AS_NUMBER:
        return (
            f"Blocked for review: {what} uses $PMWorkflowRunId as a number. PowerCenter's "
            "workflow run id is an integer; its dbt stand-in, invocation_id, is a UUID string "
            "that no numeric conversion can hold. Set run_id_var in overrides.yml to supply a "
            "numeric run id dbt var from the orchestrator, or keep the column as text."
        )
    if violation.kind == ViolationKind.STRING_INTO_NUMERIC:
        return (
            f"Blocked for review: {what} writes a string value into the numeric type "
            f"'{datatype}'. PowerCenter converts it implicitly (leading digits are kept, other "
            "text becomes 0 or a row error), which a SQL CAST does not reproduce. Change the "
            "mapping to convert explicitly (TO_INTEGER / TO_DECIMAL) or port the logic by hand."
        )
    if violation.kind == ViolationKind.STRING_INTO_TEMPORAL:
        return (
            f"Blocked for review: {what} writes a string value into the date/time type "
            f"'{datatype}'. PowerCenter converts strings implicitly using the session DateTime "
            "Format String, which SQL does not reproduce. Convert explicitly with "
            "TO_DATE(expr, format) or CAST."
        )
    if violation.kind == ViolationKind.TEXT_NUMERIC_COMPARISON:
        return (
            f"Blocked for review: {what} compares a string value with a numeric value "
            f"({violation.detail}). Implicit string-to-number comparison differs across SQL "
            "engines and fails on non-numeric text. Convert explicitly with "
            "TO_INTEGER / TO_DECIMAL or compare as strings."
        )
    if violation.kind == ViolationKind.NO_TEXT_FORM:
        return (
            f"Blocked for review: {what} writes a number or date into the string type "
            f"'{datatype}'. PowerCenter converts it to plain decimal text or the session date "
            f"format, and the target has no exact equivalent: {violation.detail}. Convert "
            "explicitly with TO_CHAR in the mapping, or port the logic by hand."
        )
    if violation.kind == ViolationKind.TEXT_IN_NUMERIC_OP:
        return (
            f"Blocked for review: {what} uses a string value in a numeric operation "
            f"({violation.detail}). PowerCenter converts strings implicitly, which SQL does not "
            "reproduce consistently. Convert explicitly with TO_INTEGER / TO_DECIMAL."
        )
    return (
        f"Blocked for review: {what} uses a string value in a date/time operation "
        f"({violation.detail}). Convert explicitly with TO_DATE(expr, format) or CAST."
    )


def format_placeholder(
    violation: TypeViolation,
    *,
    port_name: str | None = None,
    where: str | None = None,
    is_target: bool = False,
) -> str:
    """Format the SQL TODO placeholder for a TypeViolation."""
    if where is not None:
        if violation.kind == ViolationKind.RUN_ID_AS_NUMBER:
            tag = f"run id as number in condition of {where}"
        elif violation.kind == ViolationKind.TEXT_NUMERIC_COMPARISON:
            tag = f"text vs numeric comparison in condition of {where}"
        elif violation.kind == ViolationKind.TEXT_IN_NUMERIC_OP:
            tag = f"string in numeric operation in condition of {where}"
        else:
            tag = f"string in date operation in condition of {where}"
        return f"(null /* TODO(inf2dbt): INF-GEN-006 {escaping.sql_comment(tag)} */)"

    name = port_name or "port"
    if is_target:
        if violation.kind in (ViolationKind.RUN_ID_AS_NUMBER, ViolationKind.STRING_INTO_NUMERIC):
            tag = f"string into numeric {name}"
        elif violation.kind == ViolationKind.STRING_INTO_TEMPORAL:
            tag = f"string into date {name}"
        elif violation.kind == ViolationKind.NO_TEXT_FORM:
            tag = f"number or date into string {name}"
        else:
            tag = f"type mismatch {name}"
        return f"null /* TODO(inf2dbt): INF-GEN-006 {escaping.sql_comment(tag)} */"

    if violation.kind == ViolationKind.RUN_ID_AS_NUMBER:
        tag = f"run id as number in port {name}"
    elif violation.kind == ViolationKind.STRING_INTO_NUMERIC:
        tag = f"string into numeric port {name}"
    elif violation.kind == ViolationKind.STRING_INTO_TEMPORAL:
        tag = f"string into date port {name}"
    elif violation.kind == ViolationKind.NO_TEXT_FORM:
        tag = f"number or date into string port {name}"
    elif violation.kind == ViolationKind.TEXT_NUMERIC_COMPARISON:
        tag = f"text vs numeric comparison in port {name}"
    elif violation.kind == ViolationKind.TEXT_IN_NUMERIC_OP:
        tag = f"string in numeric operation in port {name}"
    else:
        tag = f"string in date operation in port {name}"
    return f"null /* TODO(inf2dbt): INF-GEN-006 {escaping.sql_comment(tag)} */"


@dataclass
class MappingTypeFlow:
    """Typed dataflow state tracked across a PowerCenter mapping conversion."""

    mapping: MappingIR
    target_dialect: str
    port_types: dict[tuple[str, str], ValueInfo] = field(default_factory=dict)
    var_types: dict[str, ValueInfo] = field(default_factory=dict)

    @classmethod
    def for_mapping(cls, mapping: MappingIR, target_dialect: str) -> MappingTypeFlow:
        var_types = {
            v.name.lstrip("$").lower(): ValueInfo(classify_datatype(v.datatype))
            for v in mapping.variables
        }
        flow = cls(mapping=mapping, target_dialect=target_dialect, var_types=var_types)
        for node in mapping.nodes:
            if node.node_type == "Source Definition":
                for p in node.ports:
                    flow.set_port(
                        node.instance_name, p.name, ValueInfo(classify_datatype(p.datatype))
                    )
        return flow

    def set_port(self, instance_name: str, port_name: str, info: ValueInfo) -> None:
        self.port_types[(instance_name, port_name.lower())] = info

    def get_port(
        self,
        instance_name: str,
        port_name: str,
        fallback_datatype: str | None = None,
    ) -> ValueInfo:
        hit = self.port_types.get((instance_name, port_name.lower()))
        if hit is not None:
            return hit
        return ValueInfo(classify_datatype(fallback_datatype))

    def untracked_info(self, datatype: str | None) -> ValueInfo:
        """Info for a port whose value is computed out of sight, such as a mapplet's."""
        kind = classify_datatype(datatype)
        oracle = normalize_dialect(self.target_dialect) == "oracle"
        return ValueInfo(kind, may_be_empty=oracle and kind == ValueType.TEXT)

    def incoming_info(
        self,
        src_pair: tuple[str, str] | None,
        fallback_datatype: str | None = None,
    ) -> ValueInfo:
        if src_pair is not None:
            hit = self.port_types.get((src_pair[0], src_pair[1].lower()))
            if hit is not None:
                return hit
        return ValueInfo(classify_datatype(fallback_datatype))

    def check_port_expr(
        self,
        port: PortIR,
        expr_sql: str,
        *,
        col_types: Mapping[tuple[str | None, str], ValueInfo],
        node_name: str,
        diagnostics: list[ConversionDiagnostic],
        shown: str | None = None,
    ) -> tuple[str, ValueInfo]:
        """Validate a translated port expression; return (sql_or_todo, effective_value_info)."""
        target_kind = classify_datatype(port.datatype)
        inferred, violation = evaluate_sql(
            expr_sql,
            dialect=self.target_dialect,
            col_types=col_types,
            var_types=self.var_types,
            target_type=target_kind,
            allow_implicit=False,
        )
        if violation is not None:
            text = port.expression if shown is None else shown
            what = f"port '{port.name}' ({(text or '').strip()[:80]})"
            diagnostics.append(
                ConversionDiagnostic.from_code(
                    "INF-GEN-006",
                    source_artifact=self.mapping.artifact_id,
                    node_name=node_name,
                    message=format_violation_message(
                        violation, what=what, datatype=port.datatype
                    ),
                )
            )
            placeholder = format_placeholder(violation, port_name=port.name)
            return placeholder, ValueInfo(target_kind)

        if target_kind == ValueType.TEXT and inferred.kind in _IMPLICIT_TEXT_KINDS:
            text = port.expression if shown is None else shown
            what = f"port '{port.name}' ({(text or '').strip()[:80]})"
            return self._as_text(
                expr_sql,
                inferred,
                port=port,
                what=what,
                node_name=node_name,
                diagnostics=diagnostics,
                is_target=False,
            )

        eff_kind = (
            inferred.kind
            if inferred.kind not in (ValueType.UNKNOWN, ValueType.NULL)
            else target_kind
        )
        return expr_sql, ValueInfo(
            eff_kind,
            is_run_id=inferred.is_run_id,
            may_be_empty=inferred.may_be_empty and eff_kind == ValueType.TEXT,
        )

    def _as_text(
        self,
        expr_sql: str,
        value: ValueInfo,
        *,
        port: PortIR,
        what: str,
        node_name: str,
        diagnostics: list[ConversionDiagnostic],
        is_target: bool,
    ) -> tuple[str, ValueInfo]:
        """Convert a number or date written into a string port the way PowerCenter does."""
        try:
            converted = value_to_text_sql(
                expr_sql,
                kind=value.kind.value,
                target_dialect=self.target_dialect,
                what=what,
            )
        except TextConversionError as exc:
            violation = TypeViolation(ViolationKind.NO_TEXT_FORM, str(exc))
            diagnostics.append(
                ConversionDiagnostic.from_code(
                    "INF-GEN-006",
                    source_artifact=self.mapping.artifact_id,
                    node_name=node_name,
                    message=format_violation_message(
                        violation, what=what, datatype=port.datatype
                    ),
                )
            )
            placeholder = format_placeholder(
                violation, port_name=port.name, is_target=is_target
            )
            return placeholder, ValueInfo(ValueType.TEXT)
        return converted, ValueInfo(ValueType.TEXT)

    def check_port_handoff(
        self,
        port: PortIR,
        upstream_info: ValueInfo,
        expr_sql: str,
        *,
        node_name: str,
        diagnostics: list[ConversionDiagnostic],
        is_target: bool = False,
        source_label: str | None = None,
    ) -> tuple[str, ValueInfo]:
        """Validate passing an upstream port value directly into `port` without expression."""
        target_kind = classify_datatype(port.datatype)
        violation = check_assignment(
            upstream_info,
            target_kind,
            source_label or port.name,
            allow_implicit=False,
        )
        if violation is not None:
            if is_target and source_label:
                what = f"{source_label} to target column '{port.name}'"
            elif is_target:
                what = f"target column '{port.name}'"
            else:
                what = f"port '{port.name}' ({port.name})"
            diagnostics.append(
                ConversionDiagnostic.from_code(
                    "INF-GEN-006",
                    source_artifact=self.mapping.artifact_id,
                    node_name=node_name,
                    message=format_violation_message(
                        violation, what=what, datatype=port.datatype
                    ),
                )
            )
            placeholder = format_placeholder(
                violation, port_name=port.name, is_target=is_target
            )
            return placeholder, ValueInfo(target_kind)

        if target_kind == ValueType.TEXT and upstream_info.kind in _IMPLICIT_TEXT_KINDS:
            if is_target and source_label:
                what = f"{source_label} to target column '{port.name}'"
            elif is_target:
                what = f"target column '{port.name}'"
            else:
                what = f"port '{port.name}' ({port.name})"
            return self._as_text(
                expr_sql,
                upstream_info,
                port=port,
                what=what,
                node_name=node_name,
                diagnostics=diagnostics,
                is_target=is_target,
            )

        eff_kind = (
            upstream_info.kind
            if upstream_info.kind not in (ValueType.UNKNOWN, ValueType.NULL)
            else target_kind
        )
        return expr_sql, ValueInfo(
            eff_kind,
            is_run_id=upstream_info.is_run_id,
            may_be_empty=upstream_info.may_be_empty and eff_kind == ValueType.TEXT,
        )

    def check_condition(
        self,
        cond_sql: str,
        raw_cond: str,
        *,
        where: str,
        col_types: Mapping[tuple[str | None, str], ValueInfo],
        node_name: str,
        diagnostics: list[ConversionDiagnostic],
    ) -> str:
        """Validate a translated Filter/Router/Joiner/Lookup/Source-Filter condition."""
        _, violation = evaluate_sql(
            cond_sql,
            dialect=self.target_dialect,
            col_types=col_types,
            var_types=self.var_types,
            target_type=ValueType.BOOLEAN,
            allow_implicit=False,
        )
        if violation is None:
            return cond_sql
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-006",
                source_artifact=self.mapping.artifact_id,
                node_name=node_name,
                message=format_violation_message(
                    violation,
                    what=f"the {where} condition ({raw_cond.strip()[:80]})",
                ),
            )
        )
        return format_placeholder(violation, where=where)
