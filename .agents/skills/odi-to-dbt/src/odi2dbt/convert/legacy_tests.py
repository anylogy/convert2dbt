"""Generate dbt schema and singular data tests from ODI 12c legacy constraints.

Maps ODI datastore constraints (PK, AK/UK, FK, SnpCond/CKM check conditions, NOT NULL)
and statically proven mapping logic (FILTER/DATASET positive literal predicates and closed
DECODE/CASE expressions) to dbt-core v1 tests in models.yml, _sources.yml, and tests/*.sql:
- Primary keys: single-column ``unique`` + ``not_null``; composite ``dbt_utils.unique_combination_of_columns``.
- Unique keys (``is_uk`` / ``AK`` / ``UK``): single-column ``unique``; composite ``dbt_utils.unique_combination_of_columns``.
- Mandatory columns (``nullable=False``): ``not_null``.
- Foreign keys (``SnpJoin`` / ``FK``): single-column ``relationships`` (``ref()`` or ``source()``);
  composite FKs emit a singular ``MATCH SIMPLE`` SQL test under ``tests/``.
- Check constraints (``SnpCond`` / CKM check conditions): simple ``col IN (<literals>)`` checks
  emit native ``accepted_values`` column tests; complex expressions emit
  ``dbt_utils.expression_is_true`` with dialect-translated SQL (fail closed on untranslatable
  expressions).
- Mapping-inferred ``accepted_values``: traced from ``FILTER``/``DATASET`` positive literal
  predicates and closed ``DECODE``/``CASE`` expressions along verified pass-through lineage,
  with ``config: {severity: warn}`` on incremental targets.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import sqlglot
import yaml
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError

from odi2dbt.analyze.graph import build_component_graph
from odi2dbt.convert.dialects import source_read_dialect
from odi2dbt.convert.engine import GeneratedFile
from odi2dbt.convert.expr_translator import (
    _DATASET_PREFIX_RE,
    _NEXTVAL_RE,
    _ODI_BIND_RE,
    _ODI_REF_ANY_RE,
    _ODI_VAR_RE,
    _REF_TOKEN_RE,
    _code_only,
    outside_literals,
    translate_odi_expression,
)
from odi2dbt.convert.outer_join import (
    analyze_outer_join_condition,
    condition_has_oracle_join_mark,
    property_expression_parts,
)
from odi2dbt.core import escaping
from odi2dbt.core.strict_yaml import DuplicateKeyError, load_yaml_strict, normalize_dialect
from odi2dbt.ingest.property_accounting import unaccounted_properties
from odi2dbt.models.config import OverridesConfig
from odi2dbt.models.diagnostics import ConversionDiagnostic
from odi2dbt.models.ir import AttributeIR, ComponentIR, MappingIR
from odi2dbt.propose.hierarchy_planner import _override, resolve_column_override, slugify

_SIMPLE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_RESERVED = frozenset(
    {
        "ALL", "AND", "AS", "BY", "CASE", "CHECK", "COLUMN", "CONSTRAINT", "CREATE", "CROSS",
        "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "DATE", "DEFAULT", "DISTINCT", "ELSE",
        "END", "EXCEPT", "FALSE", "FOR", "FROM", "FULL", "GRANT", "GROUP", "HAVING", "IN", "INNER",
        "INTERSECT", "INTERVAL", "INTO", "IS", "JOIN", "LEFT", "LEVEL", "LIKE", "LIMIT", "NATURAL",
        "NOT", "NULL", "OF", "ON", "OR", "ORDER", "OUTER", "RIGHT", "ROW", "ROWS", "SELECT", "SET",
        "TABLE", "THEN", "TIME", "TIMESTAMP", "TO", "TRUE", "UNION", "USER", "USING", "VALUES",
        "WHEN", "WHERE", "WITH", "COMMENT", "SIZE", "UID", "ROWNUM", "ROWID", "MODE", "NUMBER",
    }
)
_UK_TYPES = frozenset({"AK", "UK", "UNIQUE"})
_CHECK_TYPES = frozenset({"CHECK", "CK", "COND", "CONDITION", "CKM", "CKM_CHECK"})
_CKM_EXPR_OPTION_KEYS = frozenset(
    {"CHECK_CONDITION", "CHECK_EXPRESSION", "CKM_CHECK_CONDITION", "CHECK_SQL"}
)
_BOOL_LITERAL_VALUES = frozenset({"true", "false", "yes", "no", "y", "n", "0", "1"})
_INT_LITERAL_RE = re.compile(r"^[+-]?\d+$")
_ODI_VAR_SENTINEL_PREFIX = "__odi_var_"
_UNSAFE_ACCEPTED_VALUE_SUBSTRINGS = (
    "'",
    "{{",
    "}}",
    "{%",
    "%}",
    "{#",
    "#}",
    "\n",
    "\r",
    "\x00",
    _ODI_VAR_SENTINEL_PREFIX,
)
_STRING_ATTR_BASES = frozenset(
    {
        "VARCHAR",
        "VARCHAR2",
        "NVARCHAR",
        "NVARCHAR2",
        "CHAR",
        "NCHAR",
        "STRING",
        "TEXT",
        "CLOB",
        "NCLOB",
    }
)
_NUMERIC_ATTR_BASES = frozenset(
    {
        "NUMBER",
        "NUMERIC",
        "DECIMAL",
        "DEC",
        "INTEGER",
        "INT",
        "SMALLINT",
        "BIGINT",
        "TINYINT",
        "INT64",
    }
)
_SQL_OVERRIDE_PROP_KEYS = frozenset(
    {
        "SQL_OVERRIDE",
        "CUSTOM_SQL",
        "CUSTOM_TEMPLATE",
        "USER_SQL",
        "SQL_QUERY",
        "SELECT_SQL",
        "PRE_SQL",
        "POST_SQL",
    }
)
_JOIN_KEYWORDS = {
    "INNER": "inner join",
    "LEFT_OUTER": "left join",
    "LEFT OUTER": "left join",
    "LEFT": "left join",
    "RIGHT_OUTER": "right join",
    "RIGHT OUTER": "right join",
    "RIGHT": "right join",
    "FULL_OUTER": "full outer join",
    "FULL OUTER": "full outer join",
    "FULL": "full outer join",
    "CROSS": "cross join",
}
_SET_OPERATORS = {
    "UNION": "union",
    "UNION ALL": "union all",
    "UNION_ALL": "union all",
    "MINUS": "except",
    "EXCEPT": "except",
    "INTERSECT": "intersect",
}
_MANUAL_GROUP_BY_RE = re.compile(r"GROUP[\s_-]*BY", re.I)
_BOOL_FLAG_PREFIXES = ("IS_", "USE_", "HAS_", "ENABLE_")


@dataclass(frozen=True)
class LiteralConstraint:
    """Finite set of statically proven literal values for one attribute."""

    kind: Literal["string", "numeric"]
    values: tuple[str, ...] | tuple[int, ...]


@dataclass(frozen=True)
class ClosedExprConstraint:
    """Statically proven literal domain of a closed CASE/DECODE expression."""

    constraint: LiteralConstraint
    can_be_null: bool = False


@dataclass
class _ConstraintFlow:
    """Forward-propagated scope and proven literal constraints at one ODI component."""

    available: set[tuple[str, str]] = field(default_factory=set)
    constraints: dict[tuple[str, str], LiteralConstraint] = field(default_factory=dict)


def _unwrap_paren(node: exp.Expression) -> exp.Expression:
    cur = node
    while isinstance(cur, exp.Paren):
        cur = cur.this
    return cur


def _extract_literal(
    node: exp.Expression,
    *,
    target_dialect: str,
    reject_empty_str: bool = False,
) -> tuple[Literal["string", "numeric"], str | int] | None:
    cur = _unwrap_paren(node)
    if isinstance(cur, exp.Boolean):
        return None
    if isinstance(cur, exp.Literal):
        if cur.is_string:
            val = cur.this
            if any(tok in val for tok in _UNSAFE_ACCEPTED_VALUE_SUBSTRINGS):
                return None
            if val == "" and (reject_empty_str or normalize_dialect(target_dialect) == "oracle"):
                return None
            return ("string", val)
        if cur.is_number:
            raw = cur.this.strip()
            if _INT_LITERAL_RE.fullmatch(raw):
                return ("numeric", int(raw))
            return None
    if isinstance(cur, exp.Neg):
        inner = _unwrap_paren(cur.this)
        if isinstance(inner, exp.Literal) and inner.is_number:
            raw = inner.this.strip()
            if _INT_LITERAL_RE.fullmatch(raw):
                return ("numeric", -int(raw))
    return None


def _intersect_constraints(
    left: LiteralConstraint,
    right: LiteralConstraint,
) -> LiteralConstraint | None:
    if left.kind != right.kind:
        return None
    common = sorted(set(left.values) & set(right.values))
    if not common:
        return None
    return LiteralConstraint(kind=left.kind, values=tuple(common))


def _union_constraints(
    left: LiteralConstraint,
    right: LiteralConstraint,
) -> LiteralConstraint | None:
    if left.kind != right.kind:
        return None
    combined = sorted(set(left.values) | set(right.values))
    if not combined:
        return None
    return LiteralConstraint(kind=left.kind, values=tuple(combined))


def _build_accepted_values_test(
    constraint: LiteralConstraint,
    *,
    severity_warn: bool = False,
) -> dict[str, Any]:
    args: dict[str, Any] = {"values": list(constraint.values)}
    if constraint.kind == "numeric":
        args["quote"] = False
    spec: dict[str, Any] = {"arguments": args}
    if severity_warn:
        spec["config"] = {"severity": "warn"}
    return {"accepted_values": spec}


def _accepted_values_args_sig(test_spec: dict[str, Any]) -> str | None:
    av = test_spec.get("accepted_values")
    if not isinstance(av, dict):
        return None
    args = av.get("arguments")
    if not isinstance(args, dict):
        return None
    return json.dumps(args, sort_keys=True, ensure_ascii=False)


def _is_compatible_attr_type(
    attr: AttributeIR,
    kind: Literal["string", "numeric"],
    *,
    override_type: str | None = None,
) -> bool:
    raw = (override_type or attr.datatype or "").strip().upper()
    if not raw:
        return False
    base = raw.split("(", 1)[0].strip()
    if kind == "string":
        return base in _STRING_ATTR_BASES
    return base in _NUMERIC_ATTR_BASES


def _parse_odi_ast(
    raw_expr: str | None,
    *,
    parsed_expr: str | None = None,
    expr_refs: dict[str, str] | None = None,
    source_dialect: str = "oracle",
) -> exp.Expression | None:
    """Parse an ODI expression into a sqlglot AST, bailing out on unsafe/unresolved forms."""
    text = (raw_expr or "").strip()
    if not text and parsed_expr:
        text = parsed_expr.strip()
    if not text:
        return None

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
                return f"{comp_short}.{col_part}" if comp_short else col_part
            return target

        text = _REF_TOKEN_RE.sub(_sub_ref, parsed_expr)
        if missing:
            return None
    elif _DATASET_PREFIX_RE.search(text):
        text = outside_literals(text, lambda seg: _DATASET_PREFIX_RE.sub(r"\1.\2", seg))

    code = _code_only(text)
    if (
        "@{" in code
        or _NEXTVAL_RE.search(code)
        or _ODI_REF_ANY_RE.search(text)
        or _ODI_BIND_RE.search(code)
    ):
        return None

    var_idx = 0

    def _mask_var(_match: re.Match[str]) -> str:
        nonlocal var_idx
        var_idx += 1
        return f"{_ODI_VAR_SENTINEL_PREFIX}{var_idx}__"

    text = outside_literals(text, lambda seg: _ODI_VAR_RE.sub(_mask_var, seg))
    try:
        tree = sqlglot.parse_one(text, read=source_read_dialect(normalize_dialect(source_dialect)))
    except (ParseError, TokenError, ValueError):
        return None
    if tree is None or any(n.args.get("join_mark") for n in tree.walk()):
        return None
    return tree


def _resolve_available_col(
    node: exp.Expression,
    available: set[tuple[str, str]],
) -> tuple[str, str] | None:
    cur = _unwrap_paren(node)
    if not isinstance(cur, exp.Column) or isinstance(cur.this, exp.Star):
        return None
    name = cur.name
    if not name or name.lower().startswith(_ODI_VAR_SENTINEL_PREFIX):
        return None
    if cur.table:
        key = (cur.table.split(".")[-1].upper(), name.upper())
        return key if key in available else None
    hits = [k for k in available if k[1] == name.upper()]
    return hits[0] if len(hits) == 1 else None


def _all_columns_resolved(
    tree: exp.Expression,
    available: set[tuple[str, str]],
) -> bool:
    for node in tree.walk():
        if not isinstance(node, exp.Column) or isinstance(node.this, exp.Star):
            continue
        if node.name.lower().startswith(_ODI_VAR_SENTINEL_PREFIX):
            continue
        if _resolve_available_col(node, available) is None:
            return False
    return True


def _extract_predicate_constraints(
    node: exp.Expression,
    available: set[tuple[str, str]],
    *,
    source_dialect: str,
    target_dialect: str,
) -> dict[tuple[str, str], LiteralConstraint]:
    cur = _unwrap_paren(node)
    reject_empty = (
        normalize_dialect(source_dialect) == "oracle"
        or normalize_dialect(target_dialect) == "oracle"
    )

    if isinstance(cur, exp.And):
        left = _extract_predicate_constraints(
            cur.this, available, source_dialect=source_dialect, target_dialect=target_dialect
        )
        right = _extract_predicate_constraints(
            cur.expression, available, source_dialect=source_dialect, target_dialect=target_dialect
        )
        merged: dict[tuple[str, str], LiteralConstraint] = {}
        for col in set(left) | set(right):
            if col in left and col in right:
                inter = _intersect_constraints(left[col], right[col])
                if inter is not None:
                    merged[col] = inter
            elif col in left:
                merged[col] = left[col]
            else:
                merged[col] = right[col]
        return merged

    if isinstance(cur, exp.Or):
        left = _extract_predicate_constraints(
            cur.this, available, source_dialect=source_dialect, target_dialect=target_dialect
        )
        right = _extract_predicate_constraints(
            cur.expression, available, source_dialect=source_dialect, target_dialect=target_dialect
        )
        merged = {}
        for col in set(left) & set(right):
            unioned = _union_constraints(left[col], right[col])
            if unioned is not None:
                merged[col] = unioned
        return merged

    if isinstance(cur, exp.EQ):
        col = _resolve_available_col(cur.this, available)
        lit = _extract_literal(
            cur.expression, target_dialect=target_dialect, reject_empty_str=reject_empty
        )
        if col is None or lit is None:
            col = _resolve_available_col(cur.expression, available)
            lit = _extract_literal(
                cur.this, target_dialect=target_dialect, reject_empty_str=reject_empty
            )
        if col is not None and lit is not None:
            return {col: LiteralConstraint(kind=lit[0], values=(lit[1],))}
        return {}

    if isinstance(cur, exp.In):
        if cur.args.get("query") or cur.args.get("field"):
            return {}
        col = _resolve_available_col(cur.this, available)
        if col is None or not cur.expressions:
            return {}
        kinds: set[Literal["string", "numeric"]] = set()
        vals: list[str | int] = []
        for item in cur.expressions:
            lit = _extract_literal(
                item, target_dialect=target_dialect, reject_empty_str=reject_empty
            )
            if lit is None:
                return {}
            kinds.add(lit[0])
            vals.append(lit[1])
        if len(kinds) != 1:
            return {}
        kind = next(iter(kinds))
        return {col: LiteralConstraint(kind=kind, values=tuple(sorted(set(vals))))}

    return {}


def _collect_closed_case_branches(
    node: exp.Expression,
    *,
    source_dialect: str,
    target_dialect: str,
) -> tuple[Literal["string", "numeric"] | None, set[str | int], bool] | None:
    cur = _unwrap_paren(node)
    if isinstance(cur, exp.Null):
        return (None, set(), True)
    if (
        normalize_dialect(source_dialect) == "oracle"
        and isinstance(cur, exp.Literal)
        and cur.is_string
        and cur.this == ""
    ):
        # Oracle treats '' as NULL, and odi2dbt lowers it to NULL across targets.
        return (None, set(), True)

    branch_nodes: list[exp.Expression] = []
    can_be_null = False
    if isinstance(cur, exp.Case):
        ifs = cur.args.get("ifs") or []
        if not ifs:
            return None
        for if_node in ifs:
            true_expr = if_node.args.get("true")
            if true_expr is None:
                return None
            branch_nodes.append(true_expr)
        default_expr = cur.args.get("default")
        if default_expr is None:
            can_be_null = True
        else:
            branch_nodes.append(default_expr)
    elif isinstance(cur, exp.DecodeCase):
        args = list(cur.expressions)
        if len(args) < 3:
            return None
        rest = args[1:]
        if len(rest) % 2 == 1:
            pairs = rest[:-1]
            default_expr = rest[-1]
        else:
            pairs = rest
            default_expr = None
        for idx in range(0, len(pairs), 2):
            branch_nodes.append(pairs[idx + 1])
        if default_expr is None:
            can_be_null = True
        else:
            branch_nodes.append(default_expr)
    else:
        lit = _extract_literal(cur, target_dialect=target_dialect)
        if lit is None:
            return None
        return (lit[0], {lit[1]}, False)

    kind: Literal["string", "numeric"] | None = None
    vals: set[str | int] = set()
    for branch in branch_nodes:
        sub = _collect_closed_case_branches(
            branch, source_dialect=source_dialect, target_dialect=target_dialect
        )
        if sub is None:
            return None
        sub_kind, sub_vals, sub_null = sub
        can_be_null = can_be_null or sub_null
        if sub_kind is not None:
            if kind is not None and kind != sub_kind:
                return None
            kind = sub_kind
            vals.update(sub_vals)
    return (kind, vals, can_be_null)


def extract_closed_expr_constraint(
    raw_expr: str | None,
    *,
    parsed_expr: str | None = None,
    expr_refs: dict[str, str] | None = None,
    source_dialect: str = "oracle",
    target_dialect: str = "oracle",
) -> ClosedExprConstraint | None:
    """Extract a proven literal domain from a closed ODI CASE/DECODE expression."""
    tree = _parse_odi_ast(
        raw_expr,
        parsed_expr=parsed_expr,
        expr_refs=expr_refs,
        source_dialect=source_dialect,
    )
    if tree is None:
        return None
    top = _unwrap_paren(tree)
    if not isinstance(top, (exp.Case, exp.DecodeCase)):
        return None
    collected = _collect_closed_case_branches(
        top, source_dialect=source_dialect, target_dialect=target_dialect
    )
    if collected is None:
        return None
    kind, vals, can_be_null = collected
    if kind is None or not vals:
        return None
    return ClosedExprConstraint(
        constraint=LiteralConstraint(kind=kind, values=tuple(sorted(vals))),
        can_be_null=can_be_null,
    )


def _extract_simple_check_in_constraint(
    translated_sql: str,
    comp: ComponentIR,
    *,
    source_dialect: str,
    target_dialect: str,
) -> tuple[str, LiteralConstraint] | None:
    """Return `(col_name, LiteralConstraint)` for a simple `col IN (<literals>)` check."""
    if any(tok in translated_sql for tok in ("{{", "{%", "{#")):
        return None
    try:
        tree = sqlglot.parse_one(translated_sql, read=_sg_dialect(target_dialect))
    except (ParseError, TokenError, ValueError):
        return None
    cur = _unwrap_paren(tree)
    if not isinstance(cur, exp.In):
        return None
    if cur.args.get("query") or cur.args.get("field") or not cur.expressions:
        return None
    col_node = _unwrap_paren(cur.this)
    if not isinstance(col_node, exp.Column) or col_node.table or isinstance(col_node.this, exp.Star):
        return None
    attr_by_lower = {a.name.lower(): a for a in comp.attributes}
    attr = attr_by_lower.get(col_node.name.lower())
    if attr is None:
        return None
    reject_empty = (
        normalize_dialect(source_dialect) == "oracle"
        or normalize_dialect(target_dialect) == "oracle"
    )
    kinds: set[Literal["string", "numeric"]] = set()
    vals: list[str | int] = []
    for item in cur.expressions:
        lit = _extract_literal(
            item, target_dialect=target_dialect, reject_empty_str=reject_empty
        )
        if lit is None:
            return None
        kinds.add(lit[0])
        vals.append(lit[1])
    if len(kinds) != 1:
        return None
    kind = next(iter(kinds))
    if not _is_compatible_attr_type(attr, kind):
        return None
    return (attr.name, LiteralConstraint(kind=kind, values=tuple(sorted(set(vals)))))


def _has_sql_override_prop(comp: ComponentIR) -> bool:
    for key, val in comp.properties.items():
        if _norm_key(key) in _SQL_OVERRIDE_PROP_KEYS and (val or "").strip():
            return True
    for key, val in (getattr(comp, "property_expressions", None) or {}).items():
        if _norm_key(key) in _SQL_OVERRIDE_PROP_KEYS and isinstance(val, dict):
            if (val.get("text") or val.get("parsed") or "").strip():
                return True
    return False


def _comp_inputs(mapping: MappingIR, comp_name: str) -> list[tuple[str, str]]:
    pairs = {(c.from_comp, c.to_cp) for c in mapping.connections if c.to_comp == comp_name}

    def _key(p: tuple[str, str]) -> tuple[int, str]:
        digits = re.findall(r"\d+", p[1])
        return (int(digits[-1]) if digits else 0, p[1])

    return sorted(pairs, key=_key)


def _cp_prop(comp: ComponentIR, cp: str, key: str) -> str:
    cp_props = (getattr(comp, "cp_properties", None) or {}).get(cp) or {}
    target = _norm_key(key)
    for k, v in cp_props.items():
        if _norm_key(k) == target:
            return (v or "").strip()
    return ""


def _order_join_inputs(
    comp: ComponentIR, ins: list[tuple[str, str]]
) -> list[tuple[str, str]] | None:
    roles: list[tuple[tuple[str, str], str]] = []
    for pair in ins:
        role = _cp_prop(comp, pair[1], "JOIN_INPUT_ROLE").upper()
        if role and role not in ("LEFT", "RIGHT"):
            return None
        roles.append((pair, role))
    if not any(r for _, r in roles):
        return ins
    if len(ins) == 2:
        (p0, r0), (p1, r1) = roles
        if r0 == r1:
            return None
        return [p1, p0] if (r0 == "RIGHT" or r1 == "LEFT") else [p0, p1]
    lefts = [p for p, r in roles if r == "LEFT"]
    unmarked = [p for p, r in roles if not r]
    rights = [p for p, r in roles if r == "RIGHT"]
    if len(lefts) > 1 or (not lefts and not unmarked):
        return None
    return [*lefts, *unmarked, *rights]


def _order_lookup_inputs(
    comp: ComponentIR, ins: list[tuple[str, str]]
) -> tuple[tuple[str, str], tuple[str, str]] | None:
    if len(ins) != 2:
        return None
    roles: list[tuple[tuple[str, str], str]] = []
    for pair in ins:
        role = (
            _cp_prop(comp, pair[1], "JOIN_INPUT_ROLE")
            or _cp_prop(comp, pair[1], "LOOKUP_INPUT_ROLE")
        ).upper()
        if role:
            if role in ("DRIVER", "LEFT"):
                role = "DRIVER"
            elif role in ("LOOKUP", "RIGHT"):
                role = "LOOKUP"
            else:
                return None
        roles.append((pair, role))
    if any(r for _, r in roles):
        (p0, r0), (p1, r1) = roles
        if r0 == r1:
            return None
        return (p1, p0) if (r0 == "LOOKUP" or r1 == "DRIVER") else (p0, p1)
    drv = next((p for p in ins if "DRIVER" in p[1].upper()), None)
    lkp = next((p for p in ins if "LOOKUP" in p[1].upper()), None)
    if drv is not None and lkp is not None and drv != lkp:
        return drv, lkp
    return ins[0], ins[1]


def _join_keyword(comp: ComponentIR) -> str | None:
    props = {k.upper(): (v or "").strip() for k, v in comp.properties.items()}
    jtype = props.get("JOIN_TYPE", "").upper().replace("JOIN_TYPE_", "")
    flags = [
        k
        for k in (
            "LEFT_OUTER_JOIN",
            "RIGHT_OUTER_JOIN",
            "FULL_OUTER_JOIN",
            "CROSS_JOIN",
            "NATURAL_JOIN",
            "IS_LEFT_OUTER",
            "IS_RIGHT_OUTER",
        )
        if props.get(k, "").lower() == "true"
    ]
    if (jtype and flags) or "NATURAL" in jtype or "NATURAL_JOIN" in flags:
        return None
    if flags:
        if len(flags) > 1:
            return None
        jtype = {"IS_LEFT_OUTER": "LEFT_OUTER", "IS_RIGHT_OUTER": "RIGHT_OUTER"}.get(
            flags[0], flags[0].replace("_JOIN", "")
        )
    if not jtype:
        return "inner join"
    return _JOIN_KEYWORDS.get(jtype)


def _has_manual_group_by(comp: ComponentIR) -> bool:
    pexprs = getattr(comp, "property_expressions", None) or {}
    for key in dict.fromkeys([*comp.properties, *pexprs]):
        if not _MANUAL_GROUP_BY_RE.search(key):
            continue
        raw, parsed, _refs = property_expression_parts(comp, key)
        val = (raw or parsed or "").strip()
        if not val:
            continue
        norm = _norm_key(key)
        if norm.startswith(_BOOL_FLAG_PREFIXES) and val.lower() in ("false", "0", "no"):
            continue
        return True
    return False


def _is_aggregate_expr(text: str | None) -> bool:
    if not text:
        return False
    try:
        tree = sqlglot.parse_one(
            re.sub(r"#|@\{(R\d+)\}", lambda m: m.group(1) or "", text), read="oracle"
        )
    except Exception:
        return bool(
            re.search(
                r"\b(SUM|COUNT|MIN|MAX|AVG|LISTAGG|MEDIAN|STDDEV|VARIANCE)\s*\(", text, re.I
            )
        )
    return any(not node.find_ancestor(exp.Window) for node in tree.find_all(exp.AggFunc))


def _combine_set_pair(
    left: LiteralConstraint | None,
    right: LiteralConstraint | None,
    op: str,
) -> LiteralConstraint | None:
    if op in ("union", "union all"):
        if left is None or right is None:
            return None
        return _union_constraints(left, right)
    if op == "except":
        return left
    if op == "intersect":
        if left is None:
            return right
        if right is None:
            return left
        return _intersect_constraints(left, right)
    return None


def _combine_set_constraints(
    branches: list[LiteralConstraint | None],
    ops: list[str],
    *,
    source_dialect: str,
) -> LiteralConstraint | None:
    if not branches:
        return None
    if len(branches) == 1:
        return branches[0]
    if normalize_dialect(source_dialect) == "oracle":
        cur = branches[0]
        for op, br in zip(ops, branches[1:], strict=True):
            cur = _combine_set_pair(cur, br, op)
        return cur
    runs: list[list[LiteralConstraint | None]] = [[branches[0]]]
    outer_ops: list[str] = []
    for op, br in zip(ops, branches[1:], strict=True):
        if op == "intersect":
            runs[-1].append(br)
        else:
            outer_ops.append(op)
            runs.append([br])
    terms: list[LiteralConstraint | None] = []
    for run in runs:
        acc = run[0]
        for br in run[1:]:
            acc = _combine_set_pair(acc, br, "intersect")
        terms.append(acc)
    cur = terms[0]
    for op, term in zip(outer_ops, terms[1:], strict=True):
        cur = _combine_set_pair(cur, term, op)
    return cur


def _eval_attr_constraint(
    raw_expr: str | None,
    *,
    parsed_expr: str | None,
    expr_refs: dict[str, str] | None,
    up: _ConstraintFlow,
    source_dialect: str,
    target_dialect: str,
    allow_passthrough: bool = True,
) -> LiteralConstraint | None:
    """Evaluate one ODI attribute expression as pass-through or closed CASE/DECODE."""
    tree = _parse_odi_ast(
        raw_expr,
        parsed_expr=parsed_expr,
        expr_refs=expr_refs,
        source_dialect=source_dialect,
    )
    if tree is None:
        return None
    if not _all_columns_resolved(tree, up.available):
        return None
    top = _unwrap_paren(tree)
    if allow_passthrough and isinstance(top, exp.Column):
        ref = _resolve_available_col(top, up.available)
        return up.constraints.get(ref) if ref is not None else None
    if isinstance(top, (exp.Case, exp.DecodeCase)):
        collected = _collect_closed_case_branches(
            top, source_dialect=source_dialect, target_dialect=target_dialect
        )
        if collected is None:
            return None
        kind, vals, _can_be_null = collected
        if kind is None or not vals:
            return None
        return LiteralConstraint(kind=kind, values=tuple(sorted(vals)))
    return None


def _lowering_order_for_mapping(
    mapping: MappingIR,
    topo: list[str],
    upstream: dict[str, list[str]],
) -> list[str] | None:
    target_set = {c.name for c in mapping.components}
    deps: dict[str, set[str]] = {
        n: {u for u in upstream.get(n, []) if u in target_set} for n in target_set
    }
    for c in mapping.components:
        if c.owner_component and c.owner_component in deps and c.name in target_set:
            deps[c.owner_component].add(c.name)
    rank = {n: i for i, n in enumerate(topo)}
    done: list[str] = []
    seen: set[str] = set()
    pending = sorted(target_set, key=lambda n: rank.get(n, len(rank)))
    while pending:
        ready = [n for n in pending if deps[n] <= seen]
        if not ready:
            return None
        for n in ready:
            seen.add(n)
            done.append(n)
        pending = [n for n in pending if n not in seen]
    return done


def _apply_filter_condition(
    comp: ComponentIR,
    up: _ConstraintFlow,
    *,
    source_dialect: str,
    target_dialect: str,
) -> _ConstraintFlow:
    raw, parsed, refs = property_expression_parts(comp, "FILTER_CONDITION")
    if not (raw or parsed or "").strip():
        return _ConstraintFlow(available=set(up.available), constraints={})
    if condition_has_oracle_join_mark(
        raw, parsed_expr=parsed, expr_refs=refs, source_dialect=source_dialect
    ):
        return _ConstraintFlow(available=set(up.available), constraints={})
    tree = _parse_odi_ast(
        raw, parsed_expr=parsed, expr_refs=refs, source_dialect=source_dialect
    )
    if tree is None or not _all_columns_resolved(tree, up.available):
        return _ConstraintFlow(available=set(up.available), constraints={})
    here = _extract_predicate_constraints(
        tree, up.available, source_dialect=source_dialect, target_dialect=target_dialect
    )
    merged = dict(up.constraints)
    for col_key, c_here in here.items():
        if col_key in merged:
            inter = _intersect_constraints(merged[col_key], c_here)
            if inter is None:
                del merged[col_key]
            else:
                merged[col_key] = inter
        else:
            merged[col_key] = c_here
    return _ConstraintFlow(available=set(up.available), constraints=merged)


def extract_target_accepted_values(
    mapping: MappingIR,
    target_comp: ComponentIR,
    *,
    source_dialect: str = "oracle",
    target_dialect: str = "oracle",
    is_incremental: bool = False,
    overrides: OverridesConfig | None = None,
) -> dict[str, dict[str, Any]]:
    """Return `{target_attr_name: accepted_values_test_dict}` inferred from ODI mapping logic.

    Traces exact pass-through attribute lineage from `FILTER` and `DATASET` `FILTER_CONDITION`
    positive literal predicates (`=`, `IN`, `OR` of literals) and closed `CASE`/`DECODE`
    expressions through `EXPRESSION`, non-outer-nullable `JOIN` / `LOOKUP` sides, `AGGREGATE`
    `GROUP BY`, `DISTINCT`, `SORTER`, and `SET`. Bails out cleanly on negative predicates,
    non-literal branches, mutated downstream columns, SQL overrides, unaccounted properties,
    and outer-join-nullable sides. Emits `config: {severity: warn}` on incremental targets.
    """
    if any(k.endswith("_CMD") and v for k, v in (getattr(mapping, "deploy_props", None) or {}).items()):
        return {}
    if _has_sql_override_prop(target_comp):
        return {}

    graph = build_component_graph(mapping)
    if graph.has_cycle:
        return {}
    order = _lowering_order_for_mapping(mapping, graph.topo_order, graph.upstream)
    if order is None:
        return {}

    comps_by_name = {c.name: c for c in mapping.components}
    flows: dict[str, _ConstraintFlow] = {}

    for comp_name in order:
        comp = comps_by_name[comp_name]
        if comp.role == "TARGET":
            continue
        if comp.role == "SOURCE":
            avail = {(comp.name.upper(), a.name.upper()) for a in comp.attributes}
            flows[comp.name] = _ConstraintFlow(available=avail, constraints={})
            continue

        ctype = comp.comp_type.upper()
        if (
            comp.role == "SIGNATURE"
            or _has_sql_override_prop(comp)
            or unaccounted_properties(
                ctype,
                comp.properties,
                getattr(comp, "property_expressions", None),
                getattr(comp, "cp_properties", None),
            )
        ):
            avail = {
                (comp.name.upper(), a.name.upper())
                for a in comp.attributes
                if a.direction != "INPUT"
            }
            flows[comp.name] = _ConstraintFlow(available=avail, constraints={})
            continue

        if ctype in ("SORTER", "SORT"):
            ups = {u for u, _ in _comp_inputs(mapping, comp.name)}
            up = flows.get(next(iter(ups))) if len(ups) == 1 else None
            flows[comp.name] = (
                _ConstraintFlow(available=set(up.available), constraints=dict(up.constraints))
                if up is not None
                else _ConstraintFlow()
            )
            continue

        if ctype == "FILTER":
            ups = {u for u, _ in _comp_inputs(mapping, comp.name)}
            up = flows.get(next(iter(ups))) if len(ups) == 1 else None
            if up is None:
                flows[comp.name] = _ConstraintFlow()
            else:
                flows[comp.name] = _apply_filter_condition(
                    comp, up, source_dialect=source_dialect, target_dialect=target_dialect
                )
            continue

        if ctype == "DATASET":
            members = [c for c in mapping.components if c.owner_component == comp.name]
            up: _ConstraintFlow | None = None
            if members:
                member_names = {c.name for c in members}
                sinks = [
                    c.name
                    for c in members
                    if not any(
                        cn.from_comp == c.name and cn.to_comp in member_names
                        for cn in mapping.connections
                    )
                ]
                if len(sinks) == 1:
                    up = flows.get(sinks[0])
            else:
                ds_ups = set(graph.upstream.get(comp.name, []))
                if len(ds_ups) == 1:
                    up = flows.get(next(iter(ds_ups)))
            if up is None:
                flows[comp.name] = _ConstraintFlow()
                continue
            raw_cond, parsed_cond, _refs = property_expression_parts(comp, "FILTER_CONDITION")
            if (raw_cond or parsed_cond or "").strip():
                flows[comp.name] = _apply_filter_condition(
                    comp, up, source_dialect=source_dialect, target_dialect=target_dialect
                )
            else:
                flows[comp.name] = _ConstraintFlow(
                    available=set(up.available), constraints=dict(up.constraints)
                )
            continue

        if ctype == "EXPRESSION":
            ups = {u for u, _ in _comp_inputs(mapping, comp.name)}
            up = flows.get(next(iter(ups))) if len(ups) == 1 else None
            if up is None:
                flows[comp.name] = _ConstraintFlow()
                continue
            avail = set(up.available)
            out_constraints = dict(up.constraints)
            for a in comp.attributes:
                if a.direction == "INPUT":
                    continue
                key = (comp.name.upper(), a.name.upper())
                avail.add(key)
                out_constraints.pop(key, None)
                if a.expression is None and a.parsed_expression is None:
                    continue
                inferred = _eval_attr_constraint(
                    a.expression,
                    parsed_expr=a.parsed_expression,
                    expr_refs=a.expr_refs or None,
                    up=up,
                    source_dialect=source_dialect,
                    target_dialect=target_dialect,
                )
                if inferred is not None:
                    out_constraints[key] = inferred
            flows[comp.name] = _ConstraintFlow(available=avail, constraints=out_constraints)
            continue

        if ctype == "DISTINCT":
            ups = {u for u, _ in _comp_inputs(mapping, comp.name)}
            up = flows.get(next(iter(ups))) if len(ups) == 1 else None
            if up is None:
                flows[comp.name] = _ConstraintFlow()
                continue
            outs = [a for a in comp.attributes if a.direction != "INPUT"]
            if not outs:
                flows[comp.name] = _ConstraintFlow(
                    available=set(up.available), constraints=dict(up.constraints)
                )
                continue
            avail = set()
            out_constraints = {}
            for a in outs:
                key = (comp.name.upper(), a.name.upper())
                avail.add(key)
                inferred = _eval_attr_constraint(
                    a.expression,
                    parsed_expr=a.parsed_expression,
                    expr_refs=a.expr_refs or None,
                    up=up,
                    source_dialect=source_dialect,
                    target_dialect=target_dialect,
                )
                if inferred is not None:
                    out_constraints[key] = inferred
            flows[comp.name] = _ConstraintFlow(available=avail, constraints=out_constraints)
            continue

        if ctype == "AGGREGATE":
            ups = {u for u, _ in _comp_inputs(mapping, comp.name)}
            up = flows.get(next(iter(ups))) if len(ups) == 1 else None
            outs = [a for a in comp.attributes if a.direction != "INPUT"]
            avail = {(comp.name.upper(), a.name.upper()) for a in outs}
            if up is None or _has_manual_group_by(comp):
                flows[comp.name] = _ConstraintFlow(available=avail, constraints={})
                continue
            agg_ov_raw = (
                _override(mapping, comp, overrides.aggregate_overrides)
                if overrides is not None
                else None
            )
            agg_overrides: dict[str, str] = agg_ov_raw if isinstance(agg_ov_raw, dict) else {}
            bad_mode = any(
                (a.grp_func or "AUTO").upper() not in ("AUTO", "YES", "NO", "NONE", "")
                for a in outs
            )
            if bad_mode:
                flows[comp.name] = _ConstraintFlow(available=avail, constraints={})
                continue
            out_constraints = {}
            for a in outs:
                if a.name in agg_overrides:
                    continue
                mode = (a.grp_func or "AUTO").upper()
                is_agg = _is_aggregate_expr(a.expression or a.parsed_expression)
                is_group_by = mode == "YES" or (mode in ("AUTO", "") and not is_agg)
                inferred = _eval_attr_constraint(
                    a.expression,
                    parsed_expr=a.parsed_expression,
                    expr_refs=a.expr_refs or None,
                    up=up,
                    source_dialect=source_dialect,
                    target_dialect=target_dialect,
                    allow_passthrough=(is_group_by and not is_agg),
                )
                if inferred is not None:
                    out_constraints[(comp.name.upper(), a.name.upper())] = inferred
            flows[comp.name] = _ConstraintFlow(available=avail, constraints=out_constraints)
            continue

        if ctype == "JOIN":
            ins = _comp_inputs(mapping, comp.name)
            if len({u for u, _ in ins}) != len(ins) or len(ins) < 2:
                flows[comp.name] = _ConstraintFlow()
                continue
            ordered = _order_join_inputs(comp, ins)
            kw = _join_keyword(comp)
            if ordered is None or kw is None or (kw != "inner join" and len(ordered) > 2):
                flows[comp.name] = _ConstraintFlow()
                continue
            in_flows = [flows.get(u) for u, _ in ordered]
            if any(f is None for f in in_flows):
                flows[comp.name] = _ConstraintFlow()
                continue
            avail: set[tuple[str, str]] = set()
            scope: dict[tuple[str, str], tuple[str | None, str]] = {}
            duplicate = False
            rels: list[str] = []
            for idx, f in enumerate(in_flows):
                assert f is not None
                rel_tag = f"in_{idx}"
                rels.append(rel_tag)
                for k in f.available:
                    if k in avail:
                        duplicate = True
                        break
                    avail.add(k)
                    scope[k] = (rel_tag, f"{k[0]}__{k[1]}")
                if duplicate:
                    break
            if duplicate:
                flows[comp.name] = _ConstraintFlow()
                continue

            raw_cond, parsed_cond, cond_refs = property_expression_parts(comp, "JOIN_CONDITION")
            cond_text = (raw_cond or parsed_cond or "").strip()
            if kw != "cross join":
                if not cond_text:
                    flows[comp.name] = _ConstraintFlow(available=avail, constraints={})
                    continue
                by_attr: dict[str, list[tuple[str | None, str]]] = {}
                for (_c, a_u), hit in scope.items():
                    by_attr.setdefault(a_u, []).append(hit)

                def _jn_resolver(
                    qualifier: str | None,
                    name: str,
                    *,
                    _scope: dict[tuple[str, str], tuple[str | None, str]] = scope,
                    _by_attr: dict[str, list[tuple[str | None, str]]] = by_attr,
                ) -> tuple[str | None, str] | None:
                    if qualifier:
                        return _scope.get((qualifier.split(".")[-1].upper(), name.upper()))
                    hits = _by_attr.get(name.upper(), [])
                    return hits[0] if len(hits) == 1 else None

                oj = analyze_outer_join_condition(
                    raw_cond,
                    parsed_expr=parsed_cond,
                    expr_refs=cond_refs,
                    source_dialect=source_dialect,
                    rels=rels,
                    resolver=_jn_resolver,
                    explicit_join_kw=kw,
                    allow_left=kw in ("inner join", "left join"),
                    allow_right=kw in ("inner join", "right join"),
                    context_label="join",
                )
                if oj.error:
                    flows[comp.name] = _ConstraintFlow(available=avail, constraints={})
                    continue
                if oj.has_join_mark and oj.join_keyword is not None:
                    kw = oj.join_keyword

            out_constraints = {}
            if kw in ("inner join", "cross join"):
                preserved_indices = list(range(len(in_flows)))
            elif kw == "left join":
                preserved_indices = [0]
            elif kw == "right join":
                preserved_indices = [1]
            else:
                preserved_indices = []
            for idx in preserved_indices:
                f = in_flows[idx]
                assert f is not None
                out_constraints.update(f.constraints)
            flows[comp.name] = _ConstraintFlow(available=avail, constraints=out_constraints)
            continue

        if ctype == "LOOKUP":
            ins = _comp_inputs(mapping, comp.name)
            ordered_lkp = _order_lookup_inputs(comp, ins)
            if ordered_lkp is None:
                flows[comp.name] = _ConstraintFlow()
                continue
            drv_pair, lkp_pair = ordered_lkp
            dflow, lflow = flows.get(drv_pair[0]), flows.get(lkp_pair[0])
            if dflow is None or lflow is None or (dflow.available & lflow.available):
                flows[comp.name] = _ConstraintFlow()
                continue
            avail = dflow.available | lflow.available
            props = {_norm_key(k): (v or "").strip().upper() for k, v in comp.properties.items()}
            nm = _norm_key(props.get("NO_MATCH_ROWS", "")) if props.get("NO_MATCH_ROWS") else ""
            if any("DEFAULT" in k for k in props if k != "NO_MATCH_ROWS") or "DEFAULT" in nm:
                flows[comp.name] = _ConstraintFlow(available=avail, constraints={})
                continue
            if nm and not any(t in nm for t in ("NULL", "NO_ROW", "REJECT", "INNER")):
                flows[comp.name] = _ConstraintFlow(available=avail, constraints={})
                continue
            out_constraints = dict(dflow.constraints)
            if any(t in nm for t in ("NO_ROW", "REJECT", "INNER")):
                out_constraints.update(lflow.constraints)
            flows[comp.name] = _ConstraintFlow(available=avail, constraints=out_constraints)
            continue

        if ctype == "SET":
            ins = _comp_inputs(mapping, comp.name)
            outs = [a for a in comp.attributes if a.direction != "INPUT"]
            avail = {(comp.name.upper(), a.name.upper()) for a in outs}
            if len(ins) < 2 or not outs:
                flows[comp.name] = _ConstraintFlow(available=avail, constraints={})
                continue
            comp_props = {_norm_key(k): (v or "").strip() for k, v in comp.properties.items()}
            default_op = comp_props.get("SET_OPERATION_TYPE") or comp_props.get("SET_OPERATOR") or ""
            ops: list[str] = []
            bad_op = False
            for _u, cp in ins[1:]:
                raw_op = (
                    _cp_prop(comp, cp, "SET_OPERATOR")
                    or _cp_prop(comp, cp, "SET_OPERATION_TYPE")
                    or default_op
                ).upper()
                op = _SET_OPERATORS.get(" ".join(raw_op.split()))
                if op is None:
                    bad_op = True
                    break
                ops.append(op)
            branch_flows = [flows.get(u) for u, _cp in ins]
            if bad_op or any(bf is None for bf in branch_flows):
                flows[comp.name] = _ConstraintFlow(available=avail, constraints={})
                continue
            out_constraints = {}
            for a in outs:
                branch_vals: list[LiteralConstraint | None] = []
                missing_branch = False
                for (_u, cp), bf in zip(ins, branch_flows, strict=True):
                    assert bf is not None
                    per_in = (getattr(a, "input_expressions", None) or {}).get(cp)
                    if per_in is None:
                        missing_branch = True
                        break
                    branch_vals.append(
                        _eval_attr_constraint(
                            per_in.get("expression"),
                            parsed_expr=per_in.get("parsed_expression"),
                            expr_refs=per_in.get("expr_refs") or None,
                            up=bf,
                            source_dialect=source_dialect,
                            target_dialect=target_dialect,
                        )
                    )
                if missing_branch:
                    continue
                combined = _combine_set_constraints(
                    branch_vals, ops, source_dialect=source_dialect
                )
                if combined is not None:
                    out_constraints[(comp.name.upper(), a.name.upper())] = combined
            flows[comp.name] = _ConstraintFlow(available=avail, constraints=out_constraints)
            continue

        avail = {
            (comp.name.upper(), a.name.upper())
            for a in comp.attributes
            if a.direction != "INPUT"
        }
        flows[comp.name] = _ConstraintFlow(available=avail, constraints={})

    tgt_ups = {u for u, _ in _comp_inputs(mapping, target_comp.name)}
    if len(tgt_ups) != 1:
        return {}
    up_flow = flows.get(next(iter(tgt_ups)))
    if up_flow is None:
        return {}

    results: dict[str, dict[str, Any]] = {}
    for attr in target_comp.attributes:
        if not (attr.expression or attr.parsed_expression or "").strip():
            continue
        type_ov = (
            resolve_column_override(mapping, target_comp, attr.name, overrides.type_overrides)
            if overrides is not None
            else None
        )
        constraint = _eval_attr_constraint(
            attr.expression,
            parsed_expr=attr.parsed_expression,
            expr_refs=attr.expr_refs or None,
            up=up_flow,
            source_dialect=source_dialect,
            target_dialect=target_dialect,
        )
        if constraint is None:
            continue
        if not _is_compatible_attr_type(attr, constraint.kind, override_type=type_ov):
            continue
        results[attr.name] = _build_accepted_values_test(
            constraint, severity_warn=is_incremental
        )
    return results


def needs_quoting(ident: str) -> bool:
    return not (_SIMPLE_IDENT_RE.match(ident) and ident.upper() not in _RESERVED)


def _sg_dialect(dialect: str) -> str:
    d = (dialect or "oracle").lower()
    return {"postgresql": "postgres", "sqlserver": "tsql"}.get(d, d)


def quote_ident(name: str, dialect: str) -> str:
    """A column name as a SQL identifier, quoted when needed (raw: for a YAML test argument)."""
    if not needs_quoting(name):
        return name
    return exp.to_identifier(name, quoted=True).sql(dialect=_sg_dialect(dialect))


def _sql_ident(name: str, dialect: str) -> str:
    """A column name from the export as SQL text in a dbt file: quoted and Jinja-escaped."""
    return escaping.jinja_text(quote_ident(name, dialect))


def ref_call(model_name: str) -> str:
    """`ref('model')` Jinja code with the name written as a Jinja string literal (jinja_str)."""
    return "ref(" + escaping.jinja_str(model_name) + ")"


def source_call(schema: str, table: str) -> str:
    """`source('schema', 'table')` Jinja code with both names written with jinja_str."""
    return "source(" + escaping.jinja_str(schema) + ", " + escaping.jinja_str(table) + ")"


def _fk_target(call: str, ref_columns: tuple[str, ...]) -> ResolvedFkTarget:
    return ResolvedFkTarget(to_yaml=call, to_jinja="{{ " + call + " }}", ref_columns=ref_columns)


def _unescape_names(value: Any) -> Any:
    """Strings read back from a generated dbt YAML file, with jinja_text undone."""
    if isinstance(value, str):
        return escaping.unescape_jinja_text(value)
    if isinstance(value, dict):
        return {k: _unescape_names(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_unescape_names(v) for v in value]
    return value


def _norm_key(name: str) -> str:
    return re.sub(r"[\s-]+", "_", name.strip().upper())


def _as_str_list(val: Any) -> list[str]:
    if isinstance(val, str):
        s = val.strip()
        return [s] if s else []
    if isinstance(val, (list, tuple)):
        return [str(v).strip() for v in val if v is not None and str(v).strip()]
    return []


def _parse_to_source(val: Any) -> tuple[str, str] | None:
    if isinstance(val, (list, tuple)) and len(val) == 2:
        a, b = str(val[0]).strip(), str(val[1]).strip()
        return (a, b) if (a and b) else None
    if isinstance(val, str) and "." in val:
        a, b = val.split(".", 1)
        a, b = a.strip(), b.strip()
        return (a, b) if (a and b) else None
    return None


def _test_dedup_key(item: str | dict[str, Any]) -> str:
    if isinstance(item, str):
        return f"str:{item}"
    return "dict:" + json.dumps(item, sort_keys=True, ensure_ascii=False)


def deduplicate_tests(tests: list[str | dict[str, Any]]) -> list[str | dict[str, Any]]:
    out: list[str | dict[str, Any]] = []
    seen: set[str] = set()
    for t in tests:
        key = _test_dedup_key(t)
        if key not in seen:
            seen.add(key)
            out.append(t)
    return out


def sort_column_tests(tests: list[str | dict[str, Any]]) -> list[str | dict[str, Any]]:
    """Order column tests deterministically: unique, not_null, other strings, then dicts."""
    deduped = deduplicate_tests(tests)
    priority = {"unique": 0, "not_null": 1}

    def _sort_key(item: str | dict[str, Any]) -> tuple[int, str]:
        if isinstance(item, str):
            return (priority.get(item, 2), item)
        return (3, json.dumps(item, sort_keys=True, ensure_ascii=False))

    return sorted(deduped, key=_sort_key)


def parse_yaml_test_entry(raw: Any) -> str | dict[str, Any] | None:
    """Normalize a single YAML data_tests/tests entry for lossless round-tripping."""
    if isinstance(raw, str):
        s = raw.strip()
        return s or None
    if isinstance(raw, dict) and len(raw) == 1:
        ((name, args),) = raw.items()
        test_name = str(name).strip()
        if not test_name:
            return None
        if args is None:
            return test_name
        if isinstance(args, dict):
            return {test_name: {str(k): v for k, v in args.items()}}
    return None


@dataclass(frozen=True)
class ModelTargetRef:
    model_name: str
    table_name: str
    comp_name: str
    model_schema: str | None = None
    columns: tuple[str, ...] = ()


@dataclass(frozen=True)
class SourceTableRef:
    source_schema: str
    table_name: str
    identifier: str
    comp_name: str
    columns: tuple[str, ...] = ()


@dataclass(frozen=True)
class ResolvedFkTarget:
    to_yaml: str
    to_jinja: str
    ref_columns: tuple[str, ...]


@dataclass
class RelationCatalog:
    """Known dbt mart models and declared source tables available for FK resolution."""

    models: list[ModelTargetRef] = field(default_factory=list)
    sources: list[SourceTableRef] = field(default_factory=list)

    def add_model(self, ref: ModelTargetRef) -> None:
        if not any(m.model_name == ref.model_name for m in self.models):
            self.models.append(ref)

    def add_source(self, ref: SourceTableRef) -> None:
        key = (ref.source_schema.lower(), ref.table_name.lower())
        if not any((s.source_schema.lower(), s.table_name.lower()) == key for s in self.sources):
            self.sources.append(ref)

    def extend_from_dbt_dir(self, dbt_dir: Path) -> None:
        """Load already-emitted models and sources from disk for incremental FK resolution."""
        root = dbt_dir.expanduser().resolve()
        marts_dir = root / "models" / "marts"
        if marts_dir.is_dir():
            for yml in sorted(marts_dir.rglob("*__models.yml")):
                try:
                    doc = _unescape_names(load_yaml_strict(yml))
                except (OSError, yaml.YAMLError, DuplicateKeyError):
                    continue
                if not isinstance(doc, dict):
                    continue
                folder_schema = yml.parent.name
                for entry in doc.get("models") or []:
                    if not isinstance(entry, dict) or not entry.get("name"):
                        continue
                    mname = str(entry["name"])
                    cols = tuple(
                        str(c["name"])
                        for c in (entry.get("columns") or [])
                        if isinstance(c, dict) and c.get("name")
                    )
                    self.add_model(
                        ModelTargetRef(
                            model_name=mname,
                            table_name=mname,
                            comp_name=mname,
                            model_schema=folder_schema,
                            columns=cols,
                        )
                    )
        staging_dir = root / "models" / "staging"
        if staging_dir.is_dir():
            for yml in sorted(staging_dir.rglob("*__sources.yml")):
                try:
                    doc = _unescape_names(load_yaml_strict(yml))
                except (OSError, yaml.YAMLError, DuplicateKeyError):
                    continue
                if not isinstance(doc, dict):
                    continue
                for src in doc.get("sources") or []:
                    if not isinstance(src, dict) or not src.get("name"):
                        continue
                    sname = str(src["name"])
                    for tbl in src.get("tables") or []:
                        if not isinstance(tbl, dict) or not tbl.get("name"):
                            continue
                        tname = str(tbl["name"])
                        ident = str(tbl.get("identifier") or tname)
                        cols = tuple(
                            str(c["name"])
                            for c in (tbl.get("columns") or [])
                            if isinstance(c, dict) and c.get("name")
                        )
                        self.add_source(
                            SourceTableRef(
                                source_schema=sname,
                                table_name=tname,
                                identifier=ident,
                                comp_name=ident,
                                columns=cols,
                            )
                        )

    @staticmethod
    def _match_columns(
        ref_cols: list[str], available_cols: tuple[str, ...]
    ) -> tuple[str, ...] | None:
        if not available_cols:
            return tuple(ref_cols)
        by_lower = {c.lower(): c for c in available_cols}
        resolved: list[str] = []
        for col in ref_cols:
            hit = by_lower.get(col.lower())
            if hit is None:
                return None
            resolved.append(hit)
        return tuple(resolved)

    def _find_model(self, ref_table: str, ref_model: str | None) -> ModelTargetRef | None:
        tbl_low = ref_table.strip().lower()
        tbl_slug = slugify(ref_table)
        candidates = [
            m
            for m in self.models
            if tbl_low in {m.table_name.lower(), m.comp_name.lower(), m.model_name.lower()}
            or tbl_slug in {slugify(m.table_name), slugify(m.comp_name), m.model_name.lower()}
        ]
        if not candidates:
            return None
        if ref_model and len(candidates) > 1:
            mod_slug = slugify(ref_model)
            narrowed = [
                m
                for m in candidates
                if m.model_schema and slugify(m.model_schema) == mod_slug
            ]
            if narrowed:
                candidates = narrowed
        unique_names = {m.model_name for m in candidates}
        return candidates[0] if len(unique_names) == 1 else None

    def _find_source(
        self,
        ref_table: str,
        ref_model: str | None,
        *,
        preferred_schema: str | None = None,
    ) -> SourceTableRef | None:
        tbl_low = ref_table.strip().lower()
        tbl_slug = slugify(ref_table)
        candidates = [
            s
            for s in self.sources
            if tbl_low in {s.table_name.lower(), s.identifier.lower(), s.comp_name.lower()}
            or tbl_slug in {s.table_name.lower(), slugify(s.identifier), slugify(s.comp_name)}
        ]
        if not candidates:
            return None
        if ref_model and len(candidates) > 1:
            mod_slug = slugify(ref_model)
            narrowed = [s for s in candidates if s.source_schema.lower() == mod_slug]
            if narrowed:
                candidates = narrowed
        if preferred_schema and len(candidates) > 1:
            pref_low = preferred_schema.lower()
            narrowed = [s for s in candidates if s.source_schema.lower() == pref_low]
            if narrowed:
                candidates = narrowed
        unique_keys = {(s.source_schema.lower(), s.table_name.lower()) for s in candidates}
        return candidates[0] if len(unique_keys) == 1 else None

    def resolve_fk(
        self,
        fk: dict[str, Any],
        *,
        is_target: bool,
        preferred_source_schema: str | None = None,
    ) -> ResolvedFkTarget | None:
        ref_cols = _as_str_list(
            fk.get("ref_columns")
            or fk.get("ref_column")
            or fk.get("parent_columns")
            or fk.get("parent_column")
            or fk.get("field")
        )
        if not ref_cols:
            return None

        explicit_model = str(fk.get("to_model") or "").strip()
        if explicit_model:
            matched_m = next((m for m in self.models if m.model_name == explicit_model), None)
            if matched_m is not None:
                cols = self._match_columns(ref_cols, matched_m.columns)
                if cols is None:
                    return None
            else:
                cols = tuple(ref_cols)
            return _fk_target(ref_call(explicit_model), cols)

        explicit_src = _parse_to_source(fk.get("to_source"))
        if explicit_src is not None:
            s_schema, s_table = explicit_src
            matched_s = next(
                (
                    s
                    for s in self.sources
                    if s.source_schema.lower() == s_schema.lower()
                    and s.table_name.lower() == s_table.lower()
                ),
                None,
            )
            if matched_s is not None:
                cols = self._match_columns(ref_cols, matched_s.columns)
                if cols is None:
                    return None
                s_schema, s_table = matched_s.source_schema, matched_s.table_name
            else:
                cols = tuple(ref_cols)
            return _fk_target(source_call(s_schema, s_table), cols)

        ref_table = str(
            fk.get("ref_table") or fk.get("parent_table") or fk.get("to_table") or ""
        ).strip()
        if not ref_table:
            return None
        ref_model = (
            str(
                fk.get("ref_model")
                or fk.get("ref_schema")
                or fk.get("parent_model")
                or fk.get("parent_schema")
                or ""
            ).strip()
            or None
        )

        if is_target:
            matched_m = self._find_model(ref_table, ref_model)
            if matched_m is not None:
                cols = self._match_columns(ref_cols, matched_m.columns)
                if cols is not None:
                    return _fk_target(ref_call(matched_m.model_name), cols)

        matched_s = self._find_source(
            ref_table, ref_model, preferred_schema=preferred_source_schema
        )
        if matched_s is not None:
            cols = self._match_columns(ref_cols, matched_s.columns)
            if cols is not None:
                return _fk_target(source_call(matched_s.source_schema, matched_s.table_name), cols)
        return None


def extract_fk_specs(comp: ComponentIR) -> list[dict[str, Any]]:
    """Extract normalized FK constraint dictionaries whose child columns exist on `comp`."""
    attr_by_lower = {a.name.lower(): a.name for a in comp.attributes}
    specs: list[dict[str, Any]] = []
    for idx, con in enumerate(comp.constraints):
        if str(con.get("type") or "").strip().upper() != "FK":
            continue
        raw_cols = _as_str_list(con.get("columns") or con.get("column"))
        if not raw_cols:
            continue
        resolved_cols: list[str] = []
        missing = False
        for c in raw_cols:
            hit = attr_by_lower.get(c.lower())
            if hit is None:
                missing = True
                break
            resolved_cols.append(hit)
        if missing:
            continue
        raw_ref_cols = _as_str_list(
            con.get("ref_columns")
            or con.get("ref_column")
            or con.get("parent_columns")
            or con.get("parent_column")
            or con.get("field")
        )
        if len(raw_ref_cols) != len(resolved_cols):
            continue
        spec: dict[str, Any] = {
            "name": str(con.get("name") or f"fk_{idx + 1}"),
            "columns": resolved_cols,
            "ref_columns": raw_ref_cols,
        }
        for key in (
            "ref_table",
            "parent_table",
            "to_table",
            "ref_model",
            "ref_schema",
            "parent_model",
            "parent_schema",
            "to_model",
            "to_source",
        ):
            if con.get(key) is not None:
                spec[key] = con[key]
        specs.append(spec)
    return specs


def _extract_raw_check_conditions(comp: ComponentIR) -> list[tuple[str, str]]:
    """Collect (constraint_name, raw_sql_expression) pairs from constraints and CKM options."""
    found: list[tuple[str, str]] = []
    seen_expr: set[str] = set()

    def _add(name: str, expr_text: str) -> None:
        cleaned = expr_text.strip()
        if not cleaned or cleaned.lower() in _BOOL_LITERAL_VALUES:
            return
        if cleaned in seen_expr:
            return
        seen_expr.add(cleaned)
        found.append((name, cleaned))

    for idx, con in enumerate(comp.constraints):
        ctype = str(con.get("type") or "").strip().upper()
        if ctype not in _CHECK_TYPES:
            continue
        raw_expr = (
            con.get("expression")
            or con.get("condition")
            or con.get("sql")
            or con.get("expr")
            or ""
        )
        if isinstance(raw_expr, str):
            _add(str(con.get("name") or f"ck_{idx + 1}"), raw_expr)

    for km in comp.knowledge_modules:
        if km.km_type != "CKM":
            continue
        for k, v in sorted(km.options.items()):
            if _norm_key(k) in _CKM_EXPR_OPTION_KEYS and isinstance(v, str):
                _add(f"{km.name}.{k}", v)

    for k, v in sorted(comp.properties.items()):
        if _norm_key(k) in _CKM_EXPR_OPTION_KEYS and isinstance(v, str):
            _add(f"{comp.name}.{k}", v)

    return found


def translate_check_expression(
    raw_expr: str,
    comp: ComponentIR,
    *,
    constraint_name: str,
    source_dialect: str,
    target_dialect: str,
    source_artifact: str,
) -> tuple[str | None, list[ConversionDiagnostic]]:
    """Translate an ODI datastore / CKM check expression to target-dialect dbt SQL.

    Strips self-table qualifiers (e.g. ``ORDERS.AMOUNT > 0`` -> ``AMOUNT > 0``), preserves
    quoting on reserved/special column identifiers across dialects, and fails closed with
    ERROR diagnostics when translation is blocked.
    """
    valid_qualifiers = {comp.name.upper()}
    if comp.table_name:
        valid_qualifiers.add(comp.table_name.upper())
    attr_by_upper = {a.name.upper(): a.name for a in comp.attributes}

    quoted_placeholders: dict[str, str] = {}
    placeholder_by_upper: dict[str, str] = {}
    for idx, attr in enumerate(comp.attributes):
        if needs_quoting(attr.name):
            ph = f"qident_{idx}_col"
            while ph.lower() in raw_expr.lower():
                ph += "_x"
            placeholder_by_upper[attr.name.upper()] = ph
            quoted_placeholders[ph] = _sql_ident(attr.name, target_dialect)

    def _resolver(qualifier: str | None, name: str) -> tuple[str | None, str] | None:
        if qualifier is not None and qualifier.upper() not in valid_qualifiers:
            return None
        key = name.upper()
        if key not in attr_by_upper:
            return None
        if key in placeholder_by_upper:
            return (None, placeholder_by_upper[key])
        return (None, attr_by_upper[key])

    tr = translate_odi_expression(
        raw_expr,
        source_dialect=source_dialect,
        target_dialect=target_dialect,
        source_artifact=source_artifact,
        component_name=f"{comp.name}.{constraint_name}",
        resolver=_resolver,
    )
    if tr.blocked:
        diags = list(tr.diagnostics)
        if not any(d.severity.value == "ERROR" for d in diags):
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-GEN-007",
                    source_artifact=source_artifact,
                    component_name=f"{comp.name}.{constraint_name}",
                    message=(
                        f"Check constraint '{constraint_name}' on '{comp.name}' could not be "
                        f"translated to {target_dialect}: {raw_expr}"
                    ),
                )
            )
        return None, diags

    sql = tr.sql
    if quoted_placeholders:
        def _restore(seg: str) -> str:
            for ph, rendered in quoted_placeholders.items():
                seg = re.sub(rf"\b{re.escape(ph)}\b", lambda _, r=rendered: r, seg, flags=re.IGNORECASE)
            return seg

        sql = outside_literals(sql, _restore)
    return sql, list(tr.diagnostics)


def build_composite_fk_test_file(
    *,
    owner_label: str,
    owner_jinja: str,
    fk_name: str,
    child_cols: list[str],
    parent: ResolvedFkTarget,
    target_dialect: str,
    provenance_header: str,
) -> GeneratedFile:
    """Build a singular dbt SQL test under tests/ enforcing MATCH SIMPLE tuple FK integrity."""
    fk_slug = slugify(fk_name)
    rel_path = Path(f"tests/fk_{slugify(owner_label)}_{fk_slug}.sql")
    select_cols = ",\n    ".join(
        f"child.{_sql_ident(c, target_dialect)}" for c in child_cols
    )
    join_preds = "\n    and ".join(
        f"child.{_sql_ident(c, target_dialect)} = parent.{_sql_ident(p, target_dialect)}"
        for c, p in zip(child_cols, parent.ref_columns, strict=True)
    )
    not_null_preds = "\n    and ".join(
        f"child.{_sql_ident(c, target_dialect)} is not null" for c in child_cols
    )
    first_parent_col = _sql_ident(parent.ref_columns[0], target_dialect)
    comment = escaping.sql_comment(
        f"Legacy composite foreign key: {fk_name} ({', '.join(child_cols)}) -> "
        f"{parent.to_yaml} ({', '.join(parent.ref_columns)})"
    )
    sql = (
        f"{provenance_header}\n"
        f"-- {comment}\n"
        f"select\n    {select_cols}\n"
        f"from {owner_jinja} child\n"
        f"left join {parent.to_jinja} parent\n"
        f"    on {join_preds}\n"
        f"where {not_null_preds}\n"
        f"    and parent.{first_parent_col} is null\n"
    )
    return GeneratedFile(relative_path=rel_path, content=sql, file_kind="data_test")


@dataclass
class ComponentTestsResult:
    column_tests: dict[str, list[str | dict[str, Any]]] = field(default_factory=dict)
    table_tests: list[dict[str, Any]] = field(default_factory=list)
    unique_combination: list[str] = field(default_factory=list)
    singular_tests: list[GeneratedFile] = field(default_factory=list)
    fk_specs: list[dict[str, Any]] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)


def build_component_tests(
    comp: ComponentIR,
    *,
    is_target: bool,
    owner_label: str,
    owner_jinja: str,
    catalog: RelationCatalog,
    source_dialect: str,
    target_dialect: str,
    source_artifact: str,
    provenance_header: str,
    preferred_source_schema: str | None = None,
    mapping: MappingIR | None = None,
    is_incremental: bool = False,
    overrides: OverridesConfig | None = None,
) -> ComponentTestsResult:
    """Build all column-level, table-level, and singular dbt tests for one ODI datastore."""
    res = ComponentTestsResult()
    attr_by_lower = {a.name.lower(): a.name for a in comp.attributes}
    col_tests: dict[str, list[str | dict[str, Any]]] = {a.name: [] for a in comp.attributes}

    pks = [a.name for a in comp.attributes if a.is_pk]
    if not pks:
        for con in comp.constraints:
            if str(con.get("type") or "").strip().upper() == "PK":
                raw = _as_str_list(con.get("columns"))
                if raw and all(c.lower() in attr_by_lower for c in raw):
                    pks = [attr_by_lower[c.lower()] for c in raw]
                    break
    pk_lower_set = {c.lower() for c in pks}
    if len(pks) == 1:
        col_tests[pks[0]].append("unique")
    for a in comp.attributes:
        if a.is_pk or a.name.lower() in pk_lower_set or not a.nullable:
            col_tests[a.name].append("not_null")

    seen_unique_combos: set[tuple[str, ...]] = set()
    if len(pks) > 1:
        res.unique_combination = list(pks)
        combo_spec: dict[str, Any] = {"combination_of_columns": list(pks)}
        if any(needs_quoting(c) for c in pks):
            combo_spec["quote_columns"] = True
        res.table_tests.append({"dbt_utils.unique_combination_of_columns": combo_spec})
        seen_unique_combos.add(tuple(c.lower() for c in pks))

    covered_uk_lower: set[str] = set()
    composite_uks: list[list[str]] = []
    for con in comp.constraints:
        if str(con.get("type") or "").strip().upper() not in _UK_TYPES:
            continue
        raw = _as_str_list(con.get("columns"))
        if not raw or not all(c.lower() in attr_by_lower for c in raw):
            continue
        cols = [attr_by_lower[c.lower()] for c in raw]
        covered_uk_lower.update(c.lower() for c in cols)
        if len(cols) == 1:
            col_tests[cols[0]].append("unique")
        else:
            key_tuple = tuple(c.lower() for c in cols)
            if key_tuple not in seen_unique_combos:
                seen_unique_combos.add(key_tuple)
                composite_uks.append(cols)

    for cols in sorted(composite_uks, key=lambda cs: tuple(c.lower() for c in cs)):
        combo_spec = {"combination_of_columns": cols}
        if any(needs_quoting(c) for c in cols):
            combo_spec["quote_columns"] = True
        res.table_tests.append({"dbt_utils.unique_combination_of_columns": combo_spec})

    for a in comp.attributes:
        if a.is_uk and a.name.lower() not in covered_uk_lower:
            col_tests[a.name].append("unique")

    fk_specs = extract_fk_specs(comp)
    res.fk_specs = fk_specs
    for fk in fk_specs:
        target = catalog.resolve_fk(
            fk,
            is_target=is_target,
            preferred_source_schema=preferred_source_schema,
        )
        if target is None:
            continue
        child_cols = fk["columns"]
        if len(child_cols) == 1:
            col_tests[child_cols[0]].append(
                {
                    "relationships": {
                        "to": target.to_yaml,
                        "field": quote_ident(target.ref_columns[0], target_dialect),
                    }
                }
            )
        else:
            res.singular_tests.append(
                build_composite_fk_test_file(
                    owner_label=owner_label,
                    owner_jinja=owner_jinja,
                    fk_name=str(fk["name"]),
                    child_cols=child_cols,
                    parent=target,
                    target_dialect=target_dialect,
                    provenance_header=provenance_header,
                )
            )

    check_entries: list[tuple[str, str]] = []
    explicit_av_sigs: set[tuple[str, str]] = set()
    for cname, raw_expr in _extract_raw_check_conditions(comp):
        sql, diags = translate_check_expression(
            raw_expr,
            comp,
            constraint_name=cname,
            source_dialect=source_dialect,
            target_dialect=target_dialect,
            source_artifact=source_artifact,
        )
        res.diagnostics.extend(diags)
        if sql is not None:
            simple_in = _extract_simple_check_in_constraint(
                sql,
                comp,
                source_dialect=source_dialect,
                target_dialect=target_dialect,
            )
            if simple_in is not None:
                col_name, constraint = simple_in
                av_spec = _build_accepted_values_test(constraint, severity_warn=False)
                sig = _accepted_values_args_sig(av_spec)
                if sig is not None:
                    explicit_av_sigs.add((col_name.lower(), sig))
                col_tests[col_name].append(av_spec)
            else:
                check_entries.append((cname.lower(), sql))

    seen_expr_sql: set[str] = set()
    for _cname, expr_sql in sorted(check_entries, key=lambda item: (item[0], item[1])):
        if expr_sql in seen_expr_sql:
            continue
        seen_expr_sql.add(expr_sql)
        res.table_tests.append({"dbt_utils.expression_is_true": {"expression": expr_sql}})

    if is_target and mapping is not None:
        inferred_av = extract_target_accepted_values(
            mapping,
            comp,
            source_dialect=source_dialect,
            target_dialect=target_dialect,
            is_incremental=is_incremental,
            overrides=overrides,
        )
        for col_name, av_spec in inferred_av.items():
            if col_name not in col_tests:
                continue
            sig = _accepted_values_args_sig(av_spec)
            if sig is not None and (col_name.lower(), sig) in explicit_av_sigs:
                continue
            col_tests[col_name].append(av_spec)

    res.column_tests = {name: sort_column_tests(tests) for name, tests in col_tests.items()}
    return res


def strip_relationships_tests(
    columns: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Return a copy of column dicts without `relationships` entries for canonical comparison."""
    out: list[dict[str, Any]] = []
    for col in columns:
        tests = [
            t
            for t in (col.get("tests") or [])
            if not (isinstance(t, dict) and "relationships" in t)
        ]
        out.append({**col, "tests": sort_column_tests(tests)})
    return out


def apply_fk_specs_to_columns(
    columns: list[dict[str, Any]],
    fk_specs: list[dict[str, Any]],
    *,
    catalog: RelationCatalog,
    is_target: bool,
    owner_label: str,
    owner_jinja: str,
    target_dialect: str,
    provenance_header: str,
    preferred_source_schema: str | None = None,
) -> tuple[list[dict[str, Any]], list[GeneratedFile]]:
    """Re-apply FK tests against a full merged RelationCatalog (batch / incremental convert)."""
    base_cols = strip_relationships_tests(columns)
    col_by_lower = {str(c["name"]).lower(): c for c in base_cols}
    singular_tests: list[GeneratedFile] = []
    for fk in fk_specs:
        target = catalog.resolve_fk(
            fk,
            is_target=is_target,
            preferred_source_schema=preferred_source_schema,
        )
        if target is None:
            continue
        child_cols = list(fk.get("columns") or [])
        if len(child_cols) == 1:
            col_entry = col_by_lower.get(child_cols[0].lower())
            if col_entry is not None:
                col_entry["tests"] = sort_column_tests(
                    [
                        *(col_entry.get("tests") or []),
                        {
                            "relationships": {
                                "to": target.to_yaml,
                                "field": quote_ident(target.ref_columns[0], target_dialect),
                            }
                        },
                    ]
                )
        elif len(child_cols) > 1:
            singular_tests.append(
                build_composite_fk_test_file(
                    owner_label=owner_label,
                    owner_jinja=owner_jinja,
                    fk_name=str(fk.get("name") or "fk"),
                    child_cols=child_cols,
                    parent=target,
                    target_dialect=target_dialect,
                    provenance_header=provenance_header,
                )
            )
    return base_cols, singular_tests
