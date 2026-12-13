"""Oracle (+) outer-join analysis and ANSI lowering for ODI 12c JOIN, LOOKUP, and FILTER conditions.

Fail-closed policy:
- Unambiguous 2-input Oracle (+) join conditions lower to ANSI ``left join`` or ``right join``
  with ``(+)`` stripped from the emitted ``ON`` clause (valid on both DuckDB and Oracle 19c).
- Any ambiguous, conflicting, or semantically hazardous ``(+)`` form (both inputs marked, OR/NOT/
  subquery/IS NULL/column-IN, >2 inputs, conflicting explicit JOIN_TYPE or lookup NO_MATCH_ROWS,
  unresolved/ambiguous column, non-column ``(+)``, unmarked reference to the outer-joined input,
  or unmarked post-join predicate without ``(+)``) fails closed with an ERROR diagnostic.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError
from sqlglot.tokens import Token, TokenType

from odi2dbt.convert.dialects import OdiOracleDialect
from odi2dbt.convert.expr_translator import (
    _DATASET_PREFIX_RE,
    _NEXTVAL_RE,
    _ODI_BIND_RE,
    _ODI_REF_ANY_RE,
    _ODI_REF_SESS_RE,
    _ODI_VAR_RE,
    _REF_TOKEN_RE,
    _code_only,
    _normalize_dialect,
    outside_literals,
)
from odi2dbt.models.ir import ComponentIR

_FORBIDDEN_SUBQUERY_NODES = (exp.Subquery, exp.Select, exp.Union, exp.Exists)


@dataclass(frozen=True)
class OuterJoinLowering:
    """Result of analyzing an ODI join or lookup condition for Oracle (+) outer-join syntax."""

    has_join_mark: bool = False
    join_keyword: str | None = None
    stripped_text: str | None = None
    error: str | None = None


def property_expression_parts(
    comp: ComponentIR, prop: str
) -> tuple[str | None, str | None, dict[str, str] | None]:
    """Return ``(raw_text, parsed_expr, expr_refs)`` for an expression-valued component property."""
    pexpr: dict[str, Any] = (getattr(comp, "property_expressions", None) or {}).get(prop) or {}
    text = pexpr.get("text") or comp.properties.get(prop)
    parsed = pexpr.get("parsed")
    refs = pexpr.get("refs") or None
    return text, parsed, refs


def has_join_mark_node(tree: exp.Expression) -> bool:
    """Return True if any AST node carries an Oracle (+) join_mark."""
    return any(node.args.get("join_mark") for node in tree.walk())


def _prepare_oracle_text(
    raw_expr: str | None,
    parsed_expr: str | None,
    expr_refs: dict[str, str] | None,
) -> tuple[str, dict[str, str]] | None:
    """Apply the same ODI preprocessing as expr_translator before parsing with OdiOracleDialect.

    Returns ``(masked_sql, restore_map)`` where ``restore_map`` maps temporary ``__odi_*``
    placeholders back to the original ODI variable / odiRef text so ``_translate`` can still
    run its full translation, Jinja emission, and type/session checks afterward.
    Returns ``None`` when the expression is empty or carries an unresolved ref, sequence,
    bind variable, or unsupported odiRef call that ``_translate_prop`` should block directly.
    """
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
        text = outside_literals(
            text,
            lambda seg: _DATASET_PREFIX_RE.sub(r"\1.\2", seg),
        )

    code = _code_only(text)
    if "@{" in code or _NEXTVAL_RE.search(code):
        return None

    restore_map: dict[str, str] = {}
    sess_idx = 0

    def _mask_sess(match: re.Match[str]) -> str:
        nonlocal sess_idx
        sess_idx += 1
        ph = f"__odi_oj_sess_{sess_idx}__"
        restore_map[ph] = match.group(0)
        return ph

    text = _ODI_REF_SESS_RE.sub(_mask_sess, text)
    if _ODI_REF_ANY_RE.search(text):
        return None
    if _ODI_BIND_RE.search(_code_only(text)):
        return None

    var_idx = 0

    def _mask_var(match: re.Match[str]) -> str:
        nonlocal var_idx
        var_idx += 1
        ph = f"__odi_oj_var_{var_idx}__"
        restore_map[ph] = match.group(0)
        return ph

    text = outside_literals(text, lambda seg: _ODI_VAR_RE.sub(_mask_var, seg))
    return text, restore_map


def _parse_oracle(masked: str) -> tuple[list[Token], exp.Expression] | None:
    try:
        tokens = OdiOracleDialect().tokenize(masked)
        jm_tokens = [tok for tok in tokens if tok.token_type == TokenType.JOIN_MARKER]
        tree = sqlglot.parse_one(masked, read=OdiOracleDialect)
    except (ParseError, TokenError, ValueError):
        return None
    if tree is None:
        return None
    return jm_tokens, tree


def _split_conjuncts(node: exp.Expression) -> list[exp.Expression]:
    """Flatten top-level AND conjunctions, unwrapping redundant parentheses."""
    while isinstance(node, exp.Paren):
        node = node.this
    if isinstance(node, exp.And):
        return _split_conjuncts(node.this) + _split_conjuncts(node.expression)
    return [node]


def _strip_join_marker_tokens(masked: str, jm_tokens: list[Token]) -> str:
    """Remove verified ``(+)`` tokens by exact character span, keeping all other SQL verbatim."""
    pieces: list[str] = []
    pos = 0
    for tok in sorted(jm_tokens, key=lambda t: t.start):
        pieces.append(masked[pos : tok.start])
        pieces.append(" ")
        pos = tok.end + 1
    pieces.append(masked[pos:])
    return "".join(pieces)


def _restore_tokens(text: str, restore_map: dict[str, str]) -> str:
    out = text
    for ph, original in restore_map.items():
        out = out.replace(ph, original)
    return out


def condition_has_oracle_join_mark(
    raw_expr: str | None,
    *,
    parsed_expr: str | None = None,
    expr_refs: dict[str, str] | None = None,
    source_dialect: str = "oracle",
) -> bool:
    """Return True if an ODI Oracle condition uses the ``(+)`` outer-join operator."""
    if _normalize_dialect(source_dialect) != "oracle":
        return False
    prepared = _prepare_oracle_text(raw_expr, parsed_expr, expr_refs)
    if prepared is None:
        return False
    masked, _ = prepared
    parsed = _parse_oracle(masked)
    if parsed is None:
        return False
    jm_tokens, tree = parsed
    return bool(jm_tokens) or has_join_mark_node(tree)


def analyze_outer_join_condition(
    raw_expr: str | None,
    *,
    parsed_expr: str | None = None,
    expr_refs: dict[str, str] | None = None,
    source_dialect: str = "oracle",
    rels: list[str],
    resolver: Callable[[str | None, str], tuple[str | None, str] | None],
    explicit_join_kw: str,
    allow_left: bool = True,
    allow_right: bool = True,
    context_label: str = "join",
) -> OuterJoinLowering:
    """Analyze an ODI JOIN or LOOKUP condition for Oracle ``(+)`` and lower it to ANSI SQL.

    When no ``(+)`` operator is present (including when ``'(+)'`` appears only in a string literal
    or SQL comment), returns ``OuterJoinLowering(has_join_mark=False)`` so the caller keeps its
    standard translation path untouched.
    """
    if _normalize_dialect(source_dialect) != "oracle":
        return OuterJoinLowering(has_join_mark=False)

    prepared = _prepare_oracle_text(raw_expr, parsed_expr, expr_refs)
    if prepared is None:
        return OuterJoinLowering(has_join_mark=False)
    masked, restore_map = prepared

    parsed = _parse_oracle(masked)
    if parsed is None:
        return OuterJoinLowering(has_join_mark=False)
    jm_tokens, tree = parsed

    marked_nodes = [node for node in tree.walk() if node.args.get("join_mark")]
    if not jm_tokens and not marked_nodes:
        return OuterJoinLowering(has_join_mark=False)

    def _err(reason: str) -> OuterJoinLowering:
        return OuterJoinLowering(has_join_mark=True, error=reason)

    for node in marked_nodes:
        if not isinstance(node, exp.Column) or isinstance(node.this, exp.Star):
            return _err(
                f"Oracle outer-join operator (+) in {context_label} condition is only valid "
                "directly on a column reference"
            )
    if len(jm_tokens) != len(marked_nodes):
        return _err(
            f"Oracle outer-join operator (+) in {context_label} condition could not be mapped "
            "unambiguously to column references"
        )

    if len(rels) != 2:
        return _err(
            f"Oracle outer-join operator (+) is not supported on a {context_label} with "
            f"{len(rels)} inputs"
        )

    for node in tree.walk():
        if isinstance(node, (exp.Or, exp.Xor)):
            return _err(
                f"Oracle outer-join operator (+) cannot be combined with OR in {context_label} "
                "condition (ORA-01719)"
            )
        if isinstance(node, _FORBIDDEN_SUBQUERY_NODES):
            return _err(
                f"Oracle outer-join operator (+) cannot be combined with a subquery in "
                f"{context_label} condition (ORA-01799)"
            )
        if isinstance(node, exp.Not) or (
            isinstance(node, (exp.Like, exp.ILike)) and node.args.get("negate")
        ):
            return _err(
                f"Oracle outer-join operator (+) cannot be combined with NOT in {context_label} "
                "condition"
            )
        if isinstance(node, exp.Is) and has_join_mark_node(node):
            return _err(
                f"Oracle outer-join operator (+) cannot be combined with IS NULL in "
                f"{context_label} condition"
            )

    left_rel, right_rel = rels[0], rels[1]
    marked_rels: set[str] = set()
    for col in marked_nodes:
        assert isinstance(col, exp.Column)
        if col.name.lower().startswith("__odi_"):
            return _err(
                f"Oracle outer-join operator (+) cannot be applied to ODI variable/macro "
                f"'{col.name}'"
            )
        qual = col.table or None
        hit = resolver(qual, col.name)
        if hit is None or hit[0] not in (left_rel, right_rel):
            ref_str = f"{qual}.{col.name}" if qual else col.name
            return _err(
                f"Oracle outer-join operator (+) references unresolved or ambiguous column "
                f"'{ref_str}'"
            )
        marked_rels.add(hit[0])

    if len(marked_rels) > 1:
        return _err(
            f"Oracle outer-join operator (+) appears on both {context_label} inputs (ORA-01468)"
        )

    outer_rel = next(iter(marked_rels))
    if outer_rel == right_rel:
        inferred_kw = "left join"
        preserved_rel = left_rel
    else:
        inferred_kw = "right join"
        preserved_rel = right_rel

    if inferred_kw == "left join" and not allow_left:
        return _err(
            f"Oracle outer-join operator (+) on right input implies left join, which conflicts "
            f"with {context_label} type '{explicit_join_kw}'"
        )
    if inferred_kw == "right join" and not allow_right:
        return _err(
            f"Oracle outer-join operator (+) on left input implies right join, which conflicts "
            f"with {context_label} type '{explicit_join_kw}'"
        )

    for in_node in tree.find_all(exp.In):
        if in_node.args.get("query") is not None or in_node.args.get("unnest") is not None:
            return _err(
                f"Oracle outer-join operator (+) cannot be combined with IN (subquery) in "
                f"{context_label} condition (ORA-01799)"
            )
        rhs_cols = [
            c
            for item in in_node.expressions
            for c in item.find_all(exp.Column)
            if not c.name.lower().startswith("__odi_")
        ]
        if rhs_cols:
            return _err(
                f"Oracle outer-join operator (+) cannot be used in an IN list referencing columns "
                f"in {context_label} condition (ORA-01719)"
            )
        lhs_cols = [
            c
            for c in in_node.this.find_all(exp.Column)
            if not c.name.lower().startswith("__odi_")
        ]
        for col in lhs_cols:
            hit = resolver(col.table or None, col.name)
            if hit is not None and hit[0] == preserved_rel:
                return _err(
                    f"Oracle outer-join operator (+) cannot be used with IN on preserved input "
                    f"in {context_label} condition (ORA-01719)"
                )

    for conj in _split_conjuncts(tree):
        has_marked_outer = False
        unmarked_outer_cols: list[str] = []
        for col in conj.find_all(exp.Column):
            if isinstance(col.this, exp.Star) or col.name.lower().startswith("__odi_"):
                continue
            qual = col.table or None
            hit = resolver(qual, col.name)
            if hit is None or hit[0] not in (left_rel, right_rel):
                ref_str = f"{qual}.{col.name}" if qual else col.name
                return _err(
                    f"Unresolved or ambiguous column '{ref_str}' in (+) {context_label} condition"
                )
            if hit[0] == outer_rel:
                if col.args.get("join_mark"):
                    has_marked_outer = True
                else:
                    unmarked_outer_cols.append(f"{qual}.{col.name}" if qual else col.name)
        if unmarked_outer_cols:
            return _err(
                f"Unmarked reference(s) {sorted(set(unmarked_outer_cols))} to outer-joined input "
                f"in (+) {context_label} condition alter outer-join semantics in Oracle WHERE vs "
                "ANSI ON"
            )
        if not has_marked_outer:
            return _err(
                f"Unmarked predicate without (+) in (+) {context_label} condition filters rows "
                "after the outer join in Oracle WHERE rather than in ANSI ON"
            )

    stripped_masked = _strip_join_marker_tokens(masked, jm_tokens)
    recheck = _parse_oracle(stripped_masked)
    if recheck is None or recheck[0] or has_join_mark_node(recheck[1]):
        return _err(
            f"Failed to strip Oracle outer-join operator (+) cleanly from {context_label} "
            "condition"
        )

    stripped_text = _restore_tokens(stripped_masked, restore_map)
    return OuterJoinLowering(
        has_join_mark=True,
        join_keyword=inferred_kw,
        stripped_text=stripped_text,
    )
