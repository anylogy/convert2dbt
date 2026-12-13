"""Generate dbt schema and singular tests from Informatica legacy constraints (Issue #24).

Covers:
1. `accepted_values` column data_tests derived from Filter and Router literal equality /
   IN predicates along verified pass-through port lineage to each mart target column.
2. Router `DEFAULT1` reject-branch discovery (both routed quarantine/reject mart models
   and unrouted `DEFAULT1` branches) for singular dbt test emission (`tests/.../*.sql`).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Literal

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError

from inf2dbt.analyze.graph import MappingGraph
from inf2dbt.convert.expr_translator import (
    has_todo_marker,
    normalize_dialect,
    translate_expression,
)
from inf2dbt.models.diagnostics import ErrorSeverity
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR, is_joiner_master_port
from inf2dbt.models.proposal import ProposedModel

_PARAM_SENTINEL = "__infa_param_placeholder__"
_JINJA_EXPR_RE = re.compile(
    r"'\{\{(?:(?!\}\}).)*\}\}'|\{\{(?:(?!\}\}).)*\}\}|\{%(?:(?!%\}).)*%\}",
    re.DOTALL,
)
_INT_LITERAL_RE = re.compile(r"^[+-]?\d+$")
_SIMPLE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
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
    _PARAM_SENTINEL,
)

_STRING_TARGET_TYPES = frozenset(
    {
        "string",
        "nstring",
        "varchar",
        "varchar2",
        "nvarchar",
        "nvarchar2",
        "char",
        "nchar",
        "text",
        "clob",
        "nclob",
    }
)
_NUMERIC_TARGET_TYPES = frozenset(
    {
        "integer",
        "int",
        "small integer",
        "smallint",
        "bigint",
        "decimal",
        "number",
        "numeric",
        "number(p,s)",
    }
)
_UNION_NODE_TYPES = frozenset({"Union", "Union Transformation"})


@dataclass(frozen=True)
class LiteralConstraint:
    """Finite set of statically proven literal values for one port."""

    kind: Literal["string", "numeric"]
    values: tuple[str, ...] | tuple[int, ...]


@dataclass(frozen=True)
class RouterDefaultPlan:
    """Router DEFAULT1 singular-test plan for one mapping's converted mart models."""

    routed_marts: list[tuple[ProposedModel, list[str]]]
    unrouted_routers: list[NodeIR]


def _unwrap_paren(node: exp.Expression) -> exp.Expression:
    cur = node
    while isinstance(cur, exp.Paren):
        cur = cur.this
    return cur


def _bare_column_name(node: exp.Expression) -> str | None:
    cur = _unwrap_paren(node)
    if isinstance(cur, exp.Column) and not cur.table:
        name = cur.name.strip().lower()
        if name and name != _PARAM_SENTINEL:
            return name
    return None


def _extract_literal(
    node: exp.Expression,
    *,
    target_dialect: str,
) -> tuple[Literal["string", "numeric"], str | int] | None:
    cur = _unwrap_paren(node)
    if isinstance(cur, exp.Boolean):
        return None
    if isinstance(cur, exp.Literal):
        if cur.is_string:
            val = cur.this
            if any(tok in val for tok in _UNSAFE_ACCEPTED_VALUE_SUBSTRINGS):
                return None
            if val == "" and normalize_dialect(target_dialect) == "oracle":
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


def _extract_from_ast(
    node: exp.Expression,
    *,
    target_dialect: str,
) -> dict[str, LiteralConstraint]:
    cur = _unwrap_paren(node)

    if isinstance(cur, exp.And):
        left = _extract_from_ast(cur.this, target_dialect=target_dialect)
        right = _extract_from_ast(cur.expression, target_dialect=target_dialect)
        merged: dict[str, LiteralConstraint] = {}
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
        left = _extract_from_ast(cur.this, target_dialect=target_dialect)
        right = _extract_from_ast(cur.expression, target_dialect=target_dialect)
        merged = {}
        for col in set(left) & set(right):
            unioned = _union_constraints(left[col], right[col])
            if unioned is not None:
                merged[col] = unioned
        return merged

    if isinstance(cur, exp.EQ):
        col = _bare_column_name(cur.this)
        lit = _extract_literal(cur.expression, target_dialect=target_dialect)
        if col is None or lit is None:
            col = _bare_column_name(cur.expression)
            lit = _extract_literal(cur.this, target_dialect=target_dialect)
        if col is not None and lit is not None:
            kind, val = lit
            return {col: LiteralConstraint(kind=kind, values=(val,))}
        return {}

    if isinstance(cur, exp.In):
        if cur.args.get("query") or cur.args.get("field"):
            return {}
        col = _bare_column_name(cur.this)
        if col is None or not cur.expressions:
            return {}
        kinds: set[Literal["string", "numeric"]] = set()
        vals: list[str | int] = []
        for item in cur.expressions:
            lit = _extract_literal(item, target_dialect=target_dialect)
            if lit is None:
                return {}
            kinds.add(lit[0])
            vals.append(lit[1])
        if len(kinds) != 1:
            return {}
        kind = next(iter(kinds))
        deduped = tuple(sorted(set(vals)))
        return {col: LiteralConstraint(kind=kind, values=deduped)}

    return {}


def extract_literal_constraints(
    raw_expr: str,
    *,
    target_dialect: str = "postgres",
) -> dict[str, LiteralConstraint]:
    """Extract proven literal equality/IN constraints from an Informatica condition.

    Uses neutral Postgres translation so PowerCenter `IN(col, ...)` lowers to SQL `IN`,
    case-insensitive `IN(col, ..., 0)` lowers to `LOWER(col) IN (...)` (skipped), comments
    are stripped, and boolean literals (`TRUE`/`FALSE`) remain `exp.Boolean` (skipped).
    Dynamic parameters (`$$Var`, `$Param`, `$PM*`) are masked to a non-literal sentinel.
    """
    if not raw_expr or not raw_expr.strip():
        return {}
    res = translate_expression(raw_expr, target_dialect="postgres")
    if has_todo_marker(res.sql) or any(
        d.severity == ErrorSeverity.ERROR for d in res.diagnostics
    ):
        return {}
    masked = _JINJA_EXPR_RE.sub(_PARAM_SENTINEL, res.sql).strip()
    if not masked:
        return {}
    try:
        parsed = sqlglot.parse_one(masked, read="postgres")
    except (ParseError, TokenError):
        return {}
    return _extract_from_ast(parsed, target_dialect=target_dialect)


def _is_compatible_target_type(
    datatype: str | None,
    kind: Literal["string", "numeric"],
) -> bool:
    dt = (datatype or "").strip().lower()
    if kind == "string":
        return dt in _STRING_TARGET_TYPES
    return dt in _NUMERIC_TARGET_TYPES


def _has_active_default(port: PortIR) -> bool:
    raw = (port.default_value or "").strip()
    if not raw:
        return False
    return not raw.upper().startswith("ERROR(")


def _resolve_router_input_port(router_node: NodeIR, out_port: PortIR) -> str | None:
    """Resolve a Router output port back to its INPUT port name (mirrors _lower_router_node)."""
    input_ports = {p.name.lower(): p.name for p in router_node.ports if p.port_type == "INPUT"}
    if out_port.name.lower() in input_ports:
        return input_ports[out_port.name.lower()]
    if out_port.ref_field:
        return input_ports.get(out_port.ref_field.lower())
    return input_ports.get(out_port.name.rstrip("0123456789").lower())


def _resolve_expression_identity_input(expr_node: NodeIR, port: PortIR) -> str | None:
    """If an Expression port is an exact pass-through of one input port, return that input name."""
    ports_by_lower = {p.name.lower(): p for p in expr_node.ports}
    cur = port
    visited: set[str] = set()
    while True:
        key = cur.name.lower()
        if key in visited:
            return None
        visited.add(key)

        raw_expr = (cur.expression or "").strip()
        if cur.port_type in ("INPUT", "INPUT/OUTPUT") and not raw_expr:
            return cur.name
        if cur.port_type not in ("OUTPUT", "LOCAL VARIABLE") or not raw_expr:
            return None

        cleaned = re.sub(r"--[^\n]*", "", raw_expr)
        cleaned = re.sub(r"/\*.*?\*/", "", cleaned, flags=re.DOTALL).strip()
        while cleaned.startswith("(") and cleaned.endswith(")"):
            inner = cleaned[1:-1].strip()
            if inner.count("(") == inner.count(")"):
                cleaned = inner
            else:
                break
        if not _SIMPLE_IDENT_RE.fullmatch(cleaned):
            return None
        ref_port = ports_by_lower.get(cleaned.lower())
        if ref_port is None:
            return None
        cur = ref_port


def _is_nullable_joiner_port(joiner_node: NodeIR, port: PortIR) -> bool:
    join_type = joiner_node.attributes.get("Join Type", "Normal Join").strip().lower()
    if join_type == "normal join":
        return False
    if join_type == "full outer join":
        return True
    is_master = is_joiner_master_port(port)
    if join_type == "master outer join":
        # Master Outer Join keeps all Detail rows -> Master side is nullable.
        return is_master
    if join_type == "detail outer join":
        # Detail Outer Join keeps all Master rows -> Detail side is nullable.
        return not is_master
    return True


def _collect_router_group_exprs(node: NodeIR) -> dict[str, str]:
    return {
        k.split(":", 1)[1]: v
        for k, v in node.attributes.items()
        if k.startswith("group_expression:")
    }


def extract_target_accepted_values(
    mapping: MappingIR,
    target_node: NodeIR,
    *,
    target_dialect: str,
) -> dict[str, dict[str, Any]]:
    """Return `{target_port_name: accepted_values_test_dict}` for one Target Definition.

    Traces exact pass-through port lineage backwards from each `<TARGETFIELD>` through
    Filter, Router, Expression, Sorter, Rank, Aggregator (GROUPBY), Joiner, Update Strategy,
    and Union transformations so renamed columns are tracked accurately and mutated/unconstrained
    columns never receive false `accepted_values` tests.
    """
    nodes_by_name = {n.instance_name: n for n in mapping.nodes}
    incoming_all: dict[str, dict[str, list[tuple[str, str]]]] = {}
    for conn in mapping.connectors:
        incoming_all.setdefault(conn.to_instance, {}).setdefault(
            conn.to_field.lower(), []
        ).append((conn.from_instance, conn.from_field))

    filter_constraints: dict[str, dict[str, LiteralConstraint]] = {}
    router_constraints: dict[tuple[str, str], dict[str, LiteralConstraint]] = {}
    for node in mapping.nodes:
        if node.node_type == "Filter":
            raw_cond = node.attributes.get("Filter Condition", "").strip()
            if raw_cond:
                filter_constraints[node.instance_name] = extract_literal_constraints(
                    raw_cond, target_dialect=target_dialect
                )
        elif node.node_type == "Router":
            for grp, raw_cond in _collect_router_group_exprs(node).items():
                if grp.upper().startswith("DEFAULT"):
                    continue
                parsed = extract_literal_constraints(raw_cond, target_dialect=target_dialect)
                if parsed:
                    router_constraints[(node.instance_name, grp)] = parsed

    if not filter_constraints and not router_constraints:
        return {}

    def _combine_and(
        first: LiteralConstraint | None,
        second: LiteralConstraint | None,
    ) -> LiteralConstraint | None:
        if first is None:
            return second
        if second is None:
            return first
        return _intersect_constraints(first, second)

    def _trace_port(
        inst_name: str,
        port_name: str,
        *,
        has_downstream_default: bool,
        visiting: frozenset[tuple[str, str]],
    ) -> LiteralConstraint | None:
        key = (inst_name, port_name.lower())
        if key in visiting:
            return None
        node = nodes_by_name.get(inst_name)
        if node is None:
            return None
        visiting = visiting | {key}
        ports_by_lower = {p.name.lower(): p for p in node.ports}
        port = ports_by_lower.get(port_name.lower())
        ntype = node.node_type

        if ntype in (
            "Source Definition",
            "Source Qualifier",
            "Lookup Procedure",
            "Sequence",
            "Normalizer",
        ):
            return None

        if ntype == "Filter":
            here = filter_constraints.get(inst_name, {}).get(port_name.lower())
            # Filter evaluates its condition AFTER any input-port default, so `here` is exact.
            next_default = has_downstream_default or (
                port is not None and _has_active_default(port)
            )
            preds = incoming_all.get(inst_name, {}).get(port_name.lower(), [])
            upstream = (
                _trace_port(
                    preds[0][0],
                    preds[0][1],
                    has_downstream_default=next_default,
                    visiting=visiting,
                )
                if len(preds) == 1
                else None
            )
            return _combine_and(here, upstream)

        if ntype == "Router":
            if port is None:
                return None
            grp = port.group_name or ""
            matched_in = _resolve_router_input_port(node, port)
            if matched_in is None:
                return None
            here: LiteralConstraint | None = None
            if grp and not grp.upper().startswith("DEFAULT"):
                here = router_constraints.get((inst_name, grp), {}).get(matched_in.lower())
            in_port = ports_by_lower.get(matched_in.lower())
            next_default = has_downstream_default or (
                in_port is not None and _has_active_default(in_port)
            )
            preds = incoming_all.get(inst_name, {}).get(matched_in.lower(), [])
            upstream = (
                _trace_port(
                    preds[0][0],
                    preds[0][1],
                    has_downstream_default=next_default,
                    visiting=visiting,
                )
                if len(preds) == 1
                else None
            )
            return _combine_and(here, upstream)

        if ntype == "Expression":
            if port is None:
                return None
            in_name = _resolve_expression_identity_input(node, port)
            if in_name is None:
                return None
            in_port = ports_by_lower.get(in_name.lower())
            next_default = has_downstream_default or (
                in_port is not None and _has_active_default(in_port)
            )
            preds = incoming_all.get(inst_name, {}).get(in_name.lower(), [])
            if len(preds) != 1:
                return None
            return _trace_port(
                preds[0][0],
                preds[0][1],
                has_downstream_default=next_default,
                visiting=visiting,
            )

        if ntype in ("Sorter", "Update Strategy", "Rank"):
            if ntype == "Rank" and port is not None:
                if (port.expression_type or "").upper() == "RANKINDEX":
                    return None
            next_default = has_downstream_default or (
                port is not None and _has_active_default(port)
            )
            preds = incoming_all.get(inst_name, {}).get(port_name.lower(), [])
            if len(preds) != 1:
                return None
            return _trace_port(
                preds[0][0],
                preds[0][1],
                has_downstream_default=next_default,
                visiting=visiting,
            )

        if ntype == "Aggregator":
            if port is None or (port.expression_type or "").upper() != "GROUPBY":
                return None
            if (port.expression or "").strip():
                return None
            next_default = has_downstream_default or _has_active_default(port)
            preds = incoming_all.get(inst_name, {}).get(port_name.lower(), [])
            if len(preds) != 1:
                return None
            return _trace_port(
                preds[0][0],
                preds[0][1],
                has_downstream_default=next_default,
                visiting=visiting,
            )

        if ntype == "Joiner":
            if port is None:
                return None
            if _is_nullable_joiner_port(node, port) and has_downstream_default:
                return None
            next_default = has_downstream_default or _has_active_default(port)
            preds = incoming_all.get(inst_name, {}).get(port_name.lower(), [])
            if len(preds) != 1:
                return None
            return _trace_port(
                preds[0][0],
                preds[0][1],
                has_downstream_default=next_default,
                visiting=visiting,
            )

        if ntype in _UNION_NODE_TYPES:
            if port is None:
                return None
            in_ports = [p for p in node.ports if p.port_type == "INPUT"]
            node_in = incoming_all.get(inst_name, {})
            branch_preds: list[tuple[str, str]] = []
            if in_ports:
                connected_groups = {
                    p.group_name
                    for p in in_ports
                    if p.group_name and node_in.get(p.name.lower())
                }
                if not connected_groups:
                    return None
                for grp in sorted(connected_groups):
                    grp_in_ports = [
                        p
                        for p in in_ports
                        if p.group_name == grp
                        and (
                            (p.ref_field and p.ref_field.lower() == port.name.lower())
                            or (not p.ref_field and p.name.lower() == port.name.lower())
                        )
                    ]
                    if len(grp_in_ports) != 1:
                        return None
                    preds = node_in.get(grp_in_ports[0].name.lower(), [])
                    if len(preds) != 1:
                        return None
                    branch_preds.append(preds[0])
            else:
                branch_preds = list(node_in.get(port_name.lower(), []))
                if not branch_preds:
                    return None

            combined: LiteralConstraint | None = None
            for src_inst, src_field in branch_preds:
                branch_c = _trace_port(
                    src_inst,
                    src_field,
                    has_downstream_default=has_downstream_default,
                    visiting=visiting,
                )
                if branch_c is None:
                    return None
                combined = (
                    branch_c if combined is None else _union_constraints(combined, branch_c)
                )
                if combined is None:
                    return None
            return combined

        return None

    target_in = incoming_all.get(target_node.instance_name, {})
    results: dict[str, dict[str, Any]] = {}
    for tfield in target_node.ports:
        preds = target_in.get(tfield.name.lower(), [])
        if len(preds) != 1:
            continue
        constraint = _trace_port(
            preds[0][0],
            preds[0][1],
            has_downstream_default=False,
            visiting=frozenset(),
        )
        if constraint is None:
            continue
        if not _is_compatible_target_type(tfield.datatype, constraint.kind):
            continue
        if constraint.kind == "string":
            results[tfield.name] = {
                "accepted_values": {"arguments": {"values": list(constraint.values)}}
            }
        else:
            results[tfield.name] = {
                "accepted_values": {
                    "arguments": {"values": list(constraint.values), "quote": False}
                }
            }
    return results


def _collect_ancestors(graph: MappingGraph, target_instance: str) -> set[str]:
    visited: set[str] = set()
    stack = [target_instance]
    while stack:
        cur = stack.pop()
        for prev in graph.incoming.get(cur, ()):
            if prev not in visited:
                visited.add(prev)
                stack.append(prev)
    return visited


def _collect_descendants(graph: MappingGraph, start_instance: str) -> set[str]:
    visited: set[str] = set()
    stack = [start_instance]
    while stack:
        cur = stack.pop()
        for nxt in graph.outgoing.get(cur, ()):
            if nxt not in visited:
                visited.add(nxt)
                stack.append(nxt)
    return visited


def _has_ungrouped_aggregator_between(
    nodes_by_name: dict[str, NodeIR],
    between_nodes: set[str],
) -> bool:
    for inst in between_nodes:
        node = nodes_by_name.get(inst)
        if node is None or node.node_type != "Aggregator":
            continue
        has_group_by = any((p.expression_type or "").upper() == "GROUPBY" for p in node.ports)
        if not has_group_by:
            return True
    return False


def _has_external_union_input(
    graph: MappingGraph,
    nodes_by_name: dict[str, NodeIR],
    router_inst: str,
    between_nodes: set[str],
) -> bool:
    """True when a Union between Router and Target merges rows from outside Router's subgraph."""
    allowed_sources = between_nodes | {router_inst}
    for inst in between_nodes:
        node = nodes_by_name.get(inst)
        if node is None or node.node_type not in _UNION_NODE_TYPES:
            continue
        for prev in graph.incoming.get(inst, ()):
            if prev not in allowed_sources:
                return True
    return False


def find_router_default_targets(
    mapping: MappingIR,
    mart_models: list[ProposedModel],
) -> RouterDefaultPlan:
    """Classify each active Router's DEFAULT1 reject branch as routed or unrouted.

    A Router with at least one named `group_expression:*` condition that feeds at least
    one converted mart model is classified as:
    - **routed**: when a converted mart model is driven exclusively by that Router's
      `DEFAULT*` group(s) (with no intervening ungrouped Aggregator or mixed Union).
      The singular test asserts `select * from {{ ref('<reject_mart>') }}` returns 0 rows.
    - **unrouted**: when no converted mart model exclusively captures that Router's
      `DEFAULT1` branch. The singular test lowers the upstream subgraph through the
      Router's `DEFAULT1` condition and asserts 0 rows match.
    """
    if not mart_models:
        return RouterDefaultPlan(routed_marts=[], unrouted_routers=[])

    nodes_by_name = {n.instance_name: n for n in mapping.nodes}
    graph = MappingGraph.from_mapping(mapping)

    mart_targets: list[tuple[ProposedModel, NodeIR, set[str]]] = []
    all_mart_ancestors: set[str] = set()
    for pm in mart_models:
        tgt_node = (
            nodes_by_name.get(pm.target_instance)
            if pm.target_instance
            else next(
                (n for n in mapping.nodes if n.node_type == "Target Definition"),
                None,
            )
        )
        if tgt_node is None:
            continue
        anc = _collect_ancestors(graph, tgt_node.instance_name)
        mart_targets.append((pm, tgt_node, anc))
        all_mart_ancestors.update(anc)

    active_routers = [
        n
        for n in mapping.nodes
        if n.node_type == "Router"
        and n.instance_name in all_mart_ancestors
        and bool(_collect_router_group_exprs(n))
    ]
    if not active_routers:
        return RouterDefaultPlan(routed_marts=[], unrouted_routers=[])

    routed_by_model: dict[str, tuple[ProposedModel, list[str]]] = {}
    covered_routers: set[str] = set()

    for rtr in active_routers:
        rtr_desc = _collect_descendants(graph, rtr.instance_name)
        port_groups = {p.name: p.group_name for p in rtr.ports if p.group_name}

        for pm, tgt_node, anc in mart_targets:
            if rtr.instance_name not in anc:
                continue
            branch_set = anc | {tgt_node.instance_name}
            active_groups = {
                port_groups[conn.from_field]
                for conn in mapping.connectors
                if conn.from_instance == rtr.instance_name
                and conn.to_instance in branch_set
                and conn.from_field in port_groups
            }
            if not active_groups or not all(
                g.upper().startswith("DEFAULT") for g in active_groups
            ):
                continue
            between = rtr_desc & anc
            if _has_ungrouped_aggregator_between(nodes_by_name, between):
                continue
            if _has_external_union_input(graph, nodes_by_name, rtr.instance_name, between):
                continue

            entry = routed_by_model.setdefault(pm.model_name, (pm, []))
            if rtr.instance_name not in entry[1]:
                entry[1].append(rtr.instance_name)
            covered_routers.add(rtr.instance_name)

    routed_marts = list(routed_by_model.values())
    unrouted_routers = [r for r in active_routers if r.instance_name not in covered_routers]
    return RouterDefaultPlan(routed_marts=routed_marts, unrouted_routers=unrouted_routers)


def router_default_group_name(router_node: NodeIR) -> str:
    """Return the Router's declared DEFAULT* group name (usually 'DEFAULT1')."""
    for port in router_node.ports:
        if port.group_name and port.group_name.upper().startswith("DEFAULT"):
            return port.group_name
    return "DEFAULT1"
