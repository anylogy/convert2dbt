"""Leave out blocked Expression outputs that no column of a model uses.

One mapping often computes a port for one target and carries it past the others. When that port
cannot be converted, only the models that use it have to wait for a review.

The walk goes back from the model's columns. It keeps every port it cannot rule out: join, filter,
router and sort ports, ports with side effects, and all inputs of a transformation whose outputs it
does not trace one by one.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence

from inf2dbt.analyze.graph import detect_stateful_local_variables
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR, is_truthy_infa_flag

Pair = tuple[str, str]

_IDENT_RE = re.compile(r"[A-Za-z_][\w$#]*")
_STRING_OR_COMMENT_RE = re.compile(r"'(?:''|[^'])*'|--[^\n]*|//[^\n]*")
# ERROR and ABORT drop rows or stop the session, SET*VARIABLE writes to the repository, and stored
# or external procedures can do anything, whether or not a target uses the port.
_SIDE_EFFECT_RE = re.compile(
    r"\b(?:ERROR|ABORT|SET\w*VARIABLE)\s*\(|:(?:SP|EXT|TX)\s*\.", re.IGNORECASE
)
_ROW_DEFAULT_RE = re.compile(r"\s*(?:ERROR|ABORT)\s*\(", re.IGNORECASE)
_UNION_TYPES = ("Union", "Union Transformation")


def _idents(text: str | None) -> set[str]:
    return {m.lower() for m in _IDENT_RE.findall(_STRING_OR_COMMENT_RE.sub(" ", text or ""))}


def _has_side_effect(port: PortIR) -> bool:
    return bool(_SIDE_EFFECT_RE.search(_STRING_OR_COMMENT_RE.sub("''", port.expression or "")))


def _expression_closure(node: NodeIR, names: Iterable[str]) -> set[str]:
    """Return the lower-cased ports of an Expression that these ports read, themselves included."""
    ports = {p.name.lower(): p for p in node.ports}
    seen: set[str] = set()
    todo = [n.lower() for n in names]
    while todo:
        name = todo.pop()
        if name in seen or name not in ports:
            continue
        seen.add(name)
        if ports[name].port_type != "INPUT":
            todo += _idents(ports[name].expression)
    return seen


class _Walk:
    def __init__(self, mapping: MappingIR, row_order_ports: Mapping[str, Collection[str]]) -> None:
        self.nodes = {n.instance_name: n for n in mapping.nodes}
        self.row_order_ports = row_order_ports
        self.sources: dict[Pair, list[Pair]] = {}
        self.inputs: dict[str, set[str]] = {}
        for c in mapping.connectors:
            key = (c.to_instance, c.to_field.lower())
            self.sources.setdefault(key, []).append((c.from_instance, c.from_field.lower()))
            self.inputs.setdefault(c.to_instance, set()).add(c.to_field.lower())
        self.used: set[Pair] = set()

    def use_outputs(self, pairs: Iterable[Pair]) -> None:
        todo = [(inst, port.lower()) for inst, port in pairs]
        while todo:
            pair = todo.pop()
            if pair in self.used:
                continue
            self.used.add(pair)
            node = self.nodes.get(pair[0])
            if node is not None:
                for name in self._inputs_of_output(node, pair[1]):
                    todo += self.sources.get((pair[0], name), [])

    def use_row_shaping_ports(self, inst: str) -> None:
        node = self.nodes[inst]
        for name in self._row_shaping_inputs(node):
            self.use_outputs(self.sources.get((inst, name), []))

    def _all_inputs(self, node: NodeIR) -> set[str]:
        return self.inputs.get(node.instance_name, set())

    def _inputs_of_output(self, node: NodeIR, name: str) -> set[str]:
        kind = node.node_type
        if kind == "Expression":
            return _expression_closure(node, [name])
        if kind in ("Filter", "Joiner", "Sorter"):
            return {name}
        if kind == "Router":
            port = next((p for p in node.ports if p.name.lower() == name), None)
            if port is not None and port.ref_field:
                return {port.ref_field.lower()}
        if kind in _UNION_TYPES:
            in_ports = [p for p in node.ports if p.port_type == "INPUT"]
            if in_ports and all(p.ref_field for p in in_ports):
                return {p.name.lower() for p in in_ports if (p.ref_field or "").lower() == name}
        return self._all_inputs(node)

    def _row_shaping_inputs(self, node: NodeIR) -> set[str]:
        kind = node.node_type
        shaping = {
            p.name.lower()
            for p in node.ports
            if p.port_type in ("INPUT", "INPUT/OUTPUT")
            and _ROW_DEFAULT_RE.match(p.default_value or "")
        }
        shaping |= {p.lower() for p in self.row_order_ports.get(node.instance_name, ())}
        if kind == "Expression":
            effects = [p.name for p in node.ports if _has_side_effect(p)]
            return shaping | _expression_closure(node, effects)
        if kind in _UNION_TYPES:
            return shaping
        if kind in ("Filter", "Joiner", "Router", "Sorter"):
            distinct = any(
                k.strip().lower() == "distinct" and is_truthy_infa_flag(v)
                for k, v in node.attributes.items()
            )
            if distinct:
                return self._all_inputs(node)
            in_settings = {i for v in node.attributes.values() for i in _idents(v)}
            return shaping | {
                p.name.lower()
                for p in node.ports
                if p.sort_key or p.name.lower() in in_settings
            }
        return self._all_inputs(node)


def leave_out_unused_ports(
    mapping: MappingIR,
    branch_nodes: Sequence[str],
    used_outputs: Iterable[Pair],
    *,
    is_untranslatable: Callable[[NodeIR, PortIR], bool],
    row_order_ports: Mapping[str, Collection[str]] | None = None,
) -> tuple[MappingIR, dict[str, list[str]]]:
    """Return the mapping for one model, with NULL in blocked Expression outputs it does not use.

    ``used_outputs`` are the (instance, port) pairs that feed the model's columns. The second
    result lists the ports that were left out, by instance.
    """
    walk = _Walk(mapping, row_order_ports or {})
    walk.use_outputs(used_outputs)
    for inst in branch_nodes:
        walk.use_row_shaping_ports(inst)

    stateful: dict[str, set[str]] = {}
    for inst, var in detect_stateful_local_variables(mapping):
        stateful.setdefault(inst, set()).add(var.lower())

    replaced: dict[str, NodeIR] = {}
    left_out: dict[str, list[str]] = {}
    for inst in branch_nodes:
        node = walk.nodes[inst]
        if node.node_type != "Expression":
            continue
        ports = {p.name.lower(): p for p in node.ports}
        dropped: set[str] = set()
        for port in node.ports:
            name = port.name.lower()
            if port.port_type != "OUTPUT" or (inst, name) in walk.used:
                continue
            closure = _expression_closure(node, [name])
            if any(_has_side_effect(ports[n]) for n in closure):
                continue
            if closure & stateful.get(inst, set()) or any(
                is_untranslatable(node, ports[n])
                for n in closure
                if ports[n].port_type in ("OUTPUT", "LOCAL VARIABLE")
            ):
                dropped.add(name)
        if not dropped:
            continue
        kept = _expression_closure(
            node,
            [
                p.name
                for p in node.ports
                if (p.port_type != "LOCAL VARIABLE" and p.name.lower() not in dropped)
                or _has_side_effect(p)
            ],
        )
        replaced[inst] = node.model_copy(
            update={
                "ports": [
                    p.model_copy(update={"expression": "NULL"})
                    if p.name.lower() in dropped
                    else p
                    for p in node.ports
                    if p.port_type != "LOCAL VARIABLE" or p.name.lower() in kept
                ]
            }
        )
        left_out[inst] = [p.name for p in node.ports if p.name.lower() in dropped]
    if not replaced:
        return mapping, {}
    nodes = [replaced.get(n.instance_name, n) for n in mapping.nodes]
    return mapping.model_copy(update={"nodes": nodes}), left_out
