"""Instance DAG, topological sort, port lineage, fan-out, and stateful variable detection."""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass, field

from inf2dbt.models.ir import MappingIR

_STRING_LITERAL_RE = re.compile(r"'(?:''|[^'])*'")
_IDENT_RE = re.compile(r"\b[A-Za-z_][A-Za-z0-9_]*\b")


def _strip_string_literals(expr: str) -> str:
    return _STRING_LITERAL_RE.sub("''", expr)


@dataclass
class MappingGraph:
    """Directed instance and port lineage graphs derived from a MappingIR."""

    mapping_name: str
    nodes: list[str] = field(default_factory=list)
    outgoing: dict[str, set[str]] = field(default_factory=dict)
    incoming: dict[str, set[str]] = field(default_factory=dict)
    port_upstream: dict[tuple[str, str], list[tuple[str, str]]] = field(default_factory=dict)

    @classmethod
    def from_mapping(cls, mapping: MappingIR) -> MappingGraph:
        node_names = [n.instance_name for n in mapping.nodes]
        outgoing: dict[str, set[str]] = {n: set() for n in node_names}
        incoming: dict[str, set[str]] = {n: set() for n in node_names}
        port_upstream: dict[tuple[str, str], list[tuple[str, str]]] = defaultdict(list)

        def _add_edge(src: str, dst: str) -> None:
            if not src or not dst or src == dst:
                return
            outgoing.setdefault(src, set()).add(dst)
            incoming.setdefault(dst, set()).add(src)
            outgoing.setdefault(dst, set())
            incoming.setdefault(src, set())

        for node in mapping.nodes:
            for assoc_src in node.associated_sources:
                _add_edge(assoc_src, node.instance_name)

        for conn in mapping.connectors:
            _add_edge(conn.from_instance, conn.to_instance)
            port_upstream[(conn.to_instance, conn.to_field)].append(
                (conn.from_instance, conn.from_field)
            )

        all_nodes = list(dict.fromkeys(node_names + list(outgoing.keys())))
        return cls(
            mapping_name=mapping.mapping_name,
            nodes=all_nodes,
            outgoing=outgoing,
            incoming=incoming,
            port_upstream=dict(port_upstream),
        )

    def topological_order(self) -> tuple[list[str], bool]:
        """Return (ordered_node_names, has_cycle) using deterministic Kahn's algorithm."""
        in_degree = {n: len(self.incoming.get(n, set())) for n in self.nodes}
        ready = sorted(n for n, deg in in_degree.items() if deg == 0)
        ordered: list[str] = []

        while ready:
            current = ready.pop(0)
            ordered.append(current)
            for nxt in sorted(self.outgoing.get(current, set())):
                in_degree[nxt] -= 1
                if in_degree[nxt] == 0:
                    ready.append(nxt)
            ready.sort()

        has_cycle = len(ordered) != len(self.nodes)
        if has_cycle:
            remaining = [n for n in self.nodes if n not in set(ordered)]
            ordered.extend(remaining)
        return ordered, has_cycle

    def fan_out_nodes(self) -> list[str]:
        """Return instance names that branch out to 2 or more downstream instances."""
        return [n for n in self.nodes if len(self.outgoing.get(n, set())) >= 2]


def detect_stateful_local_variables(mapping: MappingIR) -> list[tuple[str, str]]:
    """Detect prior-row stateful LOCAL VARIABLE ports in top-to-bottom declaration order.

    In PowerCenter, LOCAL VARIABLE ports evaluate strictly top-to-bottom per row.
    A variable port at index i is stateful if its expression references itself or any
    LOCAL VARIABLE port declared at index j >= i (reading the previous row's retained value).
    """
    stateful: list[tuple[str, str]] = []

    for node in mapping.nodes:
        local_ports = [p for p in node.ports if p.port_type == "LOCAL VARIABLE"]
        if not local_ports:
            continue

        var_index = {p.name.lower(): idx for idx, p in enumerate(local_ports)}
        for idx, port in enumerate(local_ports):
            if not port.expression:
                continue
            cleaned = _strip_string_literals(port.expression)
            referenced_idents = {tok.lower() for tok in _IDENT_RE.findall(cleaned)}
            for ref in referenced_idents:
                ref_idx = var_index.get(ref)
                if ref_idx is not None and ref_idx >= idx:
                    stateful.append((node.instance_name, port.name))
                    break

    return stateful
