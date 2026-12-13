"""Component DAG topological ordering, SnpMapExprRef lineage tracing, and fan-out detection.

Implicit 12c edges (not SnpMapConn rows):
- DATASET membership: members of DATASET D (ComponentIR.owner_component == D) that have no
  downstream member inside D feed D.
- Connector point parents (ComponentIR.cp_parents, from SnpMapCp.IParMapCp): the child component
  feeds the parent component.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

from odi2dbt.models.ir import ComponentIR, MappingIR


@dataclass
class ComponentGraph:
    topo_order: list[str]
    upstream: dict[str, list[str]]
    downstream: dict[str, list[str]]
    fanout_components: list[str]
    has_cycle: bool = False
    column_lineage: dict[str, list[str]] = field(
        default_factory=dict
    )
    implicit_edges: list[tuple[str, str]] = field(default_factory=list)
    cycle_components: list[str] = field(default_factory=list)
    dangling_sinks: list[str] = field(default_factory=list)
    orphan_transforms: list[str] = field(default_factory=list)
    unknown_connections: list[str] = field(default_factory=list)

    @property
    def defects(self) -> list[str]:
        out: list[str] = []
        if self.has_cycle:
            out.append(f"cycle through {', '.join(self.cycle_components)}")
        if self.dangling_sinks:
            out.append(f"dangling non-target sink(s) {', '.join(self.dangling_sinks)}")
        if self.orphan_transforms:
            out.append(f"transform(s) without upstream {', '.join(self.orphan_transforms)}")
        if self.unknown_connections:
            out.append(f"connection(s) to unknown components {', '.join(self.unknown_connections)}")
        return out


def build_component_graph(mapping: MappingIR) -> ComponentGraph:
    """Build directed component graph and column-level lineage from a MappingIR."""
    comp_names = [c.name for c in mapping.components]
    comp_set = set(comp_names)
    comps_by_name: dict[str, ComponentIR] = {c.name: c for c in mapping.components}
    upstream: dict[str, list[str]] = {n: [] for n in comp_names}
    downstream: dict[str, list[str]] = {n: [] for n in comp_names}
    in_degree: dict[str, int] = dict.fromkeys(comp_names, 0)
    unknown: list[str] = []

    def _add(src: str, dst: str) -> bool:
        if src == dst or dst in downstream[src]:
            return False
        downstream[src].append(dst)
        upstream[dst].append(src)
        in_degree[dst] += 1
        return True

    for conn in mapping.connections:
        if conn.from_comp not in comp_set or conn.to_comp not in comp_set:
            unknown.append(f"{conn.from_comp} -> {conn.to_comp}")
            continue
        _add(conn.from_comp, conn.to_comp)

    implicit: list[tuple[str, str]] = []
    for ds in (c for c in mapping.components if c.comp_type == "DATASET"):
        members = [c.name for c in mapping.components if c.owner_component == ds.name]
        member_set = set(members)
        for m in members:
            if not any(d in member_set for d in downstream[m]) and _add(m, ds.name):
                implicit.append((m, ds.name))
    for comp in mapping.components:
        for parent in comp.cp_parents.values():
            parent_comp = parent.rsplit(".", 1)[0]
            if parent_comp in comp_set and _add(comp.name, parent_comp):
                implicit.append((comp.name, parent_comp))

    remaining = dict(in_degree)
    ready = deque(sorted(n for n, deg in remaining.items() if deg == 0))
    topo: list[str] = []
    while ready:
        curr = ready.popleft()
        topo.append(curr)
        for nxt in sorted(downstream[curr]):
            remaining[nxt] -= 1
            if remaining[nxt] == 0:
                ready.append(nxt)

    has_cycle = len(topo) < len(comp_names)
    cycle_components = [n for n in comp_names if n not in topo] if has_cycle else []
    topo.extend(cycle_components)

    dangling = [
        n
        for n in topo
        if not downstream[n] and comps_by_name[n].role not in ("TARGET", "SIGNATURE")
    ]
    orphans = [
        n
        for n in topo
        if not upstream[n]
        and comps_by_name[n].role == "TRANSFORM"
        and not (
            comps_by_name[n].comp_type.strip().upper() in ("REUSABLEMAPPING", "REUSABLE_MAPPING")
            and not any(a.direction == "INPUT" for a in comps_by_name[n].attributes)
        )
    ]

    fanout: list[str] = []
    for n in topo:
        comp = comps_by_name[n]
        if comp.comp_type in ("SPLIT", "SPLITTER") or len(downstream[n]) >= 2:
            fanout.append(n)

    col_lineage: dict[str, list[str]] = {}
    for comp in mapping.components:
        for attr in comp.attributes:
            refs = set(attr.expr_refs.values())
            for iexpr in attr.input_expressions.values():
                refs.update((iexpr.get("expr_refs") or {}).values())
            if refs:
                col_lineage[f"{comp.name}.{attr.name}"] = sorted(refs)

    return ComponentGraph(
        topo_order=topo,
        upstream=upstream,
        downstream=downstream,
        fanout_components=fanout,
        has_cycle=has_cycle,
        column_lineage=col_lineage,
        implicit_edges=implicit,
        cycle_components=cycle_components,
        dangling_sinks=dangling,
        orphan_transforms=orphans,
        unknown_connections=unknown,
    )
