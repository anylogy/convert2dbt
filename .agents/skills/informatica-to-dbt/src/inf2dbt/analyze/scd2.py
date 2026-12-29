"""Rewrite a mapping that maintains an SCD Type 2 table into the rows a dbt snapshot needs.

The legacy mapping looks up its own target, compares, closes the old version and inserts a new
one. A dbt snapshot does the comparing and closing itself. It needs one row per natural key
with the values the mapping would insert. Those are exactly the rows the mapping inserts into an
empty target, so for every target recorded in ``overrides.yml`` ``scd2_targets`` this module:

- lets lookups on the target find no row,
- keeps only the target instance that inserts, with its natural key and tracked columns,
- drops the transformations that no longer feed a target.
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence

from inf2dbt.core.scd2 import layout_problems
from inf2dbt.ingest.session_overrides import (
    collect_node_pre_post_sql,
    get_attr_ci,
    merged_node_attrs,
    resolve_lookup_override,
    resolve_target_override,
)
from inf2dbt.models.config import OverridesConfig, Scd2Entry
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR

INPUT_ATTR = "scd2_input"
EMPTY_LOOKUP_ATTR = "scd2_empty_lookup"

# Transformations without an effect of their own: one that feeds no target can be dropped.
_DROPPABLE = frozenset(
    {
        "Aggregator",
        "Expression",
        "Filter",
        "Joiner",
        "Lookup Procedure",
        "Rank",
        "Router",
        "Sequence",
        "Sequence Generator",
        "Sorter",
        "Source Definition",
        "Source Qualifier",
        "Update Strategy",
    }
)
_SET_VARIABLE_RE = re.compile(r"\bset(?:max|min|count)?variable\s*\(", re.IGNORECASE)


def scd2_key(mapping: MappingIR, node: NodeIR) -> str:
    """Return the ``overrides.yml`` ``scd2_targets`` key of a target instance."""
    return f"{mapping.folder_name}/{mapping.mapping_name}/{node.instance_name}"


def scd2_entry(
    overrides: OverridesConfig, mapping: MappingIR, node: NodeIR
) -> Scd2Entry | None:
    entry = overrides.scd2_targets.get(scd2_key(mapping, node))
    return entry or None


def is_dismissed(overrides: OverridesConfig, mapping: MappingIR, node: NodeIR) -> bool:
    """True when a reviewer recorded that the target is not an SCD Type 2 table."""
    return overrides.scd2_targets.get(scd2_key(mapping, node)) is False


def is_scd2_input(node: NodeIR) -> bool:
    return bool(node.attributes.get(INPUT_ATTR))


def table_ports(node: NodeIR) -> list[PortIR]:
    """Return the legacy columns of a rewritten target, in order."""
    return [
        PortIR(port_type="INPUT", **port) for port in json.loads(node.attributes[INPUT_ATTR])
    ]


def _table_names(mapping: MappingIR, node: NodeIR) -> set[str]:
    return {
        node.transformation_name.lower(),
        resolve_target_override(mapping, node).effective_table.lower(),
    }


def _reads_only(sql: str, tables: set[str]) -> bool:
    """True when a lookup override reads nothing but the history table."""
    # Imported here: every CLI command loads this module.
    import sqlglot
    from sqlglot import exp
    from sqlglot.errors import SqlglotError

    try:
        tree = sqlglot.parse_one(sql, read="oracle")
    except SqlglotError:
        return False
    read = {t.name.lower() for t in tree.find_all(exp.Table)}
    return bool(read) and read <= tables


def _is_self_lookup(mapping: MappingIR, node: NodeIR, tables: set[str]) -> bool:
    if node.node_type != "Lookup Procedure":
        return False
    sql = get_attr_ci(merged_node_attrs(mapping, node), "Lookup Sql Override")
    if sql:
        return _reads_only(sql, tables)
    return resolve_lookup_override(mapping, node).effective_table.lower() in tables


def _live_instances(mapping: MappingIR) -> set[str]:
    """Return the instances that feed a target, and those that never had an output link."""
    feeds: dict[str, set[str]] = {}
    for conn in mapping.connectors:
        feeds.setdefault(conn.to_instance, set()).add(conn.from_instance)
    live: set[str] = set()
    stack = [n.instance_name for n in mapping.nodes if n.node_type == "Target Definition"]
    by_name = {n.instance_name: n for n in mapping.nodes}
    while stack:
        name = stack.pop()
        if name in live:
            continue
        live.add(name)
        stack.extend(feeds.get(name, ()))
        if name in by_name:
            stack.extend(by_name[name].associated_sources)
    return live


def _rewrite(mapping: MappingIR, target: NodeIR, entry: Scd2Entry) -> MappingIR:
    problems = layout_problems(entry, [p.name for p in target.ports])
    if problems:
        raise ValueError("; ".join(problems))
    tables = _table_names(mapping, target)
    siblings = [
        n
        for n in mapping.nodes
        if n.node_type == "Target Definition"
        and n.instance_name != target.instance_name
        and _table_names(mapping, n) & tables
    ]
    names = sorted(n.instance_name for n in siblings)
    if names != sorted(entry.replaced_instances):
        raise ValueError(
            f"replaced_instances must list the other instances that load the table: {names}"
        )
    for sibling in siblings:
        if collect_node_pre_post_sql(mapping, [sibling]):
            raise ValueError(f"target instance '{sibling.instance_name}' has Pre SQL or Post SQL")

    keep = {c.lower() for c in entry.input_columns()}
    natural_key = {c.lower() for c in entry.natural_key}
    ports = [
        p.model_copy(
            update={"key_type": "PRIMARY KEY" if p.name.lower() in natural_key else "NOT A KEY"}
        )
        for p in target.ports
        if p.name.lower() in keep
    ]
    table = [p.model_dump(include={"name", "datatype", "precision", "scale"}) for p in target.ports]
    unfed = keep - {
        c.to_field.lower() for c in mapping.connectors if c.to_instance == target.instance_name
    }
    if unfed:
        raise ValueError(
            f"target instance '{target.instance_name}' gets no value for: "
            f"{', '.join(sorted(unfed))}. Record the instance that inserts new versions"
        )
    dropped = {n.instance_name for n in siblings}
    nodes: list[NodeIR] = []
    for node in mapping.nodes:
        if node.instance_name in dropped:
            continue
        if node.instance_name == target.instance_name:
            attrs = {**node.attributes, INPUT_ATTR: json.dumps(table)}
            node = node.model_copy(update={"ports": ports, "attributes": attrs})
        elif _is_self_lookup(mapping, node, tables):
            attrs = {**node.attributes, EMPTY_LOOKUP_ATTR: "YES"}
            node = node.model_copy(update={"attributes": attrs})
        nodes.append(node)
    connectors = [
        c
        for c in mapping.connectors
        if c.to_instance not in dropped
        and not (c.to_instance == target.instance_name and c.to_field.lower() not in keep)
    ]
    had_output = {c.from_instance for c in mapping.connectors}
    result = mapping.model_copy(update={"nodes": nodes, "connectors": connectors})
    live = _live_instances(result)
    # An instance without any link, such as an unconnected Lookup, is called by expression.
    gone = {
        n.instance_name
        for n in nodes
        if n.instance_name in had_output and n.instance_name not in live
    }
    for node in nodes:
        if node.instance_name not in gone:
            continue
        if (
            node.node_type not in _DROPPABLE
            or collect_node_pre_post_sql(mapping, [node])
            or any(_SET_VARIABLE_RE.search(p.expression or "") for p in node.ports)
        ):
            raise ValueError(
                f"'{node.instance_name}' ({node.node_type}) would be dropped, but it can change "
                "data outside the target"
            )
    return result.model_copy(
        update={
            "nodes": [n for n in nodes if n.instance_name not in gone],
            "connectors": [
                c for c in connectors if c.from_instance not in gone and c.to_instance not in gone
            ],
        }
    )


def apply_scd2_targets(
    mappings: Sequence[MappingIR], overrides: OverridesConfig | None
) -> list[MappingIR]:
    """Apply ``scd2_targets``. Raise ``ValueError`` for an entry that cannot be used."""
    if overrides is None or not overrides.scd2_targets:
        return list(mappings)
    used: set[str] = set()
    errors: list[str] = []
    out: list[MappingIR] = []
    for mapping in mappings:
        result = mapping
        for node in mapping.nodes:
            key = scd2_key(mapping, node)
            if node.node_type != "Target Definition" or key not in overrides.scd2_targets:
                continue
            used.add(key)
            entry = scd2_entry(overrides, mapping, node)
            if entry is None:
                continue
            try:
                result = _rewrite(result, node, entry)
            except ValueError as exc:
                errors.append(f"overrides.scd2_targets[{key!r}]: {exc}.")
        out.append(result)
    errors += [
        f"overrides.scd2_targets key {key!r} matched no target instance "
        "(<FOLDER>/<mapping>/<target instance>)."
        for key in sorted(set(overrides.scd2_targets) - used)
    ]
    if errors:
        raise ValueError(
            "Unusable entries in overrides.yml:\n- " + "\n- ".join(dict.fromkeys(errors))
        )
    return out
