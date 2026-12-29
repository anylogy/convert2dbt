"""Plan how a Sequence Generator recorded in ``overrides.yml`` ``sequences`` becomes SQL.

PowerCenter keeps the next number in its repository. A model has no such place, so it continues
from the highest number its own target table already holds. That only gives new, unique numbers
when one transformation of one target uses the sequence and a target column stores the number
unchanged. Every other shape is refused with a reason.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass

from inf2dbt.convert.typeflow import ValueType, classify_datatype
from inf2dbt.ingest.session_overrides import get_attr_ci, merged_node_attrs
from inf2dbt.models.config import OverridesConfig, row_order_key
from inf2dbt.models.ir import MappingIR, NodeIR, is_truthy_infa_flag

SEQUENCE_TYPES = ("Sequence", "Sequence Generator")
_SAME_NAME_TYPES = ("Filter", "Sorter", "Update Strategy")


class SequenceError(ValueError):
    """The sequence has a shape or setting that a model cannot reproduce."""


@dataclass(frozen=True)
class SequencePlan:
    """``column`` is the target column with the numbers; None when every run starts again."""

    instance: str
    receiver: str
    next_value: int
    increment: int
    column: str | None


def plan_sequence(
    mapping: MappingIR,
    node: NodeIR,
    target: NodeIR,
    overrides: OverridesConfig,
    *,
    rebuilt_because: str | None,
) -> SequencePlan:
    """Return the plan for ``node`` in the model of ``target``; raise SequenceError if none.

    ``rebuilt_because`` says why the target's earlier rows cannot be read, if they cannot.
    """
    attrs = merged_node_attrs(mapping, node)
    current = get_attr_ci(attrs, "Current Value") or "?"
    entry = overrides.sequences.get(
        row_order_key(mapping.folder_name, mapping.mapping_name, node.instance_name)
    )
    if entry is None:
        raise SequenceError(
            f"(Current Value={current}) needs a persistent key source; row_number() would "
            "restart keys on every run. Record its next_value in overrides.yml sequences to "
            "continue from the target table."
        )
    if node.reusable or is_truthy_infa_flag(get_attr_ci(attrs, "Is Current Value Shared")):
        raise SequenceError("is shared, so other mappings take numbers from it too")
    if is_truthy_infa_flag(get_attr_ci(attrs, "Cycle")):
        raise SequenceError("has Cycle=YES, so it can give the same number twice")
    step = get_attr_ci(attrs, "Increment By") or "1"
    if not re.fullmatch(r"[1-9]\d*", step.strip()):
        raise SequenceError(f"has Increment By={step}; only a positive step is supported")

    links = [c for c in mapping.connectors if c.from_instance == node.instance_name]
    if any(c.from_field.upper() != "NEXTVAL" for c in links):
        raise SequenceError("uses CURRVAL")
    receivers = {c.to_instance for c in links}
    if len(receivers) != 1:
        raise SequenceError(
            f"feeds {len(receivers)} transformations; PowerCenter gives each its own numbers"
        )
    receiver = receivers.pop()
    nodes = {n.instance_name: n for n in mapping.nodes}
    if nodes[receiver].node_type not in ("Expression", "Target Definition"):
        raise SequenceError(
            f"feeds the {nodes[receiver].node_type} '{receiver}'; only an Expression or a target "
            "is supported"
        )
    if _targets_after(mapping, nodes, receiver) != {target.instance_name}:
        raise SequenceError("numbers rows that go to more than one target")
    order_key = row_order_key(mapping.folder_name, mapping.mapping_name, receiver)
    if order_key not in overrides.row_order:
        raise SequenceError(
            f"needs the order in which '{receiver}' reads its rows. Record it in overrides.yml "
            f"row_order under {order_key!r}"
        )

    column = None
    if not is_truthy_infa_flag(get_attr_ci(attrs, "Reset")):
        if rebuilt_because is not None:
            raise SequenceError(f"cannot continue from its target table: {rebuilt_because}")
        column = _stored_in(mapping, nodes, {(receiver, c.to_field) for c in links}, target)
        if column is None:
            raise SequenceError(
                "is not stored unchanged in a numeric target column, so a run cannot see which "
                "numbers are used"
            )
    return SequencePlan(node.instance_name, receiver, entry.next_value, int(step), column)


def _targets_after(mapping: MappingIR, nodes: Mapping[str, NodeIR], start: str) -> set[str]:
    seen: set[str] = set()
    todo = [start]
    while todo:
        inst = todo.pop()
        if inst not in seen:
            seen.add(inst)
            todo += [c.to_instance for c in mapping.connectors if c.from_instance == inst]
    return {i for i in seen if i in nodes and nodes[i].node_type == "Target Definition"}


def _stored_in(
    mapping: MappingIR,
    nodes: Mapping[str, NodeIR],
    ports: set[tuple[str, str]],
    target: NodeIR,
) -> str | None:
    """Follow the number through ports that do not change it to a target column."""
    seen: set[tuple[str, str]] = set()
    todo = sorted(ports)
    found: set[str] = set()
    while todo:
        inst, name = todo.pop()
        if (inst, name) in seen:
            continue
        seen.add((inst, name))
        node = nodes[inst]
        port = next((p for p in node.ports if p.name == name), None)
        if port is None or classify_datatype(port.datatype) != ValueType.NUMERIC:
            continue
        if inst == target.instance_name:
            found.add(name)
            continue
        same = [name] if node.node_type in _SAME_NAME_TYPES else _copies(node, name)
        todo += [
            (c.to_instance, c.to_field)
            for c in mapping.connectors
            if c.from_instance == inst and c.from_field in same
        ]
    return next((p.name for p in target.ports if p.name in found), None)


def _copies(node: NodeIR, name: str) -> list[str]:
    """Return the output ports of an Expression that hold the input port unchanged."""
    if node.node_type != "Expression":
        return []
    same = {name.lower()}
    out: list[str] = []
    for kind in ("LOCAL VARIABLE", "OUTPUT", "INPUT/OUTPUT"):
        for port in node.ports:
            if port.port_type != kind or classify_datatype(port.datatype) != ValueType.NUMERIC:
                continue
            if (port.expression or port.name).strip().lower() not in same:
                continue
            if kind == "INPUT/OUTPUT" and port.name.lower() != name.lower():
                continue
            if kind == "LOCAL VARIABLE":
                same.add(port.name.lower())
            else:
                out.append(port.name)
    return out
