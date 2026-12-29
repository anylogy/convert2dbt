"""Find ``:LKP.name(args)`` calls in the expressions of an Expression transformation.

An unconnected Lookup returns one value per call and has no side effect, so the call can move out
of the expression: the arguments become columns, the Lookup becomes a join on them, and the call
becomes a read of the joined column. Conditions around the call stay where they are.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Iterable
from dataclasses import dataclass

from inf2dbt.convert.row_state import RowStateError, _idents, _split_top_level, strip_comments
from inf2dbt.models.ir import NodeIR, PortIR

_CALL_RE = re.compile(r"'(?:''|[^'])*'|(:LKP\.([A-Za-z_][\w$#]*)\s*\()", re.IGNORECASE)


class UnconnectedLookupError(ValueError):
    """The call cannot become a join."""


@dataclass(frozen=True)
class LookupCall:
    start: int
    end: int
    name: str
    args: tuple[str, ...]


def has_lookup_call(expression: str | None) -> bool:
    return innermost_call(strip_comments(expression or "")) is not None


def innermost_call(text: str) -> LookupCall | None:
    """Return the first call whose arguments hold no other call."""
    starts = [m for m in _CALL_RE.finditer(text) if m.group(1)]
    for i, m in enumerate(starts):
        end = _closing_paren(text, m.end())
        if i + 1 < len(starts) and starts[i + 1].start() < end:
            continue
        inner = text[m.end() : end].strip()
        try:
            args = tuple(_split_top_level(inner)) if inner else ()
        except RowStateError as exc:
            raise UnconnectedLookupError(f":LKP.{m.group(2)}(): {exc}") from None
        return LookupCall(m.start(), end + 1, m.group(2), args)
    return None


def _closing_paren(text: str, start: int) -> int:
    depth = 1
    i = start
    while i < len(text):
        if text[i] == "'":
            literal = re.compile(r"'(?:''|[^'])*'").match(text, i)
            if literal is None:
                break
            i = literal.end()
            continue
        depth += {"(": 1, ")": -1}.get(text[i], 0)
        if depth == 0:
            return i
        i += 1
    raise UnconnectedLookupError("a :LKP call has no closing parenthesis")


def resolve_lookup(nodes: Iterable[NodeIR], name: str) -> NodeIR:
    """Return the Lookup that ``:LKP.name`` calls."""
    hits = [
        n
        for n in nodes
        if n.node_type == "Lookup Procedure"
        and name.lower() in (n.instance_name.lower(), n.transformation_name.lower())
    ]
    if len(hits) != 1:
        raise UnconnectedLookupError(
            f":LKP.{name} matches {len(hits)} Lookup transformations of the mapping"
        )
    return hits[0]


def argument_variables(
    node: NodeIR, args: Iterable[str], stateful: Collection[str]
) -> list[PortIR]:
    """Return the LOCAL VARIABLE ports the arguments read, in declaration order.

    The arguments are computed before the variables that keep state across rows, so they may not
    read one.
    """
    variables = {p.name.lower(): p for p in node.ports if p.port_type == "LOCAL VARIABLE"}
    outputs = {p.name.lower() for p in node.ports if p.port_type == "OUTPUT"}
    seen: set[str] = set()
    todo = [ref for a in args for ref in _idents(a)]
    while todo:
        ref = todo.pop()
        if ref in outputs:
            raise UnconnectedLookupError(f"an argument reads the output port '{ref}'")
        if ref in seen or ref not in variables:
            continue
        if ref in stateful:
            raise UnconnectedLookupError(
                f"an argument depends on '{variables[ref].name}', which keeps state across rows"
            )
        seen.add(ref)
        todo += _idents(strip_comments(variables[ref].expression or ""))
    return [p for name, p in variables.items() if name in seen]
