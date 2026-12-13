"""Trace data-driven Update Strategy row flags to the expressions that compute them.

In a data-driven session the Update Strategy expression gives each row a flag: DD_INSERT (0),
DD_UPDATE (1), DD_DELETE (2) or DD_REJECT (3). The write mode needs the set of flags a row
can carry. The expression is often a port (`UPD_FLAG`) computed upstream, for example
`IIF(INV_AMT < 0, DD_REJECT, DD_INSERT)` in an Expression. This module follows port
references through connectors and pass-through ports to the defining expression and reads
the possible results of literals, DD_* constants, IIF and DECODE. Anything else (a source
column, arithmetic, a function, a parameter, a possible NULL) cannot be traced, and the
caller blocks the mapping.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass

from inf2dbt.models.ir import MappingIR, NodeIR, PortIR

DD_CONSTANT_VALUES: dict[str, str] = {
    "DD_INSERT": "0",
    "DD_UPDATE": "1",
    "DD_DELETE": "2",
    "DD_REJECT": "3",
}
FLAG_BY_NUMBER: dict[str, str] = {"0": "INSERT", "1": "UPDATE", "2": "DELETE", "3": "REJECT"}

_DD_CONSTANT_RE = re.compile(r"\bDD_(INSERT|UPDATE|DELETE|REJECT)\b", re.I)
_SEGMENT_RE = re.compile(r"('(?:[^']|'')*')|(--[^\n]*|//[^\n]*)", re.S)
_INT_RE = re.compile(r"^[+]?\d+$")
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_CALL_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)\s*\(", re.S)
_MAX_DEPTH = 64


def replace_dd_constants(expression: str) -> str:
    """Replace DD_INSERT/UPDATE/DELETE/REJECT outside string literals with 0/1/2/3."""
    out: list[str] = []
    pos = 0
    for m in _SEGMENT_RE.finditer(expression):
        out.append(
            _DD_CONSTANT_RE.sub(
                lambda c: DD_CONSTANT_VALUES[f"DD_{c.group(1).upper()}"],
                expression[pos : m.start()],
            )
        )
        out.append(m.group(0))
        pos = m.end()
    out.append(
        _DD_CONSTANT_RE.sub(
            lambda c: DD_CONSTANT_VALUES[f"DD_{c.group(1).upper()}"], expression[pos:]
        )
    )
    return "".join(out)


class _Untraceable(Exception):
    pass


@dataclass(frozen=True)
class FlagTrace:
    """The possible row flags of one Update Strategy, or why they cannot be known."""

    flags: frozenset[str]
    problem: str | None = None
    steps: tuple[str, ...] = ()

    def describe(self) -> str:
        return " <- ".join(self.steps)


def _strip_comments(text: str) -> str:
    return _SEGMENT_RE.sub(lambda m: m.group(1) or "", text)


def _matching_paren(text: str, open_idx: int) -> int:
    depth = 0
    in_str = False
    i = open_idx
    while i < len(text):
        ch = text[i]
        if in_str:
            if ch == "'":
                if i + 1 < len(text) and text[i + 1] == "'":
                    i += 1
                else:
                    in_str = False
        elif ch == "'":
            in_str = True
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return -1


def _strip_outer_parens(text: str) -> str:
    t = text.strip()
    while t.startswith("(") and _matching_paren(t, 0) == len(t) - 1:
        t = t[1:-1].strip()
    return t


def _split_args(inner: str) -> list[str]:
    args: list[str] = []
    depth = 0
    in_str = False
    start = 0
    i = 0
    while i < len(inner):
        ch = inner[i]
        if in_str:
            if ch == "'":
                if i + 1 < len(inner) and inner[i + 1] == "'":
                    i += 1
                else:
                    in_str = False
        elif ch == "'":
            in_str = True
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            args.append(inner[start:i].strip())
            start = i + 1
        i += 1
    args.append(inner[start:].strip())
    return args


def _find_port(node: NodeIR, name: str) -> PortIR | None:
    lowered = name.lower()
    return next((p for p in node.ports if p.name.lower() == lowered), None)


class _Tracer:
    def __init__(self, mapping: MappingIR, nodes_by_name: Mapping[str, NodeIR]) -> None:
        self._nodes = nodes_by_name
        self._incoming: dict[tuple[str, str], tuple[str, str]] = {
            (c.to_instance, c.to_field.lower()): (c.from_instance, c.from_field)
            for c in mapping.connectors
        }
        self.steps: list[str] = []
        self._visiting: set[tuple[str, str]] = set()

    def values(self, text: str, node: NodeIR, depth: int = 0) -> set[str]:
        if depth > _MAX_DEPTH:
            raise _Untraceable("the flag expression nests too deeply")
        t = _strip_outer_parens(_strip_comments(text))
        if not t:
            raise _Untraceable("an empty expression gives no flag")
        if _INT_RE.match(t):
            num = str(int(t))
            if num not in FLAG_BY_NUMBER:
                raise _Untraceable(f"{t} is not a row flag (0-3)")
            return {FLAG_BY_NUMBER[num]}
        if t.upper() in DD_CONSTANT_VALUES:
            return {FLAG_BY_NUMBER[DD_CONSTANT_VALUES[t.upper()]]}
        call = _CALL_RE.match(t)
        if call and _matching_paren(t, call.end() - 1) == len(t) - 1:
            return self._call_values(call.group(1).upper(), t[call.end() : -1], node, depth)
        if _IDENT_RE.match(t):
            if t.upper() == "NULL":
                raise _Untraceable("a NULL flag has no defined row operation")
            return self.port_values(node, t, depth + 1)
        raise _Untraceable(f"'{t[:80]}' is not a DD_* constant, 0-3, IIF, DECODE or a port")

    def _call_values(self, fname: str, inner: str, node: NodeIR, depth: int) -> set[str]:
        args = _split_args(inner)
        if fname == "IIF" and len(args) in (2, 3):
            out = self.values(args[1], node, depth + 1)
            # IIF without a false value returns 0 for a numeric true value.
            out |= self.values(args[2], node, depth + 1) if len(args) == 3 else {"INSERT"}
            return out
        if fname == "DECODE" and len(args) >= 3:
            if len(args) % 2 == 1:
                raise _Untraceable("DECODE without a default value can give a NULL flag")
            out = set()
            for result in [*args[2:-1:2], args[-1]]:
                out |= self.values(result, node, depth + 1)
            return out
        raise _Untraceable(f"{fname}() is not IIF or DECODE")

    def port_values(self, node: NodeIR, name: str, depth: int) -> set[str]:
        port = _find_port(node, name)
        if port is None:
            raise _Untraceable(f"'{name}' is not a port of '{node.instance_name}'")
        key = (node.instance_name, port.name.lower())
        if key in self._visiting:
            raise _Untraceable(f"'{node.instance_name}.{port.name}' refers to itself")
        self._visiting.add(key)
        try:
            expr = (port.expression or "").strip()
            if expr and expr.lower() != port.name.lower() and port.port_type != "INPUT":
                self.steps.append(f"{node.instance_name}.{port.name} = {expr[:120]}")
                return self.values(expr, node, depth + 1)
            self.steps.append(f"{node.instance_name}.{port.name}")
            src = self._incoming.get((node.instance_name, port.name.lower()))
            if src is None and port.ref_field:
                return self.port_values(node, port.ref_field, depth + 1)
            if src is None:
                kind = "source column" if node.node_type == "Source Definition" else "port"
                raise _Untraceable(
                    f"the flag comes from {kind} '{node.instance_name}.{port.name}', which has "
                    "no defining expression"
                )
            src_node = self._nodes.get(src[0])
            if src_node is None:
                raise _Untraceable(f"'{src[0]}' is not a node of the mapping")
            out = self.port_values(src_node, src[1], depth + 1)
            default = (port.default_value or "").strip()
            if default and default.upper() != "NULL" and port.port_type != "OUTPUT":
                out |= self.values(default, node, depth + 1)
            return out
        finally:
            self._visiting.discard(key)


def trace_update_strategy_flags(
    mapping: MappingIR,
    node: NodeIR,
    nodes_by_name: Mapping[str, NodeIR],
    expression: str,
) -> FlagTrace:
    """Return every flag `expression` (on Update Strategy `node`) can give a row."""
    if not _strip_comments(expression).strip():
        return FlagTrace(frozenset({"INSERT"}), steps=(f"{node.instance_name}: DD_INSERT",))
    tracer = _Tracer(mapping, nodes_by_name)
    head = f"{node.instance_name}: {' '.join(expression.split())[:120]}"
    try:
        flags = tracer.values(expression, node)
    except _Untraceable as exc:
        return FlagTrace(frozenset(), problem=str(exc), steps=(head, *tracer.steps))
    return FlagTrace(frozenset(flags), steps=(head, *tracer.steps))
