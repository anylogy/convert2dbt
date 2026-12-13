"""Property accounting for ODI 12c logical components (port of inf2dbt attribute accounting, #79).

ODI exports a component property (``SnpMapProp``) only when the designer set it, so a property
that is present is itself a setting the converter must honour.
Every property on a component type that the deterministic converter lowers must be read by the
converter or listed here as safe to ignore, with the reason.
Any other property blocks the component with ODI-GEN-007, so a setting the converter does not
know (for example an ordered-join or deduplication option) can never be dropped silently.

This module is the one reviewable table.
To accept a new property, add a rule with the reason it does not change the result, or teach
the converter to reproduce it and mark it ``consumed``.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any


def norm_property_key(name: str) -> str:
    """Return the canonical form of an ODI property name (upper case, ``_`` separators)."""
    return re.sub(r"[\s-]+", "_", name.strip().upper())


Blocks = Callable[[Mapping[str, str]], str | None]


@dataclass(frozen=True)
class PropertyRule:
    """One accounted component property.

    ``consumed`` means the converter reads the property and reproduces it (or blocks on values
    it cannot reproduce). Otherwise the property is safe to ignore for the reason given, unless
    ``blocks_when`` returns a reason for the component's other properties.
    """

    name: str
    consumed: bool
    reason: str
    blocks_when: Blocks | None = None


def _consumed(name: str, reason: str = "Read by the converter.") -> PropertyRule:
    return PropertyRule(norm_property_key(name), True, reason)


def _safe(name: str, reason: str, blocks_when: Blocks | None = None) -> PropertyRule:
    return PropertyRule(norm_property_key(name), False, reason, blocks_when)


_OUTER_JOIN_FLAGS = (
    "LEFT_OUTER_JOIN",
    "RIGHT_OUTER_JOIN",
    "FULL_OUTER_JOIN",
    "CROSS_JOIN",
    "NATURAL_JOIN",
    "IS_LEFT_OUTER",
    "IS_RIGHT_OUTER",
)


def _not_inner_join(props: Mapping[str, str]) -> str | None:
    jtype = props.get("JOIN_TYPE", "").strip().upper().replace("JOIN_TYPE_", "")
    if jtype and jtype != "INNER":
        return f"JOIN_TYPE is '{jtype}'"
    flags = [k for k in _OUTER_JOIN_FLAGS if props.get(k, "").strip().lower() == "true"]
    if flags:
        return f"{', '.join(flags)} is set"
    return None


NTH_INDEX_PROPERTIES = (
    "NTH_ROW_NUMBER",
    "NTH_ROW",
    "NTH_ROW_INDEX",
    "NTH_INDEX",
    "NTH_VALUE",
    "NTH_POSITION",
    "MATCH_ROW_NUMBER",
    "MULTIPLE_MATCH_ROW_NUMBER",
    "MULTIPLE_MATCH_NTH",
    "MATCH_ROW_POSITION",
    "SINGLE_ROW_POSITION",
    "ROW_NUMBER",
    "ROW_INDEX",
    "NTH",
)
"""Row-index property names the LOOKUP NTH policy reads (kept equal to the converter's list)."""

_COMMON = (
    _safe(
        "EXECUTE_ON_HINT",
        "Physical placement hint (source, staging or target); the dbt model runs the same "
        "logic in the target database.",
    ),
    _safe("LAST_COMPONENT_NAME", "Designer bookkeeping."),
    _safe("XMLDiagramSettings", "Diagram layout."),
    _safe("CONVERSION_NEEDED", "Designer bookkeeping."),
)

_JOIN_TYPE_PROPS = (
    _consumed("JOIN_TYPE"),
    *(_consumed(flag) for flag in _OUTER_JOIN_FLAGS),
)

_JOIN_ORDER_REASON = (
    "Order of the inputs in the generated FROM clause, which does not change an inner join; "
    "with an outer join it can choose the preserved side, so it blocks."
)

_RULES: dict[str, tuple[PropertyRule, ...]] = {
    "FILTER": (_consumed("FILTER_CONDITION"),),
    "EXPRESSION": (),
    "DISTINCT": (),
    "SORTER": (_safe("SORTER_CONDITION", "Row order; SQL relations have no order."),),
    "AGGREGATE": (
        _consumed("HAVING"),
    ),
    "JOIN": (
        _consumed("JOIN_CONDITION"),
        *_JOIN_TYPE_PROPS,
        _safe(
            "JOIN_ORDER",
            "User-defined join order number; it has no effect without an ordered-join "
            "option, and such an option is not in this table, so it blocks.",
        ),
        _safe("JOIN_SOURCE_ORDER", _JOIN_ORDER_REASON, blocks_when=_not_inner_join),
    ),
    "LOOKUP": (
        _consumed("LOOKUP_CONDITION"),
        _consumed("JOIN_CONDITION", "Read by the converter when LOOKUP_CONDITION is absent."),
        _consumed("MULTIPLE_MATCH_ROWS"),
        _consumed("NO_MATCH_ROWS"),
        *(
            _consumed(name, "Read by the converter as the NTH multiple-match row index.")
            for name in NTH_INDEX_PROPERTIES
        ),
    ),
    "SET": (_consumed("SET_OPERATION_TYPE"), _consumed("SET_OPERATOR")),
    "DATASET": (_consumed("FILTER_CONDITION"),),
    "REUSABLEMAPPING": (
        _consumed("REUSABLE_MAPPING"),
        _consumed("REUSABLE_MAPPING_NAME"),
        _consumed("REUSABLE_MAPPING_ID"),
        _consumed("REUSABLE_MAPPING_GUID"),
        _consumed("IS_FLATTEN"),
        _consumed("FLATTEN"),
    ),
}
_RULES["SORT"] = _RULES["SORTER"]

_PATTERN_RULES: dict[str, tuple[tuple[re.Pattern[str], PropertyRule], ...]] = {
    "AGGREGATE": (
        (
            re.compile(r"GROUP[\s_-]*BY", re.I),
            PropertyRule(
                "*GROUP_BY*",
                True,
                "Read by the converter, which blocks a manual group-by that is set.",
            ),
        ),
    ),
}
_RULES["REUSABLE_MAPPING"] = _RULES["REUSABLEMAPPING"]

_CP_RULES: dict[str, tuple[PropertyRule, ...]] = {
    "JOIN": (_consumed("JOIN_INPUT_ROLE"),),
    "LOOKUP": (_consumed("JOIN_INPUT_ROLE"), _consumed("LOOKUP_INPUT_ROLE")),
    "SET": (_consumed("SET_OPERATOR"), _consumed("SET_OPERATION_TYPE")),
}

ACCOUNTED_COMPONENT_TYPES = frozenset(_RULES)
"""Component types whose properties are accounted (the types the converter lowers)."""

PROPERTY_RULES: dict[str, dict[str, PropertyRule]] = {
    ctype: {r.name: r for r in (*_COMMON, *rules)} for ctype, rules in _RULES.items()
}
"""Component type -> canonical property name -> rule."""

CP_PROPERTY_RULES: dict[str, dict[str, PropertyRule]] = {
    ctype: {r.name: r for r in _CP_RULES.get(ctype, ())} for ctype in _RULES
}
"""Component type -> canonical connector-point property name -> rule."""


def _is_set(value: Any) -> bool:
    if isinstance(value, Mapping):
        value = value.get("text") or value.get("parsed")
    return value is not None and str(value).strip() != ""


def unaccounted_properties(
    comp_type: str,
    properties: Mapping[str, str],
    property_expressions: Mapping[str, Any] | None = None,
    cp_properties: Mapping[str, Mapping[str, str]] | None = None,
) -> list[str]:
    """Return one message per property the converter neither reproduces nor may ignore.

    Component types outside ``ACCOUNTED_COMPONENT_TYPES`` return an empty list: the converter
    blocks them on their own. Empty property values count as not set.
    """
    ctype = (comp_type or "").strip().upper()
    rules = PROPERTY_RULES.get(ctype)
    if rules is None:
        return []
    props: dict[str, str] = {}
    for key, value in (property_expressions or {}).items():
        if _is_set(value):
            props[norm_property_key(key)] = ""
    for key, value in properties.items():
        if _is_set(value):
            props[norm_property_key(key)] = str(value)
    problems: list[str] = []
    for key in sorted(props):
        rule = rules.get(key) or next(
            (r for pattern, r in _PATTERN_RULES.get(ctype, ()) if pattern.search(key)), None
        )
        if rule is None:
            problems.append(
                f"property {key} is not known to the converter, so it cannot prove the "
                "setting does not change the result"
            )
            continue
        why = rule.blocks_when(props) if rule.blocks_when else None
        if why:
            problems.append(f"property {key} is not reproduced when {why}: {rule.reason}")
    cp_rules = CP_PROPERTY_RULES.get(ctype, {})
    for cp_name in sorted(cp_properties or {}):
        for key, value in sorted((cp_properties or {})[cp_name].items()):
            norm = norm_property_key(key)
            if _is_set(value) and norm not in cp_rules:
                problems.append(
                    f"connector point {cp_name} property {norm} is not known to the converter, "
                    "so it cannot prove the setting does not change the result"
                )
    return problems
