"""Rewrite a mapping that loads an SCD Type 2 table into the rows a dbt snapshot needs.

The ODI Slowly Changing Dimension IKM compares the mapping's rows with the target, closes the old
version and inserts a new one. A dbt snapshot does the same. It only needs the natural key and
the tracked columns, so ``scd2_input_mapping`` keeps those of a target recorded in
``overrides.yml`` ``scd2_targets``; ODI fills the other columns itself.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

from odi2dbt.core.scd2 import Scd2Target, layout_problems
from odi2dbt.models.ir import AttributeIR, ComponentIR, MappingIR

# SnpCol.ScdColType codes, and the long names used in hand-written IR. Any other value stays
# unknown: the reviewer decides the column's role.
_ROLES = {
    "SK": "surrogate_key",
    "SURROGATE_KEY": "surrogate_key",
    "NK": "natural_key",
    "NATURAL_KEY": "natural_key",
    "IR": "tracked",
    "ADD_ROW_ON_CHANGE": "tracked",
    "CR": "current_flag",
    "CURRENT_RECORD_FLAG": "current_flag",
    "ST": "valid_from",
    "START_TIMESTAMP": "valid_from",
    "ET": "valid_to",
    "END_TIMESTAMP": "valid_to",
}
_ORDER = ("natural_key", "tracked", "valid_from", "valid_to", "current_flag", "surrogate_key")


def scd_role(attr: AttributeIR) -> str | None:
    """Return the scd2_targets role that the ODI column definition declares, if it is known."""
    return _ROLES.get((attr.scd_behavior or "").strip().upper())


def columns_with_role(target: ComponentIR, role: str) -> list[str]:
    return [a.name for a in target.attributes if scd_role(a) == role]


def suggested_roles(target: ComponentIR) -> str:
    """Describe the roles in the ODI model, as a start for the reviewer's entry."""
    parts = [f"{r}: {', '.join(cols)}" for r in _ORDER if (cols := columns_with_role(target, r))]
    rest = [a.name for a in target.attributes if scd_role(a) is None]
    if rest:
        parts.append(f"no known role: {', '.join(rest)}")
    return "; ".join(parts)


def entry_problems(entry: Scd2Target, target: ComponentIR) -> list[str]:
    """Return why the entry does not fit the target, or contradicts the ODI model."""
    problems = layout_problems(entry, [a.name for a in target.attributes])
    recorded = {c.lower(): "natural_key" for c in entry.natural_key}
    recorded |= {c.lower(): "tracked" for c in entry.tracked}
    for role in _ORDER[2:]:
        column = getattr(entry, role)
        if column:
            recorded[column.lower()] = role
    for attr in target.attributes:
        declared, given = scd_role(attr), recorded.get(attr.name.lower())
        if declared and given and declared != given:
            problems.append(f"records {attr.name} as {given}, but the ODI model says {declared}")
    return problems


def _still_applies(constraint: dict[str, Any], target: ComponentIR, keep: set[str]) -> bool:
    """True for a foreign key or check that uses kept columns only."""
    if constraint.get("type") == "FK":
        return {str(c).lower() for c in constraint.get("columns") or []} <= keep
    if constraint.get("type") != "CHECK":
        return False
    words = {w.lower() for w in re.findall(r"[\w$#]+", str(constraint.get("expression") or ""))}
    return not words & ({a.name.lower() for a in target.attributes} - keep)


def _input_target(target: ComponentIR, entry: Scd2Target) -> ComponentIR:
    keep = {c.lower() for c in entry.input_columns()}
    key = {c.lower() for c in entry.natural_key}
    attributes = [
        a.model_copy(update={"is_pk": a.name.lower() in key, "is_uk": False})
        for a in target.attributes
        if a.name.lower() in keep
    ]
    constraints = [
        {
            "name": "SCD2_NATURAL_KEY",
            "type": "PK",
            "columns": [a.name for a in attributes if a.is_pk],
        },
        *(c for c in target.constraints if _still_applies(c, target, keep)),
    ]
    return target.model_copy(update={"attributes": attributes, "constraints": constraints})


def scd2_input_mapping(
    mapping: MappingIR, entry_of: Callable[[ComponentIR], Scd2Target | None]
) -> MappingIR:
    """Keep only the snapshot's input columns on recorded targets. Raise on an unusable entry."""
    components: list[ComponentIR] = []
    changed = False
    for comp in mapping.components:
        entry = entry_of(comp) if comp.role == "TARGET" else None
        if entry is not None:
            problems = entry_problems(entry, comp)
            if problems:
                raise ValueError(
                    f"overrides.scd2_targets for '{mapping.mapping_name}::{comp.name}': "
                    + "; ".join(problems)
                )
            comp = _input_target(comp, entry)
            changed = True
        components.append(comp)
    return mapping.model_copy(update={"components": components}) if changed else mapping
