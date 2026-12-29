"""Shared strict-input and naming primitives for odi2dbt."""

from __future__ import annotations

from odi2dbt.core.naming import (
    NameCollisionError,
    NameRegistry,
    ascii_fold,
    slugify_part,
    stable_stem,
)
from odi2dbt.core.strict_yaml import (
    DIALECT_ALIASES,
    SUPPORTED_DIALECTS,
    TARGET_DIALECTS,
    DuplicateKeyError,
    ambiguous_bare_components,
    load_yaml_strict,
    normalize_dialect,
    parse_strict_bool,
    validate_override_usage,
)

__all__ = [
    "DIALECT_ALIASES",
    "SUPPORTED_DIALECTS",
    "TARGET_DIALECTS",
    "DuplicateKeyError",
    "NameCollisionError",
    "NameRegistry",
    "ambiguous_bare_components",
    "ascii_fold",
    "load_yaml_strict",
    "normalize_dialect",
    "parse_strict_bool",
    "slugify_part",
    "stable_stem",
    "validate_override_usage",
]
