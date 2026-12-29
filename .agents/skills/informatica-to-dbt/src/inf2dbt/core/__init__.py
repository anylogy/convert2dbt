"""Core strict input validation and YAML loading helpers for inf2dbt."""

from __future__ import annotations

from inf2dbt.core.strict_yaml import (
    SUPPORTED_DIALECTS,
    TARGET_DIALECTS,
    DuplicateKeyError,
    load_yaml_strict,
    parse_strict_bool,
    validate_override_usage,
)

__all__ = [
    "SUPPORTED_DIALECTS",
    "TARGET_DIALECTS",
    "DuplicateKeyError",
    "load_yaml_strict",
    "parse_strict_bool",
    "validate_override_usage",
]
