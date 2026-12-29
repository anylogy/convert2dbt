"""Strict YAML loading, CLI boolean/dialect validation, and override usage checks.

All configuration, proposal, reconcile, and schema YAML loaders in inf2dbt route through
``load_yaml_strict`` so duplicate keys fail closed instead of silently keeping the last value.
"""

from __future__ import annotations

import re
from collections.abc import Collection
from pathlib import Path
from typing import Any

import yaml

# The dialects that `--target-dialect` accepts. DuckDB runs the generated SQL locally and in tests.
TARGET_DIALECTS: tuple[str, ...] = ("oracle", "duckdb")

# The dialects that the parser and generator know, for example as the source of a SQL override.
SUPPORTED_DIALECTS: tuple[str, ...] = (
    "postgres",
    "duckdb",
    "oracle",
    "teradata",
    "spark",
    "trino",
    "tsql",
)

_TRUE_BOOL_VALUES: frozenset[str] = frozenset({"true", "1", "yes", "y"})
_FALSE_BOOL_VALUES: frozenset[str] = frozenset({"false", "0", "no", "n"})


class DuplicateKeyError(ValueError):
    """Raised when a YAML mapping contains duplicate keys at any nesting depth."""


class _StrictSafeLoader(yaml.SafeLoader):
    """PyYAML SafeLoader subclass that rejects duplicate keys at any nesting depth."""


def _construct_mapping_strict(
    loader: yaml.constructor.SafeConstructor,
    node: yaml.MappingNode,
    deep: bool = False,
) -> dict[Any, Any]:
    if not isinstance(node, yaml.MappingNode):
        raise yaml.constructor.ConstructorError(
            None,
            None,
            f"expected a mapping node, but found {node.id}",
            node.start_mark,
        )

    # Check explicit mapping keys before flatten_mapping so YAML merge keys (<<) still allow
    # intentional overrides while rejecting any duplicate explicit key in the mapping itself.
    seen_explicit: set[Any] = set()
    for key_node, _value_node in node.value:
        if key_node.tag == "tag:yaml.org,2002:merge":
            continue
        key = loader.construct_object(key_node, deep=True)
        try:
            hash(key)
        except TypeError as exc:
            raise yaml.constructor.ConstructorError(
                "while constructing a mapping",
                node.start_mark,
                f"found unacceptable key ({exc})",
                key_node.start_mark,
            ) from exc
        if key in seen_explicit:
            line = key_node.start_mark.line + 1 if key_node.start_mark else "?"
            col = key_node.start_mark.column + 1 if key_node.start_mark else "?"
            raise DuplicateKeyError(
                f"Duplicate YAML key {key!r} at line {line}, column {col}."
            )
        seen_explicit.add(key)

    return yaml.constructor.SafeConstructor.construct_mapping(loader, node, deep=deep)


_StrictSafeLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
    _construct_mapping_strict,
)

# Text on which libyaml is laxer than, or disagrees with, the Python parser: tabs, byte order
# marks, tags, directives, "?" in flow collections, and "#" right after a block scalar header.
# Such text goes to the Python parser, so the result never depends on which parser is present.
_PYTHON_PARSER_ONLY_RE = re.compile(r"[\t\ufeff!?]|(?:^|\s)%|[|>][-+0-9]*#")

if getattr(yaml, "__with_libyaml__", False) and hasattr(yaml, "CSafeLoader"):

    class _CSafeLoaderStrict(yaml.CSafeLoader):
        """libyaml CSafeLoader subclass that rejects duplicate keys at any nesting depth."""

    _CSafeLoaderStrict.add_constructor(
        yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
        _construct_mapping_strict,
    )
    _StrictCSafeLoader: type[Any] | None = _CSafeLoaderStrict
else:
    _StrictCSafeLoader = None


def load_yaml_strict(source: Path | str) -> Any:
    """Load YAML from a file ``Path`` or YAML text ``str``, rejecting duplicate keys."""
    if isinstance(source, Path):
        text = source.read_text(encoding="utf-8")
        label: str | None = str(source)
    elif isinstance(source, str):
        text = source
        label = None
    else:
        raise TypeError(f"Expected Path or str for YAML source, got {type(source).__name__}")

    try:
        if (
            _StrictCSafeLoader is not None
            and getattr(yaml, "__with_libyaml__", False)
            and not _PYTHON_PARSER_ONLY_RE.search(text)
        ):
            try:
                return yaml.load(text, Loader=_StrictCSafeLoader)
            except yaml.YAMLError:
                pass
        return yaml.load(text, Loader=_StrictSafeLoader)
    except DuplicateKeyError as exc:
        if label is not None:
            raise DuplicateKeyError(f"{label}: {exc}") from exc
        raise


def parse_strict_bool(raw: str, *, flag: str) -> bool:
    """Parse canonical CLI boolean strings and fail closed on typos such as ``ture``."""
    if not isinstance(raw, str):
        raise ValueError(
            f"Invalid boolean value for {flag}: {raw!r}. "
            "Expected one of true/false, 1/0, yes/no, y/n."
        )
    lower = raw.strip().lower()
    if lower in _TRUE_BOOL_VALUES:
        return True
    if lower in _FALSE_BOOL_VALUES:
        return False
    raise ValueError(
        f"Invalid boolean value for {flag}: {raw!r}. "
        "Expected one of true/false, 1/0, yes/no, y/n."
    )


def validate_override_usage(
    overrides: Any,
    *,
    known_models: Collection[str],
    known_folders: Collection[str],
    known_dbdnames: Collection[str],
    known_components: Collection[str],
) -> list[str]:
    """Return error messages for override keys that match no known corpus target.

    Checked sections:
    - ``schema_mappings``: must match a known folder name or source DBDNAME/schema.
    - ``model_name_overrides``: must match a known proposed/default model name.
    - ``layer_overrides``: must match a known model name (before or after matched rename).
    - ``materialization_overrides``: must match a known model name (before or after matched rename).
    - ``session_variants``: must match a known ``<FOLDER>/<mapping>`` component key.
    """
    if overrides is None:
        return []

    errors: list[str] = []
    model_set = set(known_models)
    schema_targets = set(known_folders) | set(known_dbdnames)
    component_set = set(known_components)

    schema_mappings = getattr(overrides, "schema_mappings", None) or {}
    for key in sorted(schema_mappings):
        if key not in schema_targets:
            errors.append(
                f"overrides.schema_mappings key {key!r} matched no known folder or DBDNAME."
            )

    model_name_overrides = getattr(overrides, "model_name_overrides", None) or {}
    matched_renamed: set[str] = set()
    for key in sorted(model_name_overrides):
        if key not in model_set:
            errors.append(
                f"overrides.model_name_overrides key {key!r} matched no proposed model."
            )
        else:
            matched_renamed.add(model_name_overrides[key])

    valid_model_targets = model_set | matched_renamed

    layer_overrides = getattr(overrides, "layer_overrides", None) or {}
    for key in sorted(layer_overrides):
        if key not in valid_model_targets:
            errors.append(
                f"overrides.layer_overrides key {key!r} matched no proposed model."
            )

    materialization_overrides = getattr(overrides, "materialization_overrides", None) or {}
    for key in sorted(materialization_overrides):
        if key not in valid_model_targets:
            errors.append(
                f"overrides.materialization_overrides key {key!r} matched no proposed model."
            )

    session_variants = getattr(overrides, "session_variants", None) or {}
    for key in sorted(session_variants):
        if key not in component_set:
            errors.append(
                f"overrides.session_variants key {key!r} matched no known mapping "
                "(<FOLDER>/<mapping>)."
            )

    return errors
