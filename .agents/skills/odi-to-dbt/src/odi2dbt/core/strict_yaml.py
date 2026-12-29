"""Strict YAML loading, CLI boolean/dialect validation, and override-key verification."""

from __future__ import annotations

import re
from collections.abc import Collection, Hashable, Mapping
from pathlib import Path
from typing import Any

import yaml

# The dialects that `--target-dialect` accepts. DuckDB runs the generated SQL locally and in tests.
TARGET_DIALECTS: tuple[str, ...] = ("oracle", "duckdb")

# The dialects that the parser and generator know, for example as the source of a SQL override.
SUPPORTED_DIALECTS: tuple[str, ...] = (
    "oracle",
    "postgres",
    "duckdb",
    "snowflake",
    "bigquery",
    "spark",
    "hive",
    "trino",
    "teradata",
    "tsql",
)

DIALECT_ALIASES: dict[str, str] = {
    "postgresql": "postgres",
    "sqlserver": "tsql",
}

_DIALECT_LOOKUP: dict[str, str] = {
    **{d: d for d in SUPPORTED_DIALECTS},
    **DIALECT_ALIASES,
}

_TRUE_BOOL_VALUES: frozenset[str] = frozenset({"true", "1", "yes", "y"})
_FALSE_BOOL_VALUES: frozenset[str] = frozenset({"false", "0", "no", "n"})


class DuplicateKeyError(ValueError):
    """Raised when a YAML mapping defines the same key more than once at any nesting depth."""


class _StrictMappingMixin:
    """Reject duplicate mapping keys at any nesting depth before constructing mappings."""

    def _check_mapping_duplicates(self, node: yaml.MappingNode) -> None:
        seen_explicit: set[Hashable] = set()
        for key_node, value_node in node.value:
            if key_node.tag == "tag:yaml.org,2002:merge":
                if isinstance(value_node, yaml.MappingNode):
                    self._check_mapping_duplicates(value_node)
                elif isinstance(value_node, yaml.SequenceNode):
                    for subnode in value_node.value:
                        if isinstance(subnode, yaml.MappingNode):
                            self._check_mapping_duplicates(subnode)
                continue
            key = self.construct_object(key_node, deep=True)
            if not isinstance(key, Hashable):
                raise yaml.constructor.ConstructorError(
                    "while constructing a mapping",
                    node.start_mark,
                    "found unhashable key",
                    key_node.start_mark,
                )
            if key in seen_explicit:
                mark = key_node.start_mark
                loc = (
                    f" at line {mark.line + 1}, column {mark.column + 1}"
                    if mark is not None
                    else ""
                )
                raise DuplicateKeyError(f"Duplicate YAML key {key!r}{loc}")
            seen_explicit.add(key)

    def construct_mapping(self, node: yaml.Node, deep: bool = False) -> dict[Any, Any]:
        if isinstance(node, yaml.MappingNode):
            self._check_mapping_duplicates(node)
        return super().construct_mapping(node, deep=deep)


class _StrictSafeLoader(_StrictMappingMixin, yaml.SafeLoader):
    """PyYAML SafeLoader subclass that fails closed on duplicate mapping keys."""


# Text on which libyaml is laxer than, or disagrees with, the Python parser: tabs, byte order
# marks, tags, directives, "?" in flow collections, and "#" right after a block scalar header.
# Such text goes to the Python parser, so the result never depends on which parser is present.
_PYTHON_PARSER_ONLY_RE = re.compile(r"[\t\ufeff!?]|(?:^|\s)%|[|>][-+0-9]*#")

if getattr(yaml, "__with_libyaml__", False) and hasattr(yaml, "CSafeLoader"):

    class _CSafeLoaderStrict(_StrictMappingMixin, yaml.CSafeLoader):
        """libyaml CSafeLoader subclass that fails closed on duplicate mapping keys."""

    _StrictCSafeLoader: type[Any] | None = _CSafeLoaderStrict
else:
    _StrictCSafeLoader = None


def _parse_yaml_strict(source: str) -> Any:
    if (
        _StrictCSafeLoader is not None
        and getattr(yaml, "__with_libyaml__", False)
        and isinstance(source, str)
        and not _PYTHON_PARSER_ONLY_RE.search(source)
    ):
        try:
            return yaml.load(source, Loader=_StrictCSafeLoader)
        except yaml.YAMLError:
            pass
    return yaml.load(source, Loader=_StrictSafeLoader)


def load_yaml_strict(source: Path | str) -> Any:
    """Parse YAML from a Path or string while rejecting duplicate keys at any nesting depth."""
    if isinstance(source, Path):
        text = source.read_text(encoding="utf-8")
        try:
            return _parse_yaml_strict(text)
        except DuplicateKeyError as exc:
            raise DuplicateKeyError(f"{source}: {exc}") from exc
    return _parse_yaml_strict(source)


def normalize_dialect(dialect: str | None) -> str:
    """Return the canonical supported SQL dialect name or raise ValueError."""
    if not isinstance(dialect, str) or not dialect.strip():
        raise ValueError(
            f"Unsupported SQL dialect {dialect!r}; choose one of {', '.join(SUPPORTED_DIALECTS)}."
        )
    key = dialect.strip().lower()
    canonical = _DIALECT_LOOKUP.get(key)
    if canonical is None:
        raise ValueError(
            f"Unsupported SQL dialect '{dialect}'; choose one of {', '.join(SUPPORTED_DIALECTS)}."
        )
    return canonical


def parse_strict_bool(raw: str, *, flag: str) -> bool:
    """Parse canonical true/false CLI values; reject typos (for example 'ture')."""
    if not isinstance(raw, str):
        raise ValueError(
            f"Invalid boolean value for {flag}: {raw!r}; "
            "expected one of true, false, 1, 0, yes, no, y, n."
        )
    token = raw.strip().lower()
    if token in _TRUE_BOOL_VALUES:
        return True
    if token in _FALSE_BOOL_VALUES:
        return False
    raise ValueError(
        f"Invalid boolean value for {flag}: {raw!r}; "
        "expected one of true, false, 1, 0, yes, no, y, n."
    )


def _index_known_components(
    known_components: Collection[str],
) -> tuple[set[str], dict[str, dict[str, str]], dict[tuple[str, str], dict[str, str]]]:
    """Index known component identifiers and detect bare names shared by multiple mappings.

    Accepts bare ``COMP``, ``MAPPING::COMP``, ``FOLDER/MAPPING::COMP``,
    ``MAPPING/COMP``, and ``FOLDER/MAPPING/COMP`` entries.
    """
    valid_keys: set[str] = set()
    mappings_by_bare: dict[str, dict[str, str]] = {}
    artifacts_by_map_comp: dict[tuple[str, str], dict[str, str]] = {}
    seen_map_for_comp: set[tuple[str, str]] = set()

    two_part_entries: list[tuple[str, str]] = []
    for raw in known_components:
        entry = str(raw or "").strip()
        if not entry:
            continue
        entry_l = entry.lower()
        valid_keys.add(entry_l)
        if "::" in entry:
            lhs, comp = entry.split("::", 1)
            lhs_s, comp_s = lhs.strip(), comp.strip()
            if not lhs_s or not comp_s:
                continue
            lhs_l, comp_l = lhs_s.lower(), comp_s.lower()
            valid_keys.add(comp_l)
            if "/" in lhs_s:
                map_l = lhs_l.rsplit("/", 1)[-1]
                valid_keys.add(f"{lhs_l}::{comp_l}")
                valid_keys.add(f"{lhs_l}/{comp_l}")
                valid_keys.add(f"{map_l}::{comp_l}")
                mappings_by_bare.setdefault(comp_l, {}).setdefault(lhs_l, lhs_s)
                artifacts_by_map_comp.setdefault((map_l, comp_l), {}).setdefault(lhs_l, lhs_s)
                seen_map_for_comp.add((comp_l, map_l))
            else:
                valid_keys.add(f"{lhs_l}::{comp_l}")
                two_part_entries.append((lhs_s, comp_s))
        elif "/" in entry:
            parts = [p.strip() for p in entry.split("/") if p.strip()]
            if len(parts) >= 3:
                artifact = "/".join(parts[:-1])
                map_name = parts[-2]
                comp_name = parts[-1]
                art_l, map_l, comp_l = artifact.lower(), map_name.lower(), comp_name.lower()
                valid_keys.add(f"{art_l}/{comp_l}")
                valid_keys.add(f"{art_l}::{comp_l}")
                valid_keys.add(f"{map_l}::{comp_l}")
                valid_keys.add(comp_l)
                mappings_by_bare.setdefault(comp_l, {}).setdefault(art_l, artifact)
                artifacts_by_map_comp.setdefault((map_l, comp_l), {}).setdefault(art_l, artifact)
                seen_map_for_comp.add((comp_l, map_l))
            elif len(parts) == 2:
                map_name, comp_name = parts
                valid_keys.add(f"{map_name.lower()}/{comp_name.lower()}")
                valid_keys.add(f"{map_name.lower()}::{comp_name.lower()}")
                valid_keys.add(comp_name.lower())
                two_part_entries.append((map_name, comp_name))

    for map_name, comp_name in two_part_entries:
        map_l, comp_l = map_name.lower(), comp_name.lower()
        if (comp_l, map_l) not in seen_map_for_comp:
            mappings_by_bare.setdefault(comp_l, {}).setdefault(map_l, map_name)

    return valid_keys, mappings_by_bare, artifacts_by_map_comp


def ambiguous_bare_components(known_components: Collection[str]) -> set[str]:
    """Return lowercased bare component names that appear in more than one mapping."""
    _, mappings_by_bare, _ = _index_known_components(known_components)
    return {comp_l for comp_l, owners in mappings_by_bare.items() if len(owners) > 1}


def _field_value(overrides: Any, name: str, default: Any) -> Any:
    if isinstance(overrides, Mapping):
        return overrides.get(name, default)
    return getattr(overrides, name, default)


def validate_override_usage(
    overrides: Any,
    *,
    known_models: Collection[str] = (),
    known_folders: Collection[str] = (),
    known_dbdnames: Collection[str] = (),
    known_components: Collection[str] = (),
    known_variables: Collection[str] | None = None,
) -> list[str]:
    """Return a list of error strings for unmatched or ambiguous override keys.

    Checks every override section against the known models, folders, ODI models/schemas
    (DBDNAMEs), components, and (when supplied) variables so typos never silently no-op
    and ambiguous bare ``flow_control_acknowledged`` names require ``<mapping>::<component>``.
    """
    errors: list[str] = []

    models_l = {str(x).strip().lower() for x in known_models if x and str(x).strip()}
    folders_l = {str(x).strip().lower() for x in known_folders if x and str(x).strip()}
    dbds_l = {str(x).strip().lower() for x in known_dbdnames if x and str(x).strip()}
    comp_keys_l, mappings_by_bare, artifacts_by_map_comp = _index_known_components(
        known_components
    )

    schema_targets = dbds_l | folders_l
    for section in ("schema_overrides", "schema_mappings"):
        raw_map = _field_value(overrides, section, None)
        if not isinstance(raw_map, Mapping):
            continue
        for raw_key in raw_map:
            key = str(raw_key).strip()
            if not key or key.lower() not in schema_targets:
                errors.append(
                    f"Unmatched override key in {section}: '{raw_key}' does not match any "
                    "known ODI model/schema (DBDNAME) or folder."
                )

    comp_or_model_targets = comp_keys_l | models_l
    for section in (
        "model_name_overrides",
        "layer_overrides",
        "materialization_overrides",
        "unique_key_overrides",
    ):
        raw_map = _field_value(overrides, section, None)
        if not isinstance(raw_map, Mapping):
            continue
        for raw_key in raw_map:
            key = str(raw_key).strip()
            if not key or key.lower() not in comp_or_model_targets:
                errors.append(
                    f"Unmatched override key in {section}: '{raw_key}' does not match any "
                    "known component or model."
                )

    for section in (
        "lookup_tiebreakers",
        "aggregate_overrides",
        "cdc_watermark_overrides",
        "unmapped_column_overrides",
        "type_overrides",
        "scd2_targets",
    ):
        raw_map = _field_value(overrides, section, None)
        if not isinstance(raw_map, Mapping):
            continue
        for raw_key in raw_map:
            key = str(raw_key).strip()
            if not key or key.lower() not in comp_keys_l:
                errors.append(
                    f"Unmatched override key in {section}: '{raw_key}' does not match any "
                    "known component."
                )

    raw_fc = _field_value(overrides, "flow_control_acknowledged", None)
    if raw_fc:
        for raw_entry in raw_fc:
            entry = str(raw_entry or "").strip()
            entry_l = entry.lower()
            if not entry:
                errors.append("Invalid empty entry in flow_control_acknowledged.")
                continue
            if "::" not in entry and "/" not in entry:
                owners = mappings_by_bare.get(entry_l, {})
                if len(owners) > 1:
                    owners_txt = ", ".join(sorted(owners.values()))
                    errors.append(
                        f"Ambiguous flow_control_acknowledged entry '{entry}': matches "
                        f"multiple mappings ({owners_txt}); qualify as '<mapping>::<component>'."
                    )
                elif entry_l not in comp_keys_l:
                    errors.append(
                        f"Unmatched entry in flow_control_acknowledged: '{entry}' does not "
                        "match any known component."
                    )
            else:
                if entry_l not in comp_keys_l:
                    errors.append(
                        f"Unmatched entry in flow_control_acknowledged: '{entry}' does not "
                        "match any known component."
                    )
                elif "::" in entry_l:
                    lhs_l, comp_l = entry_l.split("::", 1)
                    if "/" not in lhs_l:
                        folder_owners = artifacts_by_map_comp.get((lhs_l, comp_l), {})
                        if len(folder_owners) > 1:
                            owners_txt = ", ".join(sorted(folder_owners.values()))
                            errors.append(
                                f"Ambiguous flow_control_acknowledged entry '{entry}': matches "
                                f"multiple folders ({owners_txt}); qualify as "
                                "'<folder>/<mapping>::<component>'."
                            )

    if known_variables is not None:
        vars_l = {
            str(v).strip().lstrip("#:").lower()
            for v in known_variables
            if v and str(v).strip()
        }
        for section in ("var_defaults", "refreshed_var_overrides"):
            raw_map = _field_value(overrides, section, None)
            if not isinstance(raw_map, Mapping):
                continue
            for raw_key in raw_map:
                key = str(raw_key).strip().lstrip("#:").lower()
                if not key or key not in vars_l:
                    errors.append(
                        f"Unmatched override key in {section}: '{raw_key}' does not match "
                        "any known ODI variable."
                    )

    return errors
