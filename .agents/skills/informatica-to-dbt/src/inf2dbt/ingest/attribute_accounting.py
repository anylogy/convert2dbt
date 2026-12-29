"""Attribute accounting for PowerCenter transformations: every setting is consumed or blocked.

PowerCenter stores transformation settings as `<TABLEATTRIBUTE NAME= VALUE=>` (mapping) and
`<ATTRIBUTE>` (session override). A setting that lowering silently ignores can change the
result (a Lookup Source Filter, a case-insensitive join, a persistent lookup cache), so the
converter must account for each one. `ATTRIBUTE_RULES` is the single, reviewable table:

- consumed: lowering reads the attribute and handles (or blocks) every value itself.
- ignored: the value does not change the rows the model produces. `safe_values` lists the
  values that are known to be safe (always including the PowerCenter default); `ANY_VALUE`
  means the attribute is physical only (cache sizes, directories, logging, partitioning) or
  only matters in a mode that is blocked elsewhere. `relevant_when` limits a rule to the case
  where another attribute has a given value (Sorter `Case Sensitive` matters only with
  `Distinct=YES`).

Any attribute that is not in the table, or an ignored attribute with a value outside its safe
values, is unaccounted: the converter blocks the mapping (INF-GEN-006). An empty value counts
as "not set". Attribute names compare case-insensitively.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

ACCOUNTED_NODE_TYPES: frozenset[str] = frozenset(
    {
        "Source Qualifier",
        "Expression",
        "Filter",
        "Router",
        "Aggregator",
        "Sorter",
        "Rank",
        "Joiner",
        "Lookup Procedure",
        "Update Strategy",
    }
)

INTERNAL_ATTRIBUTE_KEYS: frozenset[str] = frozenset(
    {
        "template_name",
        "template_id",
        "shortcut_ref",
        "resolved_from_shortcut",
        "dbdname",
        "database_type",
        "owner_name",
        "constraint",
        "inlined_from_mapplet",
        "mapplet_folder",
        "mapplet_reuse_count",
        "mapplet_dbt_candidate",
    }
)
INTERNAL_ATTRIBUTE_PREFIXES: tuple[str, ...] = (
    "field_dependency_conflict:",
    "group_expression:",
    "group_type:",
    "group_order:",
    "connection:",
    "connection_subtype:",
    "flatfile_",
    "scd2_",
    "command:",
)

ANY_VALUE: None = None


def normalize_value(value: str | None) -> str:
    """Compare attribute values case- and whitespace-insensitively."""
    return " ".join((value or "").split()).upper()


@dataclass(frozen=True)
class AttributeRule:
    name: str
    default: str
    consumed: bool
    reason: str
    safe_values: frozenset[str] | None = frozenset()
    relevant_when: tuple[str, str] | None = None


def _consumed(name: str, default: str, reason: str) -> AttributeRule:
    return AttributeRule(name, default, True, reason, safe_values=ANY_VALUE)


def _safe_default(
    name: str,
    default: str,
    reason: str,
    *,
    also_safe: tuple[str, ...] = (),
    relevant_when: tuple[str, str] | None = None,
) -> AttributeRule:
    values = frozenset(normalize_value(v) for v in (default, *also_safe))
    return AttributeRule(name, default, False, reason, values, relevant_when)


def _any_value(name: str, default: str, reason: str) -> AttributeRule:
    return AttributeRule(name, default, False, reason, safe_values=ANY_VALUE)


_LOGGING = "Session log detail only."
_PHYSICAL = "Physical resource setting (memory, disk or file location) only."
_ORDER_ONLY = (
    "Changes only row order, which a dbt relation does not have; order-dependent logic "
    "(stateful variables, last-row Aggregator ports) is blocked where it is lowered."
)
_SCOPE = (
    "Other scopes (Transaction, Row) process each commit or row on its own, which a set-based "
    "model does not reproduce."
)

_COMMON = (_any_value("Tracing Level", "Normal", _LOGGING),)

_SOURCE_QUALIFIER = (
    _consumed("Sql Query", "", "Transpiled SQL override (blocks when it cannot be transpiled)."),
    _consumed("User Defined Join", "", "Applied as the join condition of the sources."),
    _consumed("Source Filter", "", "Transpiled and applied as WHERE (blocks otherwise)."),
    _consumed("Select Distinct", "NO", "YES emits SELECT DISTINCT."),
    _consumed("Pre SQL", "", "Blocked: SQL that runs before the read."),
    _consumed("Post SQL", "", "Blocked: SQL that runs after the read."),
    _consumed("Source table name", "", "Session table override, resolved into the source."),
    _consumed("Owner Name", "", "Session schema override, resolved into the source."),
    _consumed("Table Name Prefix", "", "Session schema override, resolved into the source."),
    _any_value("Number Of Sorted Ports", "0", _ORDER_ONLY),
    _any_value("Output is deterministic", "NO", "Recovery hint only."),
    _any_value("Output is repeatable", "Never", "Recovery hint only."),
    _any_value("Is Partitionable", "NO", "Partitioning only."),
)

_EXPRESSION: tuple[AttributeRule, ...] = ()

_FILTER = (_consumed("Filter Condition", "TRUE", "Translated and applied as WHERE."),)

_ROUTER: tuple[AttributeRule, ...] = ()

_AGGREGATOR = (
    _safe_default(
        "Sorted Input",
        "NO",
        "With YES PowerCenter trusts that the input is sorted on the group-by ports and gives "
        "unexpected groups when it is not; the converter cannot prove the sort.",
    ),
    _safe_default("Transformation Scope", "All Input", _SCOPE),
    _any_value("Aggregator Data Cache Size", "Auto", _PHYSICAL),
    _any_value("Aggregator Index Cache Size", "Auto", _PHYSICAL),
    _any_value("Cache Directory", "$PMCacheDir", _PHYSICAL),
)

_SORTER = (
    _consumed("Distinct", "NO", "YES emits SELECT DISTINCT."),
    _safe_default(
        "Case Sensitive",
        "YES",
        "NO makes Distinct compare strings case-insensitively.",
        relevant_when=("Distinct", "YES"),
    ),
    _any_value("Null Treated Low", "NO", _ORDER_ONLY),
    _any_value("Partitioning", "Order records for individual partitions", _ORDER_ONLY),
    _safe_default("Merge Only", "NO", "Unverified mode; only the default is known to be safe."),
    _safe_default("Transformation Scope", "All Input", _SCOPE),
    _any_value("Sorter Cache Size", "Auto", _PHYSICAL),
    _any_value("Work Directory", "$PMTempDir", _PHYSICAL),
)

_RANK = (
    _consumed("Number of Ranks", "1", "Filters rankindex <= N (blocks invalid values)."),
    _consumed("Top/Bottom", "Top", "Rank order direction (blocks unknown values)."),
    _consumed("Rank Port", "", "Fallback rank port when no port is marked."),
    _consumed(
        "Case Sensitive String Comparison",
        "YES",
        "NO ranks string ports with lower() (both spellings are read).",
    ),
    _consumed(
        "Case-Sensitive String Comparison",
        "YES",
        "NO ranks string ports with lower() (both spellings are read).",
    ),
    _safe_default("Transformation Scope", "All Input", _SCOPE),
    _any_value("Rank Data Cache Size", "Auto", _PHYSICAL),
    _any_value("Rank Index Cache Size", "Auto", _PHYSICAL),
    _any_value("Cache Directory", "$PMCacheDir", _PHYSICAL),
)

_JOINER = (
    _consumed("Join Type", "Normal Join", "Lowered to the matching SQL join (blocks others)."),
    _consumed("Join Condition", "", "Translated into the ON clause."),
    _safe_default(
        "Case Sensitive String Comparison",
        "YES",
        "NO joins string keys case-insensitively, which an SQL equality join does not.",
    ),
    _any_value(
        "Sorted Input",
        "NO",
        "Performance option: PowerCenter fails the session when the input is not sorted, "
        "so a successful legacy run joined the same rows.",
    ),
    _any_value("Master Sort Order", "Auto", "Only used with Sorted Input; see Sorted Input."),
    _any_value("Null ordering in master", "Null Is Highest Value", _ORDER_ONLY),
    _any_value("Null ordering in detail", "Null Is Highest Value", _ORDER_ONLY),
    _safe_default("Transformation Scope", "All Input", _SCOPE),
    _any_value("Joiner Data Cache Size", "Auto", _PHYSICAL),
    _any_value("Joiner Index Cache Size", "Auto", _PHYSICAL),
    _any_value("Cache Directory", "$PMCacheDir", _PHYSICAL),
)

_DYNAMIC_ONLY = "Only used by a dynamic lookup cache, which is blocked."
_FLAT_FILE_ONLY = (
    "Only used by flat-file or pipeline lookups; a Source Type other than Database blocks."
)

_LOOKUP = (
    _consumed("Lookup Sql Override", "", "Transpiled lookup query (blocks when it cannot be)."),
    _consumed("Lookup table name", "", "Resolved to source()/ref() (session overrides too)."),
    _consumed("Source table name", "", "Alias of Lookup table name in session overrides."),
    _consumed("Owner Name", "", "Session schema override of the lookup table."),
    _consumed("Table Name Prefix", "", "Session schema override of the lookup table."),
    _consumed("Lookup Source Filter", "", "Transpiled and applied as WHERE (blocks otherwise)."),
    _consumed("Lookup caching enabled", "YES", "Cached lookups match NULL keys; uncached do not."),
    _consumed(
        "Lookup policy on multiple match", "Use Any Value", "Lowered per policy (blocks others)."
    ),
    _consumed("Lookup condition", "", "Translated into the join condition."),
    _consumed("Dynamic Lookup Cache", "NO", "YES blocks."),
    _safe_default(
        "Source Type",
        "Database",
        "Lowering reads a relational table/query ('Database') or a delimited flat-file seed "
        "('Flat File'); pipeline/other source types block.",
        also_safe=("Flat File",),
    ),
    _consumed(
        "Lookup source filename",
        "",
        "Resolved to seed name for delimited flat-file lookups.",
    ),
    _any_value(
        "Lookup source file directory",
        "$PMSourceFileDir\\",
        "Physical server directory on Informatica; dbt seeds live under seeds/.",
    ),
    _safe_default(
        "Lookup source filetype",
        "Direct",
        "Indirect reads a file-of-filenames list, not a single static CSV.",
        relevant_when=("Source Type", "Flat File"),
    ),
    _safe_default(
        "Lookup cache persistent",
        "NO",
        "YES reuses a cache file from an earlier run, which can be stale.",
    ),
    _safe_default("Lookup source is static", "NO", "Unverified mode; only NO is known safe."),
    _safe_default("Lookup cache initialize", "NO", "Unverified mode; only NO is known safe."),
    _safe_default("Recache if Stale", "NO", "Unverified mode; only NO is known safe."),
    _safe_default(
        "Subsecond Precision",
        "6",
        "Another precision truncates datetime values in the lookup cache.",
    ),
    _any_value(
        "Connection Information",
        "$Source",
        "The lookup relation is resolved by table name through sources.yml or ref(); the "
        "database behind each source is set in the dbt profile and sources.",
    ),
    _any_value("Re-cache from lookup source", "NO", "Only used with a persistent cache."),
    _any_value("Cache File Name Prefix", "", "Only names the persistent cache file."),
    _any_value("Pre-build lookup cache", "Auto", "Cache build timing only."),
    _any_value("Lookup cache directory name", "$PMCacheDir", _PHYSICAL),
    _any_value("Lookup Data Cache Size", "Auto", _PHYSICAL),
    _any_value("Lookup Index Cache Size", "Auto", _PHYSICAL),
    _safe_default(
        "Case Sensitive String Comparison",
        "YES",
        "NO joins flat-file lookup string keys case-insensitively, which SQL '=' does not.",
        relevant_when=("Source Type", "Flat File"),
    ),
    _any_value("Null ordering", "Null Is Highest Value", _FLAT_FILE_ONLY),
    _any_value("Sorted Input", "NO", _FLAT_FILE_ONLY),
    _any_value("Datetime Format", "", _FLAT_FILE_ONLY),
    _safe_default(
        "Thousand Separator",
        "None",
        "Non-None thousand separators in flat-file CSV columns are not parsed by dbt seeds.",
        relevant_when=("Source Type", "Flat File"),
    ),
    _safe_default(
        "Decimal Separator",
        ".",
        "Non-dot decimal separators in flat-file CSV columns are not parsed by dbt seeds.",
        relevant_when=("Source Type", "Flat File"),
    ),
    _any_value("Insert Else Update", "NO", _DYNAMIC_ONLY),
    _any_value("Update Else Insert", "NO", _DYNAMIC_ONLY),
    _any_value("Output Old Value On Update", "NO", _DYNAMIC_ONLY),
    _any_value("Synchronize Dynamic Cache", "NO", _DYNAMIC_ONLY),
    _any_value("Update Dynamic Cache Condition", "TRUE", _DYNAMIC_ONLY),
)

_UPDATE_STRATEGY = (
    _consumed(
        "Update Strategy Expression",
        "DD_INSERT",
        "Row flags traced to their source expression in data-driven sessions (blocks otherwise).",
    ),
    _any_value(
        "Forward Rejected Rows",
        "YES",
        "Only decides whether rejected rows go to the reject file; they are never loaded.",
    ),
)

_RULES_BY_TYPE: dict[str, tuple[AttributeRule, ...]] = {
    "Source Qualifier": _SOURCE_QUALIFIER,
    "Expression": _EXPRESSION,
    "Filter": _FILTER,
    "Router": _ROUTER,
    "Aggregator": _AGGREGATOR,
    "Sorter": _SORTER,
    "Rank": _RANK,
    "Joiner": _JOINER,
    "Lookup Procedure": _LOOKUP,
    "Update Strategy": _UPDATE_STRATEGY,
}

ATTRIBUTE_RULES: dict[str, dict[str, AttributeRule]] = {
    node_type: {r.name.lower(): r for r in (*_COMMON, *rules)}
    for node_type, rules in _RULES_BY_TYPE.items()
}

SEMANTIC_TRANSFORMATION_ATTRIBUTES: frozenset[str] = frozenset(
    rule.name
    for rules in ATTRIBUTE_RULES.values()
    for rule in rules.values()
    if rule.consumed or rule.safe_values is not ANY_VALUE
)


def _is_internal(key: str) -> bool:
    lowered = key.strip().lower()
    return lowered in INTERNAL_ATTRIBUTE_KEYS or lowered.startswith(INTERNAL_ATTRIBUTE_PREFIXES)


def unaccounted_attributes(node_type: str, attributes: Mapping[str, str]) -> list[str]:
    """Return one problem per attribute that lowering neither consumes nor may ignore."""
    rules = ATTRIBUTE_RULES.get(node_type)
    if rules is None:
        return []
    values_lower = {k.strip().lower(): normalize_value(v) for k, v in attributes.items()}
    problems: list[str] = []
    for key, raw in attributes.items():
        value = normalize_value(raw)
        if not value or _is_internal(key):
            continue
        rule = rules.get(key.strip().lower())
        if rule is None:
            problems.append(
                f"{node_type} attribute '{key.strip()}' = '{raw.strip()[:80]}' is not known to "
                "the converter, so it cannot prove the setting does not change the result."
            )
            continue
        if rule.consumed or rule.safe_values is ANY_VALUE or value in rule.safe_values:
            continue
        if rule.relevant_when is not None:
            other, other_value = rule.relevant_when
            if values_lower.get(other.lower(), "") != normalize_value(other_value):
                continue
        problems.append(
            f"{node_type} attribute '{rule.name}' = '{raw.strip()[:80]}' is not reproduced "
            f"(only '{rule.default}' is known to be safe): {rule.reason}"
        )
    return problems
