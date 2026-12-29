"""Session and mapping override resolution helpers (Pre/Post SQL, table/prefix, load flags)."""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from inf2dbt.core.redaction import redact_secrets
from inf2dbt.ingest.attribute_accounting import SEMANTIC_TRANSFORMATION_ATTRIBUTES
from inf2dbt.models.ir import MappingIR, NodeIR

SEMANTIC_SESSION_KEYS: frozenset[str] = frozenset(
    {
        "Treat source rows as",
        "Parameter Filename",
        "Enable Test Load",
        "$Source connection value",
        "$Target connection value",
        "Pre SQL",
        "Post SQL",
    }
)

SEMANTIC_INSTANCE_KEYS: frozenset[str] = SEMANTIC_TRANSFORMATION_ATTRIBUTES | frozenset(
    {
        "Sql Query",
        "User Defined Join",
        "Source Filter",
        "Pre SQL",
        "Post SQL",
        "Lookup Sql Override",
        "Lookup table name",
        "Lookup Source Filter",
        "Truncate target table option",
        "Insert",
        "Update as Update",
        "Update as Insert",
        "Update else Insert",
        "Delete",
        "Update Override",
        "Table Name Prefix",
        "Target Table Name",
        "Source table name",
        "Owner Name",
        "Source filename",
        "Output filename",
        "Lookup source filename",
        "Lookup source file directory",
        "Lookup source filetype",
    }
)

SEMANTIC_NODE_TABLEATTR_KEYS: frozenset[str] = SEMANTIC_TRANSFORMATION_ATTRIBUTES | frozenset(
    {
        "Pre SQL",
        "Post SQL",
        "Table Name Prefix",
        "Target Table Name",
        "Source table name",
        "Owner Name",
        "Update Override",
        "Lookup table name",
        "Lookup Source Filter",
    }
)

_CANONICAL_SESSION_KEYS: dict[str, str] = {
    **{k.lower(): k for k in SEMANTIC_SESSION_KEYS},
    "pre-sql": "Pre SQL",
    "post-sql": "Post SQL",
}

_CANONICAL_INSTANCE_KEYS: dict[str, str] = {
    **{k.lower(): k for k in SEMANTIC_INSTANCE_KEYS},
    "pre-sql": "Pre SQL",
    "post-sql": "Post SQL",
}

_CANONICAL_NODE_TABLEATTR_KEYS: dict[str, str] = {
    **{k.lower(): k for k in SEMANTIC_NODE_TABLEATTR_KEYS},
    "pre-sql": "Pre SQL",
    "post-sql": "Post SQL",
}

_OVERRIDE_PARAM_RE = re.compile(
    r"\$\$[A-Za-z_][A-Za-z0-9_]*"
    r"|\$(?:SourceTableName[A-Za-z0-9_]*|TargetTableName[A-Za-z0-9_]*"
    r"|DBConnection[A-Za-z0-9_]*|Param[A-Za-z0-9_]+|PM[A-Za-z0-9_]+)",
    re.IGNORECASE,
)
_ANY_DOLLAR_TOKEN_RE = re.compile(r"\$\$?[A-Za-z_][A-Za-z0-9_]*")
_SAFE_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_METADATA_PARAM_PREFIX_RE = re.compile(
    r"^\$(?:SourceTableName|TargetTableName|DBConnection)",
    re.IGNORECASE,
)

_SQL_EXPRESSION_ATTR_KEYS: frozenset[str] = frozenset(
    {
        "sql query",
        "user defined join",
        "source filter",
        "filter condition",
        "join condition",
        "lookup condition",
        "lookup sql override",
        "lookup source filter",
        "update strategy expression",
    }
)

_NON_VAR_METADATA_ATTR_KEYS: frozenset[str] = frozenset(
    {
        "source table name",
        "target table name",
        "table name prefix",
        "owner name",
        "lookup table name",
        "source filename",
        "flatfile_reader_command",
        "output filename",
        "lookup source filename",
        "lookup source file directory",
        "lookup source filetype",
        "parameter filename",
        "pre sql",
        "post sql",
        "update override",
        "$source connection value",
        "$target connection value",
    }
)


def canonicalize_session_key(key: str) -> str | None:
    """Return canonical session attribute name if `key` is semantically relevant, else None."""
    return _CANONICAL_SESSION_KEYS.get(key.strip().lower())


def canonicalize_instance_key(key: str) -> str | None:
    """Return canonical instance attribute name if `key` is semantically relevant, else None."""
    return _CANONICAL_INSTANCE_KEYS.get(key.strip().lower())


def value_only_instance_attrs(inst_attrs: dict[str, str]) -> dict[str, str]:
    """Return session ATTRIBUTE overrides that are not semantic keys.

    The normalizer merges these into transformation nodes so the attribute accounting sees
    every session-level setting: a value-independent one (a cache size) passes, an unknown
    one blocks the mapping instead of being dropped.
    """
    return {
        k: v
        for k, v in inst_attrs.items()
        if v.strip()
        and canonicalize_instance_key(k) is None
        and not k.startswith(("connection:", "connection_subtype:", "flatfile_"))
    }


def canonicalize_node_tableattr_key(key: str) -> str | None:
    """Return canonical key for semantic <TABLEATTRIBUTE> on SOURCE/TARGET/INSTANCE."""
    return _CANONICAL_NODE_TABLEATTR_KEYS.get(key.strip().lower())


def get_attr_ci(attrs: dict[str, str], *names: str) -> str:
    """Case-insensitive attribute lookup returning a stripped string value (or '')."""
    if not attrs:
        return ""
    for name in names:
        if name in attrs:
            val = (attrs[name] or "").strip()
            if val:
                return val
    lower_targets = {n.lower() for n in names}
    for k, v in attrs.items():
        if k.strip().lower() in lower_targets:
            val = (v or "").strip()
            if val:
                return val
    return ""


def get_session_override_for_instance(
    mapping: MappingIR, instance_name: str
) -> dict[str, str]:
    """Return session overrides for `instance_name` (exact, case-insensitive, or mapplet dot)."""
    direct = mapping.session_overrides.get(instance_name)
    if direct is not None:
        return direct
    target_lower = instance_name.lower()
    for inst_key, ov in mapping.session_overrides.items():
        if inst_key == "__session__":
            continue
        if inst_key.lower() == target_lower or inst_key.replace(".", "__").lower() == target_lower:
            return ov
    return {}


def merged_node_attrs(mapping: MappingIR, node: NodeIR) -> dict[str, str]:
    """Merge node attributes with session overrides for `node.instance_name`."""
    ov = get_session_override_for_instance(mapping, node.instance_name)
    if not ov:
        return dict(node.attributes)
    merged = dict(node.attributes)
    merged.update(ov)
    return merged


def sanitize_sql_comment(text: str, *, limit: int = 140) -> str:
    """Scrub secrets, collapse whitespace and neutralize comment terminators for SQL comments.

    Every TODO comment and diagnostic excerpt of source SQL goes through here, so a password in
    Pre/Post SQL (IDENTIFIED BY, user/password@host, LOGON) never reaches generated files.
    """
    cleaned = re.sub(r"\s+", " ", redact_secrets(text)).strip().replace("*/", "* /")
    if len(cleaned) <= limit:
        return cleaned
    return cleaned[: limit - 3] + "..."


def substitute_override_params(
    raw: str, mapping: MappingIR
) -> tuple[str, list[str], list[str]]:
    """Substitute statically resolved parameters into a table/schema override value.

    Returns (substituted_text, unresolved_tokens, dynamic_variable_tokens).
    Persisted mapping variables (is_param=False) are reported as dynamic because their
    values change across runs and cannot be frozen statically into a table identifier.
    """
    resolved_lower = {k.strip().lower(): v for k, v in mapping.resolved_params.items()}
    persisted_lower = {v.name.strip().lower() for v in mapping.variables if not v.is_param}
    unresolved: list[str] = []
    dynamic: list[str] = []

    def _replace(match: re.Match[str]) -> str:
        tok = match.group(0)
        key = tok.lower()
        if key in persisted_lower:
            if tok not in dynamic:
                dynamic.append(tok)
            return tok
        val = resolved_lower.get(key)
        if val is None or val.strip() == "":
            if tok not in unresolved:
                unresolved.append(tok)
            return tok
        return val.strip()

    substituted = _OVERRIDE_PARAM_RE.sub(_replace, raw.strip())
    for extra in _ANY_DOLLAR_TOKEN_RE.findall(substituted):
        if extra not in unresolved and extra not in dynamic:
            unresolved.append(extra)
    return substituted, unresolved, dynamic


def _parse_schema_prefix(raw: str) -> tuple[str | None, str | None]:
    """Parse a Table Name Prefix / Owner Name into a single schema identifier or an error."""
    cleaned = raw.strip()
    if cleaned.endswith("."):
        cleaned = cleaned[:-1].strip()
    if not cleaned:
        return None, "is empty after removing trailing '.'"
    if "." in cleaned:
        return (
            None,
            f"uses multi-part qualifier '{cleaned}' (database.schema); dbt sources/models "
            "cannot safely rewrite cross-database prefixes automatically",
        )
    if not _SAFE_SQL_IDENT_RE.match(cleaned):
        return (
            None,
            f"contains unsupported or non-identifier characters ({cleaned!r})",
        )
    return cleaned, None


def _parse_table_ref(raw: str) -> tuple[str | None, str | None, str | None]:
    """Parse a table name override into (schema_or_none, table_or_none, error_or_none)."""
    cleaned = raw.strip()
    if not cleaned:
        return None, None, "is empty"
    parts = [p.strip() for p in cleaned.split(".")]
    if len(parts) > 2 or any(not p for p in parts):
        return (
            None,
            None,
            f"uses unsupported multi-part or malformed table reference {cleaned!r}",
        )
    if len(parts) == 2:
        schema_part, table_part = parts
        if not _SAFE_SQL_IDENT_RE.match(schema_part) or not _SAFE_SQL_IDENT_RE.match(table_part):
            return (
                None,
                None,
                f"contains unsupported or non-identifier characters ({cleaned!r})",
            )
        return schema_part, table_part, None
    table_part = parts[0]
    if not _SAFE_SQL_IDENT_RE.match(table_part):
        return (
            None,
            None,
            f"contains unsupported or non-identifier characters ({cleaned!r})",
        )
    return None, table_part, None


def _sq_associated_sources(mapping: MappingIR, sq_node: NodeIR) -> list[str]:
    assoc = list(sq_node.associated_sources)
    if assoc:
        return assoc
    nodes_by_name = {n.instance_name: n for n in mapping.nodes}
    found: list[str] = []
    for conn in mapping.connectors:
        if conn.to_instance == sq_node.instance_name:
            src_n = nodes_by_name.get(conn.from_instance)
            if src_n is not None and src_n.node_type == "Source Definition":
                if conn.from_instance not in found:
                    found.append(conn.from_instance)
    return found


@dataclass(frozen=True)
class SourceTableResolution:
    """Resolved physical source table & schema for a Source Definition node."""

    effective_table: str
    effective_schema: str | None = None
    has_table_override: bool = False
    has_schema_override: bool = False
    blockers: list[tuple[str, str]] = field(default_factory=list)


def resolve_source_override(mapping: MappingIR, src_node: NodeIR) -> SourceTableResolution:
    """Resolve session Source table name / Table Name Prefix / Owner Name for a source."""
    default_table = src_node.transformation_name
    blockers: list[tuple[str, str]] = []

    table_candidates: list[tuple[str, str]] = []
    prefix_candidates: list[tuple[str, str, str]] = []

    src_attrs = merged_node_attrs(mapping, src_node)
    raw_src_tbl = get_attr_ci(src_attrs, "Source table name")
    if raw_src_tbl:
        table_candidates.append((src_node.instance_name, raw_src_tbl))
    for label in ("Table Name Prefix", "Owner Name"):
        raw_pref = get_attr_ci(src_attrs, label)
        if raw_pref:
            prefix_candidates.append((src_node.instance_name, label, raw_pref))

    for node in mapping.nodes:
        if node.node_type != "Source Qualifier":
            continue
        assoc = _sq_associated_sources(mapping, node)
        if assoc != [src_node.instance_name]:
            continue
        sq_attrs = merged_node_attrs(mapping, node)
        raw_sq_tbl = get_attr_ci(sq_attrs, "Source table name")
        if raw_sq_tbl:
            table_candidates.append((node.instance_name, raw_sq_tbl))
        for label in ("Table Name Prefix", "Owner Name"):
            raw_sq_pref = get_attr_ci(sq_attrs, label)
            if raw_sq_pref:
                prefix_candidates.append((node.instance_name, label, raw_sq_pref))

    if not table_candidates and not prefix_candidates:
        return SourceTableResolution(effective_table=default_table)

    resolved_tables: list[tuple[str, str | None, str]] = []
    for node_name, raw_val in table_candidates:
        sub, unres, dyn = substitute_override_params(raw_val, mapping)
        if dyn:
            blockers.append(
                (
                    node_name,
                    f"Source table name '{raw_val}' references persisted mapping variable(s) "
                    f"{dyn}; dynamic table names cannot be frozen statically in dbt sources.",
                )
            )
            continue
        if unres:
            blockers.append(
                (
                    node_name,
                    f"Source table name '{raw_val}' has unresolved parameter(s) {unres}; "
                    "bind them in a .par/.prm file or confirm the physical source table.",
                )
            )
            continue
        schema_part, table_part, err = _parse_table_ref(sub)
        if err or table_part is None:
            blockers.append(
                (
                    node_name,
                    f"Source table name '{raw_val}' (resolved to '{sub}') {err}.",
                )
            )
            continue
        resolved_tables.append((node_name, schema_part, table_part))

    resolved_prefixes: list[tuple[str, str, str]] = []
    for node_name, label, raw_val in prefix_candidates:
        sub, unres, dyn = substitute_override_params(raw_val, mapping)
        if dyn:
            blockers.append(
                (
                    node_name,
                    f"{label} '{raw_val}' references persisted mapping variable(s) {dyn}; "
                    "dynamic schema prefixes cannot be frozen statically in dbt sources.",
                )
            )
            continue
        if unres:
            blockers.append(
                (
                    node_name,
                    f"{label} '{raw_val}' has unresolved parameter(s) {unres}; "
                    "bind them in a .par/.prm file or confirm the source schema.",
                )
            )
            continue
        schema_part, err = _parse_schema_prefix(sub)
        if err or schema_part is None:
            blockers.append(
                (
                    node_name,
                    f"{label} '{raw_val}' (resolved to '{sub}') {err}.",
                )
            )
            continue
        resolved_prefixes.append((node_name, label, schema_part))

    distinct_tables = {t.lower(): t for _, _, t in resolved_tables}
    if len(distinct_tables) > 1:
        names = ", ".join(sorted(distinct_tables.values()))
        blockers.append(
            (
                src_node.instance_name,
                f"Conflicting Source table name overrides for '{src_node.instance_name}': "
                f"[{names}].",
            )
        )

    schema_sources: list[tuple[str, str]] = [
        (node_name, s) for node_name, s, _ in resolved_tables if s
    ] + [(node_name, s) for node_name, _, s in resolved_prefixes]
    distinct_schemas = {s.lower(): s for _, s in schema_sources}
    if len(distinct_schemas) > 1:
        names = ", ".join(sorted(distinct_schemas.values()))
        blockers.append(
            (
                src_node.instance_name,
                f"Conflicting source schema / Table Name Prefix overrides for "
                f"'{src_node.instance_name}': [{names}].",
            )
        )

    if blockers:
        return SourceTableResolution(
            effective_table=default_table,
            effective_schema=None,
            has_table_override=bool(table_candidates),
            has_schema_override=bool(prefix_candidates),
            blockers=blockers,
        )

    eff_table = resolved_tables[0][2] if resolved_tables else default_table
    eff_schema = schema_sources[0][1] if schema_sources else None
    return SourceTableResolution(
        effective_table=eff_table,
        effective_schema=eff_schema,
        has_table_override=bool(resolved_tables)
        and eff_table.lower() != default_table.lower(),
        has_schema_override=eff_schema is not None,
        blockers=[],
    )


def collect_multi_sq_source_override_blockers(
    mapping: MappingIR, sq_node: NodeIR
) -> list[tuple[str, str]]:
    """Block Source table name / Table Name Prefix set on a multi-source Source Qualifier."""
    assoc = _sq_associated_sources(mapping, sq_node)
    if len(assoc) <= 1:
        return []
    sq_attrs = merged_node_attrs(mapping, sq_node)
    hits: list[tuple[str, str]] = []
    for label in ("Source table name", "Table Name Prefix", "Owner Name"):
        val = get_attr_ci(sq_attrs, label)
        if val:
            hits.append(
                (
                    sq_node.instance_name,
                    f"Multi-source Source Qualifier '{sq_node.instance_name}' sets session "
                    f"{label}={val!r} across {len(assoc)} associated sources ({', '.join(assoc)}); "
                    "cannot determine which source table is overridden.",
                )
            )
    return hits


@dataclass(frozen=True)
class TargetTableResolution:
    """Resolved physical target table & schema for a Target Definition node."""

    effective_table: str
    effective_schema: str | None = None
    has_table_override: bool = False
    has_schema_override: bool = False
    blockers: list[tuple[str, str]] = field(default_factory=list)


def resolve_target_override(mapping: MappingIR, target_node: NodeIR) -> TargetTableResolution:
    """Resolve session Target Table Name / Table Name Prefix / Owner Name for a target.

    A statically resolved bare Target Table Name is honoured as the dbt mart model name
    (avoiding config(alias=...), which INF-VAL-005 forbids). Any Target Table Name Prefix /
    Owner Name / schema-qualified Target Table Name, or any unresolved/dynamic parameter,
    is blocked with INF-GEN-006 because INF-VAL-005 forbids generated models from writing
    outside the profile target schema via config(schema=...) or +schema.
    """
    default_table = target_node.transformation_name
    attrs = merged_node_attrs(mapping, target_node)
    raw_tgt = get_attr_ci(attrs, "Target Table Name")
    raw_prefix = get_attr_ci(attrs, "Table Name Prefix")
    raw_owner = get_attr_ci(attrs, "Owner Name")

    if not raw_tgt and not raw_prefix and not raw_owner:
        return TargetTableResolution(effective_table=default_table)

    blockers: list[tuple[str, str]] = []
    eff_table = default_table
    eff_schema: str | None = None

    if raw_tgt:
        sub, unres, dyn = substitute_override_params(raw_tgt, mapping)
        if dyn:
            blockers.append(
                (
                    target_node.instance_name,
                    f"Target Table Name '{raw_tgt}' references persisted mapping variable(s) "
                    f"{dyn}; dynamic target table names cannot be frozen in a static dbt model.",
                )
            )
        elif unres:
            blockers.append(
                (
                    target_node.instance_name,
                    f"Target Table Name '{raw_tgt}' has unresolved parameter(s) {unres}; "
                    "bind them in a .par/.prm file or confirm the target model name.",
                )
            )
        else:
            schema_part, table_part, err = _parse_table_ref(sub)
            if err or table_part is None:
                blockers.append(
                    (
                        target_node.instance_name,
                        f"Target Table Name '{raw_tgt}' (resolved to '{sub}') {err}.",
                    )
                )
            else:
                eff_table = table_part
                if schema_part:
                    eff_schema = schema_part
                    blockers.append(
                        (
                            target_node.instance_name,
                            f"Target Table Name '{raw_tgt}' specifies target schema "
                            f"'{schema_part}'; generated dbt models cannot emit "
                            "config(schema=...) (INF-VAL-005). "
                            "Configure the target schema in profiles.yml or an approved project "
                            "override before deploying.",
                        )
                    )

    for label, raw_val in (("Table Name Prefix", raw_prefix), ("Owner Name", raw_owner)):
        if not raw_val:
            continue
        sub, unres, dyn = substitute_override_params(raw_val, mapping)
        if dyn:
            blockers.append(
                (
                    target_node.instance_name,
                    f"Target {label} '{raw_val}' references persisted mapping variable(s) {dyn}; "
                    "generated dbt models cannot write to a dynamic target schema (INF-VAL-005).",
                )
            )
        elif unres:
            blockers.append(
                (
                    target_node.instance_name,
                    f"Target {label} '{raw_val}' has unresolved parameter(s) {unres}; "
                    "generated dbt models cannot emit config(schema=...) (INF-VAL-005). "
                    "Configure the target schema in profiles.yml or an approved project override.",
                )
            )
        else:
            schema_part, err = _parse_schema_prefix(sub)
            if schema_part and eff_schema is None:
                eff_schema = schema_part
            detail = f"'{schema_part}'" if schema_part else f"'{sub}' ({err})"
            blockers.append(
                (
                    target_node.instance_name,
                    f"Target {label} {detail} directs writes to a custom schema/prefix; "
                    "generated dbt models cannot emit config(schema=...) or +schema (INF-VAL-005). "
                    "Configure the target schema in profiles.yml or an approved project override.",
                )
            )

    return TargetTableResolution(
        effective_table=eff_table,
        effective_schema=eff_schema,
        has_table_override=bool(raw_tgt) and eff_table.lower() != default_table.lower(),
        has_schema_override=bool(raw_prefix or raw_owner or eff_schema),
        blockers=blockers,
    )


@dataclass(frozen=True)
class LookupTableResolution:
    """Resolved physical table & optional schema for a Lookup Procedure node."""

    effective_table: str
    effective_schema: str | None = None
    blockers: list[tuple[str, str]] = field(default_factory=list)


def resolve_lookup_override(mapping: MappingIR, lkp_node: NodeIR) -> LookupTableResolution:
    """Resolve session Lookup table name / Table Name Prefix / Owner Name for a Lookup."""
    attrs = merged_node_attrs(mapping, lkp_node)
    if get_attr_ci(attrs, "Source Type").strip().lower() in ("flat file", "flatfile"):
        raw_ff = (
            get_attr_ci(attrs, "Lookup source filename")
            or get_attr_ci(attrs, "Lookup table name", "Source table name")
            or lkp_node.transformation_name
        )
        if "$" not in raw_ff:
            return LookupTableResolution(effective_table=raw_ff)
        sub, unres, dyn = substitute_override_params(raw_ff, mapping)
        ff_blockers: list[tuple[str, str]] = []
        if dyn:
            ff_blockers.append(
                (
                    lkp_node.instance_name,
                    f"Lookup source filename '{raw_ff}' references persisted mapping variable(s) "
                    f"{dyn}; dynamic filenames cannot be frozen statically.",
                )
            )
        elif unres:
            ff_blockers.append(
                (
                    lkp_node.instance_name,
                    f"Lookup source filename '{raw_ff}' has unresolved parameter(s) {unres}; "
                    "bind them in a .par/.prm file or confirm the flat file.",
                )
            )
        return LookupTableResolution(
            effective_table=lkp_node.transformation_name if ff_blockers else sub,
            blockers=ff_blockers,
        )
    raw_tbl = get_attr_ci(attrs, "Lookup table name", "Source table name")
    default_tbl = raw_tbl or lkp_node.transformation_name
    raw_prefix = get_attr_ci(attrs, "Table Name Prefix")
    raw_owner = get_attr_ci(attrs, "Owner Name")

    if not raw_prefix and not raw_owner and "$" not in default_tbl:
        if "." in default_tbl:
            parts = [p.strip() for p in default_tbl.split(".") if p.strip()]
            if len(parts) == 2 and all(_SAFE_SQL_IDENT_RE.match(p) for p in parts):
                return LookupTableResolution(effective_table=parts[1], effective_schema=parts[0])
            return LookupTableResolution(effective_table=default_tbl.split(".")[-1].strip())
        return LookupTableResolution(effective_table=default_tbl)

    blockers: list[tuple[str, str]] = []
    eff_table = lkp_node.transformation_name
    schema_from_tbl: str | None = None

    if raw_tbl:
        sub, unres, dyn = substitute_override_params(raw_tbl, mapping)
        if dyn:
            blockers.append(
                (
                    lkp_node.instance_name,
                    f"Lookup table name '{raw_tbl}' references persisted mapping variable(s) "
                    f"{dyn}; dynamic lookup tables cannot be frozen statically.",
                )
            )
        elif unres:
            blockers.append(
                (
                    lkp_node.instance_name,
                    f"Lookup table name '{raw_tbl}' has unresolved parameter(s) {unres}; "
                    "bind them in a .par/.prm file or confirm the lookup table.",
                )
            )
        else:
            schema_part, table_part, err = _parse_table_ref(sub)
            if err or table_part is None:
                blockers.append(
                    (
                        lkp_node.instance_name,
                        f"Lookup table name '{raw_tbl}' (resolved to '{sub}') {err}.",
                    )
                )
            else:
                schema_from_tbl = schema_part
                eff_table = table_part

    prefix_schemas: list[str] = []
    for label, raw_val in (("Table Name Prefix", raw_prefix), ("Owner Name", raw_owner)):
        if not raw_val:
            continue
        sub, unres, dyn = substitute_override_params(raw_val, mapping)
        if dyn:
            blockers.append(
                (
                    lkp_node.instance_name,
                    f"Lookup {label} '{raw_val}' references persisted mapping variable(s) {dyn}.",
                )
            )
        elif unres:
            blockers.append(
                (
                    lkp_node.instance_name,
                    f"Lookup {label} '{raw_val}' has unresolved parameter(s) {unres}.",
                )
            )
        else:
            schema_part, err = _parse_schema_prefix(sub)
            if err or schema_part is None:
                blockers.append(
                    (
                        lkp_node.instance_name,
                        f"Lookup {label} '{raw_val}' (resolved to '{sub}') {err}.",
                    )
                )
            else:
                prefix_schemas.append(schema_part)

    all_schemas = [s for s in (schema_from_tbl, *prefix_schemas) if s]
    distinct_schemas = {s.lower(): s for s in all_schemas}
    if len(distinct_schemas) > 1:
        blockers.append(
            (
                lkp_node.instance_name,
                f"Conflicting lookup schema / Table Name Prefix overrides for "
                f"'{lkp_node.instance_name}': {sorted(distinct_schemas.values())}.",
            )
        )

    eff_schema = all_schemas[0] if (all_schemas and not blockers) else None
    return LookupTableResolution(
        effective_table=eff_table,
        effective_schema=eff_schema,
        blockers=blockers,
    )


@dataclass(frozen=True)
class PrePostSqlItem:
    """One non-empty Pre SQL or Post SQL statement captured on a node or session override."""

    node_name: str
    hook_kind: str
    sql_text: str


def collect_node_pre_post_sql(
    mapping: MappingIR,
    nodes: list[NodeIR],
) -> list[PrePostSqlItem]:
    """Collect all non-empty Pre SQL and Post SQL attributes on the given nodes."""
    items: list[PrePostSqlItem] = []
    seen: set[tuple[str, str]] = set()
    for node in nodes:
        attrs = merged_node_attrs(mapping, node)
        for hook_kind in ("Pre SQL", "Post SQL"):
            val = get_attr_ci(attrs, hook_kind, hook_kind.replace(" ", "-"))
            if val:
                key = (node.instance_name.lower(), hook_kind)
                if key not in seen:
                    seen.add(key)
                    items.append(
                        PrePostSqlItem(
                            node_name=node.instance_name,
                            hook_kind=hook_kind,
                            sql_text=val,
                        )
                    )
    return items


_TRUNCATE_RE = re.compile(
    r"\s*TRUNCATE\s+TABLE\s+([A-Za-z][\w$#]*(?:\.[A-Za-z][\w$#]*)?)"
    r"(?:\s+(?:DROP|REUSE)\s+STORAGE)?\s*;?\s*",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class OwnTableTruncate:
    """A target's Pre SQL that only empties the table the session loads."""

    sql_text: str
    schema: str | None
    schema_confirmed: bool


def own_table_truncate(mapping: MappingIR, target_node: NodeIR) -> OwnTableTruncate | None:
    """Return the target's Pre SQL when it is exactly one TRUNCATE TABLE of that same target.

    Another table, another statement next to it, a parameter or a quoted name is no match, and
    neither is a schema that differs from the one in the session's target override.
    """
    text = get_attr_ci(merged_node_attrs(mapping, target_node), "Pre SQL", "Pre-SQL")
    match = _TRUNCATE_RE.fullmatch(text or "")
    if match is None:
        return None
    schema, _, table = match.group(1).rpartition(".")
    target = resolve_target_override(mapping, target_node)
    if table.lower() != target.effective_table.lower():
        return None
    known = target.effective_schema
    if schema and known and schema.lower() != known.lower():
        return None
    return OwnTableTruncate(
        sql_text=text, schema=schema or None, schema_confirmed=bool(schema and known)
    )


def collect_unattached_session_pre_post_sql(
    mapping: MappingIR,
    already_covered_nodes: set[str],
) -> list[PrePostSqlItem]:
    """Collect Pre/Post SQL in mapping.session_overrides not covered by any lowered node."""
    covered_lower = {n.lower() for n in already_covered_nodes}
    items: list[PrePostSqlItem] = []
    for inst_name, ov in mapping.session_overrides.items():
        if inst_name.lower() in covered_lower:
            continue
        for hook_kind in ("Pre SQL", "Post SQL"):
            val = get_attr_ci(ov, hook_kind, hook_kind.replace(" ", "-"))
            if val:
                items.append(
                    PrePostSqlItem(
                        node_name=inst_name,
                        hook_kind=hook_kind,
                        sql_text=val,
                    )
                )
    return items


def override_only_param_names(mapping: MappingIR) -> set[str]:
    """Return lower-cased dbt var names that are only used in non-SQL session metadata overrides.

    Prevents session parameters like `$SourceTableName`, `$TargetTableName`, `$DBConnection_*`,
    or `$Param*` used exclusively in `Source table name` / `Target Table Name` / `Table Name Prefix`
    from leaking as unused vars in `dbt_project.yml`.
    """
    sql_referenced: set[str] = set()
    metadata_referenced: set[str] = set()

    def _scan_sql(text: str | None) -> None:
        if not text:
            return
        for tok in _OVERRIDE_PARAM_RE.findall(text):
            sql_referenced.add(tok.lstrip("$").lower())

    def _scan_meta(text: str | None) -> None:
        if not text:
            return
        for tok in _OVERRIDE_PARAM_RE.findall(text):
            metadata_referenced.add(tok.lstrip("$").lower())

    for node in mapping.nodes:
        for port in node.ports:
            _scan_sql(port.expression)
            _scan_sql(port.default_value)
        for attr_k, attr_v in node.attributes.items():
            kl = attr_k.strip().lower()
            if kl in _SQL_EXPRESSION_ATTR_KEYS or kl.startswith("group_expression:"):
                _scan_sql(attr_v)
            elif kl in _NON_VAR_METADATA_ATTR_KEYS or kl.startswith("connection:"):
                _scan_meta(attr_v)

    for inst_attrs in mapping.session_overrides.values():
        for attr_k, attr_v in inst_attrs.items():
            kl = attr_k.strip().lower()
            if kl in _SQL_EXPRESSION_ATTR_KEYS or kl.startswith("group_expression:"):
                _scan_sql(attr_v)
            elif kl in _NON_VAR_METADATA_ATTR_KEYS or kl.startswith("connection:"):
                _scan_meta(attr_v)

    for raw_key in mapping.resolved_params:
        if _METADATA_PARAM_PREFIX_RE.match(raw_key.strip()):
            metadata_referenced.add(raw_key.lstrip("$").lower())

    return metadata_referenced - sql_referenced
