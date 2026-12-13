"""Classification, naming, and SQL/Jinja helpers for reusable PowerCenter mapplets.

Supports two dbt targets for mapplets reused across 2+ mappings:
1. Shared dbt intermediate model (`models/intermediate/shared/int_mplt_<slug>.sql`) for:
   - Source-bearing mapplets (no Input Transformation; internal Source Definition / SQ), and
   - Input-driven tabular mapplets where every caller feeds the exact same canonical source
     table and column bindings with zero bypassed columns.
2. Shared dbt Jinja macro (`macros/mapplets/mplt_<slug>.sql`) for:
   - Expression-only mapplets (Input -> Expression(s) -> Output), and
   - Input-driven tabular mapplets whose callers pass differing sources, intermediate CTEs,
     column bindings, or bypassed columns.

Unsupported mapplet constructs (missing IR, cycles, multiple input/output groups, stateful
LOCAL VARIABLEs, unsupported transformations such as Normalizer/Sequence/Java, Pre/Post SQL,
conflicting per-instance session overrides) fail closed with INF-GEN-006.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Literal

from inf2dbt.analyze.graph import MappingGraph, detect_stateful_local_variables
from inf2dbt.core.naming import stable_stem
from inf2dbt.ingest.session_overrides import (
    collect_node_pre_post_sql,
    get_attr_ci,
    merged_node_attrs,
    resolve_source_override,
)
from inf2dbt.models.config import OverridesConfig
from inf2dbt.models.ir import MappingIR, MappletIR, NodeIR

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_NON_IDENT_RE = re.compile(r"[^a-zA-Z0-9_]+")
_SET_VARIABLE_RE = re.compile(
    r"\bSET(?:MAX|MIN|COUNT)?VARIABLE\s*\(\s*\$\$([A-Za-z_][A-Za-z0-9_]*)",
    re.IGNORECASE,
)

MAPPLET_SUPPORTED_INTERNAL_TYPES = frozenset(
    {
        "Source Definition",
        "Source Qualifier",
        "Expression",
        "Filter",
        "Router",
        "Aggregator",
        "Sorter",
        "Rank",
        "Joiner",
        "Lookup Procedure",
        "Union",
        "Union Transformation",
    }
)

_ROW_PRESERVING_INTERNAL_TYPES = frozenset(
    {
        "Expression",
        "Filter",
        "Lookup Procedure",
        "Sorter",
        "Router",
    }
)

_DBT_RESERVED_NAMES = frozenset(
    {
        "ref",
        "source",
        "var",
        "config",
        "is_incremental",
        "this",
        "target",
        "run_started_at",
        "invocation_id",
        "execute",
        "adapter",
        "api",
        "audit_helper",
        "audit_helper_ext",
        "builtins",
        "codegen",
        "context",
        "dbt",
        "dbt_date",
        "dbt_expectations",
        "dbt_utils",
        "env_var",
        "exceptions",
        "graph",
        "load_result",
        "log",
        "modules",
        "return",
        "run_query",
        "statement",
        "store_result",
    }
)

_FORBIDDEN_MACRO_ARG_NAMES = frozenset(
    _DBT_RESERVED_NAMES
    | {
        "input_cte",
        "passthrough_cols",
        "loop",
        "varargs",
        "kwargs",
        "true",
        "false",
        "none",
        "and",
        "or",
        "not",
        "in",
        "is",
    }
)

_SQL_CLAUSE_KEYWORDS = frozenset(
    {
        "where",
        "group",
        "order",
        "having",
        "qualify",
        "union",
        "intersect",
        "except",
        "left",
        "right",
        "inner",
        "full",
        "outer",
        "cross",
        "join",
        "on",
        "using",
        "limit",
        "fetch",
        "offset",
        "set",
        "as",
        "and",
        "or",
        "when",
        "then",
        "else",
        "end",
    }
)

MappletTargetKind = Literal["model", "macro", "unsupported"]
MappletMode = Literal[
    "source_model",
    "shared_source_model",
    "expression_macro",
    "tabular_macro",
    "unsupported",
]


def _slugify(name: str) -> str:
    cleaned = _NON_ALNUM_RE.sub("_", name.strip().lower()).strip("_")
    return cleaned or "unnamed"


def _source_system_slug(node: NodeIR, folder_name: str, overrides: OverridesConfig) -> str:
    dbd = node.attributes.get("dbdname", "").strip()
    if dbd and dbd in overrides.schema_mappings:
        return _slugify(overrides.schema_mappings[dbd])
    if dbd:
        base = _slugify(dbd)
        for suffix in ("_database", "_db", "_src"):
            if base.endswith(suffix) and len(base) > len(suffix):
                base = base[: -len(suffix)]
        return base
    return _slugify(folder_name)


def mapplet_base_slug(name: str) -> str:
    """Strip redundant mplt_/mpl_ prefix before composing int_mplt_* or mplt_* names."""
    s = _slugify(name)
    for prefix in ("mplt_", "mpl_"):
        if s.startswith(prefix) and len(s) > len(prefix):
            return s[len(prefix) :]
    return s


def mapplet_name_collisions(mapplets: Sequence[MappletIR]) -> set[str]:
    """Return lowercase mapplet names whose base slug collides across folders or raw names."""
    owners_by_slug: dict[str, set[tuple[str, str]]] = {}
    for mp in mapplets:
        owners_by_slug.setdefault(mapplet_base_slug(mp.mapplet_name), set()).add(
            (mp.folder_name, mp.mapplet_name)
        )
    colliding_names: set[str] = set()
    for owners in owners_by_slug.values():
        if len(owners) > 1:
            for _folder, raw_name in owners:
                colliding_names.add(raw_name.lower())
    return colliding_names


def mapplet_hash_collisions(mapplets: Sequence[MappletIR]) -> set[tuple[str, str]]:
    """Return ``(folder_lower, name_lower)`` pairs that still collide after folder prefixing."""
    owners_by_folder_slug: dict[tuple[str, str], set[tuple[str, str]]] = {}
    for mp in mapplets:
        key = (_slugify(mp.folder_name), mapplet_base_slug(mp.mapplet_name))
        owners_by_folder_slug.setdefault(key, set()).add((mp.folder_name, mp.mapplet_name))
    colliding: set[tuple[str, str]] = set()
    for owners in owners_by_folder_slug.values():
        if len(owners) > 1:
            for folder, raw_name in owners:
                colliding.add((folder.lower(), raw_name.lower()))
    return colliding


def mapplet_default_model_name(
    mapplet_name: str,
    *,
    kind: Literal["model", "macro"],
    folder_prefix: str | None = None,
    disambiguate_hash: bool = False,
) -> str:
    """Build the default dbt model (`int_mplt_*`) or macro (`mplt_*`) name for a mapplet."""
    base = mapplet_base_slug(mapplet_name)
    if folder_prefix:
        base = f"{_slugify(folder_prefix)}__{base}"
    if disambiguate_hash:
        digest = stable_stem(folder_prefix or "", mapplet_name).rsplit("__", 1)[-1]
        base = f"{base}__{digest}"
    if kind == "macro":
        return safe_macro_name(f"mplt_{base}")
    return f"int_mplt_{base}"


def safe_macro_name(name: str) -> str:
    """Return a valid, allowlist-safe Jinja macro identifier."""
    cleaned = _NON_IDENT_RE.sub("_", name.strip().lower()).strip("_") or "mplt_macro"
    if cleaned[0].isdigit() or cleaned.startswith("_") or cleaned in _DBT_RESERVED_NAMES:
        cleaned = f"mplt_{cleaned}"
    return cleaned


def safe_macro_arg_name(port_name: str, used: set[str] | None = None) -> str:
    """Return a valid, non-reserved Jinja macro parameter name for a mapplet input port."""
    cleaned = _NON_IDENT_RE.sub("_", port_name.strip().lower()).strip("_") or "port"
    if cleaned[0].isdigit() or cleaned.startswith("_") or cleaned in _FORBIDDEN_MACRO_ARG_NAMES:
        cleaned = f"in_{cleaned}"
    if cleaned in _FORBIDDEN_MACRO_ARG_NAMES:
        cleaned = f"p_{cleaned}"
    if used is not None:
        base = cleaned
        idx = 2
        while cleaned in used:
            cleaned = f"{base}_{idx}"
            idx += 1
        used.add(cleaned)
    return cleaned


def mapplet_macro_arg_names(input_node: NodeIR | None) -> dict[str, str]:
    """Map each Input Transformation port name to its deterministic macro parameter name."""
    if input_node is None:
        return {}
    used: set[str] = set()
    return {p.name: safe_macro_arg_name(p.name, used) for p in input_node.ports}


def resolve_mapplet_lookup(mapplets: Sequence[MappletIR]) -> dict[tuple[str, str], MappletIR]:
    """Index MappletIR objects by (folder_lower, mapplet_name_lower) and ('', name_lower)."""
    lookup: dict[tuple[str, str], MappletIR] = {}
    by_name_count: dict[str, int] = {}
    for mp in mapplets:
        lookup[(mp.folder_name.lower(), mp.mapplet_name.lower())] = mp
        k = mp.mapplet_name.lower()
        by_name_count[k] = by_name_count.get(k, 0) + 1
    for mp in mapplets:
        k = mp.mapplet_name.lower()
        if by_name_count.get(k, 0) == 1:
            lookup[("", k)] = mp
    return lookup


def find_mapplet_ir(
    mapplet_name: str,
    folder_name: str,
    lookup: Mapping[tuple[str, str], MappletIR],
) -> MappletIR | None:
    """Look up a MappletIR by exact folder + name, falling back to unique corpus match."""
    exact = lookup.get((folder_name.lower(), mapplet_name.lower()))
    if exact is not None:
        return exact
    return lookup.get(("", mapplet_name.lower()))


def format_jinja_string(value: str) -> str:
    """Format a Python string as a safe single-quoted Jinja literal."""
    escaped = value.replace("\\", "\\\\").replace("'", "\\'").replace("\n", " ")
    return f"'{escaped}'"


def is_pure_passthrough_expression(node: NodeIR) -> bool:
    """True if an Expression node only passes ports through unchanged (no vars/defaults/exprs)."""
    if node.node_type != "Expression":
        return False
    for p in node.ports:
        if p.port_type == "LOCAL VARIABLE":
            return False
        if p.port_type in ("INPUT", "INPUT/OUTPUT"):
            raw_def = (p.default_value or "").strip()
            if raw_def and not re.match(
                r"^\s*ERROR\s*\(\s*'transformation error'\s*\)\s*$", raw_def, re.I
            ):
                return False
        if p.expression and p.expression.strip() != p.name:
            return False
    return True


@dataclass(frozen=True)
class CanonicalSourceBinding:
    """Identical single-source input binding shared by all callers of a tabular mapplet."""

    source_node: NodeIR
    sq_node: NodeIR | None
    source_system: str
    effective_table: str
    staging_model_name: str
    input_port_to_source_field: dict[str, str]
    caller_mapping: MappingIR


@dataclass
class MappletClassification:
    """Classification result: shared model, macro, or fail-closed unsupported."""

    mapplet_name: str
    folder_name: str
    kind: MappletTargetKind
    mode: MappletMode
    mapplet: MappletIR | None = None
    input_node: NodeIR | None = None
    output_node: NodeIR | None = None
    source_nodes: list[NodeIR] = field(default_factory=list)
    internal_nodes: list[NodeIR] = field(default_factory=list)
    row_preserving: bool = False
    canonical_source: CanonicalSourceBinding | None = None
    blockers: list[str] = field(default_factory=list)
    rationale: str = ""


def _collect_ancestors(graph: MappingGraph, start: str) -> set[str]:
    visited: set[str] = set()
    stack = list(graph.incoming.get(start, set()))
    while stack:
        cur = stack.pop()
        if cur in visited:
            continue
        visited.add(cur)
        stack.extend(graph.incoming.get(cur, set()) - visited)
    return visited


def _collect_descendants(graph: MappingGraph, start: str) -> set[str]:
    visited: set[str] = set()
    stack = list(graph.outgoing.get(start, set()))
    while stack:
        cur = stack.pop()
        if cur in visited:
            continue
        visited.add(cur)
        stack.extend(graph.outgoing.get(cur, set()) - visited)
    return visited


def caller_canonical_source_binding(
    mapping: MappingIR,
    mapplet_node: NodeIR,
    *,
    overrides: OverridesConfig | None = None,
) -> tuple[CanonicalSourceBinding | None, str | None]:
    """Return a caller's canonical single-source binding into `mapplet_node`, or (None, reason)."""
    ov = overrides or OverridesConfig()
    nodes_by_inst = {n.instance_name: n for n in mapping.nodes}
    in_conns = [c for c in mapping.connectors if c.to_instance == mapplet_node.instance_name]
    if not in_conns:
        return None, "mapplet instance has no incoming connectors"

    from_insts = {c.from_instance for c in in_conns}
    if len(from_insts) != 1:
        return None, "mapplet receives inputs from multiple upstream nodes"

    up_inst = next(iter(from_insts))
    up_node = nodes_by_inst.get(up_inst)
    if up_node is None:
        return None, f"upstream node '{up_inst}' not found"

    src_node: NodeIR | None = None
    sq_node: NodeIR | None = None
    port_to_src: dict[str, str] = {}

    if up_node.node_type == "Source Definition":
        src_node = up_node
        for c in in_conns:
            port_to_src[c.to_field] = c.from_field
    elif up_node.node_type == "Source Qualifier":
        sq_node = up_node
        sq_attrs = merged_node_attrs(mapping, up_node)
        if get_attr_ci(sq_attrs, "Sql Query"):
            return None, "upstream Source Qualifier defines a Sql Query override"
        if get_attr_ci(sq_attrs, "Source Filter"):
            return None, "upstream Source Qualifier defines a Source Filter"
        if get_attr_ci(sq_attrs, "User Defined Join"):
            return None, "upstream Source Qualifier defines a User Defined Join"
        if get_attr_ci(sq_attrs, "Select Distinct").upper() == "YES":
            return None, "upstream Source Qualifier enables Select Distinct"

        assoc_names = list(up_node.associated_sources)
        if not assoc_names:
            assoc_names = list(
                dict.fromkeys(
                    c.from_instance
                    for c in mapping.connectors
                    if c.to_instance == up_node.instance_name
                    and c.from_instance in nodes_by_inst
                    and nodes_by_inst[c.from_instance].node_type == "Source Definition"
                )
            )
        if len(assoc_names) != 1 or assoc_names[0] not in nodes_by_inst:
            return None, "upstream Source Qualifier does not bind to a single Source Definition"
        src_node = nodes_by_inst[assoc_names[0]]
        if src_node.node_type != "Source Definition":
            return None, "upstream Source Qualifier associated node is not a Source Definition"

        sq_in_by_field = {
            c.to_field: c.from_field
            for c in mapping.connectors
            if c.to_instance == up_node.instance_name and c.from_instance == src_node.instance_name
        }
        for c in in_conns:
            port_to_src[c.to_field] = sq_in_by_field.get(c.from_field, c.from_field)
    else:
        return None, f"upstream node '{up_inst}' is {up_node.node_type}, not a Source/SQ"

    assert src_node is not None
    src_ov = resolve_source_override(mapping, src_node)
    if src_ov.blockers:
        return None, "upstream Source Definition has override blockers"

    check_nodes = [src_node] + ([sq_node] if sq_node is not None else [])
    if collect_node_pre_post_sql(mapping, check_nodes):
        return None, "upstream Source/SQ defines Pre SQL or Post SQL"

    if src_ov.effective_schema:
        mapped_schema = ov.schema_mappings.get(src_ov.effective_schema, src_ov.effective_schema)
        src_sys = _slugify(mapped_schema)
    else:
        src_sys = _source_system_slug(src_node, mapping.folder_name, ov)
    eff_table = src_ov.effective_table
    default_stg = f"stg_{src_sys}__{_slugify(eff_table)}"
    stg_name = ov.model_name_overrides.get(default_stg, default_stg)

    graph = MappingGraph.from_mapping(mapping)
    ancestors = _collect_ancestors(graph, mapplet_node.instance_name)
    descendants = _collect_descendants(graph, mapplet_node.instance_name)
    for c in mapping.connectors:
        if c.from_instance in ancestors and c.to_instance in descendants:
            return None, (
                f"caller bypasses upstream column '{c.from_instance}.{c.from_field}' "
                f"around mapplet into '{c.to_instance}'"
            )

    return (
        CanonicalSourceBinding(
            source_node=src_node,
            sq_node=sq_node,
            source_system=src_sys,
            effective_table=eff_table,
            staging_model_name=stg_name,
            input_port_to_source_field=port_to_src,
            caller_mapping=mapping,
        ),
        None,
    )


def _find_caller_mapplet_session_overrides(
    caller_mappings: Sequence[MappingIR],
    mapplet_name: str,
    folder_name: str,
) -> list[str]:
    """Detect caller session overrides targeting internal nodes of a shared mapplet."""
    hits: list[str] = []
    seen: set[str] = set()
    for m in caller_mappings:
        inst_names = {
            n.instance_name.lower()
            for n in m.nodes
            if n.node_type == "Mapplet"
            and n.transformation_name.lower() == mapplet_name.lower()
            and n.attributes.get("mapplet_folder", m.folder_name).lower() == folder_name.lower()
        }
        if not inst_names:
            continue
        for ov_key in m.session_overrides:
            if ov_key == "__session__":
                continue
            ov_low = ov_key.lower()
            for inst in inst_names:
                if ov_low.startswith(f"{inst}.") or ov_low.startswith(f"{inst}__"):
                    label = f"{m.mapping_name}:{ov_key}"
                    if label not in seen:
                        seen.add(label)
                        hits.append(label)
    return hits


def _internal_router_multi_group_conflicts(mapplet: MappletIR) -> list[str]:
    """Flag if a single-stream node inside a mapplet reads from 2+ groups of the same Router."""
    nodes_by_inst = {n.instance_name: n for n in mapplet.nodes}
    router_port_group: dict[tuple[str, str], str] = {}
    for n in mapplet.nodes:
        if n.node_type == "Router":
            for p in n.ports:
                if p.group_name:
                    router_port_group[(n.instance_name, p.name)] = p.group_name

    by_target_router: dict[tuple[str, str], set[str]] = {}
    for c in mapplet.connectors:
        grp = router_port_group.get((c.from_instance, c.from_field))
        if grp is None:
            continue
        dst = nodes_by_inst.get(c.to_instance)
        if dst is not None and dst.node_type in ("Union", "Union Transformation", "Joiner"):
            continue
        by_target_router.setdefault((c.to_instance, c.from_instance), set()).add(grp)

    conflicts: list[str] = []
    for (dst_inst, rtr_inst), grps in sorted(by_target_router.items()):
        if len(grps) > 1:
            conflicts.append(
                f"Router '{rtr_inst}' feeds multiple groups {sorted(grps)} into '{dst_inst}'"
            )
    return conflicts


def classify_mapplet(
    mapplet: MappletIR | None,
    caller_mappings: Sequence[MappingIR],
    *,
    mapplet_name: str,
    folder_name: str,
    overrides: OverridesConfig | None = None,
    all_corpus_mappings: Sequence[MappingIR] | None = None,
) -> MappletClassification:
    """Validate and classify a reused PowerCenter mapplet for propose and convert."""
    if mapplet is None:
        return MappletClassification(
            mapplet_name=mapplet_name,
            folder_name=folder_name,
            kind="unsupported",
            mode="unsupported",
            blockers=[
                f"Mapplet '{mapplet_name}' definition is missing from the IR corpus "
                "(unresolved mapplet or shortcut)."
            ],
        )

    blockers: list[str] = []
    input_nodes = [n for n in mapplet.nodes if n.node_type == "Input Transformation"]
    output_nodes = [n for n in mapplet.nodes if n.node_type == "Output Transformation"]
    source_nodes = [n for n in mapplet.nodes if n.node_type == "Source Definition"]
    internal_nodes = [
        n
        for n in mapplet.nodes
        if n.node_type not in ("Input Transformation", "Output Transformation")
    ]

    for n in mapplet.nodes:
        if n.attributes.get("shortcut_ref"):
            blockers.append(
                f"Mapplet '{mapplet.mapplet_name}' node '{n.instance_name}' has an unresolved "
                f"SHORTCUT '{n.attributes['shortcut_ref']}'."
            )

    if len(input_nodes) > 1:
        blockers.append(
            f"Mapplet '{mapplet.mapplet_name}' defines {len(input_nodes)} Input Transformations "
            "(multi-input-group mapplets are not supported)."
        )
    if len(output_nodes) == 0:
        blockers.append(f"Mapplet '{mapplet.mapplet_name}' has no Output Transformation.")
    elif len(output_nodes) > 1:
        blockers.append(
            f"Mapplet '{mapplet.mapplet_name}' defines {len(output_nodes)} Output Transformations "
            "(multi-output-group mapplets are not supported)."
        )
    elif not output_nodes[0].ports:
        blockers.append(
            f"Mapplet '{mapplet.mapplet_name}' Output Transformation "
            f"'{output_nodes[0].instance_name}' defines no output ports."
        )

    for n in internal_nodes:
        if n.node_type == "Mapplet":
            blockers.append(
                f"Mapplet '{mapplet.mapplet_name}' contains nested Mapplet '{n.instance_name}'."
            )
        elif n.node_type in ("Sequence", "Sequence Generator"):
            blockers.append(
                f"Mapplet '{mapplet.mapplet_name}' contains Sequence Generator "
                f"'{n.instance_name}' (needs a persistent key source)."
            )
        elif n.node_type not in MAPPLET_SUPPORTED_INTERNAL_TYPES:
            blockers.append(
                f"Mapplet '{mapplet.mapplet_name}' contains unsupported transformation "
                f"{n.node_type} '{n.instance_name}'."
            )

    synth = MappingIR(
        source_file=mapplet.source_file,
        source_sha256=mapplet.source_sha256,
        folder_name=mapplet.folder_name,
        mapping_name=mapplet.mapplet_name,
        nodes=mapplet.nodes,
        connectors=mapplet.connectors,
        variables=mapplet.variables,
    )
    graph = MappingGraph.from_mapping(synth)
    _, has_cycle = graph.topological_order()
    if has_cycle:
        blockers.append(
            f"Mapplet '{mapplet.mapplet_name}' internal transformation graph contains a cycle."
        )

    for inst, port in detect_stateful_local_variables(synth):
        blockers.append(
            f"Mapplet '{mapplet.mapplet_name}' LOCAL VARIABLE '{port}' in '{inst}' keeps "
            "state across rows; it needs an explicit window-function rewrite."
        )

    seen_set_vars: set[str] = set()
    for n in internal_nodes:
        for p in n.ports:
            for var_name in _SET_VARIABLE_RE.findall(p.expression or ""):
                low = var_name.lower()
                if low not in seen_set_vars:
                    seen_set_vars.add(low)
                    blockers.append(
                        f"Mapplet '{mapplet.mapplet_name}' mutates mapping variable "
                        f"$${var_name} via SET*VARIABLE in '{n.instance_name}'."
                    )

    for item in collect_node_pre_post_sql(synth, synth.nodes):
        blockers.append(
            f"Mapplet '{mapplet.mapplet_name}' node '{item.node_name}' defines "
            f"{item.hook_kind} (forbidden under INF-VAL-005)."
        )

    for conflict in _internal_router_multi_group_conflicts(mapplet):
        blockers.append(f"Mapplet '{mapplet.mapplet_name}': {conflict}.")

    scope_mappings = (
        list(all_corpus_mappings) if all_corpus_mappings is not None else list(caller_mappings)
    )
    ov_hits = _find_caller_mapplet_session_overrides(
        scope_mappings, mapplet.mapplet_name, mapplet.folder_name
    )
    if ov_hits:
        blockers.append(
            f"Mapplet '{mapplet.mapplet_name}' has per-instance session override(s) "
            f"{ov_hits[:5]}; a single shared model/macro cannot honor divergent overrides."
        )

    input_node = input_nodes[0] if len(input_nodes) == 1 else None
    output_node = output_nodes[0] if len(output_nodes) == 1 else None

    if input_node is None and not source_nodes and not any(
        n.node_type == "Source Qualifier" for n in internal_nodes
    ):
        blockers.append(
            f"Mapplet '{mapplet.mapplet_name}' has neither an Input Transformation nor an "
            "internal Source Definition."
        )

    if blockers:
        return MappletClassification(
            mapplet_name=mapplet.mapplet_name,
            folder_name=mapplet.folder_name,
            kind="unsupported",
            mode="unsupported",
            mapplet=mapplet,
            input_node=input_node,
            output_node=output_node,
            source_nodes=source_nodes,
            internal_nodes=internal_nodes,
            blockers=blockers,
        )

    if input_node is None:
        return MappletClassification(
            mapplet_name=mapplet.mapplet_name,
            folder_name=mapplet.folder_name,
            kind="model",
            mode="source_model",
            mapplet=mapplet,
            input_node=None,
            output_node=output_node,
            source_nodes=source_nodes,
            internal_nodes=internal_nodes,
            row_preserving=False,
            rationale=(
                f"Reusable source mapplet {mapplet.mapplet_name} shared across 2+ mappings"
            ),
        )

    if not source_nodes and all(n.node_type == "Expression" for n in internal_nodes):
        return MappletClassification(
            mapplet_name=mapplet.mapplet_name,
            folder_name=mapplet.folder_name,
            kind="macro",
            mode="expression_macro",
            mapplet=mapplet,
            input_node=input_node,
            output_node=output_node,
            source_nodes=[],
            internal_nodes=internal_nodes,
            row_preserving=True,
            rationale=(
                f"Reusable expression mapplet {mapplet.mapplet_name} shared across 2+ mappings"
            ),
        )

    caller_bindings: list[CanonicalSourceBinding] = []
    all_match_canonical = True
    for m in scope_mappings:
        for n in m.nodes:
            if (
                n.node_type == "Mapplet"
                and n.transformation_name.lower() == mapplet.mapplet_name.lower()
                and n.attributes.get("mapplet_folder", m.folder_name).lower()
                == mapplet.folder_name.lower()
            ):
                binding, _ = caller_canonical_source_binding(m, n, overrides=overrides)
                if binding is None:
                    all_match_canonical = False
                    break
                caller_bindings.append(binding)
        if not all_match_canonical:
            break

    if all_match_canonical and caller_bindings:
        first = caller_bindings[0]
        first_sig = (
            first.source_system,
            first.effective_table.lower(),
            first.staging_model_name,
            tuple(
                sorted(
                    (k.lower(), v.lower())
                    for k, v in first.input_port_to_source_field.items()
                )
            ),
        )
        if all(
            (
                b.source_system,
                b.effective_table.lower(),
                b.staging_model_name,
                tuple(
                    sorted(
                        (k.lower(), v.lower())
                        for k, v in b.input_port_to_source_field.items()
                    )
                ),
            )
            == first_sig
            for b in caller_bindings[1:]
        ):
            return MappletClassification(
                mapplet_name=mapplet.mapplet_name,
                folder_name=mapplet.folder_name,
                kind="model",
                mode="shared_source_model",
                mapplet=mapplet,
                input_node=input_node,
                output_node=output_node,
                source_nodes=source_nodes,
                internal_nodes=internal_nodes,
                row_preserving=False,
                canonical_source=first,
                rationale=(
                    f"Reusable tabular mapplet {mapplet.mapplet_name} shared across 2+ mappings "
                    f"over {first.staging_model_name}"
                ),
            )

    row_preserving = (
        not source_nodes
        and all(n.node_type in _ROW_PRESERVING_INTERNAL_TYPES for n in internal_nodes)
        and not any(
            n.node_type == "Sorter" and get_attr_ci(n.attributes, "Distinct").upper() == "YES"
            for n in internal_nodes
        )
    )
    return MappletClassification(
        mapplet_name=mapplet.mapplet_name,
        folder_name=mapplet.folder_name,
        kind="macro",
        mode="tabular_macro",
        mapplet=mapplet,
        input_node=input_node,
        output_node=output_node,
        source_nodes=source_nodes,
        internal_nodes=internal_nodes,
        row_preserving=row_preserving,
        rationale=(
            f"Reusable tabular mapplet macro {mapplet.mapplet_name} shared across 2+ mappings"
        ),
    )


def _indent_block(sql: str, spaces: int = 4) -> str:
    prefix = " " * spaces
    return "\n".join(f"{prefix}{line}" if line.strip() else "" for line in sql.splitlines())


def _is_ident_char(ch: str) -> bool:
    return ch.isalnum() or ch == "_"


def _replace_cte_table_refs(
    sql: str,
    replacements: Mapping[str, str],
) -> str:
    """Replace FROM/JOIN references to CTE names with Oracle-safe derived subqueries.

    Skips SQL string literals, double-quoted identifiers, SQL comments, and Jinja tags so
    only real FROM/JOIN table positions are rewritten. Never emits `AS` before subquery aliases.
    """
    if not replacements:
        return sql
    lower_map = {k.lower(): (k, v) for k, v in replacements.items()}
    out: list[str] = []
    i = 0
    n = len(sql)

    while i < n:
        ch = sql[i]
        if ch == "'":
            start = i
            i += 1
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            out.append(sql[start:i])
            continue
        if ch == '"':
            start = i
            i += 1
            while i < n:
                if sql[i] == '"':
                    i += 1
                    break
                i += 1
            out.append(sql[start:i])
            continue
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            start = i
            while i < n and sql[i] != "\n":
                i += 1
            out.append(sql[start:i])
            continue
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            start = i
            i += 2
            while i + 1 < n and not (sql[i] == "*" and sql[i + 1] == "/"):
                i += 1
            i = min(n, i + 2)
            out.append(sql[start:i])
            continue
        if ch == "{" and i + 1 < n and sql[i + 1] in ("{", "%", "#"):
            close = "}}" if sql[i + 1] == "{" else ("%}" if sql[i + 1] == "%" else "#}")
            end = sql.find(close, i + 2)
            if end == -1:
                out.append(sql[i:])
                break
            out.append(sql[i : end + 2])
            i = end + 2
            continue

        if (ch in "fFjJ") and (i == 0 or not _is_ident_char(sql[i - 1])):
            kw = sql[i : i + 4].lower()
            if kw in ("from", "join") and (i + 4 == n or not _is_ident_char(sql[i + 4])):
                j = i + 4
                while j < n and sql[j].isspace():
                    j += 1
                id_start = j
                while j < n and _is_ident_char(sql[j]):
                    j += 1
                ident = sql[id_start:j]
                entry = lower_map.get(ident.lower()) if ident else None
                if entry is not None:
                    orig_name, sub_sql = entry
                    k = j
                    while k < n and sql[k].isspace():
                        k += 1
                    alias_start = k
                    while k < n and _is_ident_char(sql[k]):
                        k += 1
                    next_word = sql[alias_start:k].lower()
                    has_alias = bool(
                        next_word
                        and not next_word[0].isdigit()
                        and next_word not in _SQL_CLAUSE_KEYWORDS
                    )
                    out.append(sql[i:id_start])
                    sub_block = f"(\n{_indent_block(sub_sql, 4)}\n)"
                    if has_alias:
                        out.append(sub_block)
                    else:
                        out.append(f"{sub_block} {orig_name}")
                    i = j
                    continue
        out.append(ch)
        i += 1

    return "".join(out)


def inline_ctes_to_select(
    ctes: Sequence[tuple[str, str]],
    final_sql: str,
    *,
    max_chars: int = 500_000,
) -> str | None:
    """Fold topologically ordered `(name, sql)` CTE blocks into a single derived-table SELECT.

    Returns None if expansion exceeds `max_chars` (defensive guard against diamond blowup).
    """
    expanded: dict[str, str] = {}
    for name, body in ctes:
        cur = _replace_cte_table_refs(body, expanded) if expanded else body
        if len(cur) > max_chars:
            return None
        expanded[name] = cur
    result = _replace_cte_table_refs(final_sql, expanded) if expanded else final_sql
    if len(result) > max_chars:
        return None
    return result
