"""Automated dbt-core v1 model hierarchy, snapshot, offload, and Cosmos DAG planner."""

from __future__ import annotations

import re
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from odi2dbt.analyze.graph import ComponentGraph, build_component_graph
from odi2dbt.analyze.lookup_seeds import mapping_lookup_seeds
from odi2dbt.analyze.reusable import (
    ReusableMappingIndex,
    collect_reusable_sources,
    has_cdc_source_recursive,
    is_reusable_component,
    shared_reusable_model_name,
    shared_reusable_relative_path,
    should_use_shared_model,
)
from odi2dbt.analyze.scd2 import columns_with_role, scd2_input_mapping, scd_role
from odi2dbt.core.escaping import one_line
from odi2dbt.core.naming import NameRegistry, stable_stem
from odi2dbt.core.scd2 import INPUT_SUFFIX, Scd2Target
from odi2dbt.models.config import CdcWatermarkOverride, OverridesConfig
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    KnowledgeModuleIR,
    MappingIR,
    PackageIR,
    PackageStepIR,
    package_mapping_keys,
)
from odi2dbt.models.ir import (
    mapping_folder_key as mapping_folder_key,
)
from odi2dbt.models.ir import (
    mapping_package_key as mapping_package_key,
)
from odi2dbt.models.ir import (
    package_mapping_key as package_mapping_key,
)
from odi2dbt.models.proposal import (
    UNRESOLVED_MATERIALIZATION,
    HierarchyProposal,
    OffloadTask,
    ProposedModel,
    ProposedSelector,
    ProposedSnapshot,
)

_SLUG_RE = re.compile(r"[^a-z0-9]+")
_TRUTHY_FLAGS = frozenset({"true", "1", "yes", "y"})
_FALSY_FLAGS = frozenset({"false", "0", "no", "n"})
_REF_ONLY_RE = re.compile(r"^@\{(R\d+)\}$")
_KNOWN_SOURCE_DIALECTS = frozenset(
    {
        "oracle",
        "postgres",
        "postgresql",
        "teradata",
        "spark",
        "hive",
        "trino",
        "duckdb",
        "snowflake",
        "bigquery",
        "tsql",
        "sqlserver",
    }
)


@dataclass(frozen=True)
class CdcWatermarkResolution:
    """Outcome of checking a journalized (CDC) source against reviewed watermark overrides."""

    source_component: str
    reason: str
    source_column: str | None = None
    target_column: str | None = None
    blocker: str | None = None


SET_MATERIALIZATION_OVERRIDE = (
    "set materialization_overrides in overrides.yml "
    "(table, incremental, incremental:append, view, ephemeral or snapshot)"
)


@dataclass(frozen=True)
class IkmLoadPlan:
    """Derived dbt load strategy and any IKM option blockers for a target datastore.

    `materialization` is UNRESOLVED_MATERIALIZATION when the export does not decide it: the
    planner never falls back to a default, and the blocker names the override to set.
    """

    materialization: str
    incremental_strategy: str | None
    is_scd2_snapshot: bool = False
    insert_only_anti_join: bool = False
    ikm_name: str | None = None
    option_blocker: str | None = None
    review_blockers: tuple[str, ...] = ()


@dataclass(frozen=True)
class UnmappedColumnResolution:
    """Policy decision for an unmapped target column in a given load mode."""

    column_name: str
    override_expr: str | None = None
    allow_null: bool = False
    blocker_code: str | None = None
    blocker: str | None = None
    include_in_review_blockers: bool = False


@dataclass(frozen=True)
class SharedIntermediatePlan:
    """Single-sink upstream subgraph that can be factored into an ephemeral int model."""

    sink_component: str
    shared_components: frozenset[str]
    upstream_staging_refs: tuple[str, ...]
    direct_for_all_marts: bool = False


@dataclass(frozen=True)
class TargetLoadOrderPlan:
    """Resolved multi-target load ordering or fail-closed blocker when unrepresentable."""

    ordered_target_names: tuple[str, ...] = ()
    ordered_model_names: tuple[str, ...] = ()
    predecessor_by_target: dict[str, str] = field(default_factory=dict)
    blocker: str | None = None


def slugify(name: str) -> str:
    return _SLUG_RE.sub("_", (name or "unnamed").strip().lower()).strip("_") or "unnamed"


def proposal_filename(folder_name: str | None, unit_name: str) -> str:
    """Return a deterministic, collision-safe proposal YAML filename using ``stable_stem``.

    Includes an 8-hex SHA-256 suffix over the raw ``(folder, unit)`` tuple so names that
    normalize to the same ASCII slug (for example ``Load-Cust`` vs ``LOAD_CUST`` or ``A B``
    vs ``A_B``, in the same or different folders) never collide.
    """
    folder_raw = folder_name or "DEFAULT"
    return f"{stable_stem(folder_raw, unit_name)}.yml"


def package_dag_path(package: PackageIR) -> str:
    """Path of the DAG that starts the mapping DAGs of a package with several mappings."""
    return f"airflow/dags/dag_package_{slugify(package.package_name)}.py"


def package_steps_in_flow_order(package: PackageIR) -> list[PackageStepIR]:
    """Every step after all the steps that lead to it; steps on a loop keep their export order."""
    by_id = {s.step_id: s for s in package.steps}
    waiting = {sid: 0 for sid in by_id}
    nexts = {
        s.step_id: [n for n in dict.fromkeys((s.ok_next_step, s.ko_next_step)) if n in by_id]
        for s in package.steps
    }
    for targets in nexts.values():
        for sid in targets:
            waiting[sid] += 1
    ready = [s.step_id for s in package.steps if not waiting[s.step_id]]
    ordered: list[PackageStepIR] = []
    while ready:
        sid = ready.pop(0)
        ordered.append(by_id[sid])
        for nxt in nexts[sid]:
            waiting[nxt] -= 1
            if not waiting[nxt]:
                ready.append(nxt)
    done = {s.step_id for s in ordered}
    return ordered + [s for s in package.steps if s.step_id not in done]


def describe_package_steps(package: PackageIR) -> list[str]:
    """One line for each step in flow order, for the reviewer of a package's mappings."""
    names = {s.step_id: s.name for s in package.steps}
    lines: list[str] = []
    for step in package_steps_in_flow_order(package):
        if step.step_type == "MAPPING":
            what = f"mapping {step.mapping_name}" if step.mapping_name != step.name else "mapping"
        else:
            what = "variable step; its task fails until a person implements it"
        flow = [
            f"{label} {names.get(nxt, nxt)}"
            for label, nxt in (("then", step.ok_next_step), ("on failure", step.ko_next_step))
            if nxt
        ]
        lines.append(one_line(f"{step.name} ({what})" + (f": {', '.join(flow)}" if flow else "")))
    return lines


def build_pkg_by_map(packages: Sequence[PackageIR]) -> dict[tuple[str, str], PackageIR]:
    """Index packages by ``(folder_name.lower(), mapping_name.lower())``; fail closed on collision."""
    registry = NameRegistry(case_insensitive=True)
    pkg_by_map: dict[tuple[str, str], PackageIR] = {}
    for pkg in packages:
        for key in package_mapping_keys(pkg):
            registry.register(f"{key[0]}/{key[1]}", pkg.artifact_id)
            pkg_by_map[key] = pkg
    return pkg_by_map


def _is_truthy_flag(value: str | None) -> bool:
    return (value or "").strip().lower() in _TRUTHY_FLAGS


def _parse_bool_flag(value: str | None) -> bool | None:
    low = (value or "").strip().lower()
    if low in _TRUTHY_FLAGS:
        return True
    if low in _FALSY_FLAGS:
        return False
    return None


def mapping_source_dialect(mapping: MappingIR) -> str:
    """Normalize the mapping's primary source technology to a SQL dialect name."""
    raw = (mapping.source_technologies[0] if mapping.source_technologies else "oracle").strip().lower()
    if raw not in _KNOWN_SOURCE_DIALECTS:
        return "oracle"
    return {"postgresql": "postgres", "sqlserver": "tsql"}.get(raw, raw)


def is_unmapped_target_attr(attr: AttributeIR) -> bool:
    """Return True when a target attribute has neither raw nor parsed ODI expression."""
    return not (attr.expression or "").strip() and not (attr.parsed_expression or "").strip()


def cdc_source_reason(comp: ComponentIR) -> str | None:
    """Return why a component uses ODI journalizing (CDC), or None if it is not CDC."""
    for km in comp.knowledge_modules:
        if km.km_type == "JKM":
            return f"JKM '{km.name}'"
        for opt_name, opt_val in km.options.items():
            if opt_name.strip().upper() == "JOURNALIZED_DATA_ONLY" and _is_truthy_flag(opt_val):
                return f"KM '{km.name}' option JOURNALIZED_DATA_ONLY=true"
    for prop_name, prop_val in comp.properties.items():
        if prop_name.strip().upper() == "JOURNALIZED_DATA_ONLY" and _is_truthy_flag(prop_val):
            return "JOURNALIZED_DATA_ONLY=true"
    return None


def upstream_components(
    mapping: MappingIR,
    graph: ComponentGraph,
    start_name: str,
    *,
    include_start: bool = False,
    stop_at: str | None = None,
) -> set[str]:
    """Return non-TARGET components reachable upstream of `start_name` (including DATASET members)."""
    comps_by_name = {c.name: c for c in mapping.components}
    members_by_owner: dict[str, list[str]] = {}
    for c in mapping.components:
        if c.owner_component:
            members_by_owner.setdefault(c.owner_component, []).append(c.name)

    visited: set[str] = set()
    stack: list[str] = []
    if include_start and start_name in comps_by_name:
        if comps_by_name[start_name].role != "TARGET":
            visited.add(start_name)
        if start_name != stop_at:
            stack.extend(graph.upstream.get(start_name, []))
            stack.extend(members_by_owner.get(start_name, []))
    else:
        stack.extend(graph.upstream.get(start_name, []))

    while stack:
        cur = stack.pop()
        if cur in visited or cur not in comps_by_name:
            continue
        if comps_by_name[cur].role == "TARGET":
            continue
        visited.add(cur)
        if cur == stop_at:
            continue
        stack.extend(graph.upstream.get(cur, []))
        stack.extend(members_by_owner.get(cur, []))
    return visited


def upstream_source_components(
    mapping: MappingIR,
    graph: ComponentGraph,
    target_name: str,
) -> list[ComponentIR]:
    """Return SOURCE components reachable upstream of `target_name` in mapping order."""
    visited = upstream_components(mapping, graph, target_name)
    return [c for c in mapping.source_components if c.name in visited]


def resolve_shared_intermediate_plan(
    mapping: MappingIR,
    graph: ComponentGraph,
    mart_target_names: list[str],
    stg_by_comp: dict[str, str],
    *,
    extra_refs_by_comp: Mapping[str, tuple[str, ...]] | None = None,
    shared_reusable_comps: Collection[str] = (),
    has_reusable_cdc: bool = False,
) -> SharedIntermediatePlan | None:
    """Return a single-sink shared upstream plan for an ephemeral int model, or None."""
    if not mart_target_names or (not stg_by_comp and not extra_refs_by_comp) or graph.has_cycle:
        return None
    if has_reusable_cdc or any(cdc_source_reason(src) is not None for src in mapping.source_components):
        return None

    comps_by_name = {c.name: c for c in mapping.components}
    transforms = [c for c in mapping.components if c.role == "TRANSFORM"]
    if not transforms:
        return None

    def _collect_refs(comp_names: Collection[str]) -> tuple[str, ...]:
        refs: set[str] = set()
        for n in comp_names:
            if n in stg_by_comp:
                refs.add(stg_by_comp[n])
            if extra_refs_by_comp and n in extra_refs_by_comp:
                refs.update(extra_refs_by_comp[n])
        return tuple(sorted(refs))

    shared_rm_set = set(shared_reusable_comps)

    direct_inputs: list[str] = []
    for tgt_name in mart_target_names:
        ups = {c.from_comp for c in mapping.connections if c.to_comp == tgt_name}
        if len(ups) != 1:
            return None
        direct_inputs.append(next(iter(ups)))

    anc_by_tgt = {
        tgt_name: upstream_components(mapping, graph, tgt_name)
        for tgt_name in mart_target_names
    }
    all_mart_nodes = set(mart_target_names) | set().union(*anc_by_tgt.values())

    if len(set(direct_inputs)) == 1:
        sink_name = direct_inputs[0]
        sink_comp = comps_by_name.get(sink_name)
        if sink_comp is None or sink_comp.role != "TRANSFORM" or sink_comp.owner_component is not None:
            return None
        if len(transforms) == 1 and sink_name in shared_rm_set:
            return None
        needs_int = (
            len(transforms) >= 2
            or bool(graph.fanout_components)
            or any(
                c.comp_type in ("JOIN", "DATASET", "AGGREGATE", "LOOKUP", "SPLIT", "SET")
                for c in transforms
            )
        )
        if not needs_int:
            return None
        shared_sub = frozenset(upstream_components(mapping, graph, sink_name, include_start=True))
        shared_stgs = _collect_refs(shared_sub)
        if not shared_stgs:
            return None
        return SharedIntermediatePlan(
            sink_component=sink_name,
            shared_components=shared_sub,
            upstream_staging_refs=shared_stgs,
            direct_for_all_marts=True,
        )

    common = set.intersection(*anc_by_tgt.values())
    common_transforms = {
        n
        for n in common
        if n in comps_by_name
        and comps_by_name[n].role == "TRANSFORM"
        and comps_by_name[n].owner_component is None
    }
    if not common_transforms:
        return None
    sinks = [
        n
        for n in common_transforms
        if not any(d in common_transforms for d in graph.downstream.get(n, []))
    ]
    if len(sinks) != 1:
        return None
    sink_name = sinks[0]
    shared_sub = frozenset(upstream_components(mapping, graph, sink_name, include_start=True))
    for u in shared_sub:
        if u == sink_name:
            continue
        for v in graph.downstream.get(u, []):
            if v in all_mart_nodes and v not in shared_sub:
                return None
    shared_stgs = _collect_refs(shared_sub)
    if not shared_stgs:
        return None
    return SharedIntermediatePlan(
        sink_component=sink_name,
        shared_components=shared_sub,
        upstream_staging_refs=shared_stgs,
        direct_for_all_marts=False,
    )


def _has_model_cycle(deps: dict[str, set[str]]) -> bool:
    color: dict[str, int] = dict.fromkeys(deps, 0)
    for start in deps:
        if color[start]:
            continue
        stack: list[tuple[str, list[str], int]] = [(start, sorted(deps[start]), 0)]
        color[start] = 1
        while stack:
            node, nbrs, idx = stack[-1]
            if idx < len(nbrs):
                stack[-1] = (node, nbrs, idx + 1)
                nxt = nbrs[idx]
                if nxt not in color:
                    continue
                if color[nxt] == 1:
                    return True
                if color[nxt] == 0:
                    color[nxt] = 1
                    stack.append((nxt, sorted(deps[nxt]), 0))
            else:
                color[node] = 2
                stack.pop()
    return False


def resolve_target_load_order(
    mapping: MappingIR,
    mart_by_target: dict[str, ProposedModel],
    snapshot_by_target: dict[str, ProposedSnapshot],
    *,
    all_models: list[ProposedModel] | None = None,
) -> TargetLoadOrderPlan:
    """Resolve ODI TARGET_LOAD_ORDER into dbt model dependencies, or fail closed."""
    raw_tlo = [t.strip() for t in mapping.target_load_order if t and t.strip()]
    if not raw_tlo:
        return TargetLoadOrderPlan()

    targets = mapping.target_components
    if not targets:
        return TargetLoadOrderPlan(
            blocker=(
                f"TARGET_LOAD_ORDER {raw_tlo} cannot be applied because mapping "
                f"'{mapping.mapping_name}' has no target components"
            )
        )

    by_name: dict[str, ComponentIR] = {c.name.lower(): c for c in targets}
    by_qual_name: dict[str, list[ComponentIR]] = {}
    by_qual_table: dict[str, list[ComponentIR]] = {}
    by_table: dict[str, list[ComponentIR]] = {}
    for c in targets:
        if c.model_name:
            by_qual_name.setdefault(f"{c.model_name}.{c.name}".lower(), []).append(c)
            if c.table_name:
                by_qual_table.setdefault(f"{c.model_name}.{c.table_name}".lower(), []).append(c)
        if c.table_name:
            by_table.setdefault(c.table_name.lower(), []).append(c)

    resolved_targets: list[str] = []
    seen: set[str] = set()
    for entry in raw_tlo:
        low = entry.lower()
        comp: ComponentIR | None = by_name.get(low)
        if comp is None:
            for lookup in (by_qual_name, by_qual_table, by_table):
                hits = lookup.get(low)
                if not hits:
                    continue
                if len(hits) > 1:
                    names = [h.name for h in hits]
                    return TargetLoadOrderPlan(
                        blocker=(
                            f"TARGET_LOAD_ORDER entry '{entry}' is ambiguous (matches multiple "
                            f"target components: {names}); use exact target component names"
                        )
                    )
                comp = hits[0]
                break
        if comp is None:
            avail = [c.name for c in targets]
            return TargetLoadOrderPlan(
                blocker=(
                    f"TARGET_LOAD_ORDER entry '{entry}' does not match any target component in "
                    f"mapping '{mapping.mapping_name}' (available: {avail})"
                )
            )
        if comp.name in seen:
            return TargetLoadOrderPlan(
                blocker=(
                    f"TARGET_LOAD_ORDER contains duplicate target '{comp.name}' "
                    f"(cyclic or conflicting load order: {raw_tlo})"
                )
            )
        seen.add(comp.name)
        resolved_targets.append(comp.name)

    missing_targets = [c.name for c in targets if c.name not in seen]
    if missing_targets:
        return TargetLoadOrderPlan(
            blocker=(
                f"TARGET_LOAD_ORDER {raw_tlo} omits target component(s) {missing_targets}; "
                "all targets in a multi-target mapping must be ordered explicitly"
            )
        )

    if len(resolved_targets) == 1:
        t0 = resolved_targets[0]
        m0 = (mart_by_target[t0].model_name,) if t0 in mart_by_target else ()
        return TargetLoadOrderPlan(ordered_target_names=(t0,), ordered_model_names=m0)

    snap_targets = [t for t in resolved_targets if t in snapshot_by_target]
    if snap_targets:
        return TargetLoadOrderPlan(
            blocker=(
                f"TARGET_LOAD_ORDER {raw_tlo} includes SCD2 snapshot target(s) {snap_targets}; "
                "cross-target snapshot load ordering cannot be represented via dbt model dependencies"
            )
        )

    missing_models = [t for t in resolved_targets if t not in mart_by_target]
    if missing_models:
        return TargetLoadOrderPlan(
            blocker=(
                f"TARGET_LOAD_ORDER {raw_tlo} references target(s) {missing_models} "
                "that have no dbt mart model in the proposal"
            )
        )

    ordered_models = [mart_by_target[t].model_name for t in resolved_targets]
    dup_models = sorted({m for m in ordered_models if ordered_models.count(m) > 1})
    if dup_models:
        return TargetLoadOrderPlan(
            blocker=(
                f"TARGET_LOAD_ORDER {raw_tlo} maps multiple targets to the same dbt model "
                f"name(s) {dup_models}; assign distinct names in model_name_overrides"
            )
        )

    ephem_preds = [
        f"{t} ({mart_by_target[t].model_name})"
        for t in resolved_targets[:-1]
        if mart_by_target[t].materialization == "ephemeral"
    ]
    if ephem_preds:
        return TargetLoadOrderPlan(
            blocker=(
                f"TARGET_LOAD_ORDER {raw_tlo} cannot enforce load order after ephemeral "
                f"target model(s) {ephem_preds}; use table or incremental materialization"
            )
        )

    models_pool = list(all_models) if all_models is not None else list(mart_by_target.values())
    non_mart_names = {m.model_name for m in models_pool if m.layer != "marts"}
    clashes = sorted(set(ordered_models) & non_mart_names)
    if clashes:
        return TargetLoadOrderPlan(
            blocker=(
                f"TARGET_LOAD_ORDER {raw_tlo} target model name(s) {clashes} clash with "
                "staging/intermediate models and would form a dependency cycle"
            )
        )

    deps: dict[str, set[str]] = {}
    for pm in models_pool:
        deps.setdefault(pm.model_name, set()).update(
            r for r in pm.upstream_refs if not r.startswith("source:")
        )
    predecessor_by_target: dict[str, str] = {}
    for idx in range(1, len(resolved_targets)):
        prev_model = ordered_models[idx - 1]
        cur_target = resolved_targets[idx]
        cur_model = ordered_models[idx]
        predecessor_by_target[cur_target] = prev_model
        deps.setdefault(cur_model, set()).add(prev_model)

    if _has_model_cycle(deps):
        return TargetLoadOrderPlan(
            blocker=(
                f"TARGET_LOAD_ORDER {raw_tlo} conflicts with existing model dependencies "
                "(would create a cycle in the dbt DAG)"
            )
        )

    return TargetLoadOrderPlan(
        ordered_target_names=tuple(resolved_targets),
        ordered_model_names=tuple(ordered_models),
        predecessor_by_target=predecessor_by_target,
    )


def _lookup_ci(raw_key: str, table: Mapping[str, object]) -> object | None:
    if not table:
        return None
    if raw_key in table:
        return table[raw_key]
    want = raw_key.strip().lower()
    for k, v in table.items():
        if k.strip().lower() == want:
            return v
    return None


def _lookup_schema_override(raw_model: str, table: Mapping[str, str]) -> str:
    found = _lookup_ci(raw_model, table)
    return str(found) if found is not None else raw_model


def _component_override_keys(mapping: MappingIR, comp: ComponentIR) -> tuple[str, ...]:
    folder = mapping.folder_name or mapping.project_name or "DEFAULT"
    keys = [
        f"{folder}/{mapping.mapping_name}/{comp.name}",
        f"{folder}/{mapping.mapping_name}::{comp.name}",
        f"{mapping.mapping_name}::{comp.name}",
        comp.name,
    ]
    if comp.table_name:
        keys.extend(
            [
                f"{folder}/{mapping.mapping_name}/{comp.table_name}",
                f"{folder}/{mapping.mapping_name}::{comp.table_name}",
                f"{mapping.mapping_name}::{comp.table_name}",
                comp.table_name,
            ]
        )
    return tuple(k for k in keys if k)


def _cdc_override(
    mapping: MappingIR,
    comp: ComponentIR,
    table: dict[str, str | CdcWatermarkOverride],
) -> str | CdcWatermarkOverride | None:
    if not table:
        return None
    by_lower = {k.strip().lower(): v for k, v in table.items()}
    for key in _component_override_keys(mapping, comp):
        if key.lower() in by_lower:
            return by_lower[key.lower()]
    return None


def _is_direct_source_col_ref(attr: AttributeIR, src: ComponentIR, src_col: str) -> bool:
    expected = {f"{src.name}.{src_col}".lower()}
    if src.table_name:
        expected.add(f"{src.table_name}.{src_col}".lower())
    parsed = (attr.parsed_expression or "").strip()
    ref_match = _REF_ONLY_RE.match(parsed)
    if ref_match:
        resolved = (attr.expr_refs or {}).get(ref_match.group(1), "").strip().lower()
        if resolved in expected:
            return True
    raw = re.sub(r"^default\.", "", (attr.expression or "").strip(), flags=re.IGNORECASE)
    return raw.lower() in expected


def resolve_cdc_watermark(
    mapping: MappingIR,
    src: ComponentIR,
    tgt: ComponentIR,
    *,
    materialization: str,
    overrides: OverridesConfig,
) -> CdcWatermarkResolution | None:
    """Resolve the reviewed CDC watermark column pair for `(src, tgt)`, or a fail-closed blocker."""
    reason = cdc_source_reason(src)
    if reason is None:
        return None

    raw_ov = _cdc_override(mapping, src, overrides.cdc_watermark_overrides)
    if raw_ov is None:
        return CdcWatermarkResolution(
            source_component=src.name,
            reason=reason,
            blocker=(
                f"CDC source '{src.name}' ({reason}) has no reviewed watermark override; "
                "set cdc_watermark_overrides in overrides.yml so incremental runs do not re-read the full table"
            ),
        )

    if isinstance(raw_ov, CdcWatermarkOverride):
        req_src_col = raw_ov.source_column
        req_tgt_col = raw_ov.target_column
    else:
        req_src_col = str(raw_ov)
        req_tgt_col = None

    if materialization != "incremental":
        return CdcWatermarkResolution(
            source_component=src.name,
            reason=reason,
            blocker=(
                f"CDC source '{src.name}' ({reason}) requires an incremental target materialization "
                f"for is_incremental() watermark filtering (got '{materialization}'); "
                "set materialization_overrides to 'incremental' or 'incremental:append'"
            ),
        )

    src_attr = next((a for a in src.attributes if a.name.lower() == req_src_col.lower()), None)
    if src_attr is None:
        avail = ", ".join(a.name for a in src.attributes[:8]) or "none"
        return CdcWatermarkResolution(
            source_component=src.name,
            reason=reason,
            blocker=(
                f"cdc_watermark_overrides column '{req_src_col}' does not exist on CDC source "
                f"'{src.name}' (available: {avail})"
            ),
        )

    tgt_attr: AttributeIR | None = None
    if req_tgt_col is not None:
        tgt_attr = next((a for a in tgt.attributes if a.name.lower() == req_tgt_col.lower()), None)
        if tgt_attr is None:
            avail = ", ".join(a.name for a in tgt.attributes[:8]) or "none"
            return CdcWatermarkResolution(
                source_component=src.name,
                reason=reason,
                blocker=(
                    f"cdc_watermark_overrides target_column '{req_tgt_col}' for CDC source '{src.name}' "
                    f"does not exist on target '{tgt.name}' (available: {avail})"
                ),
            )
    else:
        tgt_attr = next((a for a in tgt.attributes if a.name.lower() == src_attr.name.lower()), None)
        if tgt_attr is None:
            direct = [a for a in tgt.attributes if _is_direct_source_col_ref(a, src, src_attr.name)]
            if len(direct) == 1:
                tgt_attr = direct[0]
        if tgt_attr is None:
            return CdcWatermarkResolution(
                source_component=src.name,
                reason=reason,
                blocker=(
                    f"CDC watermark column '{src_attr.name}' from source '{src.name}' is not present on "
                    f"target '{tgt.name}' (required to read max() from {{{{ this }}}}); "
                    "map it to the target or set target_column in cdc_watermark_overrides"
                ),
            )

    return CdcWatermarkResolution(
        source_component=src.name,
        reason=reason,
        source_column=src_attr.name,
        target_column=tgt_attr.name,
        blocker=None,
    )


_TRUNCATE_OPTIONS = ("TRUNCATE_TARGET_TABLE", "TRUNCATE", "DELETE_ALL", "DELETE_TARGET_TABLE")


def _override(mapping: MappingIR, comp: ComponentIR, table: Mapping[str, object]) -> object | None:
    if not table:
        return None
    keys = _component_override_keys(mapping, comp)
    for key in keys:
        if key in table:
            return table[key]
    by_lower = {k.strip().lower(): v for k, v in table.items()}
    for key in keys:
        if key.lower() in by_lower:
            return by_lower[key.lower()]
    return None


def resolve_column_override(
    mapping: MappingIR,
    comp: ComponentIR,
    col_name: str,
    table: dict[str, dict[str, str]],
) -> str | None:
    """Case-insensitive lookup in a component -> {column -> value} override mapping."""
    if not table:
        return None
    by_lower = {k.strip().lower(): v for k, v in table.items()}
    for key in _component_override_keys(mapping, comp):
        if key.lower() in by_lower:
            col_map = by_lower[key.lower()]
            for c_key, c_val in col_map.items():
                if c_key.lower() == col_name.lower():
                    return c_val
    return None


def is_flow_control_acknowledged(
    mapping: MappingIR,
    target: ComponentIR,
    overrides: OverridesConfig,
    *,
    ambiguous_bare_components: Collection[str] = (),
) -> bool:
    """Return True when CKM FLOW_CONTROL on `target` is acknowledged via qualified or unambiguous key."""
    if not overrides.flow_control_acknowledged:
        return False
    entries = {str(e).strip().lower() for e in overrides.flow_control_acknowledged if str(e).strip()}
    ambiguous = {str(c).strip().lower() for c in ambiguous_bare_components if str(c).strip()}
    folder = mapping.folder_name or mapping.project_name or "DEFAULT"
    qualified_candidates = [
        f"{folder}/{mapping.mapping_name}::{target.name}",
        f"{folder}/{mapping.mapping_name}/{target.name}",
        f"{mapping.mapping_name}::{target.name}",
    ]
    if target.table_name:
        qualified_candidates.extend(
            [
                f"{folder}/{mapping.mapping_name}::{target.table_name}",
                f"{folder}/{mapping.mapping_name}/{target.table_name}",
                f"{mapping.mapping_name}::{target.table_name}",
            ]
        )
    if any(cand.lower() in entries for cand in qualified_candidates):
        return True
    bare_candidates = [target.name]
    if target.table_name:
        bare_candidates.append(target.table_name)
    for bare in bare_candidates:
        bare_l = bare.strip().lower()
        if bare_l in entries and bare_l not in ambiguous:
            return True
    return False


def collect_known_override_targets(
    mappings: Sequence[MappingIR],
    *,
    reusables: Sequence[MappingIR] = (),
    overrides: OverridesConfig | None = None,
) -> tuple[set[str], set[str], set[str], set[str], set[str]]:
    """Collect (known_models, known_folders, known_dbdnames, known_components, known_variables) from IR."""
    from odi2dbt.ingest.var_parser import extract_referenced_vars

    ov = overrides or OverridesConfig()
    known_models: set[str] = set()
    known_folders: set[str] = set()
    known_dbdnames: set[str] = set()
    known_components: set[str] = set()
    known_variables: set[str] = set()

    all_maps = [*mappings, *reusables]
    for m in all_maps:
        folder = m.folder_name or m.project_name or "DEFAULT"
        known_folders.add(folder)
        if m.folder_name:
            known_folders.add(m.folder_name)
        if m.project_name:
            known_folders.add(m.project_name)
            known_dbdnames.add(m.project_name)

        for comp in m.components:
            known_components.add(f"{folder}/{m.mapping_name}/{comp.name}")
            if comp.table_name and comp.table_name.lower() != comp.name.lower():
                known_components.add(f"{folder}/{m.mapping_name}/{comp.table_name}")
            if comp.model_name:
                known_dbdnames.add(comp.model_name)

        for src in m.source_components:
            raw_model = src.model_name or m.project_name or "odi_raw"
            known_dbdnames.add(raw_model)
            tbl_slug = slugify(src.table_name or src.name)
            raw_schema = slugify(raw_model)
            known_models.add(tbl_slug)
            known_models.add(f"stg_{raw_schema}__{tbl_slug}")
            mapped_schema = slugify(_lookup_schema_override(raw_model, ov.schema_overrides))
            known_models.add(f"stg_{mapped_schema}__{tbl_slug}")

        for tgt in m.target_components:
            known_models.add(slugify(tgt.table_name or tgt.name))

        for var_entry in m.variables:
            raw_name = (var_entry.get("name") or "").strip().lstrip("#:")
            scope = (var_entry.get("scope") or "").strip()
            if not raw_name:
                continue
            known_variables.add(raw_name)
            short = raw_name.split(".", 1)[-1] if "." in raw_name else raw_name
            known_variables.add(short)
            if scope:
                known_variables.add(f"{scope}.{short}")
            if m.project_name:
                known_variables.add(f"{m.project_name}.{short}")

        for rkey in m.resolved_vars:
            cleaned = str(rkey).strip().lstrip("#:")
            if cleaned:
                known_variables.add(cleaned)
                if "." in cleaned:
                    known_variables.add(cleaned.split(".", 1)[-1])

        for ref_tok in extract_referenced_vars(m):
            cleaned = ref_tok.strip().lstrip("#:")
            if not cleaned:
                continue
            known_variables.add(cleaned)
            if "." in cleaned:
                known_variables.add(cleaned.split(".", 1)[-1])
            elif m.project_name:
                known_variables.add(f"{m.project_name}.{cleaned}")

    for rm in reusables:
        known_models.add(rm.artifact_id)
        known_models.add(rm.mapping_name)
        known_models.add(shared_reusable_model_name(rm))
        known_models.add(
            shared_reusable_model_name(rm, model_name_overrides=ov.model_name_overrides)
        )

    return known_models, known_folders, known_dbdnames, known_components, known_variables


def _attr_flag(attr: AttributeIR, name: str) -> str:
    return str((attr.properties or {}).get(name, "")).strip().lower()


def _km_options_upper(km: KnowledgeModuleIR) -> dict[str, str]:
    return {k.strip().upper(): ("" if v is None else str(v).strip()) for k, v in km.options.items()}


def compute_merge_exclude_columns(comp: ComponentIR, unique_key: list[str]) -> list[str]:
    """Return columns excluded from merge UPDATEs (UPDATE_INDICATOR=false or unmapped non-key)."""
    key_set = {k.lower() for k in unique_key}
    return list(
        dict.fromkeys(
            a.name
            for a in comp.attributes
            if _attr_flag(a, "UPDATE_INDICATOR") == "false"
            or (is_unmapped_target_attr(a) and a.name.lower() not in key_set)
        )
    )


def insert_only_missing_key_blocker(km_name: str | None) -> str:
    label = km_name or "Incremental IKM"
    return (
        f"{label} has UPDATE=false (insert-only new keys) but no update key was found for the "
        "NOT EXISTS anti-join; set unique_key_overrides in overrides.yml"
    )


def target_type_blocker_message(attr_name: str, lossy_reason: str) -> str:
    return f"target column '{attr_name}' has a lossy type mapping: {lossy_reason}"


def analyze_unmapped_target_column(
    mapping: MappingIR,
    tgt: ComponentIR,
    attr: AttributeIR,
    *,
    materialization: str,
    incremental_strategy: str | None,
    unique_key: list[str],
    overrides: OverridesConfig,
) -> UnmappedColumnResolution | None:
    """Return the load policy for an unmapped target column, or None if it is mapped."""
    if not is_unmapped_target_attr(attr):
        return None

    ov_expr = resolve_column_override(mapping, tgt, attr.name, overrides.unmapped_column_overrides)
    key_set = {k.lower() for k in unique_key}
    in_key = attr.name.lower() in key_set
    is_mandatory = (not attr.nullable) or attr.is_pk or in_key

    if ov_expr is not None:
        cleaned = ov_expr.strip()
        if cleaned.upper() != "NULL":
            return UnmappedColumnResolution(column_name=attr.name, override_expr=cleaned)
        if is_mandatory:
            role_lbl = "unique_key" if in_key else ("primary key" if attr.is_pk else "NOT NULL")
            return UnmappedColumnResolution(
                column_name=attr.name,
                blocker_code="ODI-GEN-009",
                blocker=(
                    f"unmapped target column '{attr.name}' ({role_lbl}) cannot be overridden to NULL; "
                    "set a non-null expression in unmapped_column_overrides in overrides.yml"
                ),
                include_in_review_blockers=True,
            )
        return UnmappedColumnResolution(column_name=attr.name, override_expr="NULL", allow_null=True)

    if in_key or not attr.nullable:
        role_lbl = "in unique_key" if in_key else "NOT NULL"
        return UnmappedColumnResolution(
            column_name=attr.name,
            blocker_code="ODI-GEN-009",
            blocker=(
                f"unmapped target column '{attr.name}' ({role_lbl}) cannot be loaded as NULL; "
                "set unmapped_column_overrides in overrides.yml with an explicit expression"
            ),
            include_in_review_blockers=True,
        )

    if materialization == "incremental" and incremental_strategy == "append":
        return UnmappedColumnResolution(
            column_name=attr.name,
            blocker_code="ODI-GEN-009",
            blocker=(
                f"unmapped target column '{attr.name}' on incremental:append model would lose "
                "database defaults/triggers if loaded as CAST(NULL ...); set unmapped_column_overrides "
                "in overrides.yml with the column default expression or 'NULL' if nullable"
            ),
            include_in_review_blockers=True,
        )

    if materialization == "incremental" and incremental_strategy == "merge":
        return UnmappedColumnResolution(
            column_name=attr.name,
            blocker_code="ODI-GEN-009",
            blocker=(
                f"unmapped target column '{attr.name}' on incremental:merge model is excluded from "
                "merge updates (merge_exclude_columns) but would still load NULL on INSERT (losing "
                "database defaults); set unmapped_column_overrides in overrides.yml with the default "
                "expression or 'NULL'"
            ),
            include_in_review_blockers=True,
        )

    if attr.is_pk:
        return UnmappedColumnResolution(
            column_name=attr.name,
            blocker_code="ODI-GEN-007",
            blocker=(
                f"unmapped primary key column '{attr.name}' cannot be loaded as NULL; "
                "set unmapped_column_overrides in overrides.yml with an explicit expression"
            ),
            include_in_review_blockers=False,
        )

    return UnmappedColumnResolution(column_name=attr.name, allow_null=True)


def extract_update_key(
    mapping: MappingIR, comp: ComponentIR, overrides: OverridesConfig
) -> tuple[list[str], str | None]:
    """Return (merge key columns, problem). ODI merges on UPDATE_KEY or KEY_INDICATOR, not the PK."""
    ov = _override(mapping, comp, overrides.unique_key_overrides)
    if ov:
        return list(ov), None
    upd_key = (comp.properties.get("UPDATE_KEY") or "").strip()
    if upd_key:
        for con in comp.constraints:
            if str(con.get("name", "")).upper() == upd_key.split(".")[-1].upper() and con.get("columns"):
                return list(con["columns"]), None
        return [], f"UPDATE_KEY '{upd_key}' does not match an exported key constraint"
    key_attrs = [a.name for a in comp.attributes if _attr_flag(a, "KEY_INDICATOR") == "true"]
    if key_attrs:
        return key_attrs, None
    pks = [a.name for a in comp.attributes if a.is_pk]
    if pks:
        return pks, None
    for con in comp.constraints:
        if con.get("type") == "PK" and con.get("columns"):
            return list(con["columns"]), None
    return [], None


_extract_update_key = extract_update_key


def scd2_entry(
    mapping: MappingIR, target: ComponentIR, overrides: OverridesConfig
) -> Scd2Target | None:
    entry = _override(mapping, target, overrides.scd2_targets)
    return entry if isinstance(entry, Scd2Target) else None


def apply_scd2_targets(mapping: MappingIR, overrides: OverridesConfig) -> MappingIR:
    """Apply ``scd2_targets`` to one mapping. Raise ``ValueError`` for an unusable entry."""
    if not overrides.scd2_targets:
        return mapping
    return scd2_input_mapping(mapping, lambda comp: scd2_entry(mapping, comp, overrides))


def is_scd2_history(pm: ProposedModel, snapshots: Sequence[ProposedSnapshot]) -> bool:
    """True for the view that shows a snapshot in the legacy layout of its SCD Type 2 table."""
    return (
        pm.layer == "marts"
        and pm.target_component is None
        and any(pm.upstream_refs == [sn.snapshot_name] for sn in snapshots)
    )


def _scd2_load_plan(ikms: list[KnowledgeModuleIR], blockers: list[str]) -> IkmLoadPlan:
    """Plan the snapshot input. An IKM option that changes the history load stays blocked."""
    name = ikms[0].name if ikms else None
    for km in ikms:
        opts = _km_options_upper(km)
        wrong = {
            o: opts[o] for o in _TRUNCATE_OPTIONS if o in opts and _parse_bool_flag(opts[o]) is not False
        }
        wrong |= {
            o: opts[o]
            for o in ("INSERT", "UPDATE")
            if o in opts and _parse_bool_flag(opts[o]) is not True
        }
        if wrong:
            msg = f"{km.name} option(s) {wrong} change how the SCD Type 2 history is kept"
            return IkmLoadPlan(
                "table", None, ikm_name=name, option_blocker=msg, review_blockers=(*blockers, msg)
            )
    return IkmLoadPlan("table", None, ikm_name=name, review_blockers=tuple(blockers))


def resolve_ikm_load_plan(
    mapping: MappingIR,
    target: ComponentIR,
    overrides: OverridesConfig,
    *,
    ambiguous_flow_control_components: Collection[str] = (),
) -> IkmLoadPlan:
    """Resolve the dbt load strategy and any IKM option blockers for `target`.

    Unknown or unsupported IKM load options (for example INSERT=false, non-boolean flags,
    or TRUNCATE=true with INSERT=false) are never ignored or guessed: they fail closed.
    """
    blockers: list[str] = []
    ikms = [km for km in target.knowledge_modules if km.km_type == "IKM"]
    for km in target.knowledge_modules:
        opts = _km_options_upper(km)
        flow = _parse_bool_flag(opts.get("FLOW_CONTROL"))
        acked = is_flow_control_acknowledged(
            mapping,
            target,
            overrides,
            ambiguous_bare_components=ambiguous_flow_control_components,
        )
        if km.km_type in ("IKM", "CKM") and flow is True and not acked:
            blockers.append(
                f"{km.name} has FLOW_CONTROL=true: ODI moves invalid rows to an E$ error table "
                "and does not load them; add the target to flow_control_acknowledged after review"
            )
            break

    if scd2_entry(mapping, target, overrides) is not None:
        return _scd2_load_plan(ikms, blockers)

    tbl_slug = slugify(target.table_name or target.name)
    ov = _override(mapping, target, overrides.materialization_overrides) or _lookup_ci(
        tbl_slug, overrides.materialization_overrides
    )
    if ov:
        ov_str = str(ov)
        if ov_str == "snapshot":
            return IkmLoadPlan("table", None, is_scd2_snapshot=True, review_blockers=tuple(blockers))
        if ov_str in ("incremental", "incremental:merge"):
            return IkmLoadPlan("incremental", "merge", review_blockers=tuple(blockers))
        if ov_str in ("incremental:append", "append"):
            return IkmLoadPlan("incremental", "append", review_blockers=tuple(blockers))
        if ov_str in ("table", "view", "ephemeral"):
            return IkmLoadPlan(ov_str, None, review_blockers=tuple(blockers))
        return IkmLoadPlan(
            UNRESOLVED_MATERIALIZATION,
            None,
            review_blockers=(
                *blockers,
                f"unknown materialization override '{ov_str}'; {SET_MATERIALIZATION_OVERRIDE}",
            ),
        )

    intg_prop = (target.properties.get("INTEGRATION_TYPE") or "").upper()
    for km in target.knowledge_modules:
        km_intg = (km.integration_type or "").upper()
        if "SLOWLY_CHANGING_DIMENSION" in km_intg or "SLOWLY CHANGING DIMENSION" in km.name.upper():
            return IkmLoadPlan("table", None, is_scd2_snapshot=True, ikm_name=km.name, review_blockers=tuple(blockers))
    if len(ikms) > 1:
        names = ", ".join(km.name for km in ikms)
        return IkmLoadPlan(
            UNRESOLVED_MATERIALIZATION,
            None,
            review_blockers=(
                *blockers,
                f"target has more than one IKM ({names}): the load strategy cannot be derived; "
                f"{SET_MATERIALIZATION_OVERRIDE}",
            ),
        )
    if not ikms:
        if intg_prop == "INCREMENTAL_UPDATE":
            return IkmLoadPlan("incremental", "merge", review_blockers=tuple(blockers))
        return IkmLoadPlan(
            UNRESOLVED_MATERIALIZATION,
            None,
            review_blockers=(
                *blockers,
                f"no IKM in the export: the load strategy is unknown; {SET_MATERIALIZATION_OVERRIDE}",
            ),
        )

    km = ikms[0]
    km_up = km.name.upper()
    opts = _km_options_upper(km)

    if "MERGE" in km_up or "INCREMENTAL" in km_up or "UPDATE" in km_up:
        trunc_present = {o: opts[o] for o in _TRUNCATE_OPTIONS if o in opts}
        trunc_parsed = {o: _parse_bool_flag(v) for o, v in trunc_present.items()}
        bad_opts = {o: trunc_present[o] for o, v in trunc_parsed.items() if v is None}

        insert_val = _parse_bool_flag(opts["INSERT"]) if "INSERT" in opts else True
        if "INSERT" in opts and insert_val is None:
            bad_opts["INSERT"] = opts["INSERT"]
        update_val = _parse_bool_flag(opts["UPDATE"]) if "UPDATE" in opts else True
        if "UPDATE" in opts and update_val is None:
            bad_opts["UPDATE"] = opts["UPDATE"]

        if bad_opts:
            msg = (
                f"{km.name}: non-boolean load option(s) {bad_opts}; "
                "cannot derive dbt load strategy; set materialization_overrides in overrides.yml"
            )
            return IkmLoadPlan(
                UNRESOLVED_MATERIALIZATION,
                None,
                ikm_name=km.name,
                option_blocker=msg,
                review_blockers=(*blockers, msg),
            )

        true_truncs = sorted(o for o, v in trunc_parsed.items() if v is True)
        if true_truncs:
            if insert_val is False:
                trunc_list = ", ".join(true_truncs)
                msg = (
                    f"{km.name} has {trunc_list}=true with INSERT=false: ODI empties the target "
                    "table without inserting rows; dbt cannot represent a destructive truncate-only "
                    "load; review and set materialization_overrides in overrides.yml"
                )
                return IkmLoadPlan(
                    UNRESOLVED_MATERIALIZATION,
                    None,
                    ikm_name=km.name,
                    option_blocker=msg,
                    review_blockers=(*blockers, msg),
                )
            return IkmLoadPlan("table", None, ikm_name=km.name, review_blockers=tuple(blockers))

        if insert_val is False:
            if update_val is False:
                msg = (
                    f"{km.name} has INSERT=false and UPDATE=false: ODI performs neither inserts "
                    "nor updates; dbt incremental merge would upsert rows; review and set "
                    "materialization_overrides in overrides.yml"
                )
            else:
                msg = (
                    f"{km.name} has INSERT=false (update-only load): dbt incremental merge always "
                    "inserts unmatched rows (WHEN NOT MATCHED THEN INSERT) and full-refresh builds "
                    "a new table; set materialization_overrides in overrides.yml or implement an "
                    "update-only strategy"
                )
            return IkmLoadPlan(
                UNRESOLVED_MATERIALIZATION,
                None,
                ikm_name=km.name,
                option_blocker=msg,
                review_blockers=(*blockers, msg),
            )

        if update_val is False:
            return IkmLoadPlan(
                "incremental",
                "append",
                insert_only_anti_join=True,
                ikm_name=km.name,
                review_blockers=tuple(blockers),
            )

        return IkmLoadPlan("incremental", "merge", ikm_name=km.name, review_blockers=tuple(blockers))

    if "APPEND" in km_up or "INSERT" in km_up:
        if "INSERT" in opts:
            ins_val = _parse_bool_flag(opts["INSERT"])
            if ins_val is None:
                msg = (
                    f"{km.name}: non-boolean INSERT option '{opts['INSERT']}'; "
                    "set materialization_overrides in overrides.yml"
                )
                return IkmLoadPlan(
                    UNRESOLVED_MATERIALIZATION,
                    None,
                    ikm_name=km.name,
                    option_blocker=msg,
                    review_blockers=(*blockers, msg),
                )
            if ins_val is False:
                msg = (
                    f"{km.name} has INSERT=false: ODI inserts no rows; dbt cannot represent a "
                    "no-insert append/insert load; set materialization_overrides in overrides.yml"
                )
                return IkmLoadPlan(
                    UNRESOLVED_MATERIALIZATION,
                    None,
                    ikm_name=km.name,
                    option_blocker=msg,
                    review_blockers=(*blockers, msg),
                )
        present = {o: opts[o] for o in _TRUNCATE_OPTIONS if o in opts}
        parsed = {o: _parse_bool_flag(v) for o, v in present.items()}
        if any(v is True for v in parsed.values()):
            return IkmLoadPlan("table", None, ikm_name=km.name, review_blockers=tuple(blockers))
        if present and all(v is False for v in parsed.values()):
            return IkmLoadPlan("incremental", "append", ikm_name=km.name, review_blockers=tuple(blockers))
        return IkmLoadPlan(
            UNRESOLVED_MATERIALIZATION,
            None,
            ikm_name=km.name,
            review_blockers=(
                *blockers,
                f"{km.name}: truncate/delete option is missing or not true/false ({present or 'absent'}); "
                f"the dbt materialization (table vs append) cannot be derived; {SET_MATERIALIZATION_OVERRIDE}",
            ),
        )

    return IkmLoadPlan(
        UNRESOLVED_MATERIALIZATION,
        None,
        ikm_name=km.name,
        review_blockers=(
            *blockers,
            f"IKM '{km.name}' load semantics are not known to odi2dbt; {SET_MATERIALIZATION_OVERRIDE}",
        ),
    )


def _classify_target_materialization(
    mapping: MappingIR,
    target: ComponentIR,
    overrides: OverridesConfig,
) -> tuple[str, str | None, bool, list[str]]:
    plan = resolve_ikm_load_plan(mapping, target, overrides)
    return plan.materialization, plan.incremental_strategy, plan.is_scd2_snapshot, list(plan.review_blockers)


def build_hierarchy_proposal(
    mapping: MappingIR,
    *,
    package: PackageIR | None = None,
    target_dialect: str = "oracle",
    schema_freeze: bool = True,
    overrides: OverridesConfig | None = None,
    reusable_mappings: Sequence[MappingIR] | Mapping[str, MappingIR] | None = None,
    reusable_usage_counts: Mapping[str, int] | None = None,
    ambiguous_flow_control_components: Collection[str] = (),
) -> HierarchyProposal:
    """Synthesize a reviewable HierarchyProposal from a MappingIR and optional PackageIR."""
    from odi2dbt.convert.dialects import resolve_target_datatype

    ov = overrides or OverridesConfig()
    mapping = apply_scd2_targets(mapping, ov)
    rm_index = ReusableMappingIndex(reusable_mappings)
    usage_counts = {k.upper(): v for k, v in (reusable_usage_counts or {}).items()}
    graph = build_component_graph(mapping)
    folder_slug = slugify(mapping.folder_name or mapping.project_name or "default")
    map_slug = slugify(mapping.mapping_name)
    multi_package = package if package is not None and package.multi_mapping else None
    if multi_package is not None:
        pkg_slug = None  # each mapping of the package is a unit of its own
    elif package is not None:
        pkg_slug = slugify(package.package_name)
    else:
        pkg_slug = slugify(mapping.package_name) if mapping.package_name else None
    unit_slug = pkg_slug or map_slug

    models: list[ProposedModel] = []
    snapshots: list[ProposedSnapshot] = []
    offload_tasks: list[OffloadTask] = []
    stg_by_comp: dict[str, str] = {}
    rm_stg_by_key: dict[tuple[str, str], str] = {}
    stg_models: dict[str, ProposedModel] = {}
    task_names: set[str] = set()
    seed_specs = mapping_lookup_seeds(mapping)

    def _add_offload(task: OffloadTask) -> None:
        if task.task_name in task_names:
            return
        task_names.add(task.task_name)
        offload_tasks.append(task)

    def _register_source(
        owner_map: MappingIR,
        src: ComponentIR,
        *,
        from_reusable: bool = False,
    ) -> str:
        if not from_reusable and src.name in seed_specs:
            return seed_specs[src.name].seed_name
        raw_model = src.model_name or owner_map.project_name or mapping.project_name or "odi_raw"
        src_schema = slugify(_lookup_schema_override(raw_model, ov.schema_overrides))
        tbl_slug = slugify(src.table_name or src.name)
        stg_name = str(_override(owner_map, src, ov.model_name_overrides) or f"stg_{src_schema}__{tbl_slug}")

        if src.comp_type == "FILE":
            _add_offload(
                OffloadTask(
                    task_name=f"offload_{tbl_slug}_file",
                    engine="dlt",
                    source_component=src.name,
                    reason="FILE datastore ingestion decoupled from dbt SQL (ODI-ANA-003)",
                    manifest_path=f"offload/{unit_slug}_{tbl_slug}_offload.yml",
                )
            )

        for km in src.knowledge_modules:
            km_up = km.name.upper()
            if km.km_type == "LKM" or any(k in km_up for k in ("SQOOP", "HIVE-HBASE", "FILE TO ")):
                engine = "spark" if "SQOOP" in km_up or "SPARK" in km_up else "dlt"
                _add_offload(
                    OffloadTask(
                        task_name=f"offload_{tbl_slug}_lkm",
                        engine=engine,
                        source_component=src.name,
                        reason=f"Cross-technology {km.name} decoupled from dbt SQL (ODI-ANA-003)",
                        manifest_path=f"offload/{unit_slug}_{tbl_slug}_lkm_offload.yml",
                    )
                )
        cdc_reason = cdc_source_reason(src)
        if cdc_reason is not None:
            _add_offload(
                OffloadTask(
                    task_name=f"offload_{tbl_slug}_cdc",
                    engine="airbyte_cdc",
                    source_component=src.name,
                    reason=f"Journalized source ({cdc_reason}) decoupled into CDC stream (ODI-ANA-003)",
                    manifest_path=f"offload/{unit_slug}_{tbl_slug}_cdc_offload.yml",
                )
            )

        if stg_name in stg_models:
            if not from_reusable and src.name != stg_models[stg_name].source_component:
                if src.name not in stg_models[stg_name].shared_source_components:
                    stg_models[stg_name].shared_source_components.append(src.name)
            return stg_name
        pm = ProposedModel(
            layer="staging",
            model_name=stg_name,
            relative_path=f"models/staging/{src_schema}/{stg_name}.sql",
            materialization="view",
            upstream_refs=[f"source:{src_schema}.{tbl_slug}"],
            source_component=src.name,
            reusable_mapping=owner_map.artifact_id if from_reusable else None,
            rationale=(
                f"Source {src.comp_type} {src.name} (via reusable mapping {owner_map.mapping_name})"
                if from_reusable
                else f"Source {src.comp_type} {src.name}"
            ),
        )
        stg_models[stg_name] = pm
        models.append(pm)
        return stg_name

    for src in mapping.source_components:
        stg_by_comp[src.name] = _register_source(mapping, src, from_reusable=False)

    reusable_sources = collect_reusable_sources(mapping, rm_index)
    for rm_owner, rm_src in reusable_sources:
        rm_stg_by_key[(rm_owner.artifact_id.upper(), rm_src.name)] = _register_source(
            rm_owner, rm_src, from_reusable=True
        )

    shared_rm_models: dict[str, ProposedModel] = {}
    reusable_refs_by_comp: dict[str, tuple[str, ...]] = {}
    shared_rm_comp_names: set[str] = set()
    has_reusable_cdc = False

    def _reusable_mat_override(rm: MappingIR, model_name: str) -> Literal["view", "ephemeral", "table"]:
        by_lower = {k.lower(): str(v).strip().lower() for k, v in ov.materialization_overrides.items()}
        for key in (rm.artifact_id, rm.mapping_name, model_name):
            val = by_lower.get(key.lower())
            if val in ("view", "ephemeral", "table"):
                return val
        return "ephemeral"

    def _plan_reusable_comp(
        caller: MappingIR,
        comp: ComponentIR,
        stack: frozenset[str],
    ) -> tuple[tuple[str, ...], bool]:
        nonlocal has_reusable_cdc
        res = rm_index.resolve(comp, caller_mapping=caller)
        if res.mapping is None:
            return (), False
        rm = res.mapping
        aid_u = rm.artifact_id.upper()
        if aid_u in stack:
            return (), False
        if has_cdc_source_recursive(rm, rm_index):
            has_reusable_cdc = True
        nested_refs: list[str] = []
        for nc in rm.components:
            if is_reusable_component(nc):
                n_refs, _ = _plan_reusable_comp(rm, nc, stack | {aid_u})
                nested_refs.extend(n_refs)
        direct_stgs = [
            rm_stg_by_key[(aid_u, s.name)]
            for s in rm.source_components
            if (aid_u, s.name) in rm_stg_by_key
        ]
        rm_upstreams = sorted(dict.fromkeys([*direct_stgs, *nested_refs]))
        use_shared, _err = should_use_shared_model(
            comp,
            rm,
            rm_index,
            caller_count=usage_counts.get(aid_u, 1),
        )
        if use_shared:
            rm_model_name = shared_reusable_model_name(
                rm, model_name_overrides=ov.model_name_overrides
            )
            if rm_model_name not in shared_rm_models:
                pm = ProposedModel(
                    layer="intermediate",
                    model_name=rm_model_name,
                    relative_path=shared_reusable_relative_path(rm_model_name),
                    materialization=_reusable_mat_override(rm, rm_model_name),
                    upstream_refs=rm_upstreams,
                    reusable_mapping=rm.artifact_id,
                    rationale=f"Shared reusable mapping {rm.mapping_name} (referenced via ref)",
                )
                shared_rm_models[rm_model_name] = pm
                models.append(pm)
            return (rm_model_name,), True
        return tuple(rm_upstreams), False

    for comp in mapping.components:
        if is_reusable_component(comp):
            refs, is_shared = _plan_reusable_comp(mapping, comp, frozenset())
            if refs:
                reusable_refs_by_comp[comp.name] = refs
            if is_shared:
                shared_rm_comp_names.add(comp.name)

    target_plans: list[tuple[ComponentIR, str, str, IkmLoadPlan]] = []
    for tgt in mapping.target_components:
        tbl_slug = slugify(tgt.table_name or tgt.name)
        mart_name = str(_override(mapping, tgt, ov.model_name_overrides) or tbl_slug)
        plan = resolve_ikm_load_plan(
            mapping,
            tgt,
            ov,
            ambiguous_flow_control_components=ambiguous_flow_control_components,
        )
        target_plans.append((tgt, tbl_slug, mart_name, plan))

    mart_target_names = [tgt.name for tgt, _tbl, _mn, plan in target_plans if not plan.is_scd2_snapshot]
    shared_int = resolve_shared_intermediate_plan(
        mapping,
        graph,
        mart_target_names,
        stg_by_comp,
        extra_refs_by_comp=reusable_refs_by_comp,
        shared_reusable_comps=shared_rm_comp_names,
        has_reusable_cdc=has_reusable_cdc,
    )
    transforms = [c for c in mapping.components if c.role == "TRANSFORM"]
    int_name: str | None = None
    if shared_int is not None:
        int_name = f"int_{folder_slug}__{map_slug}"
        shared_transforms = [c for c in transforms if c.name in shared_int.shared_components]
        models.append(
            ProposedModel(
                layer="intermediate",
                model_name=int_name,
                relative_path=f"models/intermediate/{folder_slug}/{int_name}.sql",
                materialization="ephemeral",
                upstream_refs=list(shared_int.upstream_staging_refs),
                rationale=(
                    f"Transforms ({', '.join(c.comp_type for c in (shared_transforms or transforms)[:4])})"
                    + (f"; fan-out at {', '.join(graph.fanout_components)}" if graph.fanout_components else "")
                ),
            )
        )

    def _target_upstreams(tgt_name: str, *, allow_shared_int: bool) -> list[str]:
        if allow_shared_int and shared_int is not None and int_name is not None:
            branch = upstream_components(mapping, graph, tgt_name, stop_at=shared_int.sink_component)
            refs: list[str] = [int_name] if shared_int.sink_component in branch else []
            extra: set[str] = set()
            for n in branch:
                if n == shared_int.sink_component:
                    continue
                if n in stg_by_comp:
                    extra.add(stg_by_comp[n])
                if n in reusable_refs_by_comp:
                    extra.update(reusable_refs_by_comp[n])
            refs.extend(r for r in sorted(extra) if r not in refs)
            return refs or [int_name]
        up_comps = upstream_components(mapping, graph, tgt_name)
        refs_set: set[str] = set()
        for n in up_comps:
            if n in stg_by_comp:
                refs_set.add(stg_by_comp[n])
            if n in reusable_refs_by_comp:
                refs_set.update(reusable_refs_by_comp[n])
        if not refs_set and not mapping.connections and not graph.implicit_edges:
            for s in mapping.source_components:
                if s.name in stg_by_comp:
                    refs_set.add(stg_by_comp[s.name])
            for comp_refs in reusable_refs_by_comp.values():
                refs_set.update(comp_refs)
        return sorted(refs_set)

    src_dialect = mapping_source_dialect(mapping)
    mart_models: list[ProposedModel] = []
    history_views: list[ProposedModel] = []
    for tgt, tbl_slug, mart_name, plan in target_plans:
        mat, inc_strat, is_scd2 = plan.materialization, plan.incremental_strategy, plan.is_scd2_snapshot
        blockers = list(plan.review_blockers)
        keys, key_problem = extract_update_key(mapping, tgt, ov)
        if key_problem and mat == "incremental":
            blockers.append(key_problem)
        if plan.insert_only_anti_join and not keys and not key_problem:
            blockers.append(insert_only_missing_key_blocker(plan.ikm_name))
        upstreams = _target_upstreams(tgt.name, allow_shared_int=not is_scd2)

        for km in tgt.knowledge_modules:
            km_up = km.name.upper()
            if km.has_non_sql_steps:
                _add_offload(
                    OffloadTask(
                        task_name=f"offload_{tbl_slug}_nonsql",
                        engine="airflow_operator",
                        source_component=tgt.name,
                        reason=f"Non-SQL KM/Procedure {km.name} (ODI-GEN-001)",
                        manifest_path=f"offload/{unit_slug}_{tbl_slug}_proc_offload.yml",
                    )
                )
            elif km.km_type == "LKM" or any(k in km_up for k in ("SQOOP", "HIVE-HBASE")):
                _add_offload(
                    OffloadTask(
                        task_name=f"offload_{tbl_slug}_target_transport",
                        engine="spark" if "SQOOP" in km_up else "dlt",
                        source_component=tgt.name,
                        reason=f"Target transport KM {km.name} (ODI-ANA-003)",
                        manifest_path=f"offload/{unit_slug}_{tbl_slug}_transport_offload.yml",
                    )
                )

        if is_scd2:
            snp_name = f"snp_{mart_name}"
            nat_keys = columns_with_role(tgt, "natural_key") or keys
            check_cols = columns_with_role(tgt, "tracked") or [
                a.name for a in tgt.attributes if a.name not in nat_keys and scd_role(a) is None
            ]
            snapshots.append(
                ProposedSnapshot(
                    snapshot_name=snp_name,
                    relative_path=f"snapshots/{folder_slug}/{snp_name}.sql",
                    target_component=tgt.name,
                    unique_key=nat_keys,
                    strategy="check",
                    check_cols=check_cols,
                    upstream_ref=upstreams[0] if upstreams else mart_name,
                    rationale=f"IKM Slowly Changing Dimension on target {tgt.name} (ODI-GEN-003: review)",
                )
            )
        else:
            km_names = [km.name for km in tgt.knowledge_modules if km.km_type == "IKM"]
            effective_keys = (
                keys
                if mat == "incremental" and (inc_strat == "merge" or plan.insert_only_anti_join)
                else []
            )
            exclude: list[str] = []
            if mat == "incremental" and inc_strat == "merge":
                exclude = compute_merge_exclude_columns(tgt, effective_keys)
            if any(_attr_flag(a, "INSERT_INDICATOR") == "false" for a in tgt.attributes):
                blockers.append("some target columns have INSERT_INDICATOR=false (not loaded on insert)")
            for attr in tgt.attributes:
                unmapped = analyze_unmapped_target_column(
                    mapping,
                    tgt,
                    attr,
                    materialization=mat,
                    incremental_strategy=inc_strat,
                    unique_key=effective_keys,
                    overrides=ov,
                )
                if (
                    unmapped is not None
                    and unmapped.blocker is not None
                    and unmapped.include_in_review_blockers
                ):
                    blockers.append(unmapped.blocker)
                type_ov = resolve_column_override(mapping, tgt, attr.name, ov.type_overrides)
                type_res = resolve_target_datatype(
                    attr,
                    target_dialect,
                    source_dialect=src_dialect,
                    override_type=type_ov,
                )
                if type_res.lossy_reason is not None:
                    blockers.append(target_type_blocker_message(attr.name, type_res.lossy_reason))
            up_sources = upstream_source_components(mapping, graph, tgt.name)
            if not up_sources and not mapping.connections and not graph.implicit_edges:
                up_sources = mapping.source_components
            up_all_names = upstream_components(mapping, graph, tgt.name)
            rm_cdc_sources: list[tuple[MappingIR, ComponentIR]] = []
            for comp_name in up_all_names:
                c_obj = next((c for c in mapping.components if c.name == comp_name), None)
                if c_obj is None or not is_reusable_component(c_obj):
                    continue
                rm_res = rm_index.resolve(c_obj, caller_mapping=mapping)
                if rm_res.mapping is not None:
                    for rm_src in rm_res.mapping.source_components:
                        rm_cdc_sources.append((rm_res.mapping, rm_src))
                    rm_cdc_sources.extend(collect_reusable_sources(rm_res.mapping, rm_index))
            for src in up_sources:
                cdc_res = resolve_cdc_watermark(
                    mapping,
                    src,
                    tgt,
                    materialization=mat,
                    overrides=ov,
                )
                if cdc_res is not None and cdc_res.blocker is not None:
                    blockers.append(cdc_res.blocker)
            for _rm_owner, rm_src in rm_cdc_sources:
                cdc_res = resolve_cdc_watermark(
                    mapping,
                    rm_src,
                    tgt,
                    materialization=mat,
                    overrides=ov,
                )
                if cdc_res is not None and cdc_res.blocker is not None and cdc_res.blocker not in blockers:
                    blockers.append(cdc_res.blocker)
            tgt_cdc = cdc_source_reason(tgt)
            if tgt_cdc is not None:
                blockers.append(
                    f"component '{tgt.name}' has {tgt_cdc}, which is only supported on source "
                    "datastores with cdc_watermark_overrides"
                )
            km_label = ", ".join(km_names) if km_names else "no IKM exported"
            if plan.insert_only_anti_join:
                km_label += "; insert-only (UPDATE=false)"
            entry = scd2_entry(mapping, tgt, ov)
            model_name = f"{mart_name}{INPUT_SUFFIX}" if entry else mart_name
            mart_models.append(
                ProposedModel(
                    layer="marts",
                    model_name=model_name,
                    relative_path=f"models/marts/{folder_slug}/{model_name}.sql",
                    materialization=mat,
                    incremental_strategy=inc_strat,
                    unique_key=effective_keys,
                    merge_exclude_columns=exclude,
                    review_blockers=blockers,
                    upstream_refs=upstreams,
                    target_component=tgt.name,
                    rationale=f"Target {tgt.name} ({km_label})",
                )
            )
            if entry is not None:
                snapshots.append(
                    ProposedSnapshot(
                        snapshot_name=f"snp_{mart_name}",
                        relative_path=f"snapshots/{folder_slug}/snp_{mart_name}.sql",
                        target_component=tgt.name,
                        unique_key=entry.natural_key,
                        strategy="check",
                        check_cols=entry.tracked,
                        upstream_ref=model_name,
                        rationale=f"SCD Type 2 versions of {tgt.name} (scd2_targets)",
                    )
                )
                history_views.append(
                    ProposedModel(
                        layer="marts",
                        model_name=mart_name,
                        relative_path=f"models/marts/{folder_slug}/{mart_name}.sql",
                        materialization="view",
                        upstream_refs=[f"snp_{mart_name}"],
                        rationale=f"SCD Type 2 history of {tgt.name} in the legacy layout",
                    )
                )

    mart_by_target = {pm.target_component: pm for pm in mart_models if pm.target_component}
    snapshot_by_target = {sn.target_component: sn for sn in snapshots if sn.target_component}
    tlo_plan = resolve_target_load_order(
        mapping,
        mart_by_target,
        snapshot_by_target,
        all_models=[*models, *mart_models],
    )
    proposal_tlo: list[str] = []
    if tlo_plan.blocker is not None:
        for pm in mart_models:
            pm.review_blockers.append(tlo_plan.blocker)
    elif tlo_plan.ordered_target_names:
        if len(tlo_plan.ordered_target_names) >= 2:
            rank = {t: i for i, t in enumerate(tlo_plan.ordered_target_names)}
            mart_models.sort(key=lambda pm: rank.get(pm.target_component or "", len(rank)))
            for tgt_name, prev_model in tlo_plan.predecessor_by_target.items():
                pm = mart_by_target[tgt_name]
                if prev_model not in pm.upstream_refs:
                    pm.upstream_refs.append(prev_model)
        proposal_tlo = list(tlo_plan.ordered_model_names)

    models.extend(mart_models)
    models.extend(history_views)
    selector_models = [m.model_name for m in models] + [s.snapshot_name for s in snapshots]

    is_dormant = mapping.activity_status == "DORMANT"
    skip = is_dormant
    skip_reason = (
        "SKIP_DORMANT: mapping is DORMANT (0 successful runs in the execution log window)"
        if is_dormant
        else None
    )

    folder_raw = mapping.folder_name or mapping.project_name or "DEFAULT"
    if multi_package is not None:
        unit_raw = mapping.mapping_name
        unit_label = f"mapping {mapping.mapping_name} of package {multi_package.package_name}"
        aux_steps = []  # the package DAG has them
    elif package is not None:
        unit_raw = package.package_name
        unit_label = f"package {package.package_name}"
        aux_steps = [s.name for s in package.aux_steps]
    else:
        unit_raw = mapping.package_name or mapping.mapping_name
        unit_label = f"mapping {mapping.mapping_name}"
        aux_steps = []
    dag_kind = "DbtTaskGroup" if (offload_tasks or aux_steps) else "DbtDag"
    proposal_id = f"prop_{stable_stem(folder_raw, unit_raw)}"
    cosmos_dag_path = f"airflow/dags/dag_{unit_slug}.py"

    tgt_raw_by_comp = {
        tgt.name: (tgt.table_name or tgt.name).strip() for tgt in mapping.target_components
    }
    output_registry = NameRegistry(case_insensitive=True)
    for pm in models:
        if pm.layer == "marts":
            raw_id = tgt_raw_by_comp.get(pm.target_component or "", pm.model_name)
            owner = f"marts:{raw_id}"
        elif pm.layer == "staging":
            owner = f"staging:{pm.model_name}"
        else:
            owner = f"intermediate:{pm.reusable_mapping or pm.model_name}"
        output_registry.register(Path(pm.relative_path).as_posix(), owner)
    for sn in snapshots:
        raw_id = tgt_raw_by_comp.get(sn.target_component, sn.snapshot_name)
        output_registry.register(Path(sn.relative_path).as_posix(), f"snapshot:{raw_id}")
    for off in offload_tasks:
        output_registry.register(Path(off.manifest_path).as_posix(), f"offload:{off.task_name}")
    output_registry.register(Path(cosmos_dag_path).as_posix(), f"cosmos_dag:{proposal_id}")

    return HierarchyProposal(
        proposal_id=proposal_id,
        artifact_id=mapping.artifact_id,
        source_sha256=mapping.source_sha256,
        mapping_name=mapping.mapping_name,
        package_name=package.package_name if package else mapping.package_name,
        folder_name=folder_raw,
        target_dialect=target_dialect,
        schema_freeze=schema_freeze,
        skip=skip,
        skip_reason=skip_reason,
        target_load_order=proposal_tlo,
        models=models,
        snapshots=snapshots,
        offload_tasks=offload_tasks,
        selectors=[
            ProposedSelector(
                name=unit_slug,
                description=f"Migrated ODI {unit_label}",
                models=selector_models,
            )
        ],
        cosmos_dag_path=cosmos_dag_path,
        cosmos_dag_kind=dag_kind,
        package_dag_path=package_dag_path(multi_package) if multi_package else None,
        package_steps=describe_package_steps(multi_package) if multi_package else [],
        auxiliary_steps=aux_steps,
    )


def write_proposal_yaml(
    proposal: HierarchyProposal,
    path: Path,
    *,
    force: bool = False,
) -> Literal["WRITTEN", "PRESERVED_REVIEWED"]:
    """Persist ``proposal`` atomically to ``path`` while protecting reviewed proposals."""
    from odi2dbt.core.approval import write_proposal_guarded

    return write_proposal_guarded(proposal, path, force=force)
