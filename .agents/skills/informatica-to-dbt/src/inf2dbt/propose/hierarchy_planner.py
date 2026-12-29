"""Stage 2 dbt-core v1 hierarchy planner and reviewable proposal serializer."""

from __future__ import annotations

import re
from collections import Counter
from pathlib import Path

from inf2dbt.analyze.complexity import assess_corpus
from inf2dbt.analyze.fixed_width import split_fixed_width_sources
from inf2dbt.analyze.graph import MappingGraph
from inf2dbt.analyze.scd2 import apply_scd2_targets, is_dismissed, is_scd2_input
from inf2dbt.convert.cosmos_emitter import (
    command_override_key,
    describe_legacy_schedule,
    is_command_task,
    legacy_task_commands,
    scrub_command_text,
    translate_legacy_schedule,
)
from inf2dbt.convert.mapplets import (
    classify_mapplet,
    find_mapplet_ir,
    mapplet_default_model_name,
    mapplet_hash_collisions,
    mapplet_name_collisions,
    resolve_mapplet_lookup,
)
from inf2dbt.core.approval import (
    compute_source_sha256,
    index_workflows_by_key,
    referenced_mapplets,
    write_proposal_guarded,
)
from inf2dbt.core.naming import NameRegistry, stable_stem
from inf2dbt.core.scd2 import HISTORY_TAG, INPUT_SUFFIX, INPUT_TAG, SNAPSHOT_TAG
from inf2dbt.core.strict_yaml import load_yaml_strict, validate_override_usage
from inf2dbt.ingest.session_overrides import (
    get_attr_ci,
    resolve_source_override,
    resolve_target_override,
)
from inf2dbt.models.config import OverridesConfig, parse_row_order, row_order_key
from inf2dbt.models.ir import ComplexityAssessment, MappingIR, MappletIR, NodeIR, WorkflowIR
from inf2dbt.models.proposal import (
    CommandTaskSpec,
    HierarchyProposal,
    LegacyCommand,
    Materialization,
    ModelLayer,
    OffloadTaskSpec,
    ProposedModel,
    SelectorSpec,
    TriggerModel,
    TriggerSpec,
)

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_SCD2_COL_PATTERNS = (
    "eff_dt",
    "eff_date",
    "effective_date",
    "start_dt",
    "start_date",
    "end_dt",
    "end_date",
    "curr_flag",
    "current_flag",
    "is_current",
)


def slugify(name: str) -> str:
    """Convert Informatica identifier into a clean lowercase snake_case dbt slug."""
    cleaned = _NON_ALNUM_RE.sub("_", name.strip().lower()).strip("_")
    return cleaned or "unnamed"


def _strip_mapping_prefix(name: str) -> str:
    s = slugify(name)
    if s.startswith("m_"):
        return s[2:]
    return s


def _source_system_slug(node: NodeIR, folder_name: str, overrides: OverridesConfig) -> str:
    dbd = node.attributes.get("dbdname", "").strip()
    if dbd and dbd in overrides.schema_mappings:
        return slugify(overrides.schema_mappings[dbd])
    if dbd:
        base = slugify(dbd)
        for suffix in ("_database", "_db", "_src"):
            if base.endswith(suffix) and len(base) > len(suffix):
                base = base[: -len(suffix)]
        return base
    return slugify(folder_name)


def _domain_slug(folder_name: str, overrides: OverridesConfig) -> str:
    if folder_name in overrides.schema_mappings:
        return slugify(overrides.schema_mappings[folder_name])
    return slugify(folder_name)


def _is_scd2_target(mapping: MappingIR, target_node: NodeIR) -> bool:
    has_upd = any(n.node_type == "Update Strategy" for n in mapping.nodes)
    if not has_upd:
        return False
    tgt_ov = resolve_target_override(mapping, target_node)
    tgt_names_lower = {
        target_node.transformation_name.lower(),
        tgt_ov.effective_table.lower(),
    }
    has_tgt_lkp = any(
        n.node_type == "Lookup Procedure"
        and n.attributes.get("Lookup table name", "").strip().lower() in tgt_names_lower
        for n in mapping.nodes
    )
    if not has_tgt_lkp:
        return False
    port_names = {p.name.lower() for p in target_node.ports}
    matches = sum(
        1 for pname in port_names if any(pat in pname for pat in _SCD2_COL_PATTERNS)
    )
    return matches >= 2


def _scd2_models(
    mapping: MappingIR,
    target: NodeIR,
    name: str,
    layer: ModelLayer,
    path: Path,
    table_slug: str,
    *,
    upstream: list[str],
    tags: list[str],
) -> list[ProposedModel]:
    """Return the input, snapshot and history view of a target recorded in ``scd2_targets``."""
    input_name = f"{name}{INPUT_SUFFIX}"
    snapshot = f"snp_{table_slug}"
    label = target.transformation_name

    def model(
        model_name: str,
        model_layer: ModelLayer,
        model_path: Path,
        materialization: Materialization,
        refs: list[str],
        rationale: str,
        tag: str,
    ) -> ProposedModel:
        return ProposedModel(
            model_name=model_name,
            layer=model_layer,
            relative_path=model_path,
            materialization=materialization,
            source_mapping=mapping.mapping_name,
            upstream_refs=refs,
            rationale=rationale,
            target_instance=target.instance_name,
            tags=[*tags, tag],
        )

    return [
        model(
            input_name, layer, path.with_name(f"{input_name}.sql"), "table", list(upstream),
            f"Current rows for the SCD Type 2 history of {label}", INPUT_TAG,
        ),
        model(
            snapshot, "snapshots", Path("snapshots") / f"{snapshot}.sql", "snapshot",
            [input_name], f"SCD Type 2 versions of {label} (scd2_targets)", SNAPSHOT_TAG,
        ),
        model(
            name, layer, path, "view", [snapshot],
            f"SCD Type 2 history of {label} in the legacy layout", HISTORY_TAG,
        ),
    ]


def _has_incremental_strategy(mapping: MappingIR) -> bool:
    if any(n.node_type == "Update Strategy" for n in mapping.nodes):
        return True
    sess_strategy = get_attr_ci(
        mapping.session_overrides.get("__session__", {}), "Treat source rows as"
    ).lower()
    if sess_strategy in ("data driven", "update"):
        return True
    for inst_ov in mapping.session_overrides.values():
        if get_attr_ci(inst_ov, "Update else Insert", "Update as Insert").upper() == "YES":
            return True
    return False


def _apply_model_overrides(
    *,
    default_name: str,
    default_layer: ModelLayer,
    default_mat: Materialization,
    domain: str,
    overrides: OverridesConfig,
    seen_default_names: set[str] | None = None,
) -> tuple[str, ModelLayer, Materialization, Path]:
    if seen_default_names is not None:
        seen_default_names.add(default_name)
    name = overrides.model_name_overrides.get(default_name, default_name)
    layer: ModelLayer = overrides.layer_overrides.get(
        name, overrides.layer_overrides.get(default_name, default_layer)
    )
    mat: Materialization = overrides.materialization_overrides.get(
        name, overrides.materialization_overrides.get(default_name, default_mat)
    )

    if layer == "staging":
        rel_path = Path("models") / "staging" / domain / f"{name}.sql"
    elif layer == "intermediate":
        rel_path = Path("models") / "intermediate" / domain / f"{name}.sql"
    elif layer == "marts":
        rel_path = Path("models") / "marts" / domain / f"{name}.sql"
    elif layer == "snapshots":
        rel_path = Path("snapshots") / f"{name}.sql"
    else:
        rel_path = Path("macros") / "mapplets" / f"{name}.sql"
    return name, layer, mat, rel_path


def load_overrides(overrides_path: Path | None) -> OverridesConfig:
    """Load declarative overrides.yml into OverridesConfig."""
    if overrides_path is None:
        return OverridesConfig()
    path = overrides_path.expanduser().resolve()
    if not path.exists():
        raise FileNotFoundError(f"Overrides file not found: {overrides_path}")
    data = load_yaml_strict(path) or {}
    return OverridesConfig.model_validate(data)


def plan_workflow_hierarchy(
    workflow: WorkflowIR | None,
    mappings: list[MappingIR],
    assessments_by_id: dict[str, ComplexityAssessment],
    *,
    overrides: OverridesConfig | None = None,
    ir_dir: Path | None = None,
    workflow_name_fallback: str | None = None,
    mapplets: list[MappletIR] | None = None,
    all_mappings: list[MappingIR] | None = None,
    disambiguate_workflow_slug: bool = False,
    trigger_model: TriggerModel = "external_scheduler",
    schedule_timezone: str | None = None,
    _seen_default_models: set[str] | None = None,
) -> HierarchyProposal:
    """Synthesize a reviewable dbt-core v1 HierarchyProposal for one Informatica workflow."""
    ov = overrides or OverridesConfig()
    wf_name = (
        workflow.workflow_name
        if workflow is not None
        else (workflow_name_fallback or f"wf_{slugify(mappings[0].folder_name)}")
    )
    folder_name = (
        workflow.folder_name
        if workflow is not None
        else (mappings[0].folder_name if mappings else "default")
    )
    wf_slug = slugify(wf_name)
    proposal_stem = stable_stem(folder_name, wf_name)
    dag_slug = proposal_stem if disambiguate_workflow_slug else wf_slug
    selector_tag = dag_slug if dag_slug.startswith("wf_") else f"wf_{dag_slug}"
    domain = _domain_slug(folder_name, ov)

    mapplet_lookup = resolve_mapplet_lookup(mapplets or [])
    mp_collisions = mapplet_name_collisions(mapplets or [])
    mp_hash_collisions = mapplet_hash_collisions(mapplets or [])
    corpus_scope = all_mappings if all_mappings is not None else mappings

    src_tables_by_slug: dict[tuple[str, str], set[str]] = {}
    tgt_tables_by_slug: dict[str, set[str]] = {}
    mapping_owners_by_slug: dict[str, set[tuple[str, str]]] = {}
    for m_scan in mappings:
        a_scan = assessments_by_id.get(m_scan.artifact_id)
        r_scan = a_scan.route if a_scan else "DETERMINISTIC"
        if r_scan in ("SKIP_DORMANT", "OFFLOAD_ETL"):
            continue
        mapping_owners_by_slug.setdefault(_strip_mapping_prefix(m_scan.mapping_name), set()).add(
            (m_scan.folder_name, m_scan.mapping_name)
        )
        for node_scan in m_scan.nodes:
            if node_scan.node_type == "Source Definition":
                s_ov = resolve_source_override(m_scan, node_scan)
                if s_ov.effective_schema:
                    mapped_sc = ov.schema_mappings.get(
                        s_ov.effective_schema, s_ov.effective_schema
                    )
                    s_sys = slugify(mapped_sc)
                else:
                    s_sys = _source_system_slug(node_scan, m_scan.folder_name, ov)
                src_tables_by_slug.setdefault((s_sys, slugify(s_ov.effective_table)), set()).add(
                    s_ov.effective_table.lower()
                )
            elif node_scan.node_type == "Target Definition":
                t_ov = resolve_target_override(m_scan, node_scan)
                tgt_tables_by_slug.setdefault(slugify(t_ov.effective_table), set()).add(
                    t_ov.effective_table.lower()
                )
    colliding_src_slugs = {k for k, tbls in src_tables_by_slug.items() if len(tbls) > 1}
    colliding_tgt_slugs = {k for k, tbls in tgt_tables_by_slug.items() if len(tbls) > 1}
    colliding_mapping_slugs = {k for k, own in mapping_owners_by_slug.items() if len(own) > 1}

    model_name_registry = NameRegistry(namespace="dbt_model")
    model_path_registry = NameRegistry(namespace="dbt_model_path")
    models: list[ProposedModel] = []
    seen_model_names: set[str] = set()
    offload_tasks: list[str] = []
    offload_specs: list[OffloadTaskSpec] = []

    def _claim_model(name: str, rel_path: Path, owner: str) -> None:
        model_name_registry.register(name, owner)
        model_path_registry.register(rel_path.as_posix(), owner)

    for mapping in mappings:
        assessment = assessments_by_id.get(mapping.artifact_id)
        route = assessment.route if assessment else "DETERMINISTIC"
        complexity = assessment.complexity if assessment else "LOW"

        if route == "SKIP_DORMANT":
            continue

        src_nodes = [n for n in mapping.nodes if n.node_type == "Source Definition"]
        tgt_nodes = [n for n in mapping.nodes if n.node_type == "Target Definition"]

        if route == "OFFLOAD_ETL":
            offload_tasks.append(mapping.mapping_name)
            triggers = assessment.triggers if assessment else ["OFFLOAD_ETL"]
            offload_specs.append(
                OffloadTaskSpec(
                    mapping_name=mapping.mapping_name,
                    folder_name=mapping.folder_name,
                    reason=", ".join(triggers),
                    target_engine="apache_hop",
                    manifest_path=Path("offload") / f"{dag_slug}_offload.yml",
                    source_tables=[n.transformation_name for n in src_nodes],
                    target_tables=[n.transformation_name for n in tgt_nodes],
                )
            )
            continue

        stg_refs_for_mapping: list[str] = []
        for src in src_nodes:
            src_ov = resolve_source_override(mapping, src)
            if src_ov.effective_schema:
                mapped_schema = ov.schema_mappings.get(
                    src_ov.effective_schema, src_ov.effective_schema
                )
                src_sys = slugify(mapped_schema)
            else:
                src_sys = _source_system_slug(src, mapping.folder_name, ov)
            effective_src_table = src_ov.effective_table
            base_src_tbl = slugify(effective_src_table)
            src_tbl = (
                stable_stem(effective_src_table)
                if (src_sys, base_src_tbl) in colliding_src_slugs
                else base_src_tbl
            )
            default_stg = f"stg_{src_sys}__{src_tbl}"
            stg_name, stg_layer, stg_mat, stg_path = _apply_model_overrides(
                default_name=default_stg,
                default_layer="staging",
                default_mat="view",
                domain=src_sys,
                overrides=ov,
                seen_default_names=_seen_default_models,
            )
            _claim_model(stg_name, stg_path, f"staging:{src_sys}:{effective_src_table.lower()}")
            stg_refs_for_mapping.append(stg_name)
            if stg_name not in seen_model_names:
                seen_model_names.add(stg_name)
                sq_names = [
                    n.instance_name
                    for n in mapping.nodes
                    if n.node_type == "Source Qualifier"
                    and (
                        src.instance_name in n.associated_sources
                        or any(
                            c.from_instance == src.instance_name
                            and c.to_instance == n.instance_name
                            for c in mapping.connectors
                        )
                    )
                ]
                sq_label = f"Source Qualifier {', '.join(sq_names)}" if sq_names else (
                    f"Source Definition {src.transformation_name}"
                )
                if src_ov.has_table_override or src_ov.has_schema_override:
                    ov_ref = (
                        f"{src_ov.effective_schema}.{effective_src_table}"
                        if src_ov.effective_schema
                        else effective_src_table
                    )
                    sq_label = f"{sq_label} (Source override: {ov_ref})"
                models.append(
                    ProposedModel(
                        model_name=stg_name,
                        layer=stg_layer,
                        relative_path=stg_path,
                        materialization=stg_mat,
                        source_mapping=mapping.mapping_name,
                        upstream_refs=[f"source:{src_sys}.{src_tbl}"],
                        rationale=sq_label,
                        source_system=src_sys,
                        source_table=effective_src_table,
                        tags=[selector_tag, f"domain_{domain}"],
                    )
                )

        mplt_model_refs_for_mapping: list[str] = []
        for mp_name in mapping.reused_mapplets:
            mp_node = next(
                (
                    n
                    for n in mapping.nodes
                    if n.node_type == "Mapplet"
                    and n.transformation_name.lower() == mp_name.lower()
                ),
                None,
            )
            mp_folder = (
                mp_node.attributes.get("mapplet_folder", mapping.folder_name)
                if mp_node is not None
                else mapping.folder_name
            )
            folder_prefix = mp_folder if mp_name.lower() in mp_collisions else None
            mp_disambig_hash = (mp_folder.lower(), mp_name.lower()) in mp_hash_collisions
            mp_owner = f"mapplet:{mp_folder.lower()}:{mp_name.lower()}"

            if mapplets is None:
                default_mp = mapplet_default_model_name(
                    mp_name,
                    kind="model",
                    folder_prefix=folder_prefix,
                    disambiguate_hash=mp_disambig_hash,
                )
                mp_model_name, mp_layer, mp_mat, mp_path = _apply_model_overrides(
                    default_name=default_mp,
                    default_layer="intermediate",
                    default_mat="ephemeral",
                    domain="shared",
                    overrides=ov,
                    seen_default_names=_seen_default_models,
                )
                _claim_model(mp_model_name, mp_path, mp_owner)
                if mp_model_name not in seen_model_names:
                    seen_model_names.add(mp_model_name)
                    models.append(
                        ProposedModel(
                            model_name=mp_model_name,
                            layer=mp_layer,
                            relative_path=mp_path,
                            materialization=mp_mat,
                            source_mapping=mapping.mapping_name,
                            upstream_refs=list(dict.fromkeys(stg_refs_for_mapping)),
                            rationale=f"Reusable mapplet {mp_name} shared across 2+ mappings",
                            tags=[selector_tag, "shared_mapplet"],
                        )
                    )
                if mp_layer != "macros":
                    mplt_model_refs_for_mapping.append(mp_model_name)
                continue

            mp_ir = find_mapplet_ir(mp_name, mp_folder, mapplet_lookup)
            cls = classify_mapplet(
                mp_ir,
                mappings,
                mapplet_name=mp_name,
                folder_name=mp_folder,
                overrides=ov,
                all_corpus_mappings=corpus_scope,
            )
            if cls.kind == "unsupported":
                continue

            mp_internal_stg_refs: list[str] = []
            for mp_src in cls.source_nodes:
                mp_src_sys = _source_system_slug(mp_src, mp_folder, ov)
                mp_eff_tbl = mp_src.transformation_name
                mp_src_tbl = slugify(mp_eff_tbl)
                mp_default_stg = f"stg_{mp_src_sys}__{mp_src_tbl}"
                mp_stg_name, mp_stg_layer, mp_stg_mat, mp_stg_path = _apply_model_overrides(
                    default_name=mp_default_stg,
                    default_layer="staging",
                    default_mat="view",
                    domain=mp_src_sys,
                    overrides=ov,
                    seen_default_names=_seen_default_models,
                )
                _claim_model(
                    mp_stg_name, mp_stg_path, f"staging:{mp_src_sys}:{mp_eff_tbl.lower()}"
                )
                mp_internal_stg_refs.append(mp_stg_name)
                if mp_stg_name not in seen_model_names:
                    seen_model_names.add(mp_stg_name)
                    models.append(
                        ProposedModel(
                            model_name=mp_stg_name,
                            layer=mp_stg_layer,
                            relative_path=mp_stg_path,
                            materialization=mp_stg_mat,
                            source_mapping=mapping.mapping_name,
                            upstream_refs=[f"source:{mp_src_sys}.{mp_src_tbl}"],
                            rationale=(
                                f"Source Definition {mp_eff_tbl} (inside mapplet {mp_name})"
                            ),
                            source_system=mp_src_sys,
                            source_table=mp_eff_tbl,
                            tags=[selector_tag, f"domain_{domain}"],
                        )
                    )

            if cls.kind == "macro":
                default_mp = mapplet_default_model_name(
                    mp_name,
                    kind="macro",
                    folder_prefix=folder_prefix,
                    disambiguate_hash=mp_disambig_hash,
                )
                mp_model_name, mp_layer, mp_mat, mp_path = _apply_model_overrides(
                    default_name=default_mp,
                    default_layer="macros",
                    default_mat="ephemeral",
                    domain="shared",
                    overrides=ov,
                    seen_default_names=_seen_default_models,
                )
                _claim_model(mp_model_name, mp_path, mp_owner)
                if mp_model_name not in seen_model_names:
                    seen_model_names.add(mp_model_name)
                    models.append(
                        ProposedModel(
                            model_name=mp_model_name,
                            layer=mp_layer,
                            relative_path=mp_path,
                            materialization=mp_mat,
                            source_mapping=mapping.mapping_name,
                            upstream_refs=list(dict.fromkeys(mp_internal_stg_refs)),
                            rationale=cls.rationale,
                            tags=[selector_tag, "shared_mapplet"],
                        )
                    )
                if mp_layer != "macros":
                    mplt_model_refs_for_mapping.append(mp_model_name)
            else:
                default_mp = mapplet_default_model_name(
                    mp_name,
                    kind="model",
                    folder_prefix=folder_prefix,
                    disambiguate_hash=mp_disambig_hash,
                )
                mp_model_name, mp_layer, mp_mat, mp_path = _apply_model_overrides(
                    default_name=default_mp,
                    default_layer="intermediate",
                    default_mat="ephemeral",
                    domain="shared",
                    overrides=ov,
                    seen_default_names=_seen_default_models,
                )
                _claim_model(mp_model_name, mp_path, mp_owner)
                mp_upstreams = list(dict.fromkeys(mp_internal_stg_refs))
                if cls.mode == "shared_source_model" and cls.canonical_source is not None:
                    if cls.canonical_source.staging_model_name not in mp_upstreams:
                        mp_upstreams.append(cls.canonical_source.staging_model_name)
                if mp_model_name not in seen_model_names:
                    seen_model_names.add(mp_model_name)
                    models.append(
                        ProposedModel(
                            model_name=mp_model_name,
                            layer=mp_layer,
                            relative_path=mp_path,
                            materialization=mp_mat,
                            source_mapping=mapping.mapping_name,
                            upstream_refs=mp_upstreams,
                            rationale=cls.rationale,
                            tags=[selector_tag, "shared_mapplet"],
                        )
                    )
                if mp_layer != "macros":
                    mplt_model_refs_for_mapping.append(mp_model_name)

        graph = MappingGraph.from_mapping(mapping)
        fan_out = graph.fan_out_nodes()
        raw_mapping_slug = _strip_mapping_prefix(mapping.mapping_name)
        mapping_slug = (
            stable_stem(mapping.folder_name, mapping.mapping_name)
            if raw_mapping_slug in colliding_mapping_slugs
            else raw_mapping_slug
        )
        is_multi_target = len(tgt_nodes) > 1
        shared_transform_ancestors = False
        if is_multi_target:
            nodes_by_inst = {n.instance_name: n for n in mapping.nodes}
            anc_sets: list[set[str]] = []
            for tnode in tgt_nodes:
                visited: set[str] = set()
                stack = list(graph.incoming.get(tnode.instance_name, set()))
                while stack:
                    cur = stack.pop()
                    if cur in visited:
                        continue
                    visited.add(cur)
                    stack.extend(graph.incoming.get(cur, set()) - visited)
                anc_sets.append(visited)
            common = set.intersection(*anc_sets) if anc_sets else set()
            shared_transform_ancestors = any(
                nodes_by_inst[n].node_type != "Source Definition"
                for n in common
                if n in nodes_by_inst
            )

        needs_intermediate = (is_multi_target and shared_transform_ancestors) or (
            len(stg_refs_for_mapping) == 1
            and (
                is_multi_target
                or complexity in ("HIGH", "VERY_HIGH")
                or len(mapping.nodes) >= 20
            )
        )

        mart_upstream = list(
            dict.fromkeys([*stg_refs_for_mapping, *mplt_model_refs_for_mapping])
        )
        if needs_intermediate:
            stage_suffix = "enriched" if is_multi_target else "staged"
            default_int = f"int_{mapping_slug}__{stage_suffix}"
            int_mat_default: Materialization = "ephemeral" if is_multi_target else "view"
            int_name, int_layer, int_mat, int_path = _apply_model_overrides(
                default_name=default_int,
                default_layer="intermediate",
                default_mat=int_mat_default,
                domain=domain,
                overrides=ov,
                seen_default_names=_seen_default_models,
            )
            _claim_model(
                int_name, int_path, f"intermediate:{mapping.folder_name}/{mapping.mapping_name}"
            )
            if int_name not in seen_model_names:
                seen_model_names.add(int_name)
                if is_multi_target:
                    fan_label = ", ".join(fan_out[:2]) if fan_out else "upstream pipeline"
                    rationale = f"Shared fan-out at {fan_label} before {len(tgt_nodes)} targets"
                else:
                    rationale = (
                        f"Complex ({complexity}) intermediate boundary "
                        f"({len(mapping.nodes)} nodes)"
                    )
                models.append(
                    ProposedModel(
                        model_name=int_name,
                        layer=int_layer,
                        relative_path=int_path,
                        materialization=int_mat,
                        source_mapping=mapping.mapping_name,
                        upstream_refs=mart_upstream,
                        rationale=rationale,
                        tags=[selector_tag, f"domain_{domain}"],
                    )
                )
            mart_upstream = [int_name]

        is_inc = _has_incremental_strategy(mapping)
        for tgt in tgt_nodes:
            tgt_ov = resolve_target_override(mapping, tgt)
            effective_tgt_table = tgt_ov.effective_table
            base_tgt_slug = slugify(effective_tgt_table)
            tgt_slug = (
                stable_stem(effective_tgt_table)
                if base_tgt_slug in colliding_tgt_slugs
                else base_tgt_slug
            )
            candidate_name = tgt_slug
            if candidate_name in seen_model_names:
                candidate_name = f"{tgt_slug}__{mapping_slug}"

            default_mat: Materialization = "incremental" if is_inc else "table"
            mart_name, mart_layer, mart_mat, mart_path = _apply_model_overrides(
                default_name=candidate_name,
                default_layer="marts",
                default_mat=default_mat,
                domain=domain,
                overrides=ov,
                seen_default_names=_seen_default_models,
            )
            _claim_model(
                mart_name, mart_path, f"mart:{mapping.artifact_id}:{effective_tgt_table.lower()}"
            )
            if is_scd2_input(tgt):
                seen_model_names.add(mart_name)
                models.extend(
                    _scd2_models(
                        mapping, tgt, mart_name, mart_layer, mart_path, tgt_slug,
                        upstream=mart_upstream, tags=[selector_tag, f"domain_{domain}"],
                    )
                )
                for pm in models[-3:-1]:
                    if _seen_default_models is not None:
                        _seen_default_models.add(pm.model_name)
                    seen_model_names.add(pm.model_name)
                    _claim_model(
                        pm.model_name,
                        pm.relative_path,
                        f"scd2:{mapping.artifact_id}:{pm.model_name}",
                    )
                continue
            if mart_name not in seen_model_names:
                seen_model_names.add(mart_name)
                direct_up = sorted(graph.incoming.get(tgt.instance_name, set()))
                up_label = ", ".join(direct_up[:3]) if direct_up else mapping.mapping_name
                tgt_rationale = f"Target {tgt.transformation_name}"
                if tgt_ov.has_table_override:
                    tgt_rationale += f" (Target Table Name override: {effective_tgt_table})"
                tgt_rationale += f" fed by {up_label}"
                models.append(
                    ProposedModel(
                        model_name=mart_name,
                        layer=mart_layer,
                        relative_path=mart_path,
                        materialization=mart_mat,
                        source_mapping=mapping.mapping_name,
                        upstream_refs=list(mart_upstream),
                        rationale=tgt_rationale,
                        target_instance=tgt.instance_name,
                        tags=[selector_tag, f"domain_{domain}"],
                    )
                )

            if _is_scd2_target(mapping, tgt) and not is_dismissed(ov, mapping, tgt):
                snp_default = f"snp_{tgt_slug}"
                snp_path = Path("snapshots") / f"{snp_default}.sql"
                if _seen_default_models is not None:
                    _seen_default_models.add(snp_default)
                _claim_model(
                    snp_default,
                    snp_path,
                    f"snapshot:{mapping.artifact_id}:{effective_tgt_table.lower()}",
                )
                if snp_default not in seen_model_names:
                    seen_model_names.add(snp_default)
                    models.append(
                        ProposedModel(
                            model_name=snp_default,
                            layer="snapshots",
                            relative_path=snp_path,
                            materialization="snapshot",
                            source_mapping=mapping.mapping_name,
                            upstream_refs=[mart_name],
                            rationale=(
                                f"SCD Type 2 snapshot candidate for {tgt.transformation_name}"
                            ),
                            target_instance=tgt.instance_name,
                            tags=[selector_tag, "scd2"],
                        )
                    )

    selector = SelectorSpec(
        name=selector_tag,
        description=f"Run all dbt models migrated from Informatica workflow {wf_name}.",
        definition={"method": "tag", "value": selector_tag},
    )

    command_tasks = plan_command_tasks(
        workflow, ov, manifest_path=Path("offload") / f"{dag_slug}_offload.yml"
    )
    airflow_schedule, schedule_problem = translate_legacy_schedule(workflow)
    trigger = TriggerSpec(
        model=trigger_model,
        legacy_schedule=describe_legacy_schedule(workflow),
        airflow_schedule=airflow_schedule,
        airflow_schedule_problem=schedule_problem,
        timezone=schedule_timezone,
    )

    used_mapplets = referenced_mapplets(mappings, mapplets or [])
    source_sha = compute_source_sha256(
        workflow=workflow,
        mappings=mappings,
        mapplets=used_mapplets,
    )

    return HierarchyProposal(
        proposal_id=f"prop_{proposal_stem}",
        workflow_name=wf_name,
        folder_name=folder_name,
        ir_dir=str(ir_dir.expanduser().resolve()) if ir_dir else None,
        approval_status="PROPOSED",
        source_sha256=source_sha,
        models=models,
        cosmos_dag_path=Path("airflow") / "dags" / f"dag_{dag_slug}.py",
        trigger=trigger,
        offload_tasks=offload_tasks,
        offload_specs=offload_specs,
        command_tasks=command_tasks,
        selectors=[selector],
    )


def plan_command_tasks(
    workflow: WorkflowIR | None,
    overrides: OverridesConfig,
    *,
    manifest_path: Path,
) -> list[CommandTaskSpec]:
    """List every Command task of ``workflow`` with its scrubbed legacy commands.

    The replacement command comes only from ``overrides.command_overrides``; without it the
    DAG task fails closed (INF-DAG-007).
    """
    if workflow is None:
        return []
    specs: list[CommandTaskSpec] = []
    for task in workflow.tasks:
        if not is_command_task(task):
            continue
        key = command_override_key(workflow.folder_name, workflow.workflow_name, task.instance_name)
        specs.append(
            CommandTaskSpec(
                instance_name=task.instance_name,
                override_key=key,
                legacy_commands=[
                    LegacyCommand(name=name, command=scrub_command_text(command))
                    for name, command in legacy_task_commands(task)
                ],
                replacement_command=overrides.command_overrides.get(key),
                manifest_path=manifest_path,
            )
        )
    return specs


def command_override_errors(
    overrides: OverridesConfig | None, workflows: list[WorkflowIR]
) -> list[str]:
    """Return errors for ``command_overrides`` keys that match no Command task in the corpus."""
    if overrides is None or not overrides.command_overrides:
        return []
    known = {
        command_override_key(wf.folder_name, wf.workflow_name, t.instance_name)
        for wf in workflows
        for t in wf.tasks
        if is_command_task(t)
    }
    return [
        f"overrides.command_overrides key {key!r} matched no Command task "
        "(<FOLDER>/<workflow>/<task instance>)."
        for key in sorted(overrides.command_overrides)
        if key not in known
    ]


def needs_deterministic_engine(overrides: OverridesConfig, mapping: MappingIR) -> bool:
    """True when a reviewer recorded a row order, a sequence or an SCD Type 2 layout.

    Only the deterministic engine reads them, so such a mapping never goes to the LLM engine.
    """
    prefix = f"{mapping.folder_name}/{mapping.mapping_name}/"
    return any(
        key.startswith(prefix)
        for key in (*overrides.row_order, *overrides.sequences, *overrides.scd2_targets)
    )


def row_order_errors(overrides: OverridesConfig | None, mappings: list[MappingIR]) -> list[str]:
    """Return errors for ``row_order`` and ``sequences`` entries that match nothing."""
    if overrides is None or not (overrides.row_order or overrides.sequences):
        return []
    sequences = {
        row_order_key(m.folder_name, m.mapping_name, n.instance_name): (m, n)
        for m in mappings
        for n in m.nodes
        if n.node_type in ("Sequence", "Sequence Generator")
    }
    known = {
        row_order_key(m.folder_name, m.mapping_name, n.instance_name): n
        for m in mappings
        for n in m.nodes
        if n.node_type in ("Expression", "Aggregator")
    }
    # A target needs a row order when a Sequence Generator numbers its rows directly.
    known |= {
        row_order_key(m.folder_name, m.mapping_name, n.instance_name): n
        for m, seq in sequences.values()
        for n in m.nodes
        if n.node_type == "Target Definition"
        and any(
            c.from_instance == seq.instance_name and c.to_instance == n.instance_name
            for c in m.connectors
        )
    }
    errors = [
        f"overrides.sequences key {key!r} matched no Sequence Generator "
        "(<FOLDER>/<mapping>/<transformation>)."
        for key in sorted(set(overrides.sequences) - set(sequences))
    ]
    for key, entries in sorted(overrides.row_order.items()):
        node = known.get(key)
        if node is None:
            errors.append(
                f"overrides.row_order key {key!r} matched no Expression or Aggregator "
                "(<FOLDER>/<mapping>/<transformation>)."
            )
            continue
        inputs = {
            p.name.lower()
            for p in node.ports
            if p.port_type in ("INPUT", "INPUT/OUTPUT") or node.node_type == "Target Definition"
        }
        errors += [
            f"overrides.row_order[{key!r}] port {k.port!r} is not an input port."
            for k in parse_row_order(entries)
            if k.port.lower() not in inputs
        ]
    return errors


def collect_override_targets(
    mappings: list[MappingIR],
    workflows: list[WorkflowIR],
    *,
    overrides: OverridesConfig | None = None,
    mapplets: list[MappletIR] | None = None,
    proposals: list[HierarchyProposal] | None = None,
    planned_default_models: set[str] | None = None,
) -> tuple[set[str], set[str], set[str], set[str]]:
    """Collect known ``(models, folders, dbdnames, components)`` across a corpus."""
    known_folders: set[str] = set()
    known_dbdnames: set[str] = set()
    known_components: set[str] = set()
    known_models: set[str] = set(planned_default_models or ())

    for wf in workflows:
        if wf.folder_name:
            known_folders.add(wf.folder_name)
    for m in mappings:
        if m.folder_name:
            known_folders.add(m.folder_name)
        known_components.add(f"{m.folder_name}/{m.mapping_name}")
        for node in m.nodes:
            if node.node_type == "Source Definition":
                dbd = node.attributes.get("dbdname", "").strip()
                if dbd:
                    known_dbdnames.add(dbd)
                src_ov = resolve_source_override(m, node)
                if src_ov.effective_schema:
                    known_dbdnames.add(src_ov.effective_schema)
    for mp in mapplets or []:
        if mp.folder_name:
            known_folders.add(mp.folder_name)
        for node in mp.nodes:
            if node.node_type == "Source Definition":
                dbd = node.attributes.get("dbdname", "").strip()
                if dbd:
                    known_dbdnames.add(dbd)

    if planned_default_models is None:
        collected_defaults: set[str] = set()
        assessments, _ = assess_corpus(mappings)
        assessments_by_id = {a.artifact_id: a for a in assessments}
        mappings_by_key: dict[tuple[str, str], list[MappingIR]] = {}
        for m in mappings:
            mappings_by_key.setdefault((m.folder_name, m.mapping_name), []).append(m)
        assigned_ids: set[str] = set()
        for wf in workflows:
            wf_mappings: list[MappingIR] = []
            seen_ids: set[str] = set()
            for task in wf.tasks:
                if not task.mapping_name:
                    continue
                for m in mappings_by_key.get((wf.folder_name, task.mapping_name), []):
                    if m.artifact_id not in seen_ids:
                        seen_ids.add(m.artifact_id)
                        wf_mappings.append(m)
                        assigned_ids.add(m.artifact_id)
            if not wf_mappings:
                for m in mappings:
                    if m.folder_name == wf.folder_name and m.artifact_id not in seen_ids:
                        seen_ids.add(m.artifact_id)
                        wf_mappings.append(m)
                        assigned_ids.add(m.artifact_id)
            plan_workflow_hierarchy(
                wf,
                wf_mappings,
                assessments_by_id,
                overrides=overrides,
                mapplets=mapplets,
                all_mappings=mappings,
                _seen_default_models=collected_defaults,
            )
        orphans_by_folder: dict[str, list[MappingIR]] = {}
        for m in mappings:
            if m.artifact_id not in assigned_ids:
                orphans_by_folder.setdefault(m.folder_name, []).append(m)
        for folder, orphan_maps in sorted(orphans_by_folder.items()):
            plan_workflow_hierarchy(
                None,
                orphan_maps,
                assessments_by_id,
                overrides=overrides,
                workflow_name_fallback=f"wf_{slugify(folder)}",
                mapplets=mapplets,
                all_mappings=mappings,
                _seen_default_models=collected_defaults,
            )
        known_models.update(collected_defaults)

    for prop in proposals or []:
        if prop.folder_name:
            known_folders.add(prop.folder_name)
        for pm in prop.models:
            known_models.add(pm.model_name)

    return known_models, known_folders, known_dbdnames, known_components


def _matches_workflow_filter(wf: WorkflowIR, workflow_filter: str) -> bool:
    """Match ``workflow_filter`` against either ``folder/workflow`` or bare ``workflow``."""
    filt = workflow_filter.strip().lower()
    if "/" in filt:
        return f"{wf.folder_name}/{wf.workflow_name}".lower() == filt
    return wf.workflow_name.lower() == filt


def plan_corpus_hierarchies(
    mappings: list[MappingIR],
    workflows: list[WorkflowIR],
    *,
    workflow_filter: str | None = None,
    overrides: OverridesConfig | None = None,
    ir_dir: Path | None = None,
    mapplets: list[MappletIR] | None = None,
    trigger_model: TriggerModel = "external_scheduler",
    schedule_timezone: str | None = None,
) -> list[HierarchyProposal]:
    """Generate HierarchyProposal objects for one or all workflows in an IR corpus.

    ``trigger_model`` and ``schedule_timezone`` are the initial ``trigger`` values of every
    proposal; the reviewer approves or edits them per proposal.
    """
    mappings = apply_scd2_targets(split_fixed_width_sources(mappings, overrides), overrides)
    assessments, _ = assess_corpus(mappings)
    assessments_by_id = {a.artifact_id: a for a in assessments}

    workflows_by_key = index_workflows_by_key(workflows)

    mappings_by_key: dict[tuple[str, str], list[MappingIR]] = {}
    for m in mappings:
        mappings_by_key.setdefault((m.folder_name, m.mapping_name), []).append(m)

    wf_mappings_by_key: dict[tuple[str, str], list[MappingIR]] = {}
    assigned_mapping_ids: set[str] = set()
    for wf_key, wf in workflows_by_key.items():
        wf_mappings: list[MappingIR] = []
        seen_ids: set[str] = set()
        for task in wf.tasks:
            if not task.mapping_name:
                continue
            for m in mappings_by_key.get((wf.folder_name, task.mapping_name), []):
                if m.artifact_id not in seen_ids:
                    seen_ids.add(m.artifact_id)
                    wf_mappings.append(m)
                    assigned_mapping_ids.add(m.artifact_id)
        if not wf_mappings:
            for m in mappings:
                if m.folder_name == wf.folder_name and m.artifact_id not in seen_ids:
                    seen_ids.add(m.artifact_id)
                    wf_mappings.append(m)
                    assigned_mapping_ids.add(m.artifact_id)
        wf_mappings_by_key[wf_key] = wf_mappings

    orphans_by_folder: dict[str, list[MappingIR]] = {}
    for m in mappings:
        if m.artifact_id not in assigned_mapping_ids:
            orphans_by_folder.setdefault(m.folder_name, []).append(m)

    all_wf_slug_counts = Counter(slugify(w.workflow_name) for w in workflows_by_key.values())
    for folder in orphans_by_folder:
        all_wf_slug_counts[slugify(f"wf_{slugify(folder)}")] += 1

    proposals: list[HierarchyProposal] = []
    seen_default_models: set[str] = set()

    for wf_key, wf in workflows_by_key.items():
        if workflow_filter and not _matches_workflow_filter(wf, workflow_filter):
            continue
        proposals.append(
            plan_workflow_hierarchy(
                wf,
                wf_mappings_by_key[wf_key],
                assessments_by_id,
                overrides=overrides,
                ir_dir=ir_dir,
                mapplets=mapplets,
                all_mappings=mappings,
                disambiguate_workflow_slug=all_wf_slug_counts[slugify(wf.workflow_name)] > 1,
                trigger_model=trigger_model,
                schedule_timezone=schedule_timezone,
                _seen_default_models=seen_default_models,
            )
        )

    if not workflow_filter:
        for folder, orphan_maps in sorted(orphans_by_folder.items()):
            fallback_name = f"wf_{slugify(folder)}"
            fallback_slug = slugify(fallback_name)
            proposals.append(
                plan_workflow_hierarchy(
                    None,
                    orphan_maps,
                    assessments_by_id,
                    overrides=overrides,
                    ir_dir=ir_dir,
                    workflow_name_fallback=fallback_name,
                    mapplets=mapplets,
                    all_mappings=mappings,
                    disambiguate_workflow_slug=all_wf_slug_counts[fallback_slug] > 1,
                    trigger_model=trigger_model,
                    schedule_timezone=schedule_timezone,
                    _seen_default_models=seen_default_models,
                )
            )

    if workflow_filter and not proposals:
        raise ValueError(f"Workflow '{workflow_filter}' not found in IR directory.")

    proposal_id_reg = NameRegistry(namespace="proposal_id")
    dag_path_reg = NameRegistry(namespace="cosmos_dag_path")
    selector_reg = NameRegistry(namespace="selector")
    offload_reg = NameRegistry(namespace="offload_manifest")
    for idx, prop in enumerate(proposals):
        owner = f"{prop.folder_name}/{prop.workflow_name}#{idx}"
        proposal_id_reg.register(prop.proposal_id or f"prop_{idx}", owner)
        if prop.cosmos_dag_path is not None:
            dag_path_reg.register(prop.cosmos_dag_path.as_posix(), owner)
        for sel in prop.selectors:
            selector_reg.register(sel.name, owner)
        for manifest in {
            *(spec.manifest_path for spec in prop.offload_specs),
            *(cmd.manifest_path for cmd in prop.command_tasks),
        }:
            offload_reg.register(manifest.as_posix(), owner)

    if overrides is not None:
        known_models, known_folders, known_dbdnames, known_components = collect_override_targets(
            mappings,
            workflows,
            overrides=overrides,
            mapplets=mapplets,
            planned_default_models=seen_default_models if workflow_filter is None else None,
        )
        override_errors = validate_override_usage(
            overrides,
            known_models=known_models,
            known_folders=known_folders,
            known_dbdnames=known_dbdnames,
            known_components=known_components,
        ) + command_override_errors(overrides, workflows) + row_order_errors(overrides, mappings)
        if override_errors:
            raise ValueError(
                "Unmatched override key(s) in overrides.yml:\n- "
                + "\n- ".join(override_errors)
            )

    return proposals


def proposal_target_path(proposal: HierarchyProposal, out_path: Path) -> Path:
    """Resolve the deterministic proposal YAML file path for ``proposal``."""
    target = out_path.expanduser().resolve()
    if target.suffix.lower() not in (".yml", ".yaml"):
        return target / f"{stable_stem(proposal.folder_name, proposal.workflow_name)}.yml"
    return target


def write_proposal_yaml(
    proposal: HierarchyProposal,
    out_path: Path,
    *,
    force: bool = False,
) -> Path:
    """Persist a HierarchyProposal as reviewable YAML, preserving reviewed proposals."""
    target = proposal_target_path(proposal, out_path)
    write_proposal_guarded(proposal, target, force=force)
    return target


def load_proposals(proposal_path: Path) -> list[HierarchyProposal]:
    """Load one proposal YAML file or a directory of proposal YAML files."""
    path = proposal_path.expanduser().resolve()
    if not path.exists():
        raise FileNotFoundError(f"Proposal path does not exist: {proposal_path}")
    files = (
        [path]
        if path.is_file()
        else sorted(p for p in path.glob("*.y*ml") if p.is_file())
    )
    if not files:
        raise FileNotFoundError(f"No proposal YAML files found under: {proposal_path}")
    proposals: list[HierarchyProposal] = []
    for f in files:
        data = load_yaml_strict(f)
        proposals.append(HierarchyProposal.model_validate(data))
    return proposals


def _md_code_block(text: str) -> list[str]:
    """Return a fenced Markdown code block that no backtick run inside ``text`` can close."""
    longest = max((len(run) for run in re.findall(r"`+", text)), default=0)
    fence = "`" * max(3, longest + 1)
    return [f"{fence}text", *text.splitlines(), fence]


def render_proposal_markdown_tree(
    proposal: HierarchyProposal, proposal_path: Path | None = None
) -> str:
    """Render what a reviewer must see before approving: tree, models, selectors, next step."""
    paths: list[str] = [str(m.relative_path) for m in proposal.models]
    if proposal.selectors:
        paths.append("selectors.yml")
    if proposal.cosmos_dag_path:
        paths.append(str(proposal.cosmos_dag_path))
    for manifest in [
        *(spec.manifest_path for spec in proposal.offload_specs),
        *(cmd.manifest_path for cmd in proposal.command_tasks),
    ]:
        if str(manifest) not in paths:
            paths.append(str(manifest))

    tree: dict[str, dict] = {}
    for rel in sorted(paths):
        cur = tree
        for part in Path(rel).parts:
            cur = cur.setdefault(part, {})

    tree_lines = [f"{slugify(proposal.workflow_name)}/"]

    def _walk(node: dict[str, dict], prefix: str = "") -> None:
        items = list(node.items())
        for idx, (name, children) in enumerate(items):
            connector = "└── " if idx == len(items) - 1 else "├── "
            tree_lines.append(f"{prefix}{connector}{name}")
            if children:
                ext = "    " if idx == len(items) - 1 else "│   "
                _walk(children, prefix + ext)

    _walk(tree)

    lines = [
        f"## Hierarchy Proposal: `{proposal.workflow_name}`",
        "",
        f"- **Proposal file**: `{proposal_path or '-'}`",
        f"- **Folder**: `{proposal.folder_name}`",
        f"- **Approval Status**: `{proposal.approval_status}`",
        f"- **Cosmos DAG**: `{proposal.cosmos_dag_path}`",
        f"- **dbt Models**: `{len(proposal.models)}`",
        f"- **Offload Tasks**: `{len(proposal.offload_tasks)}`",
        f"- **Command Tasks**: `{len(proposal.command_tasks)}`",
        f"- **Trigger Model**: `{proposal.trigger.model}` "
        f"(legacy schedule: `{proposal.trigger.legacy_schedule or '-'}`)",
        "",
        "### Proposed File Tree",
        "",
        "```text",
        *tree_lines,
        "```",
        "",
        f"`{slugify(proposal.workflow_name)}/` stands for the `--dbt-dir` passed to convert. "
        "The DAG goes to `--airflow-dags-dir` when it is given, otherwise into the dbt project.",
        "",
        "### Proposed dbt Models",
        "",
        "| Layer | Model | Materialization | Upstream Refs | Rationale |",
        "| :--- | :--- | :--- | :--- | :--- |",
    ]
    for m in proposal.models:
        refs = ", ".join(m.upstream_refs) if m.upstream_refs else "-"
        lines.append(
            f"| `{m.layer}` | `{m.model_name}` | `{m.materialization}` | "
            f"`{refs}` | {m.rationale} |"
        )
    if not proposal.models:
        lines.append("| - | _No dbt models (all mappings offloaded or dormant)_ | - | - | - |")

    if proposal.offload_specs:
        lines.extend(
            [
                "",
                "### Offload Tasks (`OFFLOAD_ETL`)",
                "",
                "| Mapping | Engine | Manifest | Reason |",
                "| :--- | :--- | :--- | :--- |",
            ]
        )
        for spec in proposal.offload_specs:
            lines.append(
                f"| `{spec.mapping_name}` | `{spec.target_engine}` | "
                f"`{spec.manifest_path}` | {spec.reason} |"
            )

    if proposal.command_tasks:
        lines.extend(
            [
                "",
                "### Command Tasks (`Command`)",
                "",
                "These tasks ran OS commands on the Informatica host. Airflow never runs the "
                "legacy commands: each DAG task fails closed (`INF-DAG-007`) until a reviewer "
                "sets its replacement in `overrides.yml` `command_overrides` and runs `propose` "
                "again. Airflow runs the replacement verbatim, without Jinja rendering. "
                "Credentials in the legacy commands below are scrubbed.",
            ]
        )
        for cmd in proposal.command_tasks:
            status = (
                "reviewed replacement" if cmd.replacement_command is not None else "BLOCKED"
            )
            lines.extend(["", f"#### `{cmd.instance_name}`: {status}", ""])
            lines.append(f"- `command_overrides` key: `{cmd.override_key}`")
            if not cmd.legacy_commands:
                lines.append("- Legacy commands: none in the export (reusable task?)")
            for lc in cmd.legacy_commands:
                lines.extend(["", f"Legacy command `{lc.name}`:", ""])
                lines.extend(_md_code_block(lc.command))
            if cmd.replacement_command is not None:
                lines.extend(["", "Replacement command:", ""])
                lines.extend(_md_code_block(cmd.replacement_command))

    if proposal.selectors:
        lines.extend(["", "### Selectors (`selectors.yml`)", ""])
        lines.extend(
            f"- `{sel.name}`: {sel.description or '-'}" for sel in proposal.selectors
        )

    trig = proposal.trigger
    if trig.airflow_schedule is not None:
        translation = f"`{trig.airflow_schedule}`"
    elif trig.airflow_schedule_problem:
        translation = f"none: {trig.airflow_schedule_problem}"
    else:
        translation = "none needed (no recurring legacy schedule)"
    lines.extend(
        [
            "",
            "### Trigger (reviewer decides)",
            "",
            "| Setting | Value |",
            "| :--- | :--- |",
            f"| `trigger.model` | `{trig.model}` |",
            f"| Legacy PowerCenter schedule | `{trig.legacy_schedule or '-'}` |",
            f"| Exact Airflow translation (`trigger.airflow_schedule`) | {translation} |",
            f"| `trigger.timezone` | `{trig.timezone or '-'}` |",
            f"| `trigger.max_active_runs` | `{trig.max_active_runs}` |",
            "",
            "`external_scheduler`: the DAG has `schedule=None` and documents the legacy "
            "schedule; the external scheduler (for example Control-M) must start each run. "
            "`airflow_schedule`: the DAG carries the legacy schedule over in "
            "`trigger.timezone` (the Integration Service time zone), and fails closed "
            "(`INF-DAG-006`) when there is no exact translation or no time zone. "
            "To change the trigger, edit `trigger.model`, `trigger.timezone` or "
            "`trigger.max_active_runs` in the proposal file and approve it again; the other "
            "trigger fields are read-only.",
        ]
    )

    lines.extend(
        [
            "",
            "### Next Step",
            "",
            "A reviewer reads this plan and approves it with "
            f"`inf2dbt approve --proposal {proposal_path or '<proposal.yml>'} --by <reviewer>` "
            "(sealing `approval_status: APPROVED` with `source_sha256`, `plan_sha256`, "
            "and `overrides_sha256`); convert refuses `PROPOSED`, `MODIFIED` "
            "(pending re-approval), or any unsealed/stale proposal (INF-GEN-007).",
        ]
    )
    return "\n".join(lines)
