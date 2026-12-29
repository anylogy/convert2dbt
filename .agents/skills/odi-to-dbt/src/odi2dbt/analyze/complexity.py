"""ODI 12c complexity scoring rubric and migration routing classifier."""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Literal

from odi2dbt.analyze.graph import build_component_graph
from odi2dbt.analyze.lookup_seeds import (
    is_file_component,
    is_seed_compatible_file_km,
    lookup_components_reading_seed_files,
    mapping_lookup_seeds,
)
from odi2dbt.analyze.reusable import (
    ReusableMappingIndex,
    count_reusable_callers,
    input_signatures,
    is_reusable_component,
    output_signatures,
    parse_is_flatten,
)
from odi2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from odi2dbt.models.ir import (
    ComponentIR,
    MappingIR,
    PackageIR,
    mapping_package_key,
    package_mapping_keys,
    package_step_key,
)

CompletenessStatus = Literal["COMPLETE", "HAS_ORPHANS", "INCOMPLETE"]
ComplexityTier = Literal["LOW", "MEDIUM", "HIGH", "VERY_HIGH"]
MigrationRoute = Literal["DETERMINISTIC", "HYBRID_LLM", "OFFLOAD_ETL", "SKIP_DORMANT"]

_ODI_REF_RE = re.compile(r"<%=\s*odiRef\.", re.IGNORECASE)
_ORACLE_PROPRIETARY_RE = re.compile(
    r"\b(?:CONNECT\s+BY|START\s+WITH|KEEP\s*\(\s*DENSE_RANK|MODEL\s+DIMENSION)\b",
    re.IGNORECASE,
)
_OFFLOAD_KM_KEYWORDS = ("SQOOP", "HIVE-HBASE", "SPARK", "FILE TO ", "TO FILE", "ODBC", "JDBC")

DETERMINISTIC_TRANSFORM_TYPES = frozenset(
    {
        "FILTER",
        "JOIN",
        "EXPRESSION",
        "AGGREGATE",
        "DISTINCT",
        "SORTER",
        "SORT",
        "DATASET",
        "LOOKUP",
        "SET",
        "REUSABLEMAPPING",
        "REUSABLE_MAPPING",
    }
)
DETERMINISTIC_DATASTORE_TYPES = frozenset({"DATASTORE", "FILE"})


@dataclass
class AssessmentRecord:
    artifact_id: str
    mapping_name: str
    folder_name: str
    package_name: str | None
    activity_status: str
    complexity_tier: ComplexityTier
    route: MigrationRoute
    estimated_tokens: int
    triggers: list[str] = field(default_factory=list)
    kms: list[str] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)
    active_route: MigrationRoute | None = None
    approval_required: bool = False

    @property
    def error_count(self) -> int:
        return sum(1 for d in self.diagnostics if d.severity == ErrorSeverity.ERROR)

    def to_row(self) -> dict[str, object]:
        return {
            "mapping": self.mapping_name,
            "package": self.package_name or "-",
            "folder": self.folder_name,
            "activity": self.activity_status,
            "tier": self.complexity_tier,
            "route": self.route,
            "tokens": self.estimated_tokens,
            "kms": "|".join(self.kms) if self.kms else "-",
            "triggers": "|".join(self.triggers) if self.triggers else "-",
            "active_route": self.active_route or self.route,
            "approval": "REQUIRED" if self.approval_required else "-",
            "errors": self.error_count,
        }


def assess_mapping(
    mapping: MappingIR,
    *,
    reusable_mappings: Sequence[MappingIR] | Mapping[str, MappingIR] | None = None,
) -> AssessmentRecord:
    """Score one MappingIR and determine its migration route."""
    rm_index = ReusableMappingIndex(reusable_mappings)
    est_tokens = max(100, int(len(mapping.model_dump_json()) / 3.5))
    folder = mapping.folder_name or mapping.project_name or "DEFAULT"
    all_kms_set = {km.name for c in mapping.components for km in c.knowledge_modules}
    diags: list[ConversionDiagnostic] = []

    med_triggers: list[str] = []
    high_triggers: list[str] = []
    offload_triggers: list[str] = []

    comp_count = len(mapping.components)
    src_count = len(mapping.source_components)
    tgt_count = len(mapping.target_components)
    comp_types = [c.comp_type for c in mapping.components]
    lookup_count = comp_types.count("LOOKUP")
    reusable_count = sum(1 for c in mapping.components if is_reusable_component(c))

    if comp_count > 25:
        high_triggers.append("COMPONENTS_25_PLUS")
    elif comp_count >= 13:
        high_triggers.append("COMPONENTS_13_TO_25")
    elif comp_count >= 5:
        med_triggers.append("COMPONENTS_5_TO_12")

    if src_count >= 2:
        med_triggers.append("MULTI_SOURCE")
    if tgt_count >= 2:
        med_triggers.append("MULTI_TARGET")

    if lookup_count >= 4:
        high_triggers.append("LOOKUPS_4_PLUS")
    elif lookup_count >= 1:
        med_triggers.append("LOOKUPS_1_TO_3")

    if reusable_count >= 3:
        high_triggers.append("REUSABLE_3_PLUS")
    elif reusable_count >= 1:
        med_triggers.append("REUSABLE_MAPPING")

    for cts, label in (
        (("SPLIT", "SPLITTER"), "SPLIT_FANOUT"),
        (("AGGREGATE",), "AGGREGATE"),
        (("SET",), "SET_OPERATOR"),
        (("SUBQUERY_FILTER", "SUBQUERYFILTER"), "SUBQUERY_FILTER"),
        (("DATASET",), "DATASET_UNFOLD"),
    ):
        if any(ct in comp_types for ct in cts):
            med_triggers.append(label)

    for cts, label in (
        (("PIVOT",), "PIVOT"),
        (("UNPIVOT",), "UNPIVOT"),
        (("TABLE_FUNCTION", "TABLEFUNCTION"), "TABLE_FUNCTION"),
        (("DIMENSION",), "OLAP_DIMENSION"),
        (("CUBE",), "OLAP_CUBE"),
    ):
        if any(ct in comp_types for ct in cts):
            high_triggers.append(label)

    blockers: list[str] = []
    unsupported = sorted(
        {
            c.comp_type
            for c in mapping.components
            if not _is_deterministic_component(c.comp_type, c.role, mapping.is_reusable)
        }
    )
    if unsupported:
        blockers.append("UNSUPPORTED_COMPONENT")
        for c in mapping.components:
            if c.comp_type in unsupported:
                diags.append(
                    ConversionDiagnostic.from_code(
                        "ODI-ANA-005",
                        source_artifact=mapping.artifact_id,
                        component_name=c.name,
                        message=(
                            f"Component '{c.name}' has type '{c.comp_type}' (role {c.role}), which the "
                            "deterministic engine does not convert."
                        ),
                    )
                )
    if tgt_count == 0:
        blockers.append("NO_TARGET")
        diags.append(
            ConversionDiagnostic.from_code(
                "ODI-ANA-007",
                source_artifact=mapping.artifact_id,
                message=f"Mapping '{mapping.mapping_name}' has no target datastore.",
            )
        )
    graph = build_component_graph(mapping)
    if graph.defects:
        blockers.append("GRAPH_DEFECT")
        diags.append(
            ConversionDiagnostic.from_code(
                "ODI-ANA-006",
                source_artifact=mapping.artifact_id,
                message=f"Mapping '{mapping.mapping_name}': {'; '.join(graph.defects)}.",
            )
        )
    ingest_errors = [d for d in mapping.ingest_diagnostics if d.severity == ErrorSeverity.ERROR]
    if ingest_errors:
        blockers.append("INGEST_ERRORS")
        codes = sorted({d.code for d in ingest_errors})
        diags.append(
            ConversionDiagnostic.from_code(
                "ODI-ANA-009",
                source_artifact=mapping.artifact_id,
                message=(
                    f"Mapping '{mapping.mapping_name}' has {len(ingest_errors)} ingest ERROR diagnostic(s) "
                    f"({', '.join(codes)}); the deterministic route is blocked."
                ),
            )
        )
        diags.extend(ingest_errors)

    inspected_reusable_comps: list[ComponentIR] = []
    inspected_reusable_mappings: list[MappingIR] = []

    def _inspect_reusable_component(
        caller: MappingIR,
        caller_graph_upstream: dict[str, list[str]],
        comp: ComponentIR,
        prefix: str,
        stack: frozenset[str],
    ) -> None:
        _, fl_err = parse_is_flatten(comp)
        if fl_err:
            blockers.append("UNSUPPORTED_COMPONENT")
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ANA-005",
                    source_artifact=mapping.artifact_id,
                    component_name=prefix,
                    message=fl_err,
                )
            )
            return
        res = rm_index.resolve(comp, caller_mapping=caller)
        if res.mapping is None:
            blockers.append("UNSUPPORTED_COMPONENT")
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ANA-005",
                    source_artifact=mapping.artifact_id,
                    component_name=prefix,
                    message=(
                        f"Component '{prefix}' has type '{comp.comp_type}', whose reusable mapping "
                        f"definition could not be resolved ({res.error})."
                    ),
                )
            )
            return
        rm = res.mapping
        inspected_reusable_mappings.append(rm)
        aid_u = rm.artifact_id.upper()
        if aid_u in stack:
            blockers.append("GRAPH_DEFECT")
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ANA-006",
                    source_artifact=mapping.artifact_id,
                    component_name=prefix,
                    message=f"Cyclic reusable mapping reference involving '{rm.artifact_id}'.",
                )
            )
            return
        next_stack = stack | {aid_u}
        in_sigs = input_signatures(rm)
        out_sigs = output_signatures(rm)
        ups = caller_graph_upstream.get(comp.name, [])
        if in_sigs and not ups:
            blockers.append("GRAPH_DEFECT")
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ANA-006",
                    source_artifact=mapping.artifact_id,
                    component_name=prefix,
                    message=(
                        f"Reusable mapping component '{prefix}' ({rm.mapping_name}) requires "
                        f"{len(in_sigs)} input(s) but has no upstream connection."
                    ),
                )
            )
        elif not in_sigs and ups:
            blockers.append("GRAPH_DEFECT")
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ANA-006",
                    source_artifact=mapping.artifact_id,
                    component_name=prefix,
                    message=(
                        f"Source-backed reusable mapping component '{prefix}' ({rm.mapping_name}) "
                        f"has no INPUTSIGNATURE but receives upstream connection(s) {ups}."
                    ),
                )
            )
        if not out_sigs or rm.target_components:
            blockers.append("UNSUPPORTED_COMPONENT")
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ANA-005",
                    source_artifact=mapping.artifact_id,
                    component_name=prefix,
                    message=(
                        f"Reusable mapping '{rm.mapping_name}' must expose OUTPUTSIGNATURE(s) "
                        "without internal TARGET datastores."
                    ),
                )
            )
        rm_graph = build_component_graph(rm)
        if rm_graph.defects:
            blockers.append("GRAPH_DEFECT")
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ANA-006",
                    source_artifact=mapping.artifact_id,
                    component_name=prefix,
                    message=f"Reusable mapping '{rm.mapping_name}': {'; '.join(rm_graph.defects)}.",
                )
            )
        rm_ingest_errors = [d for d in rm.ingest_diagnostics if d.severity == ErrorSeverity.ERROR]
        if rm_ingest_errors:
            blockers.append("INGEST_ERRORS")
            codes = sorted({d.code for d in rm_ingest_errors})
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ANA-009",
                    source_artifact=mapping.artifact_id,
                    component_name=prefix,
                    message=(
                        f"Reusable mapping '{rm.mapping_name}' has {len(rm_ingest_errors)} ingest "
                        f"ERROR diagnostic(s) ({', '.join(codes)}); the deterministic route is blocked."
                    ),
                )
            )
            diags.extend(rm_ingest_errors)
        for ic in rm.components:
            inspected_reusable_comps.append(ic)
            all_kms_set.update(km.name for km in ic.knowledge_modules)
            if not _is_deterministic_component(ic.comp_type, ic.role, is_reusable=True):
                blockers.append("UNSUPPORTED_COMPONENT")
                diags.append(
                    ConversionDiagnostic.from_code(
                        "ODI-ANA-005",
                        source_artifact=mapping.artifact_id,
                        component_name=f"{prefix}/{ic.name}",
                        message=(
                            f"Component '{ic.name}' inside reusable mapping '{rm.mapping_name}' has "
                            f"type '{ic.comp_type}' (role {ic.role}), which the deterministic engine "
                            "does not convert."
                        ),
                    )
                )
            elif is_reusable_component(ic):
                _inspect_reusable_component(rm, rm_graph.upstream, ic, f"{prefix}/{ic.name}", next_stack)

    for c in mapping.components:
        if is_reusable_component(c):
            _inspect_reusable_component(mapping, graph.upstream, c, c.name, frozenset())

    blockers = list(dict.fromkeys(blockers))
    all_kms = sorted(all_kms_set)

    top_seed_comps = frozenset(mapping_lookup_seeds(mapping))
    top_seed_lookups = lookup_components_reading_seed_files(mapping, top_seed_comps)
    reusable_seed_comps: set[tuple[str, str]] = set()
    reusable_seed_lookups: set[tuple[str, str]] = set()
    for rm in inspected_reusable_mappings:
        rm_seeds = frozenset(mapping_lookup_seeds(rm))
        for cname in rm_seeds:
            reusable_seed_comps.add((rm.artifact_id, cname))
        for lname in lookup_components_reading_seed_files(rm, rm_seeds):
            reusable_seed_lookups.add((rm.artifact_id, lname))

    non_seed_top_files = [
        c for c in mapping.components if is_file_component(c) and c.name not in top_seed_comps
    ]
    non_seed_rm_files = [
        ic
        for rm in inspected_reusable_mappings
        for ic in rm.components
        if is_file_component(ic) and (rm.artifact_id, ic.name) not in reusable_seed_comps
    ]
    if non_seed_top_files or non_seed_rm_files:
        offload_triggers.append("FILE_DATASTORE")

    comp_owner_pairs: list[tuple[str | None, ComponentIR]] = [
        (None, c) for c in mapping.components
    ] + [(rm.artifact_id, ic) for rm in inspected_reusable_mappings for ic in rm.components]
    for owner_rm, comp in comp_owner_pairs:
        is_seed_file = (
            comp.name in top_seed_comps
            if owner_rm is None
            else (owner_rm, comp.name) in reusable_seed_comps
        )
        is_seed_lkp = (
            (comp.name in top_seed_lookups and not non_seed_top_files)
            if owner_rm is None
            else ((owner_rm, comp.name) in reusable_seed_lookups and not non_seed_rm_files)
        )
        for km in comp.knowledge_modules:
            km_up = km.name.upper()
            intg_up = (km.integration_type or "").upper()
            if km.has_non_sql_steps:
                offload_triggers.append("NON_SQL_KM_OR_PROC")
                diags.append(
                    ConversionDiagnostic.from_code(
                        "ODI-GEN-001",
                        source_artifact=mapping.artifact_id,
                        component_name=comp.name,
                        message=f"Knowledge Module / Procedure '{km.name}' contains non-SQL scripting steps.",
                    )
                )
            if km.km_type == "JKM" or km.options.get("JOURNALIZED_DATA_ONLY", "").lower() == "true":
                offload_triggers.append("JKM_CDC_OFFLOAD")
            if km.km_type == "LKM" or any(kw in km_up for kw in _OFFLOAD_KM_KEYWORDS):
                if (is_seed_file or is_seed_lkp) and is_seed_compatible_file_km(km):
                    pass
                else:
                    offload_triggers.append("LKM_TRANSPORT_OFFLOAD")
            if "SLOWLY_CHANGING_DIMENSION" in intg_up or "SLOWLY CHANGING DIMENSION" in km_up:
                high_triggers.append("IKM_SCD2_SNAPSHOT")
            elif km.km_type == "IKM" and ("INCREMENTAL" in km_up or "MERGE" in km_up):
                med_triggers.append("IKM_INCREMENTAL_MERGE")
            if km.km_type == "CKM":
                med_triggers.append("CKM_DATA_QUALITY")

        if comp.comp_type == "LOOKUP":
            mm = (comp.properties.get("MULTIPLE_MATCH_ROWS") or "").upper()
            if mm in ("ANY", "USE_ANY"):
                high_triggers.append("MULTI_MATCH_ANY_LOOKUP")

        texts = list(comp.properties.values()) + [a.expression or "" for a in comp.attributes]
        texts += [
            ie.get("expression") or ""
            for a in comp.attributes
            for ie in a.input_expressions.values()
        ]
        for text in texts:
            if _ODI_REF_RE.search(text):
                high_triggers.append("ODI_REF_SUBSTITUTION")
            if _ORACLE_PROPRIETARY_RE.search(text):
                high_triggers.append("ORACLE_PROPRIETARY_SQL")

    for text in mapping.deploy_props.values():
        if _ODI_REF_RE.search(text):
            high_triggers.append("ODI_REF_SUBSTITUTION")

    offload_triggers = list(dict.fromkeys(offload_triggers))
    high_triggers = list(dict.fromkeys(high_triggers))
    med_triggers = list(dict.fromkeys(med_triggers))

    if offload_triggers:
        diags.append(
            ConversionDiagnostic.from_code(
                "ODI-ANA-003",
                source_artifact=mapping.artifact_id,
                message=(
                    f"Mapping '{mapping.mapping_name}' requires E-vs-T offload "
                    f"({', '.join(offload_triggers)})."
                ),
            )
        )
        tier: ComplexityTier = "VERY_HIGH"
        route: MigrationRoute = "OFFLOAD_ETL"
        all_triggers = offload_triggers + high_triggers + med_triggers + blockers
    else:
        all_triggers = high_triggers + med_triggers + blockers
        if comp_count > 25 or len(high_triggers) >= 3:
            tier = "VERY_HIGH"
            route = "HYBRID_LLM"
        elif high_triggers:
            tier = "HIGH"
            route = "HYBRID_LLM"
        elif med_triggers:
            tier = "MEDIUM"
            route = "DETERMINISTIC"
        else:
            tier = "LOW"
            route = "DETERMINISTIC"
        if blockers and route == "DETERMINISTIC":
            route = "HYBRID_LLM"
            tier = "HIGH"

    active_route = route
    approval_required = False
    if mapping.activity_status == "DORMANT":
        route = "SKIP_DORMANT"
        approval_required = True
        all_triggers = ["ZERO_RUNS_12M", *all_triggers]
        diags.append(
            ConversionDiagnostic.from_code(
                "ODI-ANA-008",
                source_artifact=mapping.artifact_id,
                message=(
                    f"Mapping '{mapping.mapping_name}' is DORMANT; route SKIP_DORMANT needs explicit "
                    f"approval in the proposal. Without approval it is converted via {active_route}."
                ),
            )
        )

    return AssessmentRecord(
        artifact_id=mapping.artifact_id,
        mapping_name=mapping.mapping_name,
        folder_name=folder,
        package_name=mapping.package_name,
        activity_status=mapping.activity_status,
        complexity_tier=tier,
        route=route,
        estimated_tokens=est_tokens,
        triggers=all_triggers,
        kms=all_kms,
        diagnostics=diags,
        active_route=active_route,
        approval_required=approval_required,
    )


def _is_deterministic_component(comp_type: str, role: str, is_reusable: bool) -> bool:
    if role in ("SOURCE", "TARGET"):
        return comp_type in DETERMINISTIC_DATASTORE_TYPES
    if role == "SIGNATURE":
        return is_reusable
    return comp_type in DETERMINISTIC_TRANSFORM_TYPES


@dataclass(frozen=True)
class MissingCorpusReference:
    source_artifact: str
    reference_kind: Literal["MISSING_PACKAGE_MAPPING", "MISSING_REUSABLE_MAPPING"]
    target: str
    component_name: str | None = None


@dataclass
class CorpusAssessmentSummary:
    completeness_status: CompletenessStatus = "COMPLETE"
    mappings_count: int = 0
    packaged_mappings_count: int = 0
    standalone_orphan_mappings_count: int = 0
    reusable_mappings_count: int = 0
    unused_reusable_mappings_count: int = 0
    packages_count: int = 0
    missing_package_mappings_count: int = 0
    missing_reusable_references_count: int = 0
    missing_references_count: int = 0
    orphan_mappings_count: int = 0
    route_counts: dict[str, int] = field(default_factory=dict)
    tier_counts: dict[str, int] = field(default_factory=dict)
    component_type_counts: dict[str, int] = field(default_factory=dict)
    missing_references: list[MissingCorpusReference] = field(default_factory=list)
    standalone_orphan_mappings: list[str] = field(default_factory=list)
    unused_reusable_mappings: list[str] = field(default_factory=list)


def _sorted_counts(counter: Counter[str]) -> dict[str, int]:
    return dict(sorted(counter.items(), key=lambda item: (-item[1], item[0])))


def _missing_package_mappings(pkg: PackageIR, mapping_keys: set[tuple[str, str]]) -> list[str]:
    """Labels of the mappings that ``pkg`` runs and the corpus does not hold."""
    if not pkg.multi_mapping:
        if package_mapping_keys(pkg)[0] in mapping_keys:
            return []
        return [f"{pkg.mapping_folder_name or pkg.folder_name or 'DEFAULT'}/{pkg.mapping_name}"]
    labels = [
        f"{s.mapping_folder_name or pkg.folder_name or 'DEFAULT'}/{s.mapping_name or s.name}"
        for s in pkg.steps
        if s.step_type == "MAPPING" and package_step_key(pkg, s) not in mapping_keys
    ]
    return list(dict.fromkeys(labels))


def _tables_read(mapping: MappingIR, rm_index: ReusableMappingIndex) -> set[tuple[str, str]]:
    """(model, table) of every source of ``mapping``, also inside the reusable mappings it calls."""
    found: set[tuple[str, str]] = set()
    seen: set[str] = set()
    stack = [mapping]
    while stack:
        current = stack.pop()
        found |= {_table_key(c) for c in current.source_components}
        for comp in current.components:
            if not is_reusable_component(comp):
                continue
            called = rm_index.resolve(comp, caller_mapping=current).mapping
            if called is not None and called.artifact_id not in seen:
                seen.add(called.artifact_id)
                stack.append(called)
    return found


def _table_key(comp: ComponentIR) -> tuple[str, str]:
    return ((comp.model_name or "").strip().upper(), (comp.table_name or comp.name).strip().upper())


def _package_handoff_diagnostics(
    pkg: PackageIR,
    mappings_by_key: Mapping[tuple[str, str], MappingIR],
    rm_index: ReusableMappingIndex,
) -> list[ConversionDiagnostic]:
    """ODI-ASM-013 for each mapping that reads a table which an earlier step of ``pkg`` loads."""
    if not pkg.multi_mapping:
        return []
    nexts = {s.step_id: [n for n in (s.ok_next_step, s.ko_next_step) if n] for s in pkg.steps}
    loaded_before: dict[tuple[str, str], dict[tuple[str, str], str]] = {}
    for step in pkg.steps:
        loader = mappings_by_key.get(package_step_key(pkg, step))
        if step.step_type != "MAPPING" or loader is None:
            continue
        tables = {_table_key(c) for c in loader.target_components}
        later: set[str] = set()
        stack = list(nexts[step.step_id])
        while stack:
            sid = stack.pop()
            if sid not in later:
                later.add(sid)
                stack.extend(nexts.get(sid, []))
        for reader in pkg.steps:
            if reader.step_type == "MAPPING" and reader.step_id in later:
                bucket = loaded_before.setdefault(package_step_key(pkg, reader), {})
                for table in tables:
                    bucket.setdefault(table, loader.mapping_name)
    out: list[ConversionDiagnostic] = []
    for key, loaded in loaded_before.items():
        reader_mapping = mappings_by_key.get(key)
        if reader_mapping is None:
            continue
        shared = sorted(_tables_read(reader_mapping, rm_index) & set(loaded))
        if not shared:
            continue
        shown = ", ".join(f"{'.'.join(filter(None, t))} (loaded by '{loaded[t]}')" for t in shared)
        out.append(
            ConversionDiagnostic.from_code(
                "ODI-ASM-013",
                source_artifact=reader_mapping.artifact_id,
                component_name=pkg.package_name,
                message=(
                    f"Mapping '{reader_mapping.mapping_name}' reads tables that earlier steps of "
                    f"package '{pkg.package_name}' load: {shown}. Its dbt models read them as "
                    "sources, in the schema that ODI loads. Build the earlier models into that "
                    "schema, or point the sources at the dbt schema; otherwise this mapping reads "
                    "rows that dbt did not write."
                ),
            )
        )
    return out


def assess_corpus(
    mappings: Sequence[MappingIR],
    *,
    reusable_mappings: Sequence[MappingIR] = (),
    packages: Sequence[PackageIR] = (),
) -> tuple[list[AssessmentRecord], list[ConversionDiagnostic], CorpusAssessmentSummary]:
    """Assess all mappings in an ODI corpus and emit corpus-level completeness findings."""
    rm_index = ReusableMappingIndex(reusable_mappings)
    records = [assess_mapping(m, reusable_mappings=reusable_mappings) for m in mappings]
    all_diags: list[ConversionDiagnostic] = [d for r in records for d in r.diagnostics]

    pkg_keys = {key for p in packages for key in package_mapping_keys(p)}
    mapping_keys = {mapping_package_key(m) for m in mappings if not m.is_reusable}

    standalone_orphans: list[str] = []
    packaged_count = 0
    for m in mappings:
        if m.is_reusable:
            continue
        is_packaged = bool((m.package_name or "").strip()) or mapping_package_key(m) in pkg_keys
        if is_packaged:
            packaged_count += 1
        else:
            standalone_orphans.append(m.artifact_id)
            all_diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ASM-011",
                    source_artifact=m.artifact_id,
                    message=(
                        f"Standalone mapping '{m.artifact_id}' is not invoked by any ingested "
                        "ODI package (unscheduled orphan); confirm whether it is intentionally "
                        "standalone, dead code, or missing its package XML export."
                    ),
                )
            )

    caller_counts = count_reusable_callers(mappings, rm_index)
    unused_reusables: list[str] = []
    for rm in reusable_mappings:
        if caller_counts.get(rm.artifact_id.upper(), 0) == 0:
            unused_reusables.append(rm.artifact_id)
            all_diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ASM-010",
                    source_artifact=rm.artifact_id,
                    message=(
                        f"Reusable mapping '{rm.artifact_id}' is not referenced by any mapping "
                        "in the ingested corpus (unused reusable mapping); confirm whether it "
                        "is dead code or missing its caller mapping XML export."
                    ),
                )
            )

    missing_references: list[MissingCorpusReference] = []
    missing_package_mappings_count = 0
    for pkg in packages:
        for target_label in _missing_package_mappings(pkg, mapping_keys):
            missing_package_mappings_count += 1
            missing_references.append(
                MissingCorpusReference(
                    source_artifact=pkg.artifact_id,
                    reference_kind="MISSING_PACKAGE_MAPPING",
                    target=target_label,
                )
            )
            all_diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ASM-012",
                    source_artifact=pkg.artifact_id,
                    message=(
                        f"Package '{pkg.artifact_id}' references mapping '{target_label}', "
                        "which is absent from the ingested IR corpus."
                    ),
                )
            )

    mappings_by_key = {mapping_package_key(m): m for m in mappings}
    for pkg in packages:
        all_diags.extend(_package_handoff_diagnostics(pkg, mappings_by_key, rm_index))

    missing_reusable_references_count = 0
    for caller in (*mappings, *reusable_mappings):
        for comp in caller.components:
            if not is_reusable_component(comp):
                continue
            res = rm_index.resolve(comp, caller_mapping=caller)
            if res.mapping is None:
                missing_reusable_references_count += 1
                target_label = (
                    comp.reusable_mapping_name
                    or comp.reusable_mapping_global_id
                    or comp.reusable_mapping_id
                    or comp.name
                )
                missing_references.append(
                    MissingCorpusReference(
                        source_artifact=caller.artifact_id,
                        reference_kind="MISSING_REUSABLE_MAPPING",
                        target=target_label,
                        component_name=comp.name,
                    )
                )

    comp_counter: Counter[str] = Counter()
    for m in (*mappings, *reusable_mappings):
        for comp in m.components:
            comp_counter[comp.comp_type] += 1

    route_counter: Counter[str] = Counter(r.route for r in records)
    tier_counter: Counter[str] = Counter(r.complexity_tier for r in records)

    missing_references_count = missing_package_mappings_count + missing_reusable_references_count
    orphan_mappings_count = len(standalone_orphans) + len(unused_reusables)
    if missing_references_count > 0:
        completeness_status: CompletenessStatus = "INCOMPLETE"
    elif orphan_mappings_count > 0:
        completeness_status = "HAS_ORPHANS"
    else:
        completeness_status = "COMPLETE"

    summary = CorpusAssessmentSummary(
        completeness_status=completeness_status,
        mappings_count=len(mappings),
        packaged_mappings_count=packaged_count,
        standalone_orphan_mappings_count=len(standalone_orphans),
        reusable_mappings_count=len(reusable_mappings),
        unused_reusable_mappings_count=len(unused_reusables),
        packages_count=len(packages),
        missing_package_mappings_count=missing_package_mappings_count,
        missing_reusable_references_count=missing_reusable_references_count,
        missing_references_count=missing_references_count,
        orphan_mappings_count=orphan_mappings_count,
        route_counts=_sorted_counts(route_counter),
        tier_counts=_sorted_counts(tier_counter),
        component_type_counts=_sorted_counts(comp_counter),
        missing_references=missing_references,
        standalone_orphan_mappings=standalone_orphans,
        unused_reusable_mappings=unused_reusables,
    )
    return records, all_diags, summary
