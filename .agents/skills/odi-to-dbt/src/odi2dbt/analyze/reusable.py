"""ODI 12c reusable mapping resolution, classification, and lowering strategy helpers."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from odi2dbt.models.ir import ComponentIR, MappingIR

_SLUG_RE = re.compile(r"[^a-z0-9]+")
_TRUTHY_FLAGS = frozenset({"true", "1", "yes", "y"})
_FALSY_FLAGS = frozenset({"false", "0", "no", "n"})
_FLATTEN_PROP_KEYS = frozenset(
    {"IS_FLATTEN", "FLATTEN", "FLATTEN_REUSABLE_MAPPING", "FLATTEN_MAPPING"}
)


def _slugify(name: str) -> str:
    return _SLUG_RE.sub("_", (name or "unnamed").strip().lower()).strip("_") or "unnamed"


def _norm_prop_key(name: str) -> str:
    return re.sub(r"[\s-]+", "_", name.strip().upper())


def is_reusable_component(comp: ComponentIR) -> bool:
    """Return True when comp is an ODI 12c REUSABLEMAPPING component."""
    return (comp.comp_type or "").strip().upper() in ("REUSABLEMAPPING", "REUSABLE_MAPPING")


def parse_is_flatten(comp: ComponentIR) -> tuple[bool | None, str | None]:
    """Parse IS_FLATTEN / FLATTEN property on a REUSABLEMAPPING component.

    Returns ``(flag_or_none, error_or_none)``. Unknown non-boolean values fail closed.
    """
    found: dict[str, bool] = {}
    for k, v in comp.properties.items():
        if _norm_prop_key(k) not in _FLATTEN_PROP_KEYS:
            continue
        raw = (v or "").strip()
        if not raw:
            continue
        low = raw.lower()
        if low in _TRUTHY_FLAGS:
            found[k] = True
        elif low in _FALSY_FLAGS:
            found[k] = False
        else:
            return None, (
                f"reusable mapping component '{comp.name}' has non-boolean {k}='{raw}'; "
                "expected true/false or 1/0"
            )
    if not found:
        return None, None
    vals = set(found.values())
    if len(vals) > 1:
        return None, (
            f"reusable mapping component '{comp.name}' has conflicting flatten flags {sorted(found.items())}"
        )
    return next(iter(vals)), None


def input_signatures(rm: MappingIR) -> list[ComponentIR]:
    return [c for c in rm.components if (c.comp_type or "").strip().upper() == "INPUTSIGNATURE"]


def output_signatures(rm: MappingIR) -> list[ComponentIR]:
    return [c for c in rm.components if (c.comp_type or "").strip().upper() == "OUTPUTSIGNATURE"]


@dataclass(frozen=True)
class ReusableResolution:
    """Outcome of resolving a REUSABLEMAPPING component to its reusable MappingIR."""

    mapping: MappingIR | None
    error: str | None = None


class ReusableMappingIndex:
    """Deterministic lookup table for ODI 12c reusable mappings (SnpMapping IsReusable='Y')."""

    def __init__(
        self,
        reusable_mappings: Sequence[MappingIR] | Mapping[str, MappingIR] | None = None,
    ) -> None:
        if isinstance(reusable_mappings, Mapping):
            items = list(reusable_mappings.values())
        else:
            items = list(reusable_mappings or ())
        self._items: list[MappingIR] = sorted(
            items, key=lambda m: (m.artifact_id.upper(), m.global_id or "", m.source_file)
        )
        self._by_artifact: dict[str, MappingIR] = {}
        self._by_guid: dict[str, MappingIR] = {}
        self._by_id: dict[str, list[MappingIR]] = {}
        self._by_name: dict[str, list[MappingIR]] = {}
        self._by_fqname: dict[str, list[MappingIR]] = {}

        for rm in self._items:
            self._by_artifact.setdefault(rm.artifact_id.upper(), rm)
            if rm.global_id:
                self._by_guid.setdefault(rm.global_id.strip().upper(), rm)
            if rm.mapping_id:
                self._by_id.setdefault(rm.mapping_id.strip(), []).append(rm)
            mname_u = rm.mapping_name.strip().upper()
            if mname_u:
                self._by_name.setdefault(mname_u, []).append(rm)
            folder = (rm.folder_name or "").strip()
            proj = (rm.project_name or "").strip()
            if folder:
                self._by_fqname.setdefault(f"{folder}.{rm.mapping_name}".upper(), []).append(rm)
                self._by_fqname.setdefault(f"{folder}/{rm.mapping_name}".upper(), []).append(rm)
            if proj and folder:
                self._by_fqname.setdefault(
                    f"{proj}.{folder}.{rm.mapping_name}".upper(), []
                ).append(rm)
            if proj:
                self._by_fqname.setdefault(f"{proj}.{rm.mapping_name}".upper(), []).append(rm)

    @property
    def empty(self) -> bool:
        return not self._items

    def all_mappings(self) -> list[MappingIR]:
        return list(self._items)

    def by_artifact_id(self, artifact_id: str) -> MappingIR | None:
        return self._by_artifact.get(artifact_id.strip().upper())

    def resolve(
        self,
        comp: ComponentIR,
        *,
        caller_mapping: MappingIR | None = None,
    ) -> ReusableResolution:
        """Resolve one REUSABLEMAPPING component to its reusable MappingIR, or fail closed."""
        ref_guid = (
            comp.reusable_mapping_global_id
            or comp.properties.get("REUSABLE_MAPPING_GUID")
            or ""
        ).strip()
        ref_id = (
            comp.reusable_mapping_id
            or comp.properties.get("REUSABLE_MAPPING_ID")
            or ""
        ).strip()
        ref_name = (
            comp.reusable_mapping_name
            or comp.properties.get("REUSABLE_MAPPING_NAME")
            or comp.properties.get("REUSABLE_MAPPING")
            or ""
        ).strip()

        if ref_guid:
            hit = self._by_guid.get(ref_guid.upper())
            if hit is not None:
                return ReusableResolution(mapping=hit)

        if ref_id:
            id_hits = self._by_id.get(ref_id, [])
            if len(id_hits) == 1:
                return ReusableResolution(mapping=id_hits[0])
            if len(id_hits) > 1 and caller_mapping is not None:
                same_file = [m for m in id_hits if m.source_file == caller_mapping.source_file]
                if len(same_file) == 1:
                    return ReusableResolution(mapping=same_file[0])
                caller_folder = (caller_mapping.folder_name or "").strip().upper()
                same_folder = [
                    m for m in id_hits if (m.folder_name or "").strip().upper() == caller_folder
                ]
                if len(same_folder) == 1:
                    return ReusableResolution(mapping=same_folder[0])

        if ref_name:
            res = self._resolve_by_name(ref_name, comp.name, caller_mapping=caller_mapping)
            if res.mapping is not None or res.error is not None:
                return res

        if not ref_guid and not ref_id and not ref_name:
            res = self._resolve_by_name(comp.name, comp.name, caller_mapping=caller_mapping)
            if res.mapping is not None or res.error is not None:
                return res

        label = ref_name or ref_guid or ref_id or comp.name
        return ReusableResolution(
            mapping=None,
            error=(
                f"reusable mapping '{label}' referenced by component '{comp.name}' "
                "was not found in the ingested corpus"
            ),
        )

    def _resolve_by_name(
        self,
        raw_name: str,
        comp_name: str,
        *,
        caller_mapping: MappingIR | None,
    ) -> ReusableResolution:
        key = raw_name.strip().upper()
        if not key:
            return ReusableResolution(mapping=None)

        exact_art = self._by_artifact.get(key)
        if exact_art is not None:
            return ReusableResolution(mapping=exact_art)

        fq_hits = self._by_fqname.get(key, [])
        if len(fq_hits) == 1:
            return ReusableResolution(mapping=fq_hits[0])
        if len(fq_hits) > 1:
            names = sorted({m.artifact_id for m in fq_hits})
            return ReusableResolution(
                mapping=None,
                error=(
                    f"reusable mapping reference '{raw_name}' on component '{comp_name}' "
                    f"is ambiguous ({names})"
                ),
            )

        short = re.split(r"[./]", raw_name.strip())[-1].upper()
        name_hits = self._by_name.get(short, [])
        if len(name_hits) == 1:
            return ReusableResolution(mapping=name_hits[0])
        if len(name_hits) > 1:
            if caller_mapping is not None and caller_mapping.folder_name:
                caller_folder = caller_mapping.folder_name.strip().upper()
                same_folder = [
                    m for m in name_hits if (m.folder_name or "").strip().upper() == caller_folder
                ]
                if len(same_folder) == 1:
                    return ReusableResolution(mapping=same_folder[0])
            names = sorted({m.artifact_id for m in name_hits})
            return ReusableResolution(
                mapping=None,
                error=(
                    f"reusable mapping reference '{raw_name}' on component '{comp_name}' "
                    f"matches multiple reusable mappings ({names}); qualify with folder or GlobalId"
                ),
            )
        return ReusableResolution(mapping=None)


def _comp_has_cdc(comp: ComponentIR) -> bool:
    for km in comp.knowledge_modules:
        if km.km_type == "JKM":
            return True
        for opt_name, opt_val in km.options.items():
            if opt_name.strip().upper() == "JOURNALIZED_DATA_ONLY" and (opt_val or "").strip().lower() in _TRUTHY_FLAGS:
                return True
    for prop_name, prop_val in comp.properties.items():
        if prop_name.strip().upper() == "JOURNALIZED_DATA_ONLY" and (prop_val or "").strip().lower() in _TRUTHY_FLAGS:
            return True
    return False


def has_cdc_source_recursive(
    rm: MappingIR,
    index: ReusableMappingIndex,
    *,
    visited: frozenset[str] = frozenset(),
) -> bool:
    """Return True if rm or any transitively nested reusable mapping has a CDC source."""
    aid_u = rm.artifact_id.upper()
    if aid_u in visited:
        return False
    next_vis = visited | {aid_u}
    if any(_comp_has_cdc(c) for c in rm.source_components):
        return True
    for c in rm.components:
        if not is_reusable_component(c):
            continue
        res = index.resolve(c, caller_mapping=rm)
        if res.mapping is not None and has_cdc_source_recursive(
            res.mapping, index, visited=next_vis
        ):
            return True
    return False


def has_reusable_cycle(
    rm: MappingIR,
    index: ReusableMappingIndex,
    *,
    stack: frozenset[str] = frozenset(),
) -> bool:
    """Return True if rm transitively references itself."""
    aid_u = rm.artifact_id.upper()
    if aid_u in stack:
        return True
    next_stack = stack | {aid_u}
    for c in rm.components:
        if not is_reusable_component(c):
            continue
        res = index.resolve(c, caller_mapping=rm)
        if res.mapping is not None and has_reusable_cycle(res.mapping, index, stack=next_stack):
            return True
    return False


def is_shared_model_eligible(
    rm: MappingIR,
    index: ReusableMappingIndex,
    *,
    visited: frozenset[str] = frozenset(),
) -> bool:
    """Return True when rm produces a standalone relation eligible for a shared int_ dbt model.

    Source-backed reusable mappings (0 INPUTSIGNATURE, 1 OUTPUTSIGNATURE, 0 TARGET, no CDC
    sources, no recursive cycle) produce the same relation for every caller and can be emitted
    once as an intermediate dbt model referenced via {{ ref(...) }}.
    """
    aid_u = rm.artifact_id.upper()
    if aid_u in visited:
        return False
    if input_signatures(rm):
        return False
    if len(output_signatures(rm)) != 1:
        return False
    if rm.target_components:
        return False
    if has_reusable_cycle(rm, index):
        return False
    if has_cdc_source_recursive(rm, index):
        return False
    nested_rms = [c for c in rm.components if is_reusable_component(c)]
    if not rm.source_components and not nested_rms:
        return False
    return True


def shared_reusable_model_name(
    rm: MappingIR,
    *,
    model_name_overrides: Mapping[str, str] | None = None,
) -> str:
    """Deterministic dbt intermediate model name for a shared ODI reusable mapping."""
    if model_name_overrides:
        by_lower = {k.lower(): v for k, v in model_name_overrides.items()}
        for key in (rm.artifact_id, rm.mapping_name):
            if key and key.lower() in by_lower:
                return str(by_lower[key.lower()])
    rm_folder = _slugify(rm.folder_name or rm.project_name or "shared")
    rm_slug = _slugify(rm.mapping_name)
    return f"int_rm_{rm_folder}__{rm_slug}"


def shared_reusable_relative_path(model_name: str) -> str:
    return f"models/intermediate/shared/{model_name}.sql"


def should_use_shared_model(
    comp: ComponentIR,
    rm: MappingIR,
    index: ReusableMappingIndex,
    *,
    caller_count: int,
) -> tuple[bool, str | None]:
    """Decide whether `comp` should reference a shared int_ dbt model vs inline as CTEs.

    Policy:
    - IS_FLATTEN=true always forces CTE inlining.
    - Non-boolean/conflicting IS_FLATTEN fails closed (returns error).
    - Parameterized reusable mappings (1+ INPUTSIGNATURE), CDC-backed reusable mappings, or
      multi-output reusable mappings always inline as CTEs with caller port bindings.
    - Source-backed reusable mappings emit one shared int_ model when reused across 2+
      mappings OR when IS_FLATTEN=false is explicitly requested; single-caller defaults inline.
    """
    is_flatten, err = parse_is_flatten(comp)
    if err is not None:
        return False, err
    if is_flatten is True:
        return False, None
    if not is_shared_model_eligible(rm, index):
        return False, None
    if caller_count >= 2 or is_flatten is False:
        return True, None
    return False, None


def _reachable_reusable_ids(
    mapping: MappingIR,
    index: ReusableMappingIndex,
    *,
    visited: set[str],
) -> None:
    for comp in mapping.components:
        if not is_reusable_component(comp):
            continue
        res = index.resolve(comp, caller_mapping=mapping)
        if res.mapping is None:
            continue
        aid_u = res.mapping.artifact_id.upper()
        if aid_u in visited:
            continue
        visited.add(aid_u)
        _reachable_reusable_ids(res.mapping, index, visited=visited)


def count_reusable_callers(
    mappings: Sequence[MappingIR],
    index: ReusableMappingIndex,
) -> dict[str, int]:
    """Count how many distinct non-reusable caller mappings reference each reusable mapping."""
    counts: dict[str, int] = {}
    for m in mappings:
        if m.is_reusable:
            continue
        used: set[str] = set()
        _reachable_reusable_ids(m, index, visited=used)
        for aid_u in used:
            counts[aid_u] = counts.get(aid_u, 0) + 1
    return counts


def collect_reusable_sources(
    mapping: MappingIR,
    index: ReusableMappingIndex,
    *,
    visited: set[str] | None = None,
) -> list[tuple[MappingIR, ComponentIR]]:
    """Collect (reusable_mapping, source_component) pairs reachable from `mapping`."""
    seen = visited if visited is not None else set()
    out: list[tuple[MappingIR, ComponentIR]] = []
    for comp in mapping.components:
        if not is_reusable_component(comp):
            continue
        res = index.resolve(comp, caller_mapping=mapping)
        if res.mapping is None:
            continue
        rm = res.mapping
        aid_u = rm.artifact_id.upper()
        if aid_u in seen:
            continue
        seen.add(aid_u)
        for src in rm.source_components:
            out.append((rm, src))
        out.extend(collect_reusable_sources(rm, index, visited=seen))
    return out


def collect_direct_and_nested_sources(
    rm: MappingIR,
    index: ReusableMappingIndex,
    *,
    visited: set[str] | None = None,
) -> list[tuple[MappingIR, ComponentIR]]:
    """Collect (owner_rm, source_component) pairs inside `rm` and its nested reusables."""
    seen = visited if visited is not None else set()
    aid_u = rm.artifact_id.upper()
    if aid_u in seen:
        return []
    seen.add(aid_u)
    out: list[tuple[MappingIR, ComponentIR]] = [(rm, src) for src in rm.source_components]
    out.extend(collect_reusable_sources(rm, index, visited=seen))
    return out
