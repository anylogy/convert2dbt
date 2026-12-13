"""Single-Mapping Package Invariant (ODI-ING-005) and Plain Export Guard (ODI-ING-006)."""

from __future__ import annotations

from dataclasses import dataclass, field

from odi2dbt.ingest.xml_loader import OdiRawDocument
from odi2dbt.models.diagnostics import ConversionDiagnostic

_ALLOWED_AUX_STEP_TYPES = {"V", "VD", "VR", "VS", "VE"}


def _step_flow_problems(pkg_steps: list[dict[str, str]]) -> list[str]:
    problems: list[str] = []
    by_id = {s["IStep"]: s for s in pkg_steps if s.get("IStep")}
    edges: dict[str, list[str]] = {sid: [] for sid in by_id}
    for sid, st in by_id.items():
        for fld in ("OkNextStep", "KoNextStep"):
            nxt = st.get(fld)
            if not nxt:
                continue
            if nxt not in by_id:
                problems.append(
                    f"step '{st.get('StepName')}' {fld}={nxt} points to no step in the package"
                )
                continue
            edges[sid].append(nxt)
    color = dict.fromkeys(by_id, 0)
    for start in sorted(by_id):
        if color[start]:
            continue
        stack: list[tuple[str, int]] = [(start, 0)]
        color[start] = 1
        while stack:
            node, i = stack[-1]
            if i < len(edges[node]):
                stack[-1] = (node, i + 1)
                nxt = edges[node][i]
                if color[nxt] == 1:
                    problems.append(
                        f"loop in step flow at step '{by_id[nxt].get('StepName')}' "
                        f"(reached again from '{by_id[node].get('StepName')}')"
                    )
                elif color[nxt] == 0:
                    color[nxt] = 1
                    stack.append((nxt, 0))
            else:
                color[node] = 2
                stack.pop()
    return problems


@dataclass
class GuardResult:
    accepted: bool
    export_kind: str
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)


def validate_odi_document(doc: OdiRawDocument) -> GuardResult:
    """Enforce ODI 12c export invariants before IR normalization.

    Rules enforced:
    1. If the XML contains SnpPackage object(s):
       - Must contain exactly 1 SnpPackage.
       - That package must contain exactly 1 mapping step (SnpStep with StepType == 'M').
       - The XML must contain exactly 1 non-reusable SnpMapping (IsReusable != 'Y').
       - The mapping step must name that mapping (SnpStep.IMapping is required and must match).
       - Violation emits ODI-ING-005 (ERROR) and rejects the document.
       - Other steps may only be variable steps (V, VD, VR, VS, VE), and the OkNextStep/KoNextStep
         flow must not loop or point to unknown steps; else ODI-ING-016 (ERROR) rejects it.
    2. Every non-reusable (or reusable) SnpMapping must have >= 1 SnpMapComp row.
       - 0 SnpMapComp rows indicates an incomplete ODI Plain Export -> emits ODI-ING-006 (ERROR).
    """
    artifact = doc.source_file.name
    packages = doc.get_objects("SnpPackage")
    steps = doc.get_objects("SnpStep")
    mappings = doc.get_objects("SnpMapping")
    comps = doc.get_objects("SnpMapComp")
    existing_map_ids = {m.get("IMapping") for m in mappings if m.get("IMapping")}
    reumap_defs = [
        r
        for r in doc.get_objects("SnpReuMap")
        if not r.get("IMapComp")
        and not r.get("IOwnerMapComp")
        and (r.get("IMapping") or r.get("IReuMap"))
        and (r.get("IMapping") or r.get("IReuMap")) not in existing_map_ids
    ]

    non_reusable = [m for m in mappings if (m.get("IsReusable") or "N").upper() != "Y"]
    reusable = [m for m in mappings if (m.get("IsReusable") or "N").upper() == "Y"]
    diags: list[ConversionDiagnostic] = []

    if packages:
        if len(packages) > 1:
            pkg_names = ", ".join(p.get("PackName", "?") for p in packages)
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ING-005",
                    source_artifact=artifact,
                    message=(
                        f"Export contains {len(packages)} SnpPackage objects ({pkg_names}); "
                        "each package XML must contain exactly 1 package with 1 mapping."
                    ),
                )
            )
            return GuardResult(accepted=False, export_kind="REJECTED", diagnostics=diags)

        pkg = packages[0]
        pkg_id = pkg.get("IPackage")
        pkg_name = pkg.get("PackName") or "UNKNOWN_PACKAGE"
        pkg_steps = [s for s in steps if s.get("IPackage") == pkg_id]
        mapping_steps = [s for s in pkg_steps if (s.get("StepType") or "").upper() == "M"]

        if len(mapping_steps) != 1:
            step_names = ", ".join(s.get("StepName", "?") for s in mapping_steps) or "none"
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ING-005",
                    source_artifact=artifact,
                    component_name=pkg_name,
                    message=(
                        f"Package '{pkg_name}' executes {len(mapping_steps)} mapping steps "
                        f"({step_names}); single-mapping package invariant requires exactly 1."
                    ),
                )
            )
            return GuardResult(accepted=False, export_kind="REJECTED", diagnostics=diags)

        if len(non_reusable) != 1:
            map_names = ", ".join(m.get("Name", "?") for m in non_reusable) or "none"
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ING-005",
                    source_artifact=artifact,
                    component_name=pkg_name,
                    message=(
                        f"Package '{pkg_name}' XML bundles {len(non_reusable)} non-reusable "
                        f"SnpMapping objects ({map_names}); expected exactly 1."
                    ),
                )
            )
            return GuardResult(accepted=False, export_kind="REJECTED", diagnostics=diags)

        bad_steps = [
            s
            for s in pkg_steps
            if (s.get("StepType") or "").upper() != "M"
            and (s.get("StepType") or "").upper() not in _ALLOWED_AUX_STEP_TYPES
        ]
        flow_problems = _step_flow_problems(pkg_steps)
        if bad_steps or flow_problems:
            details = [
                f"step '{s.get('StepName', '?')}' has type '{s.get('StepType') or '?'}'"
                for s in bad_steps
            ] + flow_problems
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ING-016",
                    source_artifact=artifact,
                    component_name=pkg_name,
                    message=(
                        f"Package '{pkg_name}' is not convertible: {'; '.join(details)}. Only variable "
                        "declare/refresh/set/evaluate steps without loops may sit next to the mapping step."
                    ),
                )
            )
            return GuardResult(accepted=False, export_kind="REJECTED", diagnostics=diags)

        step_imapping = mapping_steps[0].get("IMapping")
        only_mapping = non_reusable[0]
        if (
            not step_imapping
            or not only_mapping.get("IMapping")
            or step_imapping != only_mapping.get("IMapping")
        ):
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ING-005",
                    source_artifact=artifact,
                    component_name=pkg_name,
                    message=(
                        f"Package '{pkg_name}' step '{mapping_steps[0].get('StepName')}' references "
                        f"IMapping={step_imapping}, which does not match bundled mapping "
                        f"'{only_mapping.get('Name')}' (IMapping={only_mapping.get('IMapping')})."
                    ),
                )
            )
            return GuardResult(accepted=False, export_kind="REJECTED", diagnostics=diags)

        m_id = only_mapping.get("IMapping")
        m_comps = [c for c in comps if c.get("IOwnerMapping") == m_id]
        if not m_comps:
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ING-006",
                    source_artifact=artifact,
                    component_name=only_mapping.get("Name"),
                    message=(
                        f"Mapping '{only_mapping.get('Name')}' inside package '{pkg_name}' has "
                        "0 SnpMapComp components; re-export using ODI SmartExport."
                    ),
                )
            )
            return GuardResult(accepted=False, export_kind="REJECTED", diagnostics=diags)

        return GuardResult(accepted=True, export_kind="SINGLE_MAPPING_PACKAGE", diagnostics=diags)

    if not mappings and not reumap_defs:
        diags.append(
            ConversionDiagnostic.from_code(
                "ODI-ING-006",
                source_artifact=artifact,
                message="ODI XML contains neither SnpPackage nor SnpMapping objects.",
            )
        )
        return GuardResult(accepted=False, export_kind="REJECTED", diagnostics=diags)

    for m in mappings:
        m_id = m.get("IMapping")
        m_comps = [c for c in comps if c.get("IOwnerMapping") == m_id]
        if not m_comps:
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ING-006",
                    source_artifact=artifact,
                    component_name=m.get("Name"),
                    message=(
                        f"Mapping '{m.get('Name')}' has 0 SnpMapComp components (incomplete ODI Plain Export); "
                        "re-export using ODI SmartExport."
                    ),
                )
            )
            return GuardResult(accepted=False, export_kind="REJECTED", diagnostics=diags)

    for rm in reumap_defs:
        rm_id = rm.get("IMapping") or rm.get("IReuMap")
        rm_comps = [
            c
            for c in comps
            if (c.get("IOwnerMapping") or c.get("IOwnerReuMap") or c.get("IReuMap")) == rm_id
        ]
        if not rm_comps:
            rm_name = rm.get("Name") or rm.get("ReuMapName") or rm_id
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ING-006",
                    source_artifact=artifact,
                    component_name=rm_name,
                    message=(
                        f"Reusable mapping '{rm_name}' has 0 SnpMapComp components (incomplete ODI Plain Export); "
                        "re-export using ODI SmartExport."
                    ),
                )
            )
            return GuardResult(accepted=False, export_kind="REJECTED", diagnostics=diags)

    if len(non_reusable) == 0 and (len(reusable) + len(reumap_defs)) >= 1:
        return GuardResult(accepted=True, export_kind="REUSABLE_MAPPING", diagnostics=diags)

    return GuardResult(accepted=True, export_kind="STANDALONE_MAPPING", diagnostics=diags)
