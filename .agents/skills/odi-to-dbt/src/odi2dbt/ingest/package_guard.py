"""Package guard (ODI-ING-005, ODI-ING-016) and Plain Export guard (ODI-ING-006)."""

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


def _entry_step_problems(pkg_steps: list[dict[str, str]]) -> list[str]:
    """Problems when the steps are not one connected flow from one entry step.

    Called only for a flow without loops or unknown targets, so with one entry step every other
    step is reachable from it.
    """
    targeted = {s.get(fld) for s in pkg_steps for fld in ("OkNextStep", "KoNextStep")}
    entries = [s for s in pkg_steps if s.get("IStep") not in targeted]
    if len(entries) == 1:
        return []
    names = ", ".join(s.get("StepName") or "?" for s in entries) or "none"
    return [f"the step flow has {len(entries)} entry steps ({names}), so its order is not known"]


@dataclass
class GuardResult:
    accepted: bool
    export_kind: str
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)
    # IPackage of each rejected package in a document that is accepted for its other packages.
    rejected_package_ids: set[str] = field(default_factory=set)


def _check_package(
    pkg: dict[str, str],
    pkg_steps: list[dict[str, str]],
    mappings_by_id: dict[str, dict[str, str]],
    mapping_ids_with_components: set[str],
    package_names_by_mapping: dict[str, list[str]],
    artifact: str,
) -> ConversionDiagnostic | None:
    """Return why one package cannot be converted, or None when it can."""
    name = pkg.get("PackName") or "UNKNOWN_PACKAGE"

    def _reject(code: str, message: str, component: str | None = None) -> ConversionDiagnostic:
        return ConversionDiagnostic.from_code(
            code, source_artifact=artifact, component_name=component or name, message=message
        )

    mapping_steps = [s for s in pkg_steps if (s.get("StepType") or "").upper() == "M"]
    if not mapping_steps:
        return _reject(
            "ODI-ING-005", f"Package '{name}' executes 0 mapping steps; there is nothing to convert."
        )

    problems = [
        f"step '{s.get('StepName', '?')}' has type '{s.get('StepType') or '?'}'"
        for s in pkg_steps
        if (s.get("StepType") or "").upper() not in {"M", *_ALLOWED_AUX_STEP_TYPES}
    ] + _step_flow_problems(pkg_steps)
    if len(mapping_steps) > 1:
        ids = [s.get("IStep") for s in pkg_steps]
        if None in ids or len(set(ids)) != len(ids):
            problems.append("steps have a missing or repeated IStep")
        elif not problems:
            problems = _entry_step_problems(pkg_steps)
    if problems:
        return _reject(
            "ODI-ING-016",
            f"Package '{name}' is not convertible: {'; '.join(problems)}. Only variable "
            "declare/refresh/set/evaluate steps without loops may sit next to the mapping steps.",
        )

    spec_by_mapping: dict[str, str | None] = {}
    for step in mapping_steps:
        m_id = step.get("IMapping")
        mapping = mappings_by_id.get(m_id or "")
        if mapping is None or m_id is None:
            return _reject(
                "ODI-ING-005",
                f"Package '{name}' step '{step.get('StepName')}' references IMapping={m_id}, "
                "which is not a non-reusable mapping in this export.",
            )
        if m_id not in mapping_ids_with_components:
            return _reject(
                "ODI-ING-006",
                f"Mapping '{mapping.get('Name')}' inside package '{name}' has "
                "0 SnpMapComp components; re-export using ODI SmartExport.",
                mapping.get("Name"),
            )
        spec = step.get("IDeploySpec")
        if spec_by_mapping.setdefault(m_id, spec) != spec:
            return _reject(
                "ODI-ING-005",
                f"Package '{name}' runs mapping '{mapping.get('Name')}' in several steps with "
                "different deployment specs; one dbt model cannot have two physical designs.",
            )
        callers = package_names_by_mapping[m_id]
        if len(callers) > 1:
            return _reject(
                "ODI-ING-005",
                f"Mapping '{mapping.get('Name')}' is run by {len(callers)} packages "
                f"({', '.join(callers)}); a mapping can belong to one package only.",
            )
    return None


def _left_out(
    pkg_steps: list[dict[str, str]], mappings_by_id: dict[str, dict[str, str]]
) -> str:
    ids = dict.fromkeys(s.get("IMapping") or "" for s in pkg_steps)
    names = [mappings_by_id[i].get("Name") or "?" for i in ids if i in mappings_by_id]
    return ", ".join(names) or "none"




def validate_odi_document(doc: OdiRawDocument) -> GuardResult:
    """Enforce ODI 12c export invariants before IR normalization.

    Rules enforced:
    1. Every SnpPackage is checked on its own:
       - It must have at least one mapping step (SnpStep with StepType == 'M'), and every mapping
         step must name a non-reusable SnpMapping of this export (SnpStep.IMapping).
       - A mapping belongs to one package. A package may run it in several steps, with one
         deployment spec.
       - Violation emits ODI-ING-005 (ERROR) and rejects the package.
       - Other steps may only be variable steps (V, VD, VR, VS, VE), and the OkNextStep/KoNextStep
         flow must not loop or point to unknown steps. With several mapping steps it must also
         have one entry step. Else ODI-ING-016 (ERROR) rejects the package.
       A rejected package leaves out the mappings it runs: without the package their order is
       lost. The document is rejected when no package is left.
    2. Every non-reusable (or reusable) SnpMapping must have >= 1 SnpMapComp row.
       - 0 SnpMapComp rows indicates an incomplete ODI Plain Export -> emits ODI-ING-006 (ERROR).
    """
    artifact = doc.source_file.name
    packages = doc.get_objects("SnpPackage")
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
        mappings_by_id = {m["IMapping"]: m for m in non_reusable if m.get("IMapping")}
        with_comps = {c["IOwnerMapping"] for c in comps if c.get("IOwnerMapping")}
        steps_by_pkg = doc.group_by("SnpStep", "IPackage")
        package_names_by_mapping: dict[str, list[str]] = {}
        for pkg in packages:
            for m_id in dict.fromkeys(
                s.get("IMapping") for s in steps_by_pkg.get(pkg.get("IPackage") or "", [])
            ):
                if m_id:
                    package_names_by_mapping.setdefault(m_id, []).append(pkg.get("PackName") or "?")

        rejected: set[str] = set()
        largest = 0
        for pkg in packages:
            pkg_id = pkg.get("IPackage") or ""
            pkg_steps = steps_by_pkg.get(pkg_id, [])
            diag = _check_package(
                pkg, pkg_steps, mappings_by_id, with_comps, package_names_by_mapping, artifact
            )
            if diag is None:
                largest = max(
                    largest, sum((s.get("StepType") or "").upper() == "M" for s in pkg_steps)
                )
                continue
            rejected.add(pkg_id)
            if len(packages) > 1:
                diag = diag.model_copy(
                    update={
                        "message": f"{diag.message} Mappings left out with this package: "
                        f"{_left_out(pkg_steps, mappings_by_id)}."
                    }
                )
            diags.append(diag)
        if len(rejected) == len({p.get("IPackage") or "" for p in packages}):
            return GuardResult(accepted=False, export_kind="REJECTED", diagnostics=diags)

        for m in non_reusable:
            m_id = m.get("IMapping")
            if m_id and m_id not in package_names_by_mapping and m_id not in with_comps:
                diags.append(
                    ConversionDiagnostic.from_code(
                        "ODI-ING-006",
                        source_artifact=artifact,
                        component_name=m.get("Name"),
                        message=(
                            f"Mapping '{m.get('Name')}' has 0 SnpMapComp components (incomplete "
                            "ODI export); re-export using ODI SmartExport."
                        ),
                    )
                )
                return GuardResult(accepted=False, export_kind="REJECTED", diagnostics=diags)

        kind = "SINGLE_MAPPING_PACKAGE"
        if len(packages) > 1:
            kind = "MULTI_PACKAGE"
        elif largest > 1:
            kind = "MULTI_MAPPING_PACKAGE"
        return GuardResult(
            accepted=True, export_kind=kind, diagnostics=diags, rejected_package_ids=rejected
        )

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
