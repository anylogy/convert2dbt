"""Flat ODI 12c repository graph normalizer -> Canonical MappingIR and PackageIR.

Fail-closed rules (an ERROR diagnostic is emitted instead of a guess; the mapping keeps the
diagnostic in MappingIR.ingest_diagnostics so assess blocks the deterministic route):
- Deployment spec (SnpDeploySpec): the spec bound by the package step (SnpStep.IDeploySpec), or
  the only spec. Several specs and no binding -> ODI-ANA-002, and no physical design (KMs,
  deploy_props) is taken. SnpPhyNode rows of other specs are never merged.
- Connections with an unknown connector point or component -> ODI-ING-010.
- Expression references (SnpMapExprRef) that resolve to nothing -> ODI-ING-003.
- Several SnpMapExpr on one attribute of a non-SET component, or a SET expression without a
  resolvable input connector point -> ODI-ING-013.
- Duplicate component names, or duplicate attribute names of one direction -> ODI-ING-014.
- The project is never guessed: project_name is None with ODI-ING-012 when not resolved.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from datetime import tzinfo
from pathlib import Path
from typing import Any, Literal

from odi2dbt.core.io_safety import atomic_write_text
from odi2dbt.core.naming import NameRegistry, ascii_fold
from odi2dbt.ingest.exec_log_loader import OdiExecutionLogIndex
from odi2dbt.ingest.package_guard import validate_odi_document
from odi2dbt.ingest.var_parser import VariableStore, resolve_mapping_vars
from odi2dbt.ingest.xml_loader import (
    DEFAULT_MAX_XML_BYTES,
    OdiRawDocument,
    discover_odi_xml_files,
    load_odi_xml,
)
from odi2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    KnowledgeModuleIR,
    MappingIR,
    PackageIR,
    PackageStepIR,
)

_IGNORED_PROPS = {
    "XMLDiagramSettings",
    "LAST_COMPONENT_NAME",
    "CONVERSION_NEEDED",
}

_NON_SQL_TECHNOS = {"JYTHON", "OS", "OS_COMMAND", "BEANSHELL", "JAVA_BEANSHELL", "ODI_TOOLS"}

_MULTI_INPUT_EXPR_TYPES = {"SET"}
_MULTI_CP_ATTR_TYPES = {"SPLITTER", "SPLIT", "REUSABLEMAPPING"}

_STEP_TYPE_MAP: dict[
    str, Literal["MAPPING", "VARIABLE", "PROCEDURE", "ODI_TOOL", "MODEL_CHECK", "OTHER"]
] = {
    "M": "MAPPING",
    "V": "VARIABLE",
    "VD": "VARIABLE",
    "VR": "VARIABLE",
    "VS": "VARIABLE",
    "VE": "VARIABLE",
    "T": "PROCEDURE",
    "O": "ODI_TOOL",
    "OE": "ODI_TOOL",
    "F": "MODEL_CHECK",
}

_VAR_DEFAULT_FIELD = {"A": "DefV", "T": "DefV", "N": "DefN", "D": "DefDate"}
_SAFE_IR_FILE_RE = re.compile(r"[^A-Za-z0-9_.-]+")


@dataclass
class NormalizedCorpus:
    files_parsed: int = 0
    files_rejected: int = 0
    mappings: list[MappingIR] = field(default_factory=list)
    reusable_mappings: list[MappingIR] = field(default_factory=list)
    packages: list[PackageIR] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)


def _int_or_none(val: str | None) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(val)
    except ValueError:
        return None


def _constraint_enabled(row: dict[str, str]) -> bool:
    """Return True unless every present ODI constraint activation flag is explicitly '0'."""
    flags = [
        row.get(k)
        for k in ("CheckFlow", "CheckStat", "IndActive", "IndDb")
        if row.get(k) is not None and row.get(k) != ""
    ]
    return not flags or any(v != "0" for v in flags)


def _resolve_txt(
    itxt: str | None,
    *,
    txt_by_id: dict[str, dict[str, str]],
    mtxt_by_id: dict[str, dict[str, str]],
    txts_by_itxt: dict[str, list[dict[str, str]]],
) -> str | None:
    """Resolve an ODI ITxt reference across SnpTxtHeader, SnpMtxt, and chunked SnpTxt rows."""
    if not itxt:
        return None
    chunks = txts_by_itxt.get(itxt)
    if chunks:
        joined = "".join(
            c.get("Txt") or ""
            for c in sorted(chunks, key=lambda r: _int_or_none(r.get("TxtOrd")) or 0)
        )
        if joined.strip():
            return joined
    hdr = txt_by_id.get(itxt)
    if hdr and (hdr.get("Txt") or "").strip():
        return hdr["Txt"]
    mtxt = mtxt_by_id.get(itxt)
    if mtxt:
        full = mtxt.get("FullTxt") or mtxt.get("Txt")
        if full and full.strip():
            return full
    return None


def _km_type_from_trt(
    trt_type: str | None,
    fallback: Literal["LKM", "IKM", "CKM", "JKM", "XKM", "PROCEDURE"],
) -> Literal["LKM", "IKM", "CKM", "JKM", "XKM", "PROCEDURE"]:
    t = (trt_type or "").upper()
    if t == "KI":
        return "IKM"
    if t == "KL":
        return "LKM"
    if t == "KC":
        return "CKM"
    if t == "KJ":
        return "JKM"
    if t == "KX":
        return "XKM"
    if t == "U":
        return "PROCEDURE"
    return fallback


def _datatype_from_ref(ref_row: dict[str, str] | None) -> str | None:
    """'ORACLE.VARCHAR2' -> 'VARCHAR2' (SnpMapRef of AdapterIntfType IDataType)."""
    if not ref_row:
        return None
    qname = ref_row.get("QualifiedName") or ""
    if not qname:
        return None
    return qname.split(".", 1)[1] if "." in qname else qname


class _MappingContext:
    """Mapping-scoped lookup tables and diagnostic helpers."""

    def __init__(self, doc: OdiRawDocument, m_id: str, artifact: str) -> None:
        self.doc = doc
        self.m_id = m_id
        self.artifact = artifact
        self.diags: list[ConversionDiagnostic] = []

        def _owns_mapping(row: dict[str, str]) -> bool:
            return (row.get("IOwnerMapping") or row.get("IOwnerReuMap") or row.get("IReuMap")) == m_id

        self.map_refs_by_id = {
            r["IMapRef"]: r
            for r in doc.get_objects("SnpMapRef")
            if _owns_mapping(r) and "IMapRef" in r
        }
        self.raw_comps = [c for c in doc.get_objects("SnpMapComp") if _owns_mapping(c)]
        self.comps_by_id = {c["IMapComp"]: c for c in self.raw_comps if "IMapComp" in c}
        self.comp_ids = set(self.comps_by_id)
        self.comp_names = {
            cid: (c.get("Name") or f"comp_{cid}") for cid, c in self.comps_by_id.items()
        }

        self.cps_by_comp: dict[str, list[dict[str, str]]] = {}
        self.cps_by_id: dict[str, dict[str, str]] = {}
        for cp in doc.get_objects("SnpMapCp"):
            if cp.get("IOwnerMapComp") in self.comp_ids and "IMapCp" in cp:
                self.cps_by_comp.setdefault(cp["IOwnerMapComp"], []).append(cp)
                self.cps_by_id[cp["IMapCp"]] = cp

        self.attrs_by_cp: dict[str, list[dict[str, str]]] = {}
        self.attrs_by_id: dict[str, dict[str, str]] = {}
        for attr in doc.get_objects("SnpMapAttr"):
            if attr.get("IOwnerMapCp") in self.cps_by_id and "IMapAttr" in attr:
                self.attrs_by_cp.setdefault(attr["IOwnerMapCp"], []).append(attr)
                self.attrs_by_id[attr["IMapAttr"]] = attr

        self.prop_rows = [p for p in doc.get_objects("SnpMapProp") if _owns_mapping(p)]
        prop_ids = {p["IMapProp"] for p in self.prop_rows if "IMapProp" in p}

        self.exprs_by_attr: dict[str, list[dict[str, str]]] = {}
        self.exprs_by_prop: dict[str, dict[str, str]] = {}
        for expr in doc.get_objects("SnpMapExpr"):
            owner_attr = expr.get("IOwnerMapAttr")
            owner_prop = expr.get("IOwnerMapProp")
            if owner_attr in self.attrs_by_id:
                self.exprs_by_attr.setdefault(owner_attr, []).append(expr)
            elif owner_prop in prop_ids:
                if owner_prop in self.exprs_by_prop:
                    self.error(
                        "ODI-ING-013",
                        f"Property IMapProp={owner_prop} has several SnpMapExpr rows; the first is kept.",
                    )
                    continue
                self.exprs_by_prop[owner_prop] = expr

        self.expr_refs_by_expr: dict[str, list[dict[str, str]]] = {}
        for ref in doc.get_objects("SnpMapExprRef"):
            owner = ref.get("IOwnerMapExpr")
            if owner:
                self.expr_refs_by_expr.setdefault(owner, []).append(ref)

    def error(self, code: str, message: str, component: str | None = None) -> None:
        self.diags.append(
            ConversionDiagnostic.from_code(
                code, source_artifact=self.artifact, component_name=component, message=message
            )
        )

    def cp_name(self, cp: dict[str, str]) -> str:
        return cp.get("Name") or f"cp_{cp.get('IMapCp', '?')}"

    def attr_label(self, attr_id: str) -> str | None:
        a = self.attrs_by_id.get(attr_id)
        if not a or not a.get("Name"):
            return None
        cp = self.cps_by_id.get(a.get("IOwnerMapCp", ""))
        comp_id = cp.get("IOwnerMapComp") if cp else None
        if comp_id not in self.comp_names:
            return None
        return f"{self.comp_names[comp_id]}.{a['Name']}"

    def expr_refs(
        self, expr_row: dict[str, str], where: str, component: str | None
    ) -> dict[str, str]:
        """Resolve SnpMapExprRef rows of one expression to {RefKey: label}."""
        out: dict[str, str] = {}
        unresolved: list[str] = []
        non_column: list[str] = []
        for eref in self.expr_refs_by_expr.get(expr_row.get("IMapExpr", ""), []):
            rkey = eref.get("RefKey")
            if not rkey:
                unresolved.append(f"<no RefKey> ({eref.get('RefText') or '?'})")
                continue
            if eref.get("IRefMapAttr"):
                label = self.attr_label(eref["IRefMapAttr"])
                if label is None:
                    unresolved.append(
                        f"{rkey} -> attribute {eref['IRefMapAttr']} ({eref.get('RefText') or '?'})"
                    )
                    continue
                out[rkey] = label
            elif eref.get("IRefMapComp"):
                cname = self.comp_names.get(eref["IRefMapComp"])
                if cname is None:
                    unresolved.append(
                        f"{rkey} -> component {eref['IRefMapComp']} ({eref.get('RefText') or '?'})"
                    )
                    continue
                out[rkey] = cname
            elif eref.get("IRefMapRef"):
                ref_row = self.map_refs_by_id.get(eref["IRefMapRef"])
                text = eref.get("RefText") or (ref_row.get("QualifiedName") if ref_row else None)
                if not text:
                    unresolved.append(f"{rkey} -> object reference {eref['IRefMapRef']}")
                    continue
                out[rkey] = text
                kind = (ref_row or {}).get("AdapterIntfType") or "object"
                non_column.append(f"{rkey} -> {kind} '{text}'")
            else:
                unresolved.append(f"{rkey} ({eref.get('RefText') or '?'})")
        if unresolved:
            self.error(
                "ODI-ING-003",
                f"{where}: unresolved expression reference(s) {', '.join(unresolved)}.",
                component,
            )
        if non_column:
            self.diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ING-008",
                    source_artifact=self.artifact,
                    component_name=component,
                    message=f"{where}: reference(s) to non-column objects {', '.join(non_column)}.",
                )
            )
        return out

    def expression_dict(
        self, expr_row: dict[str, str], where: str, component: str | None
    ) -> dict[str, Any]:
        return {
            "expression": expr_row.get("Txt"),
            "parsed_expression": expr_row.get("ParsedTxt"),
            "expr_refs": self.expr_refs(expr_row, where, component),
        }

    def prop_value(self, prop: dict[str, str]) -> tuple[str | None, dict[str, Any] | None]:
        """Return (text value, expression dict or None) for one SnpMapProp."""
        if prop.get("PropValue") is not None:
            return prop["PropValue"], None
        expr = self.exprs_by_prop.get(prop.get("IMapProp", ""))
        if expr is not None:
            text = expr.get("Txt") or expr.get("ParsedTxt")
            if text is None:
                return None, None
            pname = prop.get("Name") or prop.get("IMapProp", "?")
            comp_id = prop.get("IMapComp")
            comp = self.comp_names.get(comp_id) if comp_id else None
            refs = self.expr_refs(expr, f"property {pname}", comp)
            return text, {"text": expr.get("Txt"), "parsed": expr.get("ParsedTxt"), "refs": refs}
        xref_id = prop.get("IPropXrefValue")
        if xref_id and xref_id in self.map_refs_by_id:
            return self.map_refs_by_id[xref_id].get("QualifiedName"), None
        return None, None


def _select_deploy_spec(
    ctx: _MappingContext, m_name: str, step_deploy_spec_id: str | None
) -> tuple[dict[str, str] | None, bool]:
    """Return (selected spec, physical_design_known)."""
    specs = [
        ds for ds in ctx.doc.get_objects("SnpDeploySpec") if ds.get("IOwnerMapping") == ctx.m_id
    ]
    if step_deploy_spec_id:
        selected = next((d for d in specs if d.get("IDeploySpec") == step_deploy_spec_id), None)
        if selected is None:
            ctx.error(
                "ODI-ING-019",
                f"Package step binds mapping '{m_name}' to deployment spec IDeploySpec="
                f"{step_deploy_spec_id}, which is not in the export ({len(specs)} spec(s) found).",
            )
            return None, False
        return selected, True
    if len(specs) == 1:
        return specs[0], True
    if len(specs) > 1:
        names = ", ".join(f"{d.get('Name') or '?'}({d.get('IDeploySpec')})" for d in specs)
        ctx.error(
            "ODI-ANA-002",
            f"Mapping '{m_name}' has {len(specs)} deployment specs ({names}) and no package step "
            "binding; KMs and deployment properties are not selected. Export the mapping in a "
            "package, or keep one deployment spec.",
        )
        return None, False
    return None, True  # no SnpDeploySpec: legacy export, only unowned SnpPhyNode rows apply


def _collect_kms(
    ctx: _MappingContext,
    selected_ds: dict[str, str] | None,
    physical_known: bool,
) -> dict[str, list[KnowledgeModuleIR]]:
    doc = ctx.doc
    kms_by_comp: dict[str, list[KnowledgeModuleIR]] = {}
    if not physical_known:
        return kms_by_comp
    trts_by_id = doc.index_by("SnpTrt", "ITrt")
    trts_by_guid = doc.index_by("SnpTrt", "GlobalId")
    line_trts_by_trt = doc.group_by("SnpLineTrt", "ITrt")
    user_exits_by_trt = doc.group_by("SnpUserExit", "ITrt")

    km_option_values_by_phy: dict[str, dict[str, str]] = {}
    phy_by_root_prop = {
        p["IMapProp"]: p["IPhyNode"] for p in ctx.prop_rows if p.get("IPhyNode") and "IMapProp" in p
    }
    for prop in ctx.prop_rows:
        parent = prop.get("IMapPropParent")
        if parent in phy_by_root_prop and prop.get("Name"):
            val, _ = ctx.prop_value(prop)
            if val is not None:
                km_option_values_by_phy.setdefault(phy_by_root_prop[parent], {})[prop["Name"]] = val

    selected_id = selected_ds.get("IDeploySpec") if selected_ds else None
    known_specs = {d.get("IDeploySpec") for d in doc.get_objects("SnpDeploySpec")}
    orphan_nodes = sorted(
        {
            pn.get("IOwnerDs") or ""
            for pn in doc.get_objects("SnpPhyNode")
            if pn.get("IMapComp") in ctx.comp_ids
            and pn.get("IOwnerDs")
            and pn.get("IOwnerDs") not in known_specs
        }
    )
    if orphan_nodes:
        ctx.error(
            "ODI-ING-019",
            f"Physical nodes reference deployment spec(s) {', '.join(orphan_nodes)} that are not in the export.",
        )
    for pn in doc.get_objects("SnpPhyNode"):
        cid = pn.get("IMapComp")
        if cid not in ctx.comp_ids:
            continue
        if pn.get("IOwnerDs") != selected_id:
            continue
        for field_name, fallback_type in (
            ("ISrcCompKm", "LKM"),
            ("ITgtCompKm", "IKM"),
            ("ICheckKm", "CKM"),
        ):
            km_ref_id = pn.get(field_name)
            if not km_ref_id:
                continue
            km_ir = _resolve_km(
                km_ref_id,
                fallback_type=fallback_type,
                map_refs_by_id=ctx.map_refs_by_id,
                trts_by_id=trts_by_id,
                trts_by_guid=trts_by_guid,
                line_trts_by_trt=line_trts_by_trt,
                user_exits_by_trt=user_exits_by_trt,
                doc=doc,
            )
            if km_ir is None:
                ctx.error(
                    "ODI-ING-003",
                    f"Physical node '{pn.get('Name') or pn.get('IPhyNode')}' {field_name}={km_ref_id} "
                    "does not resolve to a knowledge module.",
                    ctx.comp_names.get(cid),
                )
                continue
            overrides = km_option_values_by_phy.get(pn.get("IPhyNode", ""), {})
            if overrides:
                km_ir = km_ir.model_copy(
                    update={
                        "options": {
                            **km_ir.options,
                            **{
                                k: v
                                for k, v in overrides.items()
                                if k in km_ir.options
                                or (not km_ir.options and field_name == "ITgtCompKm")
                            },
                        }
                    }
                )
            existing = kms_by_comp.setdefault(cid, [])
            if not any(k.name == km_ir.name and k.km_type == km_ir.km_type for k in existing):
                existing.append(km_ir)
    return kms_by_comp


def _component_role(
    ctx: _MappingContext, cid: str, ctype: str, has_incoming: set[str], has_outgoing: set[str]
) -> Literal["SOURCE", "TRANSFORM", "TARGET", "SIGNATURE"]:
    if ctype in ("INPUTSIGNATURE", "OUTPUTSIGNATURE"):
        return "SIGNATURE"
    if ctype not in ("DATASTORE", "FILE", "DIMENSION", "CUBE"):
        return "TRANSFORM"
    dirs = {(cp.get("Direction") or "").upper() for cp in ctx.cps_by_comp.get(cid, [])}
    if cid in has_incoming and cid not in has_outgoing:
        return "TARGET"
    if cid in has_outgoing and cid not in has_incoming:
        return "SOURCE"
    if "I" in dirs and "O" not in dirs:
        return "TARGET"
    if "O" in dirs and "I" not in dirs:
        return "SOURCE"
    if cid in has_incoming:
        return "TARGET"
    return "SOURCE"


def _var_rows_for_mapping(
    doc: OdiRawDocument, proj_row: dict[str, str] | None
) -> list[dict[str, str]]:
    """SnpVar rows visible to a mapping: global variables and variables of the mapping's project."""
    txt_by_id = doc.index_by("SnpTxtHeader", "ITxt")
    proj_id = proj_row.get("IProject") if proj_row else None
    proj_code = (proj_row.get("ProjectCode") or proj_row.get("ProjectName")) if proj_row else None
    out: list[dict[str, str]] = []
    for v in doc.get_objects("SnpVar"):
        vname = v.get("VarName")
        if not vname:
            continue
        var_proj = v.get("IProject")
        if var_proj:
            if proj_id is None or var_proj != proj_id:
                continue
            scope = proj_code or ""
        else:
            scope = "GLOBAL"
        dtype = (v.get("VarDatatype") or "A").upper()
        default = v.get(_VAR_DEFAULT_FIELD.get(dtype, "DefV"))
        refresh = ""
        for fld in ("ITxtVarIn", "ITxtVar", "ITxtRefresh"):
            if v.get(fld) and v[fld] in txt_by_id:
                refresh = txt_by_id[v[fld]].get("Txt") or ""
                break
        out.append(
            {
                "name": vname,
                "scope": scope,
                "datatype": dtype,
                "default": default if default is not None else "",
                "refresh_query": refresh,
            }
        )
    return out


def _extract_mapping_ir(
    doc: OdiRawDocument,
    raw_mapping: dict[str, str],
    *,
    package_name: str | None = None,
    step_deploy_spec_id: str | None = None,
) -> tuple[MappingIR, list[ConversionDiagnostic]]:
    """Reconstruct one MappingIR from the flat OdiRawDocument tables."""
    m_id = raw_mapping["IMapping"]
    m_name = raw_mapping.get("Name") or f"mapping_{m_id}"
    is_reusable = (raw_mapping.get("IsReusable") or "N").upper() == "Y"

    projects_by_id = doc.index_by("SnpProject", "IProject")
    folders_by_id = doc.index_by("SnpFolder", "IFolder")
    models_by_id = doc.index_by("SnpModel", "IMod")
    tables_by_id = doc.index_by("SnpTable", "ITable")
    tables_by_guid = doc.index_by("SnpTable", "GlobalId")
    cols_by_id = doc.index_by("SnpCol", "ICol")
    cols_by_guid = doc.index_by("SnpCol", "GlobalId")
    cols_by_table = doc.group_by("SnpCol", "ITable")
    keys_by_table = doc.group_by("SnpKey", "ITable")
    keycols_by_key = doc.group_by("SnpKeyCol", "IKey")
    joins_by_table = doc.group_by("SnpJoin", "ITableFk")
    joincols_by_join = doc.group_by("SnpJoinCol", "IJoin")
    conds_by_table = doc.group_by("SnpCond", "ITable")
    txt_by_id = doc.index_by("SnpTxtHeader", "ITxt")
    mtxt_by_id = doc.index_by("SnpMtxt", "ITxt")
    txts_by_itxt = doc.group_by("SnpTxt", "ITxt")

    folder_row = folders_by_id.get(raw_mapping.get("IFolder", ""))
    folder_name = folder_row.get("FolderName") if folder_row else None
    proj_id = raw_mapping.get("IProject") or (folder_row.get("IProject") if folder_row else None)
    proj_row = projects_by_id.get(proj_id or "")
    project_name = (
        (proj_row.get("ProjectCode") or proj_row.get("ProjectName")) if proj_row else None
    )
    artifact = f"{folder_name or project_name or 'DEFAULT'}/{m_name}"
    ctx = _MappingContext(doc, m_id, artifact)
    if proj_row is None:
        ctx.diags.append(
            ConversionDiagnostic.from_code(
                "ODI-ING-012",
                source_artifact=artifact,
                message=(
                    f"Project of mapping '{m_name}' not resolved (IProject={proj_id or '-'}); "
                    "project_name left empty."
                ),
            )
        )

    seen_names: dict[str, str] = {}
    for cid, cname in sorted(ctx.comp_names.items()):
        if cname in seen_names:
            ctx.error(
                "ODI-ING-014",
                f"Components {seen_names[cname]} and {cid} are both named '{cname}'.",
                cname,
            )
        else:
            seen_names[cname] = cid

    props_by_comp: dict[str, list[dict[str, str]]] = {}
    props_by_attr: dict[str, list[dict[str, str]]] = {}
    props_by_cp: dict[str, list[dict[str, str]]] = {}
    props_by_ds: dict[str, list[dict[str, str]]] = {}
    mapping_props: dict[str, str] = {}
    for prop in ctx.prop_rows:
        pname = prop.get("Name") or ""
        if pname in _IGNORED_PROPS:
            continue
        if prop.get("IMapAttr") in ctx.attrs_by_id:
            props_by_attr.setdefault(prop["IMapAttr"], []).append(prop)
        elif prop.get("IMapCp") in ctx.cps_by_id:
            props_by_cp.setdefault(prop["IMapCp"], []).append(prop)
        elif prop.get("IMapComp") in ctx.comp_ids:
            props_by_comp.setdefault(prop["IMapComp"], []).append(prop)
        elif prop.get("IDeploySpec"):
            props_by_ds.setdefault(prop["IDeploySpec"], []).append(prop)
        elif prop.get("IMapping") == m_id:
            val, _ = ctx.prop_value(prop)
            if val is not None:
                mapping_props[pname] = val

    raw_conns = [
        cn
        for cn in doc.get_objects("SnpMapConn")
        if (cn.get("IOwnerMapping") or cn.get("IOwnerReuMap") or cn.get("IReuMap")) == m_id
    ]
    connections: list[ConnectionIR] = []
    has_incoming: set[str] = set()
    has_outgoing: set[str] = set()
    for cn in raw_conns:
        src_cp = ctx.cps_by_id.get(cn.get("IStartMapCp", ""))
        dst_cp = ctx.cps_by_id.get(cn.get("IEndMapCp", ""))
        if not src_cp or not dst_cp:
            ctx.error(
                "ODI-ING-010",
                f"Connection '{cn.get('Name') or cn.get('IMapConn')}' has an unknown connector point "
                f"(IStartMapCp={cn.get('IStartMapCp') or '-'}, IEndMapCp={cn.get('IEndMapCp') or '-'}).",
            )
            continue
        src_cid = src_cp.get("IOwnerMapComp", "")
        dst_cid = dst_cp.get("IOwnerMapComp", "")
        has_outgoing.add(src_cid)
        has_incoming.add(dst_cid)
        connections.append(
            ConnectionIR(
                from_comp=ctx.comp_names[src_cid],
                from_cp=ctx.cp_name(src_cp),
                to_comp=ctx.comp_names[dst_cid],
                to_cp=ctx.cp_name(dst_cp),
            )
        )

    selected_ds, physical_known = _select_deploy_spec(ctx, m_name, step_deploy_spec_id)
    kms_by_comp = _collect_kms(ctx, selected_ds, physical_known)
    deploy_props: dict[str, str] = {}
    if selected_ds is not None:
        for prop in props_by_ds.get(selected_ds.get("IDeploySpec", ""), []):
            val, _ = ctx.prop_value(prop)
            if prop.get("Name") and val is not None:
                deploy_props[prop["Name"]] = val

    reumap_by_comp: dict[str, dict[str, str]] = {}
    bundled_reusables_by_id: dict[str, dict[str, str]] = {}
    bundled_reusables_by_guid: dict[str, dict[str, str]] = {}
    for rm_obj in doc.get_objects("SnpMapping"):
        if (rm_obj.get("IsReusable") or "N").upper() != "Y":
            continue
        if rm_obj.get("IMapping"):
            bundled_reusables_by_id[rm_obj["IMapping"]] = rm_obj
        if rm_obj.get("GlobalId"):
            bundled_reusables_by_guid[rm_obj["GlobalId"]] = rm_obj
    for rm_row in doc.get_objects("SnpReuMap"):
        comp_key = rm_row.get("IMapComp") or rm_row.get("IOwnerMapComp")
        if comp_key and comp_key in ctx.comp_ids:
            reumap_by_comp[comp_key] = rm_row
            continue
        rm_row_id = rm_row.get("IMapping") or rm_row.get("IReuMap")
        if rm_row_id:
            bundled_reusables_by_id.setdefault(rm_row_id, rm_row)
        if rm_row.get("GlobalId"):
            bundled_reusables_by_guid.setdefault(rm_row["GlobalId"], rm_row)

    components: list[ComponentIR] = []
    source_techs: list[str] = []
    target_techs: list[str] = []

    for raw_comp in sorted(
        ctx.raw_comps, key=lambda c: (_int_or_none(c.get("SortPos")) or 0, c.get("Name") or "")
    ):
        cid = raw_comp["IMapComp"]
        cname = ctx.comp_names[cid]
        ctype = (raw_comp.get("TypeName") or "UNKNOWN").strip().upper() or "UNKNOWN"
        if ctype == "REUSABLE_MAPPING":
            ctype = "REUSABLEMAPPING"
        role = _component_role(ctx, cid, ctype, has_incoming, has_outgoing)

        table_row: dict[str, str] | None = None
        model_name: str | None = None
        table_name: str | None = None
        technology: str | None = "FILE" if ctype == "FILE" else None
        reusable_mapping_name: str | None = None
        reusable_mapping_global_id: str | None = None
        reusable_mapping_id: str | None = None
        comp_ref = ctx.map_refs_by_id.get(raw_comp.get("IMapRef", ""))
        if ctype == "REUSABLEMAPPING":
            if comp_ref:
                reusable_mapping_global_id = comp_ref.get("RefGuid") or None
                reusable_mapping_id = comp_ref.get("IRefId") or None
                reusable_mapping_name = comp_ref.get("QualifiedName") or comp_ref.get("Name") or None
                if (
                    reusable_mapping_global_id
                    and not reusable_mapping_name
                    and reusable_mapping_global_id in doc.fk_xrefs_by_guid
                ):
                    reusable_mapping_name = (
                        doc.fk_xrefs_by_guid[reusable_mapping_global_id].get("RefObjFQName") or None
                    )
            rm_bind = reumap_by_comp.get(cid)
            if rm_bind:
                reusable_mapping_global_id = (
                    reusable_mapping_global_id
                    or rm_bind.get("RefGuid")
                    or rm_bind.get("ReuMapGuid")
                    or rm_bind.get("GlobalId")
                    or None
                )
                reusable_mapping_id = (
                    reusable_mapping_id
                    or rm_bind.get("IReuMapping")
                    or rm_bind.get("IReuMap")
                    or rm_bind.get("IRefMapping")
                    or rm_bind.get("IMapping")
                    or None
                )
                reusable_mapping_name = (
                    reusable_mapping_name
                    or rm_bind.get("ReuMapName")
                    or rm_bind.get("RefName")
                    or rm_bind.get("MappingName")
                    or rm_bind.get("Name")
                    or None
                )
            bundled_rm = (
                bundled_reusables_by_guid.get(reusable_mapping_global_id or "")
                or bundled_reusables_by_id.get(reusable_mapping_id or "")
            )
            if bundled_rm:
                reusable_mapping_global_id = reusable_mapping_global_id or bundled_rm.get("GlobalId")
                reusable_mapping_id = (
                    reusable_mapping_id
                    or bundled_rm.get("IMapping")
                    or bundled_rm.get("IReuMap")
                )
                if not reusable_mapping_name:
                    reusable_mapping_name = bundled_rm.get("Name") or bundled_rm.get("ReuMapName")
        elif comp_ref:
            qname = comp_ref.get("QualifiedName") or ""
            if "." in qname:
                model_name, table_name = qname.split(".", 1)
            elif qname:
                table_name = qname
            table_row = tables_by_guid.get(comp_ref.get("RefGuid", "")) or tables_by_id.get(
                comp_ref.get("IRefId", "")
            )
            if table_row:
                table_name = table_row.get("ResName") or table_row.get("TableName") or table_name
                mod = models_by_id.get(table_row.get("IMod", ""))
                if mod:
                    model_name = (
                        mod.get("CodMod")
                        or mod.get("LschemaName")
                        or mod.get("ModName")
                        or model_name
                    )
                    technology = mod.get("TechIntName") or technology
        elif ctype in ("DATASTORE", "FILE"):
            table_name = cname

        if technology:
            if role == "SOURCE" and technology not in source_techs:
                source_techs.append(technology)
            elif role == "TARGET" and technology not in target_techs:
                target_techs.append(technology)

        pk_cols: set[str] = set()
        uk_cols: set[str] = set()
        constraints: list[dict[str, Any]] = []
        if table_row and "ITable" in table_row:
            t_id = table_row["ITable"]
            for key_row in keys_by_table.get(t_id, []):
                if not _constraint_enabled(key_row):
                    continue
                ktype = (key_row.get("ConsType") or "").upper()
                k_id = key_row.get("IKey", "")
                k_cols = []
                for kc in sorted(
                    keycols_by_key.get(k_id, []),
                    key=lambda r: _int_or_none(r.get("Pos")) or 0,
                ):
                    col_row = cols_by_id.get(kc.get("ICol", ""))
                    if col_row and col_row.get("ColName"):
                        k_cols.append(col_row["ColName"])
                if ktype == "PK":
                    pk_cols.update(k_cols)
                elif ktype in ("AK", "UK"):
                    uk_cols.update(k_cols)
                if k_cols:
                    constraints.append(
                        {
                            "type": ktype or "KEY",
                            "name": key_row.get("KeyName") or f"key_{k_id}",
                            "columns": k_cols,
                        }
                    )

            for join_row in sorted(
                joins_by_table.get(t_id, []),
                key=lambda r: (r.get("FkName") or "", r.get("IJoin") or ""),
            ):
                if not _constraint_enabled(join_row):
                    continue
                j_id = join_row.get("IJoin", "")
                fk_cols: list[str] = []
                ref_cols: list[str] = []
                for jc in sorted(
                    joincols_by_join.get(j_id, []),
                    key=lambda r: (_int_or_none(r.get("Pos")) or 0, r.get("IColFk") or ""),
                ):
                    fk_col_row = cols_by_id.get(jc.get("IColFk", ""))
                    fk_col = (fk_col_row.get("ColName") if fk_col_row else None) or jc.get("FkColName")
                    pk_col_row = cols_by_id.get(jc.get("IColPk", ""))
                    pk_col = (pk_col_row.get("ColName") if pk_col_row else None) or jc.get("PkColName")
                    if fk_col and pk_col:
                        fk_cols.append(fk_col)
                        ref_cols.append(pk_col)
                pk_table_row = tables_by_id.get(join_row.get("ITablePk", ""))
                ref_table = (
                    (pk_table_row.get("ResName") or pk_table_row.get("TableName"))
                    if pk_table_row
                    else None
                ) or join_row.get("PkTableName") or join_row.get("PkTableAlias")
                pk_mod_row = (
                    models_by_id.get(pk_table_row.get("IMod", ""))
                    if pk_table_row
                    else None
                ) or models_by_id.get(join_row.get("PkIMod", ""))
                ref_model = (
                    (
                        pk_mod_row.get("CodMod")
                        or pk_mod_row.get("LschemaName")
                        or pk_mod_row.get("ModName")
                    )
                    if pk_mod_row
                    else (join_row.get("PkSchema") or None)
                )
                if fk_cols and ref_table and ref_cols and len(fk_cols) == len(ref_cols):
                    fk_entry: dict[str, Any] = {
                        "type": "FK",
                        "name": join_row.get("FkName") or f"fk_{j_id}",
                        "columns": fk_cols,
                        "ref_table": ref_table,
                        "ref_columns": ref_cols,
                    }
                    if ref_model:
                        fk_entry["ref_model"] = ref_model
                    constraints.append(fk_entry)

            for cond_row in sorted(
                conds_by_table.get(t_id, []),
                key=lambda r: (r.get("CondName") or "", r.get("ICond") or ""),
            ):
                cond_type = (cond_row.get("CondType") or "C").strip().upper()
                if cond_type == "F":
                    # ODI datastore Filter ('F'), not a CKM check constraint ('C').
                    continue
                if not _constraint_enabled(cond_row):
                    continue
                c_id = cond_row.get("ICond") or cond_row.get("ICondition") or ""
                cond_sql: str | None = None
                for fld in ("ITxtCondSql", "ITxtCond", "ITxt"):
                    cond_sql = _resolve_txt(
                        cond_row.get(fld),
                        txt_by_id=txt_by_id,
                        mtxt_by_id=mtxt_by_id,
                        txts_by_itxt=txts_by_itxt,
                    )
                    if cond_sql:
                        break
                if not cond_sql:
                    for fld in ("CondSql", "SqlCond", "Expression", "Txt"):
                        raw_sql = cond_row.get(fld)
                        if raw_sql and raw_sql.strip():
                            cond_sql = raw_sql
                            break
                if cond_sql and cond_sql.strip():
                    constraints.append(
                        {
                            "type": "CHECK",
                            "name": cond_row.get("CondName") or f"ck_{c_id}",
                            "expression": cond_sql.strip(),
                        }
                    )
        pk_cols_lower = {c.lower() for c in pk_cols}
        uk_cols_lower = {c.lower() for c in uk_cols}

        comp_props: dict[str, str] = {}
        prop_exprs: dict[str, dict[str, Any]] = {}
        for p in props_by_comp.get(cid, []):
            pname = p.get("Name") or ""
            val, pexpr = ctx.prop_value(p)
            if pname and val is not None:
                comp_props[pname] = val
            if pname and pexpr is not None:
                prop_exprs[pname] = pexpr
        if table_row and (ctype == "FILE" or (technology or "").upper() == "FILE"):
            for snp_field, prop_key in (
                ("FileFormat", "FILE_FORMAT"),
                ("FileSepField", "FILE_SEP_FIELD"),
                ("FileFirstRow", "FILE_FIRST_ROW"),
                ("FileEncField", "FILE_ENC_FIELD"),
                ("FileDecSep", "FILE_DEC_SEP"),
                ("FileNullValue", "FILE_NULL_VALUE"),
                ("FileSepRow", "FILE_SEP_ROW"),
            ):
                raw_fval = table_row.get(snp_field)
                if raw_fval is not None:
                    cleaned_fval = raw_fval.strip()
                    if cleaned_fval and cleaned_fval.lower() != "null":
                        comp_props.setdefault(prop_key, cleaned_fval)
        if ctype == "REUSABLEMAPPING":
            rm_bind = reumap_by_comp.get(cid)
            for container in (rm_bind, raw_comp):
                if not container:
                    continue
                for fl_key in ("IsFlatten", "Flatten", "IS_FLATTEN"):
                    fl_val = container.get(fl_key)
                    if fl_val is not None and not any(
                        k.upper() in ("IS_FLATTEN", "FLATTEN") for k in comp_props
                    ):
                        comp_props["IS_FLATTEN"] = fl_val
                        break
            reusable_mapping_name = (
                reusable_mapping_name
                or comp_props.get("REUSABLE_MAPPING_NAME")
                or comp_props.get("REUSABLE_MAPPING")
            )
            reusable_mapping_global_id = (
                reusable_mapping_global_id or comp_props.get("REUSABLE_MAPPING_GUID")
            )
            reusable_mapping_id = reusable_mapping_id or comp_props.get("REUSABLE_MAPPING_ID")

        comp_cps = sorted(
            ctx.cps_by_comp.get(cid, []), key=lambda x: _int_or_none(x.get("CpOrder")) or 0
        )
        cp_props: dict[str, dict[str, str]] = {}
        cp_parents: dict[str, str] = {}
        cp_refs: dict[str, dict[str, str]] = {}
        input_cp_names: list[str] = []
        for cp in comp_cps:
            cpn = ctx.cp_name(cp)
            if (cp.get("Direction") or "").upper() == "I":
                input_cp_names.append(cpn)
            for p in props_by_cp.get(cp["IMapCp"], []):
                val, pexpr = ctx.prop_value(p)
                if p.get("Name") and val is not None:
                    cp_props.setdefault(cpn, {})[p["Name"]] = val
            cp_ref = ctx.map_refs_by_id.get(cp.get("IMapRef", ""))
            if cp_ref:
                ref_info = {
                    k: v
                    for k, v in (
                        ("ref_id", cp_ref.get("IRefId")),
                        ("ref_guid", cp_ref.get("RefGuid")),
                        ("qualified_name", cp_ref.get("QualifiedName")),
                        ("name", cp_ref.get("Name")),
                    )
                    if v
                }
                if ref_info:
                    cp_refs[cpn] = ref_info
            par_id = cp.get("IParMapCp")
            if par_id:
                par_cp = ctx.cps_by_id.get(par_id)
                if par_cp is None:
                    ctx.error(
                        "ODI-ING-010",
                        f"Connector point {cname}.{cpn} has parent IParMapCp={par_id}, which is not in the mapping.",
                        cname,
                    )
                else:
                    cp_parents[cpn] = (
                        f"{ctx.comp_names[par_cp['IOwnerMapComp']]}.{ctx.cp_name(par_cp)}"
                    )

        attr_irs: list[AttributeIR] = []
        seen_attr: dict[tuple[str, str], str] = {}
        for cp in comp_cps:
            cp_dir = (cp.get("Direction") or "O").upper()
            cpn = ctx.cp_name(cp)
            for raw_attr in sorted(
                ctx.attrs_by_cp.get(cp["IMapCp"], []),
                key=lambda a: (_int_or_none(a.get("SortPos")) or 0, a.get("Name") or ""),
            ):
                aid = raw_attr["IMapAttr"]
                aname = raw_attr.get("Name") or f"col_{aid}"
                direction: Literal["INPUT", "OUTPUT", "EXPRESSION", "TARGET"]
                if role == "TARGET":
                    direction = "TARGET"
                elif cp_dir == "I":
                    direction = "INPUT"
                else:
                    direction = "OUTPUT"

                clash_key = (direction, aname.upper())
                if clash_key in seen_attr and (
                    seen_attr[clash_key] == cpn or ctype not in _MULTI_CP_ATTR_TYPES
                ):
                    ctx.error(
                        "ODI-ING-014",
                        f"Attribute '{aname}' ({direction}) appears on {seen_attr[clash_key]} and {cpn} "
                        f"of component '{cname}'.",
                        cname,
                    )
                seen_attr.setdefault(clash_key, cpn)

                col_row = None
                aref = ctx.map_refs_by_id.get(raw_attr.get("IMapRef", ""))
                if aref:
                    col_row = cols_by_guid.get(aref.get("RefGuid", "")) or cols_by_id.get(
                        aref.get("IRefId", "")
                    )
                if col_row is None and table_row and "ITable" in table_row:
                    for tc in cols_by_table.get(table_row["ITable"], []):
                        if (tc.get("ColName") or "").lower() == aname.lower():
                            col_row = tc
                            break

                dtype = (
                    (col_row.get("SourceDt") if col_row else None)
                    or _datatype_from_ref(ctx.map_refs_by_id.get(raw_attr.get("IDataMapRef", "")))
                    or raw_attr.get("SourceDt")
                    or raw_attr.get("DataTypeName")
                    or None
                )
                length = _int_or_none(raw_attr.get("Length")) or (
                    _int_or_none(col_row.get("Longc")) if col_row else None
                )
                scale = _int_or_none(raw_attr.get("Scale")) or (
                    _int_or_none(col_row.get("Scalec")) if col_row else None
                )
                nullable = (
                    (col_row.get("ColMandatory") != "1")
                    if col_row
                    else (raw_attr.get("IsRequired") != "1")
                )
                scd_beh = col_row.get("ScdColType") if col_row else None

                attr_props: dict[str, str] = {"__cp__": cpn}
                if ctype == "REUSABLEMAPPING" and aref:
                    if aref.get("IRefId"):
                        attr_props["__ref_id__"] = aref["IRefId"]
                    if aref.get("RefGuid"):
                        attr_props["__ref_guid__"] = aref["RefGuid"]
                    ref_qname = aref.get("QualifiedName") or aref.get("Name")
                    if ref_qname:
                        attr_props["__ref_name__"] = ref_qname
                for p in props_by_attr.get(aid, []):
                    val, _ = ctx.prop_value(p)
                    if p.get("Name") and val is not None:
                        attr_props[p["Name"]] = val

                exprs = ctx.exprs_by_attr.get(aid, [])
                where = f"attribute {cname}.{aname}"
                expr_txt: str | None = None
                parsed_txt: str | None = None
                expr_refs: dict[str, str] = {}
                input_exprs: dict[str, dict[str, Any]] = {}
                if ctype in _MULTI_INPUT_EXPR_TYPES and exprs:
                    for ex in exprs:
                        ex_cp = ctx.cps_by_id.get(ex.get("IMapCp", ""))
                        if ex_cp is None or ex_cp.get("IOwnerMapComp") != cid:
                            ctx.error(
                                "ODI-ING-013",
                                f"{where}: expression {ex.get('IMapExpr')} is not bound to an input "
                                f"connector point of '{cname}' (IMapCp={ex.get('IMapCp') or '-'}).",
                                cname,
                            )
                            continue
                        key = ctx.cp_name(ex_cp)
                        if key in input_exprs:
                            ctx.error(
                                "ODI-ING-013",
                                f"{where}: several expressions for input {key}.",
                                cname,
                            )
                            continue
                        input_exprs[key] = ctx.expression_dict(ex, f"{where} [{key}]", cname)
                    if direction == "OUTPUT":
                        missing = [n for n in input_cp_names if n not in input_exprs]
                        if missing:
                            ctx.error(
                                "ODI-ING-013",
                                f"{where}: no expression for input connector point(s) {', '.join(missing)}.",
                                cname,
                            )
                    if len(exprs) == 1 and input_exprs:
                        only = next(iter(input_exprs.values()))
                        expr_txt, parsed_txt, expr_refs = (
                            only["expression"],
                            only["parsed_expression"],
                            only["expr_refs"],
                        )
                elif len(exprs) == 1:
                    single = ctx.expression_dict(exprs[0], where, cname)
                    expr_txt, parsed_txt, expr_refs = (
                        single["expression"],
                        single["parsed_expression"],
                        single["expr_refs"],
                    )
                elif len(exprs) > 1:
                    ctx.error(
                        "ODI-ING-013",
                        f"{where}: {len(exprs)} expressions on a '{ctype}' component, which takes one; "
                        "the expressions are kept in input_expressions and expression is empty.",
                        cname,
                    )
                    for ex in exprs:
                        ex_cp = ctx.cps_by_id.get(ex.get("IMapCp", ""))
                        key = ctx.cp_name(ex_cp) if ex_cp else f"expr_{ex.get('IMapExpr')}"
                        input_exprs.setdefault(
                            key, ctx.expression_dict(ex, f"{where} [{key}]", cname)
                        )

                exec_hint = (exprs[0].get("ExecOnHint") if exprs else None) or "N"
                exec_loc: Literal["SOURCE", "STAGING", "TARGET", "AUTO"] = (
                    "SOURCE" if exec_hint == "S" else ("TARGET" if exec_hint == "T" else "AUTO")
                )

                attr_irs.append(
                    AttributeIR(
                        attr_id=aid,
                        name=aname,
                        datatype=dtype,
                        length=length,
                        scale=scale,
                        direction=direction,
                        nullable=nullable,
                        is_pk=aname.lower() in pk_cols_lower,
                        is_uk=aname.lower() in uk_cols_lower,
                        scd_behavior=scd_beh,
                        expression=expr_txt,
                        parsed_expression=parsed_txt,
                        expr_refs=expr_refs,
                        exec_location=exec_loc,
                        sort_pos=_int_or_none(raw_attr.get("SortPos")) or 0,
                        grp_func=raw_attr.get("GrpFunc"),
                        properties=attr_props,
                        input_expressions=input_exprs,
                    )
                )

        if table_row and "ITable" in table_row:
            phys_cols = sorted(
                cols_by_table.get(table_row["ITable"], []),
                key=lambda c: _int_or_none(c.get("Pos")) or 0,
            )
            if role == "SOURCE" and phys_cols:
                existing_by_lower = {a.name.lower(): a for a in attr_irs}
                merged_attrs: list[AttributeIR] = []
                seen_phys: set[str] = set()
                for tc in phys_cols:
                    cname_col = tc.get("ColName") or ""
                    if not cname_col:
                        continue
                    clower = cname_col.lower()
                    seen_phys.add(clower)
                    if clower in existing_by_lower:
                        merged_attrs.append(existing_by_lower[clower])
                    else:
                        merged_attrs.append(
                            AttributeIR(
                                attr_id=tc.get("ICol", cname_col),
                                name=cname_col,
                                datatype=tc.get("SourceDt") or None,
                                length=_int_or_none(tc.get("Longc")),
                                scale=_int_or_none(tc.get("Scalec")),
                                direction="OUTPUT",
                                nullable=tc.get("ColMandatory") != "1",
                                is_pk=cname_col.lower() in pk_cols_lower,
                                is_uk=cname_col.lower() in uk_cols_lower,
                                scd_behavior=tc.get("ScdColType"),
                                sort_pos=_int_or_none(tc.get("Pos")) or 0,
                            )
                        )
                for a in attr_irs:
                    if a.name.lower() not in seen_phys:
                        merged_attrs.append(a)
                attr_irs = merged_attrs
            elif not attr_irs and phys_cols:
                for tc in phys_cols:
                    cname_col = tc.get("ColName") or ""
                    if not cname_col:
                        continue
                    attr_irs.append(
                        AttributeIR(
                            attr_id=tc.get("ICol", cname_col),
                            name=cname_col,
                            datatype=tc.get("SourceDt") or None,
                            length=_int_or_none(tc.get("Longc")),
                            scale=_int_or_none(tc.get("Scalec")),
                            direction="TARGET" if role == "TARGET" else "OUTPUT",
                            nullable=tc.get("ColMandatory") != "1",
                            is_pk=cname_col.lower() in pk_cols_lower,
                            is_uk=cname_col.lower() in uk_cols_lower,
                            scd_behavior=tc.get("ScdColType"),
                            sort_pos=_int_or_none(tc.get("Pos")) or 0,
                        )
                    )

        owner_id = raw_comp.get("IOwnerMapComp")
        components.append(
            ComponentIR(
                comp_id=cid,
                name=cname,
                comp_type=ctype,
                role=role,
                model_name=model_name,
                table_name=table_name,
                technology=technology,
                attributes=attr_irs,
                properties=comp_props,
                knowledge_modules=kms_by_comp.get(cid, []),
                constraints=constraints,
                owner_component=ctx.comp_names.get(owner_id) if owner_id else None,
                property_expressions=prop_exprs,
                cp_properties=cp_props,
                cp_parents=cp_parents,
                cp_refs=cp_refs,
                reusable_mapping_name=reusable_mapping_name,
                reusable_mapping_global_id=reusable_mapping_global_id,
                reusable_mapping_id=reusable_mapping_id,
            )
        )
        if owner_id and owner_id not in ctx.comp_names:
            ctx.error(
                "ODI-ING-003",
                f"Component '{cname}' has owner IOwnerMapComp={owner_id}, which is not in the mapping.",
                cname,
            )

    tlo_raw = mapping_props.get("TARGET_LOAD_ORDER") or ""
    target_load_order = [t.strip() for t in tlo_raw.split(",") if t.strip()]

    mapping_ir = MappingIR(
        source_file=str(doc.source_file),
        source_sha256=doc.sha256,
        source_encoding=doc.encoding,
        project_name=project_name,
        folder_name=folder_name,
        package_name=package_name,
        mapping_name=m_name,
        mapping_id=m_id,
        global_id=raw_mapping.get("GlobalId"),
        is_reusable=is_reusable,
        deployment_spec=selected_ds.get("Name") if selected_ds else None,
        deploy_props=deploy_props,
        source_technologies=source_techs,
        target_technologies=target_techs,
        components=components,
        connections=connections,
        variables=_var_rows_for_mapping(doc, proj_row),
        target_load_order=target_load_order,
    )
    return mapping_ir, ctx.diags


def _resolve_km(
    km_ref_id: str,
    *,
    fallback_type: Literal["LKM", "IKM", "CKM", "JKM", "XKM", "PROCEDURE"],
    map_refs_by_id: dict[str, dict[str, str]],
    trts_by_id: dict[str, dict[str, str]],
    trts_by_guid: dict[str, dict[str, str]],
    line_trts_by_trt: dict[str, list[dict[str, str]]],
    doc: OdiRawDocument,
    user_exits_by_trt: dict[str, list[dict[str, str]]] | None = None,
) -> KnowledgeModuleIR | None:
    km_name: str | None = None
    trt_row: dict[str, str] | None = None

    mref = map_refs_by_id.get(km_ref_id)
    if mref:
        km_name = mref.get("QualifiedName")
        trt_row = trts_by_guid.get(mref.get("RefGuid", "")) or trts_by_id.get(
            mref.get("IRefId", "")
        )
        if trt_row is None and mref.get("RefGuid") in doc.fk_xrefs_by_guid:
            km_name = km_name or doc.fk_xrefs_by_guid[mref["RefGuid"]].get("RefObjFQName")
    else:
        trt_row = trts_by_id.get(km_ref_id)
        if trt_row:
            km_name = trt_row.get("TrtName")

    if not km_name and not trt_row:
        return None

    km_name = km_name or (trt_row.get("TrtName") if trt_row else f"KM_{km_ref_id}")
    km_type = _km_type_from_trt(trt_row.get("TrtType") if trt_row else None, fallback_type)
    up = km_name.upper()
    if up.startswith("XKM"):
        km_type = "XKM"
    elif up.startswith("JKM"):
        km_type = "JKM"
    elif up.startswith("LKM"):
        km_type = "LKM"
    elif up.startswith("CKM"):
        km_type = "CKM"
    elif up.startswith("IKM"):
        km_type = "IKM"

    has_non_sql = False
    if trt_row and "ITrt" in trt_row:
        # Built-in Oracle KMs use Groovy templates internally for codegen; only flag explicit non-SQL
        # scripting technologies (JYTHON/OS/BEANSHELL) or User Procedures (TrtType='U') with scripting steps.
        is_user_proc = (trt_row.get("TrtType") or "").upper() == "U"
        for line in line_trts_by_trt.get(trt_row["ITrt"], []):
            def_tech = (line.get("DefTechno") or "").upper()
            if def_tech in _NON_SQL_TECHNOS or (is_user_proc and def_tech == "GROOVY"):
                has_non_sql = True
                break

    # KM option defaults from the KM definition (SnpUserExit); checkbox options use 0/1.
    defaults: dict[str, str] = {}
    if trt_row and "ITrt" in trt_row:
        for ue in (user_exits_by_trt or {}).get(trt_row["ITrt"], []):
            name = ue.get("UeName")
            if not name:
                continue
            val = ue.get("ShortValue")
            if (ue.get("UeType") or "").upper() == "C" and val in ("0", "1"):
                val = "true" if val == "1" else "false"
            defaults[name] = val if val is not None else ""

    return KnowledgeModuleIR(
        km_type=km_type,
        name=km_name,
        technology=trt_row.get("KmTechno") if trt_row else None,
        integration_type=trt_row.get("IntgType") if trt_row else None,
        options=defaults,
        has_non_sql_steps=has_non_sql,
    )


def _mapping_folder(
    row: dict[str, str],
    folders_by_id: dict[str, dict[str, str]],
    projects_by_id: dict[str, dict[str, str]],
) -> str | None:
    """Folder name of a mapping row, else its project code or name (as in ``MappingIR``)."""
    folder_row = folders_by_id.get(row.get("IFolder", ""))
    if folder_row and folder_row.get("FolderName"):
        return folder_row["FolderName"]
    proj_id = row.get("IProject") or (folder_row.get("IProject") if folder_row else None)
    proj_row = projects_by_id.get(proj_id or "")
    return (proj_row.get("ProjectCode") or proj_row.get("ProjectName")) if proj_row else None


def _build_package_ir(
    doc: OdiRawDocument,
    pkg: dict[str, str],
    raw_steps: list[dict[str, str]],
    mapping_rows: dict[str, dict[str, str]],
    folders_by_id: dict[str, dict[str, str]],
    projects_by_id: dict[str, dict[str, str]],
) -> PackageIR:
    """Build the PackageIR of one SnpPackage from its SnpStep rows."""
    pkg_folder_row = folders_by_id.get(pkg.get("IFolder", ""))
    pkg_folder = pkg_folder_row.get("FolderName") if pkg_folder_row else None
    multi = sum((s.get("StepType") or "").upper() == "M" for s in raw_steps) > 1

    steps: list[PackageStepIR] = []
    map_name = ""
    map_row: dict[str, str] | None = None
    first_folder: str | None = None
    for st in sorted(raw_steps, key=lambda s: _int_or_none(s.get("Nno")) or 0):
        st_code = (st.get("StepType") or "").upper()
        st_kind = _STEP_TYPE_MAP.get(st_code, "OTHER")
        sname = st.get("StepName") or f"step_{st.get('IStep', '')}"
        step_map_name: str | None = None
        step_folder: str | None = None
        if st_kind == "MAPPING":
            map_row = mapping_rows.get(st.get("IMapping") or "")
            if map_row is not None:
                step_folder = _mapping_folder(map_row, folders_by_id, projects_by_id)
                first_folder = first_folder or step_folder
            map_name = step_map_name = (map_row.get("Name") if map_row else None) or sname
        steps.append(
            PackageStepIR(
                step_id=st.get("IStep") or sname,
                name=sname,
                step_type=st_kind,
                mapping_name=step_map_name,
                mapping_folder_name=(step_folder or "DEFAULT") if multi and step_map_name else None,
                deployment_spec=st.get("IDeploySpec"),
                ok_next_step=st.get("OkNextStep"),
                ko_next_step=st.get("KoNextStep"),
                properties={"StepType": st_code} if st_code else {},
            )
        )

    return PackageIR(
        source_file=str(doc.source_file),
        source_sha256=doc.sha256,
        folder_name=pkg_folder if pkg_folder is not None else first_folder,
        package_name=pkg.get("PackName") or f"package_{pkg.get('IPackage')}",
        global_id=pkg.get("GlobalId"),
        mapping_name="" if multi else map_name,
        mapping_folder_name=(
            (first_folder or "DEFAULT") if map_row is not None and not multi else None
        ),
        multi_mapping=multi,
        steps=steps,
        aux_steps=[s for s in steps if s.step_type != "MAPPING"],
    )


def _package_diagnostics(pkg: PackageIR) -> list[ConversionDiagnostic]:
    """Tell the reviewer how the package is split, and which steps are not mappings."""
    out: list[ConversionDiagnostic] = []
    if pkg.multi_mapping:
        names = [s.mapping_name or s.name for s in pkg.steps if s.step_type == "MAPPING"]
        out.append(
            ConversionDiagnostic.from_code(
                "ODI-ING-020",
                source_artifact=pkg.artifact_id,
                message=(
                    f"Package '{pkg.package_name}' runs {len(names)} mapping steps "
                    f"({', '.join(names)}). Each mapping gets its own proposal and DAG; a package "
                    "DAG starts them in the step order of the package."
                ),
            )
        )
    if pkg.aux_steps:
        kind = "Package" if pkg.multi_mapping else "Single-mapping package"
        out.append(
            ConversionDiagnostic.from_code(
                "ODI-ANA-004",
                source_artifact=pkg.artifact_id,
                message=(
                    f"{kind} '{pkg.package_name}' includes {len(pkg.aux_steps)} auxiliary "
                    f"step(s) ({', '.join(s.name for s in pkg.aux_steps)})."
                ),
            )
        )
    return out


def normalize_document(
    doc: OdiRawDocument,
    *,
    var_store: VariableStore | None = None,
    exec_log: OdiExecutionLogIndex | None = None,
    var_defaults: dict[str, str] | None = None,
    enforce_package_guard: bool = True,
) -> tuple[list[MappingIR], list[MappingIR], list[PackageIR], list[ConversionDiagnostic], bool]:
    """Validate and normalize a single OdiRawDocument.

    Returns (mappings, reusable_mappings, packages, diagnostics, accepted). A package that the
    guard rejects is left out together with the mappings it runs.
    Each MappingIR also carries its own diagnostics (and the document-level ones) in
    MappingIR.ingest_diagnostics.
    """
    diags = list(doc.diagnostics)
    rejected_packages: set[str] = set()

    if enforce_package_guard:
        guard = validate_odi_document(doc)
        diags.extend(guard.diagnostics)
        if not guard.accepted:
            return [], [], [], diags, False
        rejected_packages = guard.rejected_package_ids

    raw_packages = doc.get_objects("SnpPackage")
    steps_by_package = doc.group_by("SnpStep", "IPackage")
    raw_mappings = list(doc.get_objects("SnpMapping"))
    existing_map_ids = {m.get("IMapping") for m in raw_mappings if m.get("IMapping")}
    for rm_row in doc.get_objects("SnpReuMap"):
        if rm_row.get("IMapComp") or rm_row.get("IOwnerMapComp"):
            continue
        rm_id = rm_row.get("IMapping") or rm_row.get("IReuMap")
        if not rm_id or rm_id in existing_map_ids:
            continue
        existing_map_ids.add(rm_id)
        synthesized = dict(rm_row)
        synthesized["IMapping"] = rm_id
        synthesized["IsReusable"] = "Y"
        if not synthesized.get("Name") and synthesized.get("ReuMapName"):
            synthesized["Name"] = synthesized["ReuMapName"]
        raw_mappings.append(synthesized)
    folders_by_id = doc.index_by("SnpFolder", "IFolder")
    projects_by_id = doc.index_by("SnpProject", "IProject")

    packages: list[PackageIR] = []
    step_spec_by_mapping: dict[str, str | None] = {}
    package_by_mapping: dict[str, str] = {}
    pkg_diags: list[ConversionDiagnostic] = []
    pkg_diags_by_mapping: dict[str, list[ConversionDiagnostic]] = {}
    left_out: set[str] = set()
    mapping_rows = {m["IMapping"]: m for m in raw_mappings if m.get("IMapping")}

    for pkg in raw_packages:
        pkg_id = pkg.get("IPackage") or ""
        raw_steps = steps_by_package.get(pkg_id, [])
        run_ids = [
            s["IMapping"]
            for s in raw_steps
            if (s.get("StepType") or "").upper() == "M" and s.get("IMapping")
        ]
        if pkg_id in rejected_packages:
            left_out.update(run_ids)
            continue
        pkg_ir = _build_package_ir(doc, pkg, raw_steps, mapping_rows, folders_by_id, projects_by_id)
        packages.append(pkg_ir)
        own_diags = _package_diagnostics(pkg_ir)
        pkg_diags.extend(own_diags)
        for m_id in run_ids:
            package_by_mapping[m_id] = pkg_ir.package_name
            pkg_diags_by_mapping[m_id] = own_diags
        for st in raw_steps:
            if st.get("IMapping") in run_ids:
                step_spec_by_mapping[st["IMapping"]] = st.get("IDeploySpec")
    raw_mappings = [m for m in raw_mappings if m.get("IMapping") not in left_out]
    diags.extend(pkg_diags)

    mapping_results: list[
        tuple[MappingIR, list[ConversionDiagnostic], list[ConversionDiagnostic]]
    ] = []
    for raw_m in raw_mappings:
        if "IMapping" not in raw_m:
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-ING-003",
                    source_artifact=doc.source_file.name,
                    message=f"SnpMapping '{raw_m.get('Name') or '?'}' has no IMapping id; skipped.",
                )
            )
            continue
        is_reusable = (raw_m.get("IsReusable") or "N").upper() == "Y"
        m_ir, m_diags = _extract_mapping_ir(
            doc,
            raw_m,
            package_name=package_by_mapping.get(raw_m["IMapping"]) if not is_reusable else None,
            step_deploy_spec_id=step_spec_by_mapping.get(raw_m["IMapping"])
            if not is_reusable
            else None,
        )

        resolved_vars, var_diags = resolve_mapping_vars(m_ir, var_store, var_defaults=var_defaults)
        m_ir = m_ir.model_copy(update={"resolved_vars": resolved_vars})
        m_diags.extend(var_diags)

        if exec_log is not None and not is_reusable:
            m_ir, log_diag = exec_log.apply_to_mapping(m_ir)
            if log_diag is not None:
                m_diags.append(log_diag)
        own_pkg_diags = (
            pkg_diags if is_reusable else pkg_diags_by_mapping.get(raw_m["IMapping"], [])
        )
        mapping_results.append((m_ir, own_pkg_diags, m_diags))

    dup_diags = doc.duplicate_key_diagnostics()
    doc_level = list(doc.diagnostics) + dup_diags
    diags.extend(dup_diags)

    mappings: list[MappingIR] = []
    reusable_mappings: list[MappingIR] = []
    for m_ir, own_pkg_diags, m_diags in mapping_results:
        diags.extend(m_diags)
        m_ir = m_ir.model_copy(update={"ingest_diagnostics": doc_level + own_pkg_diags + m_diags})
        if m_ir.is_reusable:
            reusable_mappings.append(m_ir)
        else:
            mappings.append(m_ir)

    return mappings, reusable_mappings, packages, diags, True


def _file_rejected(path: Path, exc: BaseException) -> ConversionDiagnostic:
    from odi2dbt.convert.egress_guard import sanitize_diagnostic_text

    safe_msg = sanitize_diagnostic_text(str(exc)) or type(exc).__name__
    return ConversionDiagnostic.from_code(
        "ODI-ING-007",
        source_artifact=path.name,
        message=f"File rejected: {type(exc).__name__}: {safe_msg}",
    )


def _mapping_semantic_key(mapping: MappingIR) -> dict[str, Any]:
    """Canonical structural projection used to deduplicate identical copies of a mapping."""
    data = mapping.model_dump(
        mode="json",
        exclude={
            "source_file",
            "source_sha256",
            "source_encoding",
            "mapping_id",
            "ingest_diagnostics",
            "activity_status",
            "last_executed_at",
            "execution_count_12m",
        },
    )
    for comp in data.get("components", []):
        comp.pop("comp_id", None)
        for attr in comp.get("attributes", []):
            attr.pop("attr_id", None)
    return data


def _package_semantic_key(pkg: PackageIR) -> dict[str, Any]:
    return pkg.model_dump(mode="json", exclude={"source_file", "source_sha256"})


def _without_identical_copies(items: list[Any], semantic_key: Any) -> list[Any]:
    kept: list[Any] = []
    seen: dict[str, list[dict[str, Any]]] = {}
    for item in items:
        copies = seen.setdefault(item.artifact_id.upper(), [])
        key = semantic_key(item)
        if key not in copies:
            copies.append(key)
            kept.append(item)
    return kept


def _deduplicate_identical_copies(corpus: NormalizedCorpus) -> None:
    """Collapse identical copies of one object that several exports hold.

    SmartExports overlap: a reusable mapping comes with each caller, and a package can be
    exported whole and again mapping by mapping. When the copies have the same artifact id and
    the same content, keep one without ODI-ING-015. Copies that differ in anything (also in the
    package that runs the mapping) stay duplicated, so _flag_duplicate_artifacts fails closed.
    """
    corpus.mappings = _without_identical_copies(corpus.mappings, _mapping_semantic_key)
    corpus.reusable_mappings = _without_identical_copies(
        corpus.reusable_mappings, _mapping_semantic_key
    )
    corpus.packages = _without_identical_copies(corpus.packages, _package_semantic_key)


def _flag_duplicate_artifacts(corpus: NormalizedCorpus) -> None:
    """ODI-ING-015 for artifact ids produced by more than one mapping or package."""
    groups: dict[str, list[tuple[str, int, str]]] = {}
    for kind, items in (
        ("mappings", corpus.mappings),
        ("reusable_mappings", corpus.reusable_mappings),
    ):
        for i, m in enumerate(items):
            groups.setdefault(m.artifact_id.upper(), []).append((kind, i, m.source_file))
    for i, p in enumerate(corpus.packages):
        groups.setdefault("PACKAGE:" + p.artifact_id.upper(), []).append(
            ("packages", i, p.source_file)
        )
    for key, members in groups.items():
        if len(members) < 2:
            continue
        files = ", ".join(sorted({Path(f).name for _, _, f in members}))
        diag = ConversionDiagnostic.from_code(
            "ODI-ING-015",
            source_artifact=key.removeprefix("PACKAGE:"),
            message=(
                f"Artifact id '{key.removeprefix('PACKAGE:')}' is produced {len(members)} times with "
                f"different content ({files})."
            ),
        )
        corpus.diagnostics.append(diag)
        for kind, i, _ in members:
            if kind == "packages":
                continue
            items = getattr(corpus, kind)
            items[i] = items[i].model_copy(
                update={"ingest_diagnostics": [*items[i].ingest_diagnostics, diag]}
            )


def ingest_odi_corpus(
    input_paths: list[Path],
    *,
    var_paths: list[Path] | None = None,
    exec_log_paths: list[Path] | None = None,
    lookback_days: int = 365,
    var_defaults: dict[str, str] | None = None,
    max_xml_bytes: int = DEFAULT_MAX_XML_BYTES,
    log_timezone: tzinfo | None = None,
) -> NormalizedCorpus:
    """Ingest one or more ODI 12c XML files/directories into a NormalizedCorpus.

    A file that cannot be loaded or normalized is rejected with ODI-ING-007; the run continues.
    """
    xml_files = discover_odi_xml_files(input_paths)
    corpus = NormalizedCorpus()
    if not xml_files:
        source_label = ", ".join(str(p) for p in input_paths) or "<empty>"
        corpus.diagnostics.append(
            ConversionDiagnostic.from_code(
                "ODI-ING-007",
                source_artifact=source_label,
                message="No ODI XML files found in input path(s).",
            )
        )
        return corpus

    var_store: VariableStore | None = None
    if var_paths:
        var_store = VariableStore()
        var_store.load_paths(var_paths)

    exec_log: OdiExecutionLogIndex | None = None
    if exec_log_paths:
        exec_log = OdiExecutionLogIndex(lookback_days=lookback_days, naive_tz=log_timezone)
        exec_log.load_paths(exec_log_paths)
        corpus.diagnostics.extend(exec_log.diagnostics)

    for xml_path in xml_files:
        corpus.files_parsed += 1
        try:
            doc = load_odi_xml(xml_path, max_bytes=max_xml_bytes)
            maps, reusables, packages, diags, accepted = normalize_document(
                doc,
                var_store=var_store,
                exec_log=exec_log,
                var_defaults=var_defaults,
                enforce_package_guard=True,
            )
        except Exception as exc:
            corpus.diagnostics.append(_file_rejected(xml_path, exc))
            corpus.files_rejected += 1
            continue
        corpus.diagnostics.extend(diags)
        if not accepted:
            corpus.files_rejected += 1
            continue
        corpus.mappings.extend(maps)
        corpus.reusable_mappings.extend(reusables)
        corpus.packages.extend(packages)

    _deduplicate_identical_copies(corpus)
    _flag_duplicate_artifacts(corpus)
    return corpus


def has_errors(diags: list[ConversionDiagnostic]) -> bool:
    return any(d.severity == ErrorSeverity.ERROR for d in diags)


def safe_ir_filename(prefix: str, name: str, uid: str | None = None) -> str:
    """Build a deterministic ASCII IR filename '<prefix>__<name>__<8 hex>.json'.

    The hex suffix hashes NUL-delimited raw ``prefix``, ``name``, and optional ``uid``
    (the ODI GlobalId when known) so names that fold to the same ASCII slug (for example
    ``Load-Cust`` vs ``LOAD_CUST``, ``A B`` vs ``A_B``, or ``A`` + ``B/C`` vs ``A/B`` + ``C``)
    never collide.
    """
    clean_prefix = (
        _SAFE_IR_FILE_RE.sub("_", ascii_fold(prefix or "DEFAULT")).strip("_") or "DEFAULT"
    )
    clean_name = _SAFE_IR_FILE_RE.sub("_", ascii_fold(name)).strip("_") or "unnamed"
    raw_key = f"{prefix}\x00{name}\x00{uid}" if uid else f"{prefix}\x00{name}"
    digest = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()[:8]
    return f"{clean_prefix}__{clean_name}__{digest}.json"


def plan_ir_paths(
    corpus: NormalizedCorpus,
    *,
    filename_fn: Any = None,
) -> tuple[
    list[tuple[MappingIR, str]],
    list[tuple[MappingIR, str]],
    list[tuple[PackageIR, str]],
]:
    """Assign IR JSON filenames and fail closed via ``NameRegistry`` on any collision."""
    make_name = filename_fn or safe_ir_filename
    ir_registry = NameRegistry(case_insensitive=True)

    planned_mappings: list[tuple[MappingIR, str]] = []
    for idx, m in enumerate(corpus.mappings):
        fname = make_name(
            m.folder_name or m.project_name or "DEFAULT", m.mapping_name, m.global_id
        )
        ir_registry.register(f"mappings/{fname}", f"mapping:{m.artifact_id}#{idx}")
        planned_mappings.append((m, fname))

    planned_reusables: list[tuple[MappingIR, str]] = []
    for idx, rm in enumerate(corpus.reusable_mappings):
        fname = make_name(
            rm.folder_name or rm.project_name or "DEFAULT", rm.mapping_name, rm.global_id
        )
        ir_registry.register(
            f"reusable_mappings/{fname}", f"reusable_mapping:{rm.artifact_id}#{idx}"
        )
        planned_reusables.append((rm, fname))

    planned_packages: list[tuple[PackageIR, str]] = []
    for idx, pkg in enumerate(corpus.packages):
        fname = make_name(pkg.folder_name or "DEFAULT", pkg.package_name, pkg.global_id)
        ir_registry.register(f"packages/{fname}", f"package:{pkg.artifact_id}#{idx}")
        planned_packages.append((pkg, fname))

    return planned_mappings, planned_reusables, planned_packages


def write_ir_json(path: Path, content: str) -> None:
    """Atomically persist a canonical IR JSON file."""
    atomic_write_text(path, content, encoding="utf-8")


def write_corpus_manifest(manifest_path: Path, manifest: CorpusManifest) -> None:
    """Atomically persist ``manifest.json`` for an ingested IR corpus."""
    atomic_write_text(manifest_path, manifest.model_dump_json(indent=2), encoding="utf-8")
