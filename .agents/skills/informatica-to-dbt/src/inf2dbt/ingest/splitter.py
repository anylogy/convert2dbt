"""Splitter-first PowerCenter XML parser producing canonical MappingIR and WorkflowIR units."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from lxml import etree

from inf2dbt.core.io_safety import atomic_write_text
from inf2dbt.core.naming import NameRegistry, stable_stem
from inf2dbt.ingest.session_overrides import canonicalize_node_tableattr_key
from inf2dbt.ingest.xml_loader import (
    DEFAULT_MAX_XML_BYTES,
    LoadedXml,
    XmlLoadError,
    load_powermart_xml,
    normalize_text,
    strip_xml_attribute_boms,
)
from inf2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from inf2dbt.models.ir import (
    ConnectorIR,
    CorpusManifest,
    ManifestEntry,
    MappingIR,
    MappingVariableIR,
    MappletIR,
    NodeIR,
    PortIR,
    WorkflowIR,
    WorkflowLinkIR,
    WorkflowTaskIR,
    is_truthy_infa_flag,
    normalize_port_type,
)

_TASKINSTANCE_FLAGS = (
    "FAIL_PARENT_IF_INSTANCE_FAILS",
    "FAIL_PARENT_IF_INSTANCE_DID_NOT_RUN",
    "TREAT_INPUTLINK_AS_AND",
    "ISENABLED",
)

_CUSTOM_TEMPLATE_NODE_TYPES: dict[str, str] = {
    "union transformation": "Union Transformation",
    "union": "Union Transformation",
    "java transformation": "Java Transformation",
    "java": "Java Transformation",
    "http transformation": "HTTP Transformation",
    "http": "HTTP Transformation",
    "sql transformation": "SQL Transformation",
    "sql": "SQL Transformation",
    "unstructured data": "Unstructured Data Transformation",
    "unstructured data transformation": "Unstructured Data Transformation",
    "data masking": "Data Masking Transformation",
    "data masking transformation": "Data Masking Transformation",
    "web services consumer": "Web Services Consumer",
    "web services consumer transformation": "Web Services Consumer",
}


def _safe_int(val: str | None) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(val)
    except ValueError:
        return None


def mapping_ir_stem(mapping: MappingIR) -> str:
    """Return a deterministic, collision-safe IR file stem for ``mapping``."""
    if mapping.session_name:
        return stable_stem(mapping.folder_name, mapping.mapping_name, mapping.session_name)
    return stable_stem(mapping.folder_name, mapping.mapping_name)


def workflow_ir_stem(workflow: WorkflowIR) -> str:
    """Return a deterministic, collision-safe IR file stem for ``workflow``."""
    return stable_stem(workflow.folder_name, workflow.workflow_name)


def mapplet_ir_stem(mapplet: MappletIR) -> str:
    """Return a deterministic, collision-safe IR file stem for ``mapplet``."""
    return stable_stem(mapplet.folder_name, mapplet.mapplet_name)


@dataclass
class SourceCatalogEntry:
    name: str
    database_type: str
    dbdname: str
    ports: list[PortIR]
    attributes: dict[str, str] = field(default_factory=dict)


@dataclass
class TargetCatalogEntry:
    name: str
    database_type: str
    ports: list[PortIR]
    attributes: dict[str, str] = field(default_factory=dict)


@dataclass
class ShortcutEntry:
    name: str
    ref_object_name: str
    folder_name: str
    object_type: str
    dbdname: str = ""
    repository_name: str = ""


@dataclass
class SessionSpec:
    folder_name: str
    session_name: str
    mapping_name: str
    workflow_name: str | None = None
    reusable: bool = False
    session_attributes: dict[str, str] = field(default_factory=dict)
    instance_overrides: dict[str, dict[str, str]] = field(default_factory=dict)


@dataclass
class FolderCatalog:
    folder_name: str
    shared: bool = False
    sources: dict[str, SourceCatalogEntry] = field(default_factory=dict)
    targets: dict[str, TargetCatalogEntry] = field(default_factory=dict)
    reusable_transformations: dict[str, NodeIR] = field(default_factory=dict)
    reusable_tasks: dict[str, dict[str, str]] = field(default_factory=dict)
    mapplets: dict[str, MappletIR] = field(default_factory=dict)
    shortcuts: dict[str, ShortcutEntry] = field(default_factory=dict)
    sessions: list[SessionSpec] = field(default_factory=list)


@dataclass
class SplitBundle:
    source_file: str
    source_sha256: str
    detected_encoding: str
    folders: dict[str, FolderCatalog] = field(default_factory=dict)
    mappings: list[MappingIR] = field(default_factory=list)
    workflows: list[WorkflowIR] = field(default_factory=list)
    mapplets: list[MappletIR] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)


def _extract_semantic_tableattrs(elem: etree._Element) -> dict[str, str]:
    out: dict[str, str] = {}
    for ta in elem.findall("TABLEATTRIBUTE"):
        canon = canonicalize_node_tableattr_key(ta.attrib.get("NAME", ""))
        if canon is None:
            continue
        val = normalize_text(ta.attrib.get("VALUE", ""))
        if val.strip() != "":
            out[canon] = val
    return out


def _extract_flatfile_attrs(elem: etree._Element) -> dict[str, str]:
    ff = elem.find("FLATFILE")
    if ff is None:
        return {}
    return {f"flatfile_{k.lower()}": normalize_text(v) for k, v in ff.attrib.items()}


def _fixed_width_layout(elem: etree._Element) -> dict[str, str]:
    """Return the record layout of a fixed-width source as one JSON attribute.

    A COBOL source nests its fields inside group items, and only the group items are ports.
    """
    ff = elem.find("FLATFILE")
    if ff is None or ff.attrib.get("DELIMITED", "").strip().upper() != "NO":
        return {}
    fields: list[dict[str, str]] = []
    record_length = 0
    for sf in elem.iter("SOURCEFIELD"):
        offset = _safe_int(sf.attrib.get("PHYSICALOFFSET"))
        length = _safe_int(sf.attrib.get("PHYSICALLENGTH"))
        record_length = max(record_length, (offset or 0) + (length or 0))
        occurs = sf.attrib.get("OCCURS", "0")
        if sf.attrib.get("FIELDTYPE") == "GRPITEM" and occurs in ("", "0", "1"):
            continue
        fields.append(
            {
                "name": sf.attrib.get("NAME", ""),
                "datatype": sf.attrib.get("DATATYPE", ""),
                "offset": "" if offset is None else str(offset),
                "length": "" if length is None else str(length),
                "picture": sf.attrib.get("PICTURETEXT", ""),
                "usage": sf.attrib.get("USAGE_FLAGS", ""),
                "occurs": occurs,
            }
        )
    layout = {"record_length": record_length, "fields": fields}
    return {"flatfile_layout": json.dumps(layout, separators=(",", ":"))}


def _parse_source_elem(elem: etree._Element) -> SourceCatalogEntry:
    name = elem.attrib.get("NAME", "")
    db_type = elem.attrib.get("DATABASETYPE", "")
    dbdname = elem.attrib.get("DBDNAME", "")
    ports: list[PortIR] = []
    for sf in elem.findall("SOURCEFIELD"):
        ports.append(
            PortIR(
                name=sf.attrib.get("NAME", ""),
                datatype=sf.attrib.get("DATATYPE", ""),
                precision=_safe_int(sf.attrib.get("PRECISION")),
                scale=_safe_int(sf.attrib.get("SCALE")),
                port_type="OUTPUT",
                key_type=sf.attrib.get("KEYTYPE") or None,
                nullable=sf.attrib.get("NULLABLE") or None,
            )
        )
    attrs: dict[str, str] = {}
    if db_type:
        attrs["database_type"] = db_type
    if dbdname:
        attrs["dbdname"] = dbdname
    if elem.attrib.get("OWNERNAME"):
        attrs["owner_name"] = elem.attrib["OWNERNAME"]
    attrs.update(_extract_semantic_tableattrs(elem))
    attrs.update(_extract_flatfile_attrs(elem))
    attrs.update(_fixed_width_layout(elem))
    return SourceCatalogEntry(
        name=name,
        database_type=db_type,
        dbdname=dbdname,
        ports=ports,
        attributes=attrs,
    )


def _parse_target_elem(elem: etree._Element) -> TargetCatalogEntry:
    name = elem.attrib.get("NAME", "")
    db_type = elem.attrib.get("DATABASETYPE", "")
    ports: list[PortIR] = []
    for tf in elem.findall("TARGETFIELD"):
        ports.append(
            PortIR(
                name=tf.attrib.get("NAME", ""),
                datatype=tf.attrib.get("DATATYPE", ""),
                precision=_safe_int(tf.attrib.get("PRECISION")),
                scale=_safe_int(tf.attrib.get("SCALE")),
                port_type="INPUT",
                key_type=tf.attrib.get("KEYTYPE") or None,
                nullable=tf.attrib.get("NULLABLE") or None,
            )
        )
    attrs: dict[str, str] = {}
    if db_type:
        attrs["database_type"] = db_type
    if elem.attrib.get("CONSTRAINT"):
        attrs["constraint"] = normalize_text(elem.attrib["CONSTRAINT"])
    attrs.update(_extract_semantic_tableattrs(elem))
    attrs.update(_extract_flatfile_attrs(elem))
    return TargetCatalogEntry(
        name=name,
        database_type=db_type,
        ports=ports,
        attributes=attrs,
    )


def _parse_transformation_elem(elem: etree._Element) -> NodeIR:
    name = elem.attrib.get("NAME", "")
    node_type = elem.attrib.get("TYPE", "")
    template_name = elem.attrib.get("TEMPLATENAME", "").strip()
    template_id = elem.attrib.get("TEMPLATEID", "").strip()
    reusable = elem.attrib.get("REUSABLE", "NO").upper() == "YES"

    field_deps: dict[str, list[str]] = {}
    for fd in elem.findall("FIELDDEPENDENCY"):
        in_field = fd.attrib.get("INPUTFIELD", "").strip()
        out_field = fd.attrib.get("OUTPUTFIELD", "").strip()
        if in_field and out_field:
            targets = field_deps.setdefault(in_field.lower(), [])
            if out_field not in targets:
                targets.append(out_field)

    node_type_lower = node_type.strip().lower()
    ports: list[PortIR] = []
    for tf in elem.findall("TRANSFORMFIELD"):
        raw_pt = tf.attrib.get("PORTTYPE")
        canonical_pt = normalize_port_type(raw_pt)
        expr = normalize_text(tf.attrib.get("EXPRESSION")) if "EXPRESSION" in tf.attrib else None
        default_val = (
            normalize_text(tf.attrib.get("DEFAULTVALUE")) if tf.attrib.get("DEFAULTVALUE") else None
        )
        port_name = tf.attrib.get("NAME", "")
        ref_field = tf.attrib.get("REF_FIELD") or None
        if ref_field is None and port_name and canonical_pt == "INPUT":
            dep_targets = field_deps.get(port_name.lower(), [])
            if len(dep_targets) == 1:
                ref_field = dep_targets[0]
        expr_type = tf.attrib.get("EXPRESSIONTYPE") or None

        field_attrs: dict[str, str] = {}
        for child in tf:
            if child.tag in ("TRANSFORMFIELDATTR", "FIELDATTRIBUTE"):
                fa_name = child.attrib.get("NAME", "").strip()
                if fa_name:
                    field_attrs[fa_name] = normalize_text(child.attrib.get("VALUE", ""))
        field_attrs_lower = {k.lower(): v for k, v in field_attrs.items()}

        input_group_name = (tf.attrib.get("INPUTGROUPNAME") or "").strip()
        group_name = (
            (tf.attrib.get("GROUP") or "").strip()
            or input_group_name
            or (tf.attrib.get("OUTPUTGROUP") or "").strip()
            or (tf.attrib.get("MAPPLETGROUP") or "").strip()
            or None
        )

        pt_tokens = {tok.strip() for tok in (raw_pt or "").upper().split("/") if tok.strip()}
        is_rank_port = (
            is_truthy_infa_flag(tf.attrib.get("RANKPORT"))
            or is_truthy_infa_flag(tf.attrib.get("IS_RANK_PORT"))
            or is_truthy_infa_flag(field_attrs_lower.get("rank port"))
            or is_truthy_infa_flag(field_attrs_lower.get("rankport"))
            or is_truthy_infa_flag(field_attrs_lower.get("is rank port"))
            or is_truthy_infa_flag(field_attrs_lower.get("is_rank_port"))
            or "RANK" in pt_tokens
            or (expr_type or "").strip().upper() in ("RANKPORT", "RANK")
        )
        is_master = (
            "MASTER" in pt_tokens
            or is_truthy_infa_flag(tf.attrib.get("MASTER"))
            or is_truthy_infa_flag(tf.attrib.get("ISMASTER"))
            or is_truthy_infa_flag(field_attrs_lower.get("master"))
            or is_truthy_infa_flag(field_attrs_lower.get("is master"))
            or is_truthy_infa_flag(field_attrs_lower.get("master port"))
            or is_truthy_infa_flag(field_attrs_lower.get("ismaster"))
            or (
                node_type_lower == "joiner"
                and (
                    input_group_name.upper() == "MASTER"
                    or (group_name or "").upper() == "MASTER"
                )
            )
        )
        is_sort_key = (
            is_truthy_infa_flag(tf.attrib.get("ISSORTKEY"))
            or is_truthy_infa_flag(tf.attrib.get("SORTKEY"))
            or is_truthy_infa_flag(field_attrs_lower.get("sort key"))
            or is_truthy_infa_flag(field_attrs_lower.get("is sort key"))
            or is_truthy_infa_flag(field_attrs_lower.get("issortkey"))
            or is_truthy_infa_flag(field_attrs_lower.get("sortkey"))
        )
        sort_direction: str | None = None
        if is_sort_key:
            sort_direction = (
                (tf.attrib.get("SORTDIRECTION") or "").strip()
                or (field_attrs_lower.get("sort direction") or "").strip()
                or (field_attrs_lower.get("sortdirection") or "").strip()
                or None
            )

        ports.append(
            PortIR(
                name=port_name,
                datatype=tf.attrib.get("DATATYPE", ""),
                precision=_safe_int(tf.attrib.get("PRECISION")),
                scale=_safe_int(tf.attrib.get("SCALE")),
                port_type=canonical_pt,
                raw_port_type=raw_pt if raw_pt and raw_pt.strip().upper() != canonical_pt else None,
                expression=expr if expr != "" else None,
                expression_type=expr_type,
                default_value=default_val,
                group_name=group_name,
                ref_field=ref_field,
                rank_port=is_rank_port,
                master_port=is_master,
                sort_key=is_sort_key,
                sort_direction=sort_direction,
                field_attributes=field_attrs,
            )
        )

    attrs: dict[str, str] = {}
    for ta in elem.findall("TABLEATTRIBUTE"):
        attr_name = ta.attrib.get("NAME", "")
        if attr_name:
            attrs[attr_name] = normalize_text(ta.attrib.get("VALUE", ""))
    attrs.update(_extract_flatfile_attrs(elem))

    if template_name:
        attrs["template_name"] = template_name
    if template_id:
        attrs["template_id"] = template_id

    for in_key, dep_targets in field_deps.items():
        if len(dep_targets) > 1:
            attrs[f"field_dependency_conflict:{in_key}"] = ", ".join(dep_targets)

    # PowerCenter exports Union, Java, HTTP, SQL, Unstructured Data, Data Masking,
    # and Web Services Consumer as TYPE="Custom Transformation" with TEMPLATENAME.
    if node_type_lower == "custom transformation":
        norm_template = " ".join(template_name.split()).lower()
        unwrapped = _CUSTOM_TEMPLATE_NODE_TYPES.get(norm_template)
        if (
            unwrapped is None
            and not norm_template
            and attrs.get("Module Identifier", "").strip().lower() == "pmunionfunc"
            and attrs.get("Function Identifier", "").strip().lower() == "pmuniontransform"
        ):
            unwrapped = "Union Transformation"
        if unwrapped is not None:
            node_type = unwrapped

    for grp in elem.findall("GROUP"):
        grp_name = grp.attrib.get("NAME", "")
        grp_type = grp.attrib.get("TYPE", "")
        grp_expr = normalize_text(grp.attrib.get("EXPRESSION", ""))
        grp_order = grp.attrib.get("ORDER", "").strip()
        if grp_name:
            if grp_expr:
                attrs[f"group_expression:{grp_name}"] = grp_expr
            if grp_type:
                attrs[f"group_type:{grp_name}"] = grp_type
            if grp_order:
                attrs[f"group_order:{grp_name}"] = grp_order

    return NodeIR(
        instance_name=name,
        transformation_name=name,
        node_type=node_type,
        reusable=reusable,
        ports=ports,
        attributes=attrs,
    )


def _parse_connectors(parent: etree._Element) -> list[ConnectorIR]:
    connectors: list[ConnectorIR] = []
    for conn in parent.findall("CONNECTOR"):
        connectors.append(
            ConnectorIR(
                from_instance=conn.attrib.get("FROMINSTANCE", ""),
                from_field=conn.attrib.get("FROMFIELD", ""),
                to_instance=conn.attrib.get("TOINSTANCE", ""),
                to_field=conn.attrib.get("TOFIELD", ""),
            )
        )
    return connectors


def _reconcile_mapplet_boundary_ports(
    nodes: list[NodeIR],
    wrapper_trans: NodeIR | None,
) -> list[NodeIR]:
    """Propagate authoritative Mapplet-wrapper port types onto Input/Output Transformation nodes.

    PowerCenter Designer updates <TRANSFORMATION TYPE="Mapplet"> when port types are propagated,
    sometimes leaving the inner Input Transformation with stale default string(10) types.
    """
    if wrapper_trans is None or not wrapper_trans.ports:
        return nodes
    by_group: dict[tuple[str, str, str], PortIR] = {}
    by_field: dict[tuple[str, str], PortIR] = {}
    for wp in wrapper_trans.ports:
        direction = "INPUT" if wp.port_type == "INPUT" else (
            "OUTPUT" if wp.port_type == "OUTPUT" else ""
        )
        if not direction:
            continue
        ref_key = (wp.ref_field or wp.name).lower()
        grp_key = (wp.group_name or "").lower()
        if grp_key:
            by_group[(direction, grp_key, ref_key)] = wp
            by_group.setdefault((direction, grp_key, wp.name.lower()), wp)
        by_field.setdefault((direction, ref_key), wp)
        by_field.setdefault((direction, wp.name.lower()), wp)

    reconciled: list[NodeIR] = []
    for node in nodes:
        if node.node_type == "Input Transformation":
            direction = "INPUT"
        elif node.node_type == "Output Transformation":
            direction = "OUTPUT"
        else:
            reconciled.append(node)
            continue
        grp_key = node.instance_name.lower()
        new_ports: list[PortIR] = []
        for p in node.ports:
            wp = by_group.get((direction, grp_key, p.name.lower())) or by_field.get(
                (direction, p.name.lower())
            )
            if wp is not None and wp.datatype:
                new_ports.append(
                    p.model_copy(
                        update={
                            "datatype": wp.datatype,
                            "precision": wp.precision if wp.precision is not None else p.precision,
                            "scale": wp.scale if wp.scale is not None else p.scale,
                        }
                    )
                )
            else:
                new_ports.append(p)
        reconciled.append(node.model_copy(update={"ports": new_ports}))
    return reconciled


_SOURCE_DEF_TYPE = "Source Definition"


@dataclass(frozen=True)
class _ParsedInstanceHeader:
    inst_name: str
    trans_name: str
    trans_type: str
    inst_kind: str
    reusable: bool
    dbdname: str
    associated: list[str]
    tableattrs: dict[str, str]


def _parse_instance_header(inst: etree._Element) -> _ParsedInstanceHeader:
    inst_name = inst.attrib.get("NAME", "")
    return _ParsedInstanceHeader(
        inst_name=inst_name,
        trans_name=inst.attrib.get("TRANSFORMATION_NAME", inst_name),
        trans_type=inst.attrib.get("TRANSFORMATION_TYPE", ""),
        inst_kind=inst.attrib.get("TYPE", "").upper(),
        reusable=inst.attrib.get("REUSABLE", "NO").upper() == "YES",
        dbdname=inst.attrib.get("DBDNAME", ""),
        associated=[
            asi.attrib["NAME"]
            for asi in inst.findall("ASSOCIATED_SOURCE_INSTANCE")
            if asi.attrib.get("NAME")
        ],
        tableattrs=_extract_semantic_tableattrs(inst),
    )


def _build_source_instance_node(
    hdr: _ParsedInstanceHeader,
    catalog: FolderCatalog,
    *,
    seen_db_types: set[str] | None = None,
    source_db_types: list[str] | None = None,
) -> NodeIR:
    src = catalog.sources.get(hdr.trans_name)
    attrs: dict[str, str] = {}
    ports: list[PortIR] = []
    if src is not None:
        attrs.update(src.attributes)
        ports = [p.model_copy() for p in src.ports]
        if (
            seen_db_types is not None
            and source_db_types is not None
            and src.database_type
            and src.database_type not in seen_db_types
        ):
            seen_db_types.add(src.database_type)
            source_db_types.append(src.database_type)
    elif hdr.trans_name in catalog.shortcuts:
        attrs["shortcut_ref"] = hdr.trans_name
    if hdr.dbdname and "dbdname" not in attrs:
        attrs["dbdname"] = hdr.dbdname
    if hdr.tableattrs:
        attrs.update(hdr.tableattrs)
    return NodeIR(
        instance_name=hdr.inst_name,
        transformation_name=hdr.trans_name,
        node_type=hdr.trans_type or _SOURCE_DEF_TYPE,
        reusable=hdr.reusable,
        ports=ports,
        attributes=attrs,
        associated_sources=hdr.associated,
    )


def _build_transformation_instance_node(
    hdr: _ParsedInstanceHeader,
    local_trans: Mapping[str, NodeIR],
    catalog: FolderCatalog,
) -> NodeIR:
    template = local_trans.get(hdr.trans_name) or catalog.reusable_transformations.get(
        hdr.trans_name
    )
    if template is not None:
        merged_t_attrs = dict(template.attributes)
        if hdr.tableattrs:
            merged_t_attrs.update(hdr.tableattrs)
        if (
            template.node_type == "Lookup Procedure"
            and merged_t_attrs.get("Source Type", "").strip().lower() in ("flat file", "flatfile")
            and "flatfile_delimited" not in merged_t_attrs
        ):
            lkp_tbl = merged_t_attrs.get("Lookup table name", "").strip()
            src_match = catalog.sources.get(lkp_tbl) or next(
                (
                    s
                    for sname, s in catalog.sources.items()
                    if sname.lower() == lkp_tbl.lower()
                ),
                None,
            )
            if src_match is not None:
                for k, v in src_match.attributes.items():
                    if k.startswith("flatfile_") or k == "database_type":
                        merged_t_attrs.setdefault(k, v)
        return template.model_copy(
            deep=True,
            update={
                "instance_name": hdr.inst_name,
                "reusable": hdr.reusable or template.reusable,
                "attributes": merged_t_attrs,
                "associated_sources": hdr.associated,
            },
        )
    attrs: dict[str, str] = {}
    if hdr.trans_name in catalog.shortcuts:
        attrs["shortcut_ref"] = hdr.trans_name
    if hdr.tableattrs:
        attrs.update(hdr.tableattrs)
    return NodeIR(
        instance_name=hdr.inst_name,
        transformation_name=hdr.trans_name,
        node_type=hdr.trans_type,
        reusable=hdr.reusable,
        attributes=attrs,
        associated_sources=hdr.associated,
    )


def _parse_mapping_variables(elem: etree._Element) -> list[MappingVariableIR]:
    variables: list[MappingVariableIR] = []
    for mv in elem.findall("MAPPINGVARIABLE"):
        name = mv.attrib.get("NAME", "")
        if not name:
            continue
        default_raw = mv.attrib.get("DEFAULTVALUE")
        variables.append(
            MappingVariableIR(
                name=name,
                datatype=mv.attrib.get("DATATYPE", ""),
                is_param=mv.attrib.get("ISPARAM", "NO").upper() == "YES",
                aggregation=mv.attrib.get("AGGFUNCTION")
                or mv.attrib.get("AGGREGATIONTYPE")
                or None,
                default_value=(
                    normalize_text(default_raw) if default_raw not in (None, "") else None
                ),
            )
        )
    return variables


def _parse_mapplet_elem(
    elem: etree._Element,
    *,
    source_file: str,
    source_sha256: str,
    folder_name: str,
    folder_catalog: FolderCatalog,
) -> MappletIR:
    mapplet_name = elem.attrib.get("NAME", "")
    local_trans = {
        t.attrib.get("NAME", ""): _parse_transformation_elem(t)
        for t in elem.findall("TRANSFORMATION")
    }
    wrapper_trans = next(
        (t for t in local_trans.values() if t.node_type.strip().lower() == "mapplet"),
        None,
    )
    nodes: list[NodeIR] = []
    for inst in elem.findall("INSTANCE"):
        hdr = _parse_instance_header(inst)

        if hdr.inst_kind == "SOURCE" or hdr.trans_type == _SOURCE_DEF_TYPE:
            node = _build_source_instance_node(hdr, folder_catalog)
        else:
            node = _build_transformation_instance_node(hdr, local_trans, folder_catalog)
        nodes.append(node)

    nodes = _reconcile_mapplet_boundary_ports(nodes, wrapper_trans)

    return MappletIR(
        source_file=source_file,
        source_sha256=source_sha256,
        folder_name=folder_name,
        mapplet_name=mapplet_name,
        nodes=nodes,
        connectors=_parse_connectors(elem),
        variables=_parse_mapping_variables(elem),
    )


def _parse_session_elem(
    elem: etree._Element,
    *,
    folder_name: str,
    workflow_name: str | None = None,
) -> SessionSpec:
    session_name = elem.attrib.get("NAME", "")
    mapping_name = elem.attrib.get("MAPPINGNAME", "")
    reusable = elem.attrib.get("REUSABLE", "NO").upper() == "YES"

    session_attrs: dict[str, str] = {}
    for attr in elem.findall("ATTRIBUTE"):
        k = attr.attrib.get("NAME", "")
        v = normalize_text(attr.attrib.get("VALUE", ""))
        if k and v != "":
            session_attrs[k] = v

    instance_overrides: dict[str, dict[str, str]] = {}
    for sti in elem.findall("SESSTRANSFORMATIONINST"):
        inst_name = sti.attrib.get("SINSTANCENAME", "")
        if not inst_name:
            continue
        inst_map = instance_overrides.setdefault(inst_name, {})
        for attr in sti.findall("ATTRIBUTE"):
            k = attr.attrib.get("NAME", "")
            v = normalize_text(attr.attrib.get("VALUE", ""))
            if k and v != "":
                inst_map[k] = v
        ff_attrs = _extract_flatfile_attrs(sti)
        if ff_attrs:
            inst_map.update(ff_attrs)

    for ext in elem.findall("SESSIONEXTENSION"):
        inst_name = ext.attrib.get("SINSTANCENAME", "")
        if not inst_name:
            continue
        inst_map = instance_overrides.setdefault(inst_name, {})
        for attr in ext.findall("ATTRIBUTE"):
            k = attr.attrib.get("NAME", "")
            v = normalize_text(attr.attrib.get("VALUE", ""))
            if k and v != "":
                inst_map[k] = v
        for cnx in ext.findall("CONNECTIONREFERENCE"):
            ref_name = cnx.attrib.get("CNXREFNAME", "DB Connection")
            conn_val = cnx.attrib.get("VARIABLE") or cnx.attrib.get("CONNECTIONNAME") or ""
            if conn_val:
                inst_map[f"connection:{ref_name}"] = conn_val
            if cnx.attrib.get("CONNECTIONSUBTYPE"):
                inst_map[f"connection_subtype:{ref_name}"] = cnx.attrib["CONNECTIONSUBTYPE"]

    cleaned_overrides = {k: v for k, v in instance_overrides.items() if v}

    return SessionSpec(
        folder_name=folder_name,
        session_name=session_name,
        mapping_name=mapping_name,
        workflow_name=workflow_name,
        reusable=reusable,
        session_attributes=session_attrs,
        instance_overrides=cleaned_overrides,
    )


def _parse_mapping_elem(
    elem: etree._Element,
    *,
    source_file: str,
    source_sha256: str,
    folder_name: str,
    catalog: FolderCatalog,
) -> MappingIR:
    mapping_name = elem.attrib.get("NAME", "")
    local_transformations = {
        t.attrib.get("NAME", ""): _parse_transformation_elem(t)
        for t in elem.findall("TRANSFORMATION")
    }

    nodes: list[NodeIR] = []
    source_db_types: list[str] = []
    seen_db_types: set[str] = set()

    for inst in elem.findall("INSTANCE"):
        hdr = _parse_instance_header(inst)

        if hdr.inst_kind == "SOURCE" or hdr.trans_type == _SOURCE_DEF_TYPE:
            nodes.append(
                _build_source_instance_node(
                    hdr,
                    catalog,
                    seen_db_types=seen_db_types,
                    source_db_types=source_db_types,
                )
            )
        elif hdr.inst_kind == "TARGET" or hdr.trans_type == "Target Definition":
            tgt = catalog.targets.get(hdr.trans_name)
            attrs: dict[str, str] = {}
            ports: list[PortIR] = []
            if tgt is not None:
                attrs.update(tgt.attributes)
                ports = [p.model_copy() for p in tgt.ports]
            elif hdr.trans_name in catalog.shortcuts:
                attrs["shortcut_ref"] = hdr.trans_name
            if hdr.tableattrs:
                attrs.update(hdr.tableattrs)
            nodes.append(
                NodeIR(
                    instance_name=hdr.inst_name,
                    transformation_name=hdr.trans_name,
                    node_type=hdr.trans_type or "Target Definition",
                    reusable=hdr.reusable,
                    ports=ports,
                    attributes=attrs,
                    associated_sources=hdr.associated,
                )
            )
        elif hdr.inst_kind == "MAPPLET" or hdr.trans_type == "Mapplet":
            attrs = {}
            if hdr.trans_name in catalog.shortcuts:
                attrs["shortcut_ref"] = hdr.trans_name
            if hdr.tableattrs:
                attrs.update(hdr.tableattrs)
            nodes.append(
                NodeIR(
                    instance_name=hdr.inst_name,
                    transformation_name=hdr.trans_name,
                    node_type="Mapplet",
                    reusable=True,
                    attributes=attrs,
                    associated_sources=hdr.associated,
                )
            )
        else:
            nodes.append(_build_transformation_instance_node(hdr, local_transformations, catalog))

    tlo_pairs: list[tuple[int, int, str]] = []
    for idx, tlo in enumerate(elem.findall("TARGETLOADORDER")):
        target_inst = tlo.attrib.get("TARGETINSTANCE", "")
        order_num = _safe_int(tlo.attrib.get("ORDER")) or idx + 1
        if target_inst:
            tlo_pairs.append((order_num, idx, target_inst))
    tlo_pairs.sort(key=lambda item: (item[0], item[1]))
    target_load_order = [item[2] for item in tlo_pairs]

    variables = _parse_mapping_variables(elem)

    return MappingIR(
        source_file=source_file,
        source_sha256=source_sha256,
        folder_name=folder_name,
        mapping_name=mapping_name,
        source_db_types=source_db_types,
        nodes=nodes,
        connectors=_parse_connectors(elem),
        variables=variables,
        target_load_order=target_load_order,
    )


def _parse_task_attrs(task_el: etree._Element) -> dict[str, str]:
    """Extract ATTRIBUTE, EXECORDER-sorted VALUEPAIR commands, and TIMER metadata from a TASK."""
    t_attrs: dict[str, str] = {}
    for attr in task_el.findall("ATTRIBUTE"):
        ak = attr.attrib.get("NAME", "")
        av = normalize_text(attr.attrib.get("VALUE", ""))
        if ak and av != "":
            t_attrs[ak] = av
    indexed_vps: list[tuple[int, int, int, etree._Element]] = []
    for idx, vp in enumerate(task_el.findall("VALUEPAIR")):
        order = _safe_int(vp.attrib.get("EXECORDER"))
        indexed_vps.append((0 if order is not None else 1, order or 0, idx, vp))
    indexed_vps.sort(key=lambda item: (item[0], item[1], item[2]))
    for _, _, _, vp in indexed_vps:
        vk = vp.attrib.get("NAME", "")
        vv = normalize_text(vp.attrib.get("VALUE", ""))
        if vk:
            t_attrs[f"command:{vk}"] = vv
    timer_el = task_el.find("TIMER")
    if timer_el is not None:
        for tk, tv in timer_el.attrib.items():
            if tv != "":
                t_attrs[f"timer_{tk.lower()}"] = normalize_text(tv)
        for child in timer_el.iter():
            if child is timer_el or not isinstance(child.tag, str):
                continue
            for ck, cv in child.attrib.items():
                if cv != "":
                    t_attrs[f"timer_{child.tag.lower()}_{ck.lower()}"] = normalize_text(cv)
    return t_attrs


def _parse_workflow_elem(
    elem: etree._Element,
    *,
    source_file: str,
    source_sha256: str,
    folder_name: str,
    folder_sessions_by_name: dict[str, SessionSpec],
    folder_tasks_by_name: Mapping[str, dict[str, str]] | None = None,
) -> tuple[WorkflowIR, list[SessionSpec]]:
    workflow_name = elem.attrib.get("NAME", "")

    embedded_sessions: list[SessionSpec] = []
    sess_by_name = dict(folder_sessions_by_name)
    for sess_el in elem.findall("SESSION"):
        spec = _parse_session_elem(sess_el, folder_name=folder_name, workflow_name=workflow_name)
        embedded_sessions.append(spec)
        sess_by_name[spec.session_name] = spec

    schedule: dict[str, str] = {}
    sched_el = elem.find("SCHEDULER")
    if sched_el is not None:
        if sched_el.attrib.get("NAME"):
            schedule["scheduler_name"] = sched_el.attrib["NAME"]
        info = sched_el.find("SCHEDULEINFO")
        if info is not None:
            for k, v in info.attrib.items():
                if v != "":
                    schedule[k.lower()] = normalize_text(v)
            for child in info.iter():
                if child is info or not isinstance(child.tag, str):
                    continue
                for ck, cv in child.attrib.items():
                    if cv != "":
                        schedule[f"{child.tag.lower()}_{ck.lower()}"] = normalize_text(cv)

    local_tasks: dict[str, dict[str, str]] = {}
    for task_el in elem.findall("TASK"):
        t_name = task_el.attrib.get("NAME", "")
        if t_name:
            local_tasks[t_name] = _parse_task_attrs(task_el)
    folder_tasks = folder_tasks_by_name or {}

    tasks: list[WorkflowTaskIR] = []
    for ti in elem.findall("TASKINSTANCE"):
        inst_name = ti.attrib.get("NAME", "")
        task_type = ti.attrib.get("TASKTYPE", "")
        raw_task_name = ti.attrib.get("TASKNAME", "")
        task_name = raw_task_name or inst_name
        is_reusable = ti.attrib.get("REUSABLE", "NO").upper() == "YES"
        attrs: dict[str, str] = {}
        if is_reusable:
            task_def = folder_tasks.get(task_name) or local_tasks.get(task_name)
        else:
            task_def = local_tasks.get(task_name) or folder_tasks.get(task_name)
        if task_def:
            attrs.update(task_def)
        attrs.update(_parse_task_attrs(ti))
        for flag in _TASKINSTANCE_FLAGS:
            if flag in ti.attrib:
                attrs[flag] = ti.attrib[flag].strip()

        mapping_name: str | None = None
        session_name: str | None = None
        if task_type.lower() == "session":
            session_name = task_name
            spec = sess_by_name.get(task_name) or sess_by_name.get(inst_name)
            if spec is not None:
                mapping_name = spec.mapping_name

        tasks.append(
            WorkflowTaskIR(
                instance_name=inst_name,
                task_type=task_type,
                task_name=raw_task_name or None,
                reusable=is_reusable,
                mapping_name=mapping_name,
                session_name=session_name,
                attributes=attrs,
            )
        )

    links: list[WorkflowLinkIR] = []
    for link in elem.findall("WORKFLOWLINK"):
        cond = normalize_text(link.attrib.get("CONDITION", ""))
        links.append(
            WorkflowLinkIR(
                from_task=link.attrib.get("FROMTASK", ""),
                to_task=link.attrib.get("TOTASK", ""),
                condition=cond if cond != "" else None,
            )
        )

    variables: dict[str, str] = {}
    for wv in elem.findall("WORKFLOWVARIABLE"):
        name = wv.attrib.get("NAME", "")
        if name:
            variables[name] = normalize_text(wv.attrib.get("DEFAULTVALUE", ""))

    return (
        WorkflowIR(
            source_file=source_file,
            source_sha256=source_sha256,
            folder_name=folder_name,
            workflow_name=workflow_name,
            schedule=schedule,
            tasks=tasks,
            links=links,
            variables=variables,
        ),
        embedded_sessions,
    )


def split_powermart_xml(loaded: LoadedXml) -> SplitBundle:
    """Split a parsed POWERMART XML into per-mapping, per-workflow, and mapplet IR units."""
    bundle = SplitBundle(
        source_file=str(loaded.path),
        source_sha256=loaded.sha256,
        detected_encoding=loaded.detected_encoding,
        diagnostics=list(loaded.diagnostics),
    )
    bundle.diagnostics.extend(
        strip_xml_attribute_boms(loaded.root, source_artifact=str(loaded.path))
    )

    root_tag = (
        loaded.root.tag.rsplit("}", 1)[-1].upper()
        if isinstance(loaded.root.tag, str)
        else ""
    )
    if root_tag not in ("POWERMART", "REPOSITORY", "FOLDER"):
        bundle.diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-ING-005",
                source_artifact=str(loaded.path),
                message=(
                    f"Rejected XML '{loaded.path.name}': unexpected root element "
                    f"<{loaded.root.tag}> (expected POWERMART, REPOSITORY, or FOLDER)."
                ),
            )
        )
        return bundle

    folder_elements = [loaded.root] if root_tag == "FOLDER" else loaded.root.findall(".//FOLDER")
    for folder_el in folder_elements:
        folder_name = folder_el.attrib.get("NAME", "DEFAULT")
        shared = folder_el.attrib.get("SHARED", "NOTSHARED").upper() == "SHARED"
        catalog = bundle.folders.setdefault(
            folder_name, FolderCatalog(folder_name=folder_name, shared=shared)
        )

        for src_el in folder_el.findall("SOURCE"):
            entry = _parse_source_elem(src_el)
            catalog.sources[entry.name] = entry

        for tgt_el in folder_el.findall("TARGET"):
            entry = _parse_target_elem(tgt_el)
            catalog.targets[entry.name] = entry

        for trans_el in folder_el.findall("TRANSFORMATION"):
            node = _parse_transformation_elem(trans_el)
            node.reusable = True
            catalog.reusable_transformations[node.transformation_name] = node

        for sc_el in folder_el.findall("SHORTCUT"):
            sc = ShortcutEntry(
                name=sc_el.attrib.get("NAME", ""),
                ref_object_name=sc_el.attrib.get("REFOBJECTNAME", ""),
                folder_name=sc_el.attrib.get("FOLDERNAME", ""),
                object_type=sc_el.attrib.get("OBJECTTYPE", ""),
                dbdname=sc_el.attrib.get("DBDNAME", ""),
                repository_name=sc_el.attrib.get("REPOSITORYNAME", ""),
            )
            if sc.name:
                catalog.shortcuts[sc.name] = sc

        for mp_el in folder_el.findall("MAPPLET"):
            mp = _parse_mapplet_elem(
                mp_el,
                source_file=bundle.source_file,
                source_sha256=bundle.source_sha256,
                folder_name=folder_name,
                folder_catalog=catalog,
            )
            catalog.mapplets[mp.mapplet_name] = mp
            bundle.mapplets.append(mp)

        for task_el in folder_el.findall("TASK"):
            t_name = task_el.attrib.get("NAME", "")
            if t_name:
                catalog.reusable_tasks[t_name] = _parse_task_attrs(task_el)

        folder_sessions_by_name: dict[str, SessionSpec] = {}
        for sess_el in folder_el.findall("SESSION"):
            spec = _parse_session_elem(sess_el, folder_name=folder_name)
            catalog.sessions.append(spec)
            folder_sessions_by_name[spec.session_name] = spec

        for map_el in folder_el.findall("MAPPING"):
            mapping = _parse_mapping_elem(
                map_el,
                source_file=bundle.source_file,
                source_sha256=bundle.source_sha256,
                folder_name=folder_name,
                catalog=catalog,
            )
            bundle.mappings.append(mapping)

        for wf_el in folder_el.findall("WORKFLOW"):
            wf, embedded_sessions = _parse_workflow_elem(
                wf_el,
                source_file=bundle.source_file,
                source_sha256=bundle.source_sha256,
                folder_name=folder_name,
                folder_sessions_by_name=folder_sessions_by_name,
                folder_tasks_by_name=catalog.reusable_tasks,
            )
            bundle.workflows.append(wf)
            catalog.sessions.extend(embedded_sessions)

    return bundle


@dataclass
class IngestFilesResult:
    """Batch result from loading and splitting PowerCenter XML files with per-file isolation."""

    bundles: list[SplitBundle] = field(default_factory=list)
    encoding_by_file: dict[str, str] = field(default_factory=dict)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)
    files_parsed: int = 0
    files_rejected: int = 0
    rejected_files: list[str] = field(default_factory=list)


def split_xml_files(
    xml_files: Sequence[Path],
    *,
    max_bytes: int = DEFAULT_MAX_XML_BYTES,
    huge_tree: bool = False,
) -> IngestFilesResult:
    """Load and split PowerCenter XML files, isolating bad files instead of aborting the batch.

    Any unreadable, oversized, malformed, non-PowerCenter, or crashing XML file is recorded as
    an ``INF-ING-005`` ERROR diagnostic and counted in ``files_rejected`` so sibling XML files
    continue ingesting cleanly.
    """
    result = IngestFilesResult()
    for xml_path in xml_files:
        resolved = xml_path.expanduser().resolve()
        try:
            loaded = load_powermart_xml(resolved, max_bytes=max_bytes, huge_tree=huge_tree)
            bundle = split_powermart_xml(loaded)
        except (XmlLoadError, OSError, etree.Error, ValueError) as exc:
            result.files_rejected += 1
            result.rejected_files.append(str(resolved))
            result.diagnostics.append(
                ConversionDiagnostic.from_code(
                    "INF-ING-005",
                    source_artifact=str(resolved),
                    message=f"Rejected PowerCenter XML '{resolved.name}': {exc}",
                )
            )
            continue
        except Exception as exc:
            result.files_rejected += 1
            result.rejected_files.append(str(resolved))
            result.diagnostics.append(
                ConversionDiagnostic.from_code(
                    "INF-ING-005",
                    source_artifact=str(resolved),
                    message=(
                        f"Rejected PowerCenter XML '{resolved.name}' "
                        f"({type(exc).__name__}): {exc}"
                    ),
                )
            )
            continue

        if any(
            d.code == "INF-ING-005" and d.severity == ErrorSeverity.ERROR
            for d in bundle.diagnostics
        ):
            result.files_rejected += 1
            result.rejected_files.append(str(resolved))
            result.diagnostics.extend(bundle.diagnostics)
            continue

        result.files_parsed += 1
        result.encoding_by_file[str(loaded.path)] = loaded.detected_encoding
        result.bundles.append(bundle)
    return result


def write_ir_directory(
    out_dir: Path,
    mappings: list[MappingIR],
    workflows: list[WorkflowIR],
    mapplets: list[MappletIR] | None = None,
    *,
    run_id: str | None = None,
    files_parsed: int | None = None,
    files_rejected: int = 0,
) -> dict[str, Path]:
    """Serialize normalized MappingIR, WorkflowIR, and MappletIR objects atomically + manifest.

    Uses ``stable_stem`` (folder + raw object name + hash) and registers every planned IR
    output path in ``NameRegistry`` before writing so name collisions fail closed with
    ``NameCollisionError`` rather than silently overwriting another IR file.
    """
    out_dir = out_dir.expanduser().resolve()
    mappings_dir = out_dir / "mappings"
    workflows_dir = out_dir / "workflows"
    mapplets_dir = out_dir / "mapplets"

    ir_registry = NameRegistry(namespace="ir_file")
    planned_mappings: list[tuple[MappingIR, Path, ManifestEntry]] = []
    planned_workflows: list[tuple[WorkflowIR, Path, ManifestEntry]] = []
    planned_mapplets: list[tuple[MappletIR, Path, ManifestEntry]] = []

    for idx, mapping in enumerate(mappings):
        stem = mapping_ir_stem(mapping)
        target = mappings_dir / f"{stem}.json"
        rel_posix = target.relative_to(out_dir).as_posix()
        ir_registry.register(rel_posix, f"mapping[{idx}]:{mapping.artifact_id}")
        planned_mappings.append(
            (
                mapping,
                target,
                ManifestEntry(
                    artifact_id=mapping.artifact_id,
                    folder_name=mapping.folder_name,
                    mapping_name=mapping.mapping_name,
                    path=rel_posix,
                ),
            )
        )

    for idx, workflow in enumerate(workflows):
        stem = workflow_ir_stem(workflow)
        target = workflows_dir / f"{stem}.json"
        rel_posix = target.relative_to(out_dir).as_posix()
        ir_registry.register(rel_posix, f"workflow[{idx}]:{workflow.artifact_id}")
        planned_workflows.append(
            (
                workflow,
                target,
                ManifestEntry(
                    artifact_id=workflow.artifact_id,
                    folder_name=workflow.folder_name,
                    workflow_name=workflow.workflow_name,
                    path=rel_posix,
                ),
            )
        )

    for idx, mp in enumerate(mapplets or ()):
        stem = mapplet_ir_stem(mp)
        target = mapplets_dir / f"{stem}.json"
        rel_posix = target.relative_to(out_dir).as_posix()
        mp_id = f"{mp.folder_name}/{mp.mapplet_name}"
        ir_registry.register(rel_posix, f"mapplet[{idx}]:{mp_id}")
        planned_mapplets.append(
            (
                mp,
                target,
                ManifestEntry(
                    artifact_id=mp_id,
                    folder_name=mp.folder_name,
                    mapplet_name=mp.mapplet_name,
                    path=rel_posix,
                ),
            )
        )

    mappings_dir.mkdir(parents=True, exist_ok=True)
    workflows_dir.mkdir(parents=True, exist_ok=True)
    if planned_mapplets:
        mapplets_dir.mkdir(parents=True, exist_ok=True)

    written: dict[str, Path] = {}
    manifest_mappings: list[ManifestEntry | str] = []
    manifest_workflows: list[ManifestEntry | str] = []
    manifest_mapplets: list[ManifestEntry | str] = []

    for mapping, target, entry in planned_mappings:
        atomic_write_text(target, mapping.model_dump_json(indent=2) + "\n", encoding="utf-8")
        written[mapping.artifact_id] = target
        manifest_mappings.append(entry)

    for workflow, target, entry in planned_workflows:
        atomic_write_text(target, workflow.model_dump_json(indent=2) + "\n", encoding="utf-8")
        written[workflow.artifact_id] = target
        manifest_workflows.append(entry)

    for mp, target, entry in planned_mapplets:
        atomic_write_text(target, mp.model_dump_json(indent=2) + "\n", encoding="utf-8")
        manifest_mapplets.append(entry)

    if files_parsed is None:
        source_files = {
            *(m.source_file for m in mappings if m.source_file),
            *(w.source_file for w in workflows if w.source_file),
            *(mp.source_file for mp in (mapplets or []) if mp.source_file),
        }
        effective_files_parsed = len(source_files)
    else:
        effective_files_parsed = files_parsed

    manifest = CorpusManifest(
        ir_version="1.0",
        run_id=run_id,
        files_parsed=effective_files_parsed,
        files_rejected=files_rejected,
        mappings=manifest_mappings,
        workflows=manifest_workflows,
        mapplets=manifest_mapplets,
    )
    atomic_write_text(
        out_dir / "manifest.json",
        manifest.model_dump_json(indent=2, exclude_none=True) + "\n",
        encoding="utf-8",
    )
    return written


def load_ir_manifest(ir_dir: Path) -> CorpusManifest:
    """Load and validate ``manifest.json`` from an IR directory; fail clearly if missing."""
    ir_root = ir_dir.expanduser().resolve()
    if not ir_root.exists():
        raise FileNotFoundError(f"IR directory does not exist: {ir_dir}")
    manifest_path = ir_root / "manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(
            f"IR manifest not found: {manifest_path}; run 'inf2dbt ingest' to generate "
            "manifest.json."
        )
    return CorpusManifest.model_validate_json(manifest_path.read_text(encoding="utf-8"))


def _resolve_manifest_entry_path(
    ir_root: Path,
    subdir: str,
    entry: ManifestEntry | str,
    manifest_path: Path,
) -> Path:
    raw = entry.path if isinstance(entry, ManifestEntry) else entry
    if not raw or "\x00" in raw or "\\" in raw:
        raise ValueError(
            f"Invalid IR path {raw!r} listed in {manifest_path}: must stay inside {ir_root}."
        )
    rel = Path(raw)
    if rel.is_absolute() or rel.drive or rel.anchor or ".." in rel.parts:
        raise ValueError(
            f"Invalid IR path {raw!r} listed in {manifest_path}: must stay inside {ir_root}."
        )
    candidate_rel = (Path(subdir) / rel) if len(rel.parts) == 1 else rel
    resolved = (ir_root / candidate_rel).resolve()
    if not resolved.is_relative_to(ir_root) or resolved == ir_root:
        raise ValueError(
            f"IR path {raw!r} listed in {manifest_path} escapes IR directory {ir_root}."
        )
    if not resolved.is_file():
        raise FileNotFoundError(f"IR file listed in {manifest_path} is missing: {resolved}")
    return resolved


def load_ir_directory(ir_dir: Path) -> tuple[list[MappingIR], list[WorkflowIR]]:
    """Load MappingIR and WorkflowIR JSON files listed in ``manifest.json``.

    Stale JSON files left in ``mappings/`` or ``workflows/`` from earlier ingest runs are
    ignored. Fails closed when ``manifest.json`` or any listed file is missing.
    """
    ir_root = ir_dir.expanduser().resolve()
    manifest_path = ir_root / "manifest.json"
    manifest = load_ir_manifest(ir_root)

    mappings: list[MappingIR] = []
    seen_mappings: set[str] = set()
    for entry in manifest.mappings:
        path = _resolve_manifest_entry_path(ir_root, "mappings", entry, manifest_path)
        mapping = MappingIR.model_validate_json(path.read_text(encoding="utf-8"))
        if mapping.artifact_id in seen_mappings:
            raise ValueError(
                f"Duplicate mapping artifact_id '{mapping.artifact_id}' listed in {manifest_path}."
            )
        seen_mappings.add(mapping.artifact_id)
        mappings.append(mapping)

    workflows: list[WorkflowIR] = []
    seen_workflows: set[str] = set()
    for entry in manifest.workflows:
        path = _resolve_manifest_entry_path(ir_root, "workflows", entry, manifest_path)
        workflow = WorkflowIR.model_validate_json(path.read_text(encoding="utf-8"))
        if workflow.artifact_id in seen_workflows:
            raise ValueError(
                f"Duplicate workflow artifact_id '{workflow.artifact_id}' listed in "
                f"{manifest_path}."
            )
        seen_workflows.add(workflow.artifact_id)
        workflows.append(workflow)

    return mappings, workflows


def load_ir_mapplets(ir_dir: Path) -> list[MappletIR]:
    """Load MappletIR JSON files listed in ``manifest.json`` (empty list if none)."""
    ir_root = ir_dir.expanduser().resolve()
    manifest_path = ir_root / "manifest.json"
    manifest = load_ir_manifest(ir_root)

    mapplets: list[MappletIR] = []
    seen_mapplets: set[tuple[str, str]] = set()
    for entry in manifest.mapplets:
        path = _resolve_manifest_entry_path(ir_root, "mapplets", entry, manifest_path)
        mp = MappletIR.model_validate_json(path.read_text(encoding="utf-8"))
        mp_key = (mp.folder_name, mp.mapplet_name)
        if mp_key in seen_mapplets:
            raise ValueError(
                f"Duplicate mapplet '{mp.folder_name}/{mp.mapplet_name}' listed in "
                f"{manifest_path}."
            )
        seen_mapplets.add(mp_key)
        mapplets.append(mp)
    return mapplets
