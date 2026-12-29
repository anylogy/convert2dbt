"""Pre-conversion IR graph normalization: shortcuts, mapplets, session overrides, params, logs."""

from __future__ import annotations

import json
from collections import Counter
from dataclasses import dataclass, field

from inf2dbt.core.naming import NameRegistry, stable_stem
from inf2dbt.ingest.attribute_accounting import ACCOUNTED_NODE_TYPES
from inf2dbt.ingest.exec_log_loader import ExecutionLogIndex
from inf2dbt.ingest.param_parser import ParameterStore, resolve_mapping_params
from inf2dbt.ingest.session_overrides import (
    SEMANTIC_INSTANCE_KEYS,
    SEMANTIC_SESSION_KEYS,
    canonicalize_instance_key,
    canonicalize_session_key,
    get_attr_ci,
    value_only_instance_attrs,
)
from inf2dbt.ingest.splitter import (
    FolderCatalog,
    SessionSpec,
    ShortcutEntry,
    SplitBundle,
)
from inf2dbt.models.diagnostics import ConversionDiagnostic
from inf2dbt.models.ir import (
    ConnectorIR,
    MappingIR,
    MappletIR,
    NodeIR,
    PortIR,
    WorkflowIR,
)

_SEMANTIC_SESSION_KEYS = set(SEMANTIC_SESSION_KEYS)

_SEMANTIC_INSTANCE_KEYS = set(SEMANTIC_INSTANCE_KEYS)


@dataclass
class NormalizedCorpus:
    mappings: list[MappingIR] = field(default_factory=list)
    workflows: list[WorkflowIR] = field(default_factory=list)
    mapplets: list[MappletIR] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)


def _merge_folder_catalogs(bundles: list[SplitBundle]) -> dict[str, FolderCatalog]:
    global_folders: dict[str, FolderCatalog] = {}
    for bundle in bundles:
        for fname, cat in bundle.folders.items():
            merged = global_folders.setdefault(
                fname, FolderCatalog(folder_name=fname, shared=cat.shared)
            )
            merged.shared = merged.shared or cat.shared
            merged.sources.update(cat.sources)
            merged.targets.update(cat.targets)
            merged.reusable_transformations.update(cat.reusable_transformations)
            merged.reusable_tasks.update(cat.reusable_tasks)
            merged.mapplets.update(cat.mapplets)
            merged.shortcuts.update(cat.shortcuts)
            merged.sessions.extend(cat.sessions)
    return global_folders


def _resolve_shortcut_node(
    node: NodeIR,
    *,
    shortcut: ShortcutEntry,
    global_folders: dict[str, FolderCatalog],
    mapping: MappingIR,
) -> tuple[NodeIR, list[str], ConversionDiagnostic | None]:
    """Resolve a single SHORTCUT node against shared folders across the corpus."""
    target_catalog = global_folders.get(shortcut.folder_name)
    obj_type = shortcut.object_type.strip().upper()
    ref_name = shortcut.ref_object_name

    if target_catalog is None:
        diag = ConversionDiagnostic.from_code(
            "INF-ING-003",
            source_artifact=mapping.artifact_id,
            node_name=node.instance_name,
            message=(
                f"Unresolved SHORTCUT '{shortcut.name}': target folder "
                f"'{shortcut.folder_name}' not present in ingested XML exports."
            ),
        )
        return node, [], diag

    added_db_types: list[str] = []

    if obj_type == "SOURCE" or node.node_type == "Source Definition":
        src = target_catalog.sources.get(ref_name)
        if src is not None:
            attrs = dict(src.attributes)
            attrs.update(node.attributes)
            attrs["resolved_from_shortcut"] = f"{shortcut.folder_name}/{ref_name}"
            attrs.pop("shortcut_ref", None)
            if src.database_type:
                added_db_types.append(src.database_type)
            return (
                node.model_copy(
                    update={
                        "transformation_name": ref_name,
                        "ports": [p.model_copy() for p in src.ports],
                        "attributes": attrs,
                    }
                ),
                added_db_types,
                None,
            )
    elif obj_type == "TARGET" or node.node_type == "Target Definition":
        tgt = target_catalog.targets.get(ref_name)
        if tgt is not None:
            attrs = dict(tgt.attributes)
            attrs.update(node.attributes)
            attrs["resolved_from_shortcut"] = f"{shortcut.folder_name}/{ref_name}"
            attrs.pop("shortcut_ref", None)
            return (
                node.model_copy(
                    update={
                        "transformation_name": ref_name,
                        "ports": [p.model_copy() for p in tgt.ports],
                        "attributes": attrs,
                    }
                ),
                added_db_types,
                None,
            )
    elif obj_type == "MAPPLET" or node.node_type == "Mapplet":
        mp = target_catalog.mapplets.get(ref_name)
        if mp is not None:
            attrs = dict(node.attributes)
            attrs["resolved_from_shortcut"] = f"{shortcut.folder_name}/{ref_name}"
            attrs["mapplet_folder"] = shortcut.folder_name
            attrs.pop("shortcut_ref", None)
            return (
                node.model_copy(
                    update={
                        "transformation_name": ref_name,
                        "attributes": attrs,
                    }
                ),
                added_db_types,
                None,
            )
    else:
        trans = target_catalog.reusable_transformations.get(ref_name)
        if trans is not None:
            attrs = dict(trans.attributes)
            attrs.update(node.attributes)
            attrs["resolved_from_shortcut"] = f"{shortcut.folder_name}/{ref_name}"
            attrs.pop("shortcut_ref", None)
            return (
                trans.model_copy(
                    deep=True,
                    update={
                        "instance_name": node.instance_name,
                        "attributes": attrs,
                        "associated_sources": list(node.associated_sources),
                    },
                ),
                added_db_types,
                None,
            )

    diag = ConversionDiagnostic.from_code(
        "INF-ING-003",
        source_artifact=mapping.artifact_id,
        node_name=node.instance_name,
        message=(
            f"Unresolved SHORTCUT '{shortcut.name}': target object "
            f"'{shortcut.folder_name}/{ref_name}' ({obj_type or node.node_type}) not found."
        ),
    )
    return node, [], diag


def _resolve_shortcuts_in_mapping(
    mapping: MappingIR,
    global_folders: dict[str, FolderCatalog],
) -> tuple[MappingIR, list[ConversionDiagnostic]]:
    folder_cat = global_folders.get(mapping.folder_name)
    if folder_cat is None or not folder_cat.shortcuts:
        return mapping, []

    diags: list[ConversionDiagnostic] = []
    updated_nodes: list[NodeIR] = []
    db_types = list(mapping.source_db_types)
    seen_db = set(db_types)

    for node in mapping.nodes:
        sc_name = node.attributes.get("shortcut_ref")
        shortcut = (
            folder_cat.shortcuts.get(sc_name)
            if sc_name
            else folder_cat.shortcuts.get(node.transformation_name)
        )
        if shortcut is not None:
            resolved_node, added_dbs, diag = _resolve_shortcut_node(
                node,
                shortcut=shortcut,
                global_folders=global_folders,
                mapping=mapping,
            )
            updated_nodes.append(resolved_node)
            for db in added_dbs:
                if db not in seen_db:
                    seen_db.add(db)
                    db_types.append(db)
            if diag is not None:
                diags.append(diag)
        else:
            updated_nodes.append(node)

    return (
        mapping.model_copy(update={"nodes": updated_nodes, "source_db_types": db_types}),
        diags,
    )


def _resolve_shortcuts_in_mapplet(
    mapplet: MappletIR,
    global_folders: dict[str, FolderCatalog],
) -> tuple[MappletIR, list[ConversionDiagnostic]]:
    folder_cat = global_folders.get(mapplet.folder_name)
    if folder_cat is None or not folder_cat.shortcuts:
        return mapplet, []

    pseudo_mapping = MappingIR(
        source_file=mapplet.source_file,
        source_sha256=mapplet.source_sha256,
        folder_name=mapplet.folder_name,
        mapping_name=mapplet.mapplet_name,
    )
    diags: list[ConversionDiagnostic] = []
    updated_nodes: list[NodeIR] = []
    for node in mapplet.nodes:
        sc_name = node.attributes.get("shortcut_ref")
        shortcut = (
            folder_cat.shortcuts.get(sc_name)
            if sc_name
            else folder_cat.shortcuts.get(node.transformation_name)
        )
        if shortcut is not None:
            resolved_node, _, diag = _resolve_shortcut_node(
                node,
                shortcut=shortcut,
                global_folders=global_folders,
                mapping=pseudo_mapping,
            )
            updated_nodes.append(resolved_node)
            if diag is not None:
                diags.append(diag)
        else:
            updated_nodes.append(node)
    return mapplet.model_copy(update={"nodes": updated_nodes}), diags


def _mapplet_boundary_ports(mapplet: MappletIR) -> list[PortIR]:
    """Build canonical INPUT and OUTPUT PortIR list exposed by a Mapplet node to callers."""
    ports: list[PortIR] = []
    seen: set[tuple[str, str]] = set()
    for node in mapplet.nodes:
        if node.node_type == "Input Transformation":
            for p in node.ports:
                key = ("INPUT", p.name.lower())
                if key not in seen:
                    seen.add(key)
                    ports.append(p.model_copy(update={"port_type": "INPUT"}))
        elif node.node_type == "Output Transformation":
            for p in node.ports:
                key = ("OUTPUT", p.name.lower())
                if key not in seen:
                    seen.add(key)
                    ports.append(p.model_copy(update={"port_type": "OUTPUT"}))
    return ports


def _inline_single_use_mapplet(
    mapping: MappingIR,
    mapplet_node: NodeIR,
    mapplet: MappletIR,
) -> MappingIR:
    """Inline a single-use mapplet with namespaced instance IDs ({mapplet_inst}__{inner})."""
    mp_inst = mapplet_node.instance_name
    input_nodes = {
        n.instance_name for n in mapplet.nodes if n.node_type == "Input Transformation"
    }
    output_nodes = {
        n.instance_name for n in mapplet.nodes if n.node_type == "Output Transformation"
    }
    boundary_nodes = input_nodes | output_nodes

    inlined_nodes: list[NodeIR] = []
    added_db_types = list(mapping.source_db_types)
    seen_db = set(added_db_types)
    for inner in mapplet.nodes:
        if inner.instance_name in boundary_nodes:
            continue
        namespaced = f"{mp_inst}__{inner.instance_name}"
        attrs = dict(inner.attributes)
        attrs["inlined_from_mapplet"] = mapplet.mapplet_name
        attrs["mapplet_folder"] = mapplet.folder_name
        db_type = attrs.get("database_type", "").strip()
        if inner.node_type == "Source Definition" and db_type and db_type not in seen_db:
            seen_db.add(db_type)
            added_db_types.append(db_type)
        inlined_nodes.append(
            inner.model_copy(
                deep=True,
                update={
                    "instance_name": namespaced,
                    "attributes": attrs,
                    "associated_sources": [
                        f"{mp_inst}__{s}" for s in inner.associated_sources
                    ],
                },
            )
        )

    input_targets: dict[str, list[tuple[str, str]]] = {}
    output_sources: dict[str, list[tuple[str, str]]] = {}
    direct_passthrough: dict[str, list[str]] = {}
    internal_connectors: list[ConnectorIR] = []

    for conn in mapplet.connectors:
        if conn.from_instance in input_nodes and conn.to_instance in output_nodes:
            direct_passthrough.setdefault(conn.from_field, []).append(conn.to_field)
        elif conn.from_instance in input_nodes:
            input_targets.setdefault(conn.from_field, []).append(
                (f"{mp_inst}__{conn.to_instance}", conn.to_field)
            )
        elif conn.to_instance in output_nodes:
            output_sources.setdefault(conn.to_field, []).append(
                (f"{mp_inst}__{conn.from_instance}", conn.from_field)
            )
        else:
            internal_connectors.append(
                ConnectorIR(
                    from_instance=f"{mp_inst}__{conn.from_instance}",
                    from_field=conn.from_field,
                    to_instance=f"{mp_inst}__{conn.to_instance}",
                    to_field=conn.to_field,
                )
            )

    incoming_ext: dict[str, list[tuple[str, str]]] = {}
    rewired_connectors: list[ConnectorIR] = []
    outgoing_ext: list[ConnectorIR] = []

    for conn in mapping.connectors:
        if conn.to_instance == mp_inst:
            incoming_ext.setdefault(conn.to_field, []).append(
                (conn.from_instance, conn.from_field)
            )
            for target_inst, target_field in input_targets.get(conn.to_field, []):
                rewired_connectors.append(
                    ConnectorIR(
                        from_instance=conn.from_instance,
                        from_field=conn.from_field,
                        to_instance=target_inst,
                        to_field=target_field,
                    )
                )
        elif conn.from_instance == mp_inst:
            outgoing_ext.append(conn)
        else:
            rewired_connectors.append(conn)

    for conn in outgoing_ext:
        sources = output_sources.get(conn.from_field, [])
        if sources:
            for src_inst, src_field in sources:
                rewired_connectors.append(
                    ConnectorIR(
                        from_instance=src_inst,
                        from_field=src_field,
                        to_instance=conn.to_instance,
                        to_field=conn.to_field,
                    )
                )
        else:
            for in_field, out_fields in direct_passthrough.items():
                if conn.from_field in out_fields:
                    for ext_src_inst, ext_src_field in incoming_ext.get(in_field, []):
                        rewired_connectors.append(
                            ConnectorIR(
                                from_instance=ext_src_inst,
                                from_field=ext_src_field,
                                to_instance=conn.to_instance,
                                to_field=conn.to_field,
                            )
                        )

    rewired_connectors.extend(internal_connectors)

    new_nodes: list[NodeIR] = []
    for n in mapping.nodes:
        if n.instance_name == mp_inst:
            new_nodes.extend(inlined_nodes)
        else:
            new_nodes.append(n)

    merged_vars = list(mapping.variables)
    existing_var_names = {v.name.lower() for v in merged_vars}
    for mv in mapplet.variables:
        if mv.name.lower() not in existing_var_names:
            merged_vars.append(mv)
            existing_var_names.add(mv.name.lower())

    return mapping.model_copy(
        update={
            "nodes": new_nodes,
            "connectors": rewired_connectors,
            "source_db_types": added_db_types,
            "variables": merged_vars,
        }
    )


def _file_reader_command(inst_attrs: dict[str, str]) -> dict[str, str]:
    """Keep the settings of a file reader that runs a command instead of opening one file."""
    if get_attr_ci(inst_attrs, "Input Type").lower() != "command":
        return {}
    return {
        "flatfile_reader_command_type": get_attr_ci(inst_attrs, "Command Type"),
        "flatfile_reader_command": get_attr_ci(inst_attrs, "Command"),
    }


def _extract_semantic_overrides(session: SessionSpec) -> dict[str, dict[str, str]]:
    """Extract runtime-semantic overrides from a SessionSpec."""
    overrides: dict[str, dict[str, str]] = {}
    sess_sem: dict[str, str] = {}
    for k, v in session.session_attributes.items():
        canon = canonicalize_session_key(k)
        if canon is not None and v.strip() != "":
            sess_sem[canon] = v
    if sess_sem:
        overrides["__session__"] = sess_sem

    for inst_name, inst_attrs in session.instance_overrides.items():
        sem: dict[str, str] = {}
        for k, v in inst_attrs.items():
            canon = canonicalize_instance_key(k)
            if canon is not None:
                if v.strip() != "":
                    sem[canon] = v
            elif (
                k.startswith("connection:")
                or k.startswith("connection_subtype:")
                or k.startswith("flatfile_")
            ) and v != "":
                sem[k] = v
        sem.update(_file_reader_command(inst_attrs))
        if sem:
            overrides[inst_name] = sem

    return overrides


def _apply_session_overrides(
    mapping: MappingIR,
    session: SessionSpec,
    overrides: dict[str, dict[str, str]],
    *,
    qualify_session_name: bool,
    qualified_session_name: str | None = None,
) -> MappingIR:
    overrides_lower: dict[str, dict[str, str]] = {}
    for k, v in overrides.items():
        if k == "__session__":
            continue
        overrides_lower[k.lower()] = v
        if "." in k:
            overrides_lower.setdefault(k.replace(".", "__").lower(), v)
    raw_lower: dict[str, dict[str, str]] = {}
    for k, v in session.instance_overrides.items():
        raw_lower[k.lower()] = v
        if "." in k:
            raw_lower.setdefault(k.replace(".", "__").lower(), v)
    updated_nodes: list[NodeIR] = []
    for node in mapping.nodes:
        inst_ov = overrides.get(node.instance_name) or overrides_lower.get(
            node.instance_name.lower()
        )
        value_only = (
            value_only_instance_attrs(raw_lower.get(node.instance_name.lower(), {}))
            if node.node_type in ACCOUNTED_NODE_TYPES
            else {}
        )
        if inst_ov or value_only:
            merged_attrs = dict(node.attributes)
            merged_attrs.update(value_only)
            merged_attrs.update(inst_ov or {})
            updated_nodes.append(node.model_copy(update={"attributes": merged_attrs}))
        else:
            updated_nodes.append(node)

    eff_session_name = (
        (qualified_session_name or session.session_name)
        if qualify_session_name
        else mapping.session_name
    )
    return mapping.model_copy(
        update={
            "session_name": eff_session_name,
            "nodes": updated_nodes,
            "session_overrides": overrides,
        }
    )


def normalize_bundles(
    bundles: list[SplitBundle],
    *,
    param_store: ParameterStore | None = None,
    exec_logs: ExecutionLogIndex | None = None,
    param_defaults: dict[str, str] | None = None,
) -> NormalizedCorpus:
    """Normalize split bundles: shortcuts, mapplets, session overrides, params, execution logs."""
    global_folders = _merge_folder_catalogs(bundles)
    diagnostics: list[ConversionDiagnostic] = []
    for bundle in bundles:
        diagnostics.extend(bundle.diagnostics)

    all_workflows: list[WorkflowIR] = []
    for bundle in bundles:
        for wf in bundle.workflows:
            folder_cat = global_folders.get(wf.folder_name)
            if folder_cat and folder_cat.reusable_tasks:
                updated_tasks = []
                changed_wf = False
                for task in wf.tasks:
                    lookup_name = task.task_name or task.instance_name
                    reusable_attrs = (
                        folder_cat.reusable_tasks.get(lookup_name) if task.reusable else None
                    )
                    if reusable_attrs:
                        merged_attrs = {**reusable_attrs, **task.attributes}
                        if merged_attrs != task.attributes:
                            updated_tasks.append(
                                task.model_copy(update={"attributes": merged_attrs})
                            )
                            changed_wf = True
                            continue
                    updated_tasks.append(task)
                if changed_wf:
                    wf = wf.model_copy(update={"tasks": updated_tasks})
            all_workflows.append(wf)
    raw_mappings = [m for bundle in bundles for m in bundle.mappings]

    shortcut_resolved: list[MappingIR] = []
    for mapping in raw_mappings:
        resolved, diags = _resolve_shortcuts_in_mapping(mapping, global_folders)
        shortcut_resolved.append(resolved)
        diagnostics.extend(diags)

    mapplet_caller_mappings: dict[tuple[str, str], set[tuple[str, str]]] = {}
    for mapping in shortcut_resolved:
        m_key = (mapping.folder_name, mapping.mapping_name)
        for node in mapping.nodes:
            if node.node_type == "Mapplet":
                mp_folder = node.attributes.get("mapplet_folder", mapping.folder_name)
                key = (mp_folder, node.transformation_name)
                mapplet_caller_mappings.setdefault(key, set()).add(m_key)
    mapplet_reuse: dict[tuple[str, str], int] = {
        key: len(m_keys) for key, m_keys in mapplet_caller_mappings.items()
    }

    all_mapplets: list[MappletIR] = []
    mapplet_lookup: dict[tuple[str, str], MappletIR] = {}
    for fname, cat in global_folders.items():
        for mp_name, mp in cat.mapplets.items():
            resolved_mp, mp_diags = _resolve_shortcuts_in_mapplet(mp, global_folders)
            diagnostics.extend(mp_diags)
            reuse_cnt = mapplet_reuse.get((fname, mp_name), 0)
            updated_mp = resolved_mp.model_copy(update={"reuse_count": reuse_cnt})
            all_mapplets.append(updated_mp)
            mapplet_lookup[(fname, mp_name)] = updated_mp

    mapplet_resolved: list[MappingIR] = []
    for mapping in shortcut_resolved:
        current = mapping
        reused_names: list[str] = list(current.reused_mapplets)
        for node in list(current.nodes):
            if node.node_type != "Mapplet":
                continue
            mp_folder = node.attributes.get("mapplet_folder", current.folder_name)
            mp_key = (mp_folder, node.transformation_name)
            mp_ir = mapplet_lookup.get(mp_key)
            if mp_ir is None:
                continue
            count = mapplet_reuse.get(mp_key, 1)
            in_cnt = sum(1 for n in mp_ir.nodes if n.node_type == "Input Transformation")
            out_cnt = sum(1 for n in mp_ir.nodes if n.node_type == "Output Transformation")
            if count == 1 and out_cnt == 1 and in_cnt <= 1:
                current = _inline_single_use_mapplet(current, node, mp_ir)
            else:
                boundary_ports = _mapplet_boundary_ports(mp_ir)
                new_nodes = []
                for n in current.nodes:
                    if n.instance_name == node.instance_name:
                        attrs = dict(n.attributes)
                        attrs["mapplet_folder"] = mp_ir.folder_name
                        attrs["mapplet_reuse_count"] = str(count)
                        attrs["mapplet_dbt_candidate"] = (
                            f"int_mplt_{stable_stem(mp_ir.folder_name, mp_ir.mapplet_name)}"
                        )
                        new_nodes.append(
                            n.model_copy(
                                update={
                                    "attributes": attrs,
                                    "ports": [p.model_copy() for p in boundary_ports]
                                    if boundary_ports
                                    else list(n.ports),
                                }
                            )
                        )
                    else:
                        new_nodes.append(n)
                if count >= 2 and mp_ir.mapplet_name not in reused_names:
                    reused_names.append(mp_ir.mapplet_name)
                current = current.model_copy(
                    update={"nodes": new_nodes, "reused_mapplets": reused_names}
                )
        mapplet_resolved.append(current)

    reusable_sessions_by_folder: dict[str, dict[str, set[str]]] = {}
    for fname, cat in global_folders.items():
        smap = reusable_sessions_by_folder.setdefault(fname, {})
        for sess in cat.sessions:
            if sess.workflow_name is None and sess.mapping_name:
                smap.setdefault(sess.session_name, set()).add(sess.mapping_name)

    resolved_workflows: list[WorkflowIR] = []
    for wf in all_workflows:
        folder_reusable = reusable_sessions_by_folder.get(wf.folder_name, {})
        if not folder_reusable:
            resolved_workflows.append(wf)
            continue
        changed = False
        new_tasks = []
        for task in wf.tasks:
            if (
                task.task_type.strip().lower() == "session"
                and not (task.mapping_name or "").strip()
            ):
                candidates = folder_reusable.get(task.session_name or "") or folder_reusable.get(
                    task.instance_name
                )
                if candidates and len(candidates) == 1:
                    new_tasks.append(
                        task.model_copy(update={"mapping_name": next(iter(candidates))})
                    )
                    changed = True
                    continue
            new_tasks.append(task)
        resolved_workflows.append(wf.model_copy(update={"tasks": new_tasks}) if changed else wf)
    all_workflows = resolved_workflows

    wf_registry = NameRegistry(namespace="workflow", case_sensitive=True)
    for idx, wf in enumerate(all_workflows):
        wf_registry.register(
            f"{wf.folder_name}/{wf.workflow_name}",
            f"workflow[{idx}]:{wf.source_file}",
        )

    wf_by_mapping: dict[tuple[str, str], list[tuple[str, str]]] = {}
    wf_by_session: dict[tuple[str, str], list[tuple[str, str]]] = {}
    for wf in all_workflows:
        wf_key = (wf.folder_name, wf.workflow_name)
        for task in wf.tasks:
            if task.mapping_name:
                m_wfs = wf_by_mapping.setdefault((wf.folder_name, task.mapping_name), [])
                if wf_key not in m_wfs:
                    m_wfs.append(wf_key)
            if task.session_name:
                s_wfs = wf_by_session.setdefault((wf.folder_name, task.session_name), [])
                if wf_key not in s_wfs:
                    s_wfs.append(wf_key)

    sessions_by_mapping: dict[tuple[str, str], list[SessionSpec]] = {}
    for fname, cat in global_folders.items():
        for sess in cat.sessions:
            if sess.mapping_name:
                sessions_by_mapping.setdefault((fname, sess.mapping_name), []).append(sess)

    session_merged: list[tuple[MappingIR, tuple[str, str] | None, str | None]] = []
    for mapping in mapplet_resolved:
        matching_sessions = sessions_by_mapping.get((mapping.folder_name, mapping.mapping_name), [])
        if not matching_sessions:
            session_merged.append((mapping, None, None))
            continue

        extracted_raw = [(s, _extract_semantic_overrides(s)) for s in matching_sessions]
        extracted: list[tuple[SessionSpec, dict[str, dict[str, str]]]] = []
        seen_sess_keys: set[tuple[str | None, str, str]] = set()
        for sess, ov in extracted_raw:
            sig = json.dumps(ov, sort_keys=True)
            dedup_key = (sess.workflow_name, sess.session_name, sig)
            if dedup_key not in seen_sess_keys:
                seen_sess_keys.add(dedup_key)
                extracted.append((sess, ov))

        signatures = {json.dumps(ov, sort_keys=True) for _, ov in extracted}

        if len(signatures) <= 1:
            sess, ov = extracted[0]
            merged = _apply_session_overrides(
                mapping,
                sess,
                ov,
                qualify_session_name=False,
            )
            session_merged.append((merged, None, None))
        else:
            sess_names = ", ".join(s.session_name for s, _ in extracted)
            diagnostics.append(
                ConversionDiagnostic.from_code(
                    "INF-ANA-002",
                    source_artifact=mapping.artifact_id,
                    message=(
                        f"Conflicting session overrides across sessions [{sess_names}] "
                        f"for mapping '{mapping.mapping_name}'; "
                        "split into session-qualified variants."
                    ),
                )
            )
            sess_name_counts = Counter(s.session_name for s, _ in extracted)
            for sess, ov in extracted:
                qual_name = (
                    f"{sess.workflow_name}.{sess.session_name}"
                    if sess_name_counts[sess.session_name] > 1 and sess.workflow_name
                    else sess.session_name
                )
                wf_hint = (
                    (mapping.folder_name, sess.workflow_name) if sess.workflow_name else None
                )
                session_merged.append(
                    (
                        _apply_session_overrides(
                            mapping,
                            sess,
                            ov,
                            qualify_session_name=True,
                            qualified_session_name=qual_name,
                        ),
                        wf_hint,
                        sess.session_name,
                    )
                )

    final_mappings: list[MappingIR] = []
    for mapping, wf_hint, raw_session_name in session_merged:
        wf_keys = wf_by_mapping.get((mapping.folder_name, mapping.mapping_name), [])
        eff_sess_lookup = raw_session_name or mapping.session_name
        if wf_hint is not None:
            session_wf_keys = [wf_hint]
        elif eff_sess_lookup:
            session_wf_keys = wf_by_session.get((mapping.folder_name, eff_sess_lookup), [])
        else:
            session_wf_keys = []
        primary_wf_key = (
            (session_wf_keys[-1] if session_wf_keys else None)
            if mapping.session_name
            else (wf_keys[0] if wf_keys else None)
        )
        primary_wf = primary_wf_key[1] if primary_wf_key is not None else None
        lookup_session = eff_sess_lookup
        exec_session_names: list[str] | None = None
        if lookup_session is None:
            matching_sessions = sessions_by_mapping.get(
                (mapping.folder_name, mapping.mapping_name), []
            )
            unique_sessions = list(
                dict.fromkeys(s.session_name for s in matching_sessions if s.session_name)
            )
            if len(unique_sessions) == 1:
                lookup_session = unique_sessions[0]
            elif len(unique_sessions) > 1:
                exec_session_names = unique_sessions

        resolved_params, param_diags = resolve_mapping_params(
            mapping,
            param_store,
            workflow_name=primary_wf,
            session_name=lookup_session,
            param_defaults=param_defaults,
        )
        diagnostics.extend(param_diags)
        current = mapping.model_copy(update={"resolved_params": resolved_params})

        if exec_logs is not None:
            exec_wf_keys = session_wf_keys if mapping.session_name else wf_keys
            exec_wf_names = [wf_name for _, wf_name in exec_wf_keys]
            current, dormant_diag = exec_logs.apply_to_mapping(
                current,
                session_name=lookup_session,
                session_names=exec_session_names,
                workflow_names=exec_wf_names,
            )
            if dormant_diag is not None:
                diagnostics.append(dormant_diag)

        final_mappings.append(current)

    return NormalizedCorpus(
        mappings=final_mappings,
        workflows=all_workflows,
        mapplets=all_mapplets,
        diagnostics=diagnostics,
    )
