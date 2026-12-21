"""IR pruning, reversible literal redaction, token counting, and topological subgraph chunking."""

from __future__ import annotations

import functools
import json
import math
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from inf2dbt.analyze.graph import MappingGraph
from inf2dbt.core.redaction import LiteralRedactor as SharedLiteralRedactor
from inf2dbt.core.redaction import redact_secrets, unmasked_literal_counts
from inf2dbt.models.diagnostics import ConversionDiagnostic
from inf2dbt.models.ir import MappingIR, NodeIR

_BOILERPLATE_ATTR_KEYS = {
    "Tracing Level",
    "Cache Directory",
    "Output is deterministic",
    "Output is repeatable",
    "Is Partitionable",
    "X",
    "Y",
    "DISPLAYWIDTH",
    "PICTURETEXT",
}

_BOUNDARY_NODE_TYPES = {"Router", "Union", "Union Transformation", "Aggregator"}


_TIKTOKEN_ENCODING = "o200k_base"
# Precomputed tiktoken cache filename for the o200k_base.tiktoken encoding blob.
_TIKTOKEN_CACHE_KEY = "fb374d419588a4632f3f557e76b4b70aebbca790"


@functools.lru_cache(maxsize=1)
def _offline_encoder() -> Any:
    """Return a tiktoken encoder only if its file is already in $TIKTOKEN_CACHE_DIR.

    tiktoken downloads missing encodings from the internet; in an air gap that would hang
    or leak, so without a pre-seeded cache the character heuristic is used instead.
    """
    cache_dir = os.environ.get("TIKTOKEN_CACHE_DIR")
    if not cache_dir:
        return None
    if not (Path(cache_dir) / _TIKTOKEN_CACHE_KEY).is_file():
        return None
    try:
        import tiktoken

        return tiktoken.get_encoding(_TIKTOKEN_ENCODING)
    except Exception:
        return None


def count_tokens(text: str) -> int:
    """Count tokens with a pre-cached tiktoken encoder, else a conservative estimate."""
    if not text:
        return 0
    enc = _offline_encoder()
    if enc is not None:
        return len(enc.encode(text))
    return max(1, math.ceil(len(text) / 3.0))


def detect_sensitive_literals(text: str) -> list[str]:
    """Kinds of unmasked data literals and credential or PII shapes in text (never values)."""
    return sorted(unmasked_literal_counts(text or ""))


def detect_sensitive_literal_counts(text: str) -> dict[str, int]:
    """Return {kind: count} for unmasked literals and shapes (values are never returned)."""
    return unmasked_literal_counts(text or "")


def scrub_pii_for_diagnostics(text: str) -> str:
    """Replace credential and PII shapes in diagnostic or error text irreversibly."""
    return redact_secrets(text)


class LiteralRedactor(SharedLiteralRedactor):
    """Reversible literal masker for inf2dbt prompts; tokens look like __INF_LIT_001__."""

    def __init__(self) -> None:
        super().__init__(token_prefix="INF")


@dataclass
class IrChunk:
    chunk_id: str
    mapping_name: str
    folder_name: str
    node_names: list[str]
    pruned_ir: dict[str, Any]
    token_count: int
    upstream_contracts: dict[str, list[str]] = field(default_factory=dict)


@dataclass
class TokenBudgetResult:
    mapping_name: str
    total_tokens: int
    max_input_tokens: int
    was_chunked: bool
    chunks: list[IrChunk] = field(default_factory=list)
    redactor: LiteralRedactor = field(default_factory=LiteralRedactor)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)


def _select_subgraph_nodes(mapping: MappingIR, subgraph: str) -> set[str]:
    """Select the ancestor subgraph feeding a named target/node (or exact node if leaf)."""
    graph = MappingGraph.from_mapping(mapping)
    node_by_lower = {n.instance_name.lower(): n.instance_name for n in mapping.nodes}
    target_key = node_by_lower.get(subgraph.strip().lower())
    if target_key is None:
        for n in mapping.nodes:
            if n.transformation_name.lower() == subgraph.strip().lower():
                target_key = n.instance_name
                break
    if target_key is None:
        raise ValueError(
            f"Subgraph node '{subgraph}' not found in mapping '{mapping.mapping_name}'."
        )

    selected: set[str] = {target_key}
    stack = [target_key]
    while stack:
        cur = stack.pop()
        for up in graph.incoming.get(cur, set()):
            if up not in selected:
                selected.add(up)
                stack.append(up)
    return selected


def prune_mapping_ir(
    mapping: MappingIR,
    *,
    node_subset: set[str] | None = None,
    subgraph: str | None = None,
    redactor: LiteralRedactor | None = None,
    keep_unconnected_ports: bool = False,
) -> dict[str, Any]:
    """Prune noise, boilerplate defaults, and unconnected ports from MappingIR."""
    allowed_nodes = set(node_subset) if node_subset is not None else None
    if subgraph is not None:
        sub_nodes = _select_subgraph_nodes(mapping, subgraph)
        allowed_nodes = sub_nodes if allowed_nodes is None else (allowed_nodes & sub_nodes)

    active_connectors = [
        c
        for c in mapping.connectors
        if allowed_nodes is None
        or (c.from_instance in allowed_nodes and c.to_instance in allowed_nodes)
    ]

    connected_ports: set[tuple[str, str]] = set()
    for c in mapping.connectors:
        connected_ports.add((c.from_instance, c.from_field))
        connected_ports.add((c.to_instance, c.to_field))

    pruned_nodes: list[dict[str, Any]] = []
    for node in mapping.nodes:
        if allowed_nodes is not None and node.instance_name not in allowed_nodes:
            continue

        expr_blob = " ".join(
            [*(p.expression or "" for p in node.ports), *node.attributes.values()]
        ).lower()

        kept_attrs = {
            k: v
            for k, v in node.attributes.items()
            if v != "" and k not in _BOILERPLATE_ATTR_KEYS
        }

        kept_ports: list[dict[str, Any]] = []
        is_target = node.node_type == "Target Definition"
        for p in node.ports:
            is_connected = (node.instance_name, p.name) in connected_ports
            is_local_var = p.port_type == "LOCAL VARIABLE"
            has_custom_expr = bool(p.expression and p.expression.strip() != p.name)
            referenced_locally = p.name.lower() in expr_blob
            if (
                not keep_unconnected_ports
                and not is_target
                and not is_connected
                and not is_local_var
                and not has_custom_expr
                and not referenced_locally
            ):
                continue

            entry: dict[str, Any] = {
                "name": p.name,
                "datatype": p.datatype,
                "port_type": p.port_type,
            }
            if p.raw_port_type:
                entry["raw_port_type"] = p.raw_port_type
            if p.master_port:
                entry["master_port"] = True
            if p.rank_port:
                entry["rank_port"] = True
            if p.sort_key:
                entry["sort_key"] = True
            if p.sort_direction:
                entry["sort_direction"] = p.sort_direction
            if p.field_attributes:
                entry["field_attributes"] = dict(p.field_attributes)
            if p.expression and p.expression.strip() != p.name:
                entry["expression"] = p.expression
            if p.expression_type and p.expression_type != "GENERAL":
                entry["expression_type"] = p.expression_type
            if (
                p.default_value
                and p.default_value.strip().lower().replace(" ", "")
                != "error('transformationerror')"
            ):
                entry["default_value"] = p.default_value
            if p.group_name:
                entry["group_name"] = p.group_name
            if p.key_type and p.key_type.upper() != "NOT A KEY":
                entry["key_type"] = p.key_type
            if p.nullable and p.nullable.upper() == "NOTNULL":
                entry["nullable"] = p.nullable
            kept_ports.append(entry)

        node_dict: dict[str, Any] = {
            "instance": node.instance_name,
            "type": node.node_type,
            "ports": kept_ports,
        }
        if node.transformation_name != node.instance_name:
            node_dict["transformation"] = node.transformation_name
        if node.reusable:
            node_dict["reusable"] = True
        if kept_attrs:
            node_dict["attributes"] = kept_attrs
        if node.associated_sources:
            node_dict["associated_sources"] = list(node.associated_sources)
        pruned_nodes.append(node_dict)

    payload: dict[str, Any] = {
        "mapping": mapping.mapping_name,
        "folder": mapping.folder_name,
        "source_db_types": list(mapping.source_db_types),
        "nodes": pruned_nodes,
        "connectors": [
            f"{c.from_instance}.{c.from_field}->{c.to_instance}.{c.to_field}"
            for c in active_connectors
        ],
    }
    if mapping.variables:
        payload["variables"] = [
            {
                "name": v.name,
                "datatype": v.datatype,
                "default": (
                    redactor.redact_value(v.default_value)
                    if redactor is not None and v.default_value
                    else (v.default_value or "")
                ),
            }
            for v in mapping.variables
        ]
    if mapping.target_load_order:
        payload["target_load_order"] = list(mapping.target_load_order)
    if mapping.resolved_params:
        payload["resolved_params"] = {
            k: (redactor.redact_value(str(v)) if redactor is not None else v)
            for k, v in mapping.resolved_params.items()
        }

    if redactor is not None:
        payload = redactor.redact_obj(payload)
    return payload


def _upstream_output_contracts(
    mapping: MappingIR,
    chunk_nodes: set[str],
) -> dict[str, list[str]]:
    """Compute exact upstream CTE output column contracts entering a downstream chunk."""
    contracts: dict[str, list[str]] = {}
    for conn in mapping.connectors:
        if conn.to_instance in chunk_nodes and conn.from_instance not in chunk_nodes:
            cols = contracts.setdefault(conn.from_instance, [])
            if conn.from_field not in cols:
                cols.append(conn.from_field)
    return contracts


def _partition_topologically(
    mapping: MappingIR,
    topo_order: list[str],
    nodes_by_name: dict[str, NodeIR],
    *,
    max_input_tokens: int,
    redactor: LiteralRedactor | None,
) -> list[list[str]]:
    """Split topo_order at natural dbt boundaries or token-budget watermarks."""
    targets = [n.instance_name for n in mapping.nodes if n.node_type == "Target Definition"]
    if len(targets) >= 2:
        graph = MappingGraph.from_mapping(mapping)
        branch_groups: list[list[str]] = []
        for tgt in targets:
            anc = {tgt}
            stack = [tgt]
            while stack:
                cur = stack.pop()
                for up in graph.incoming.get(cur, set()):
                    if up not in anc:
                        anc.add(up)
                        stack.append(up)
            ordered_branch = [n for n in topo_order if n in anc]
            if ordered_branch:
                branch_groups.append(ordered_branch)
        final_groups: list[list[str]] = []
        for grp in branch_groups:
            pruned = prune_mapping_ir(mapping, node_subset=set(grp), redactor=redactor)
            toks = count_tokens(json.dumps(pruned, separators=(",", ":"), ensure_ascii=False))
            if toks <= max_input_tokens or len(grp) <= 1:
                final_groups.append(grp)
            else:
                final_groups.extend(
                    _slice_linear_order(
                        mapping,
                        grp,
                        nodes_by_name,
                        max_input_tokens=max_input_tokens,
                        redactor=redactor,
                    )
                )
        return final_groups

    return _slice_linear_order(
        mapping, topo_order, nodes_by_name, max_input_tokens=max_input_tokens, redactor=redactor
    )


def _slice_linear_order(
    mapping: MappingIR,
    ordered_nodes: list[str],
    nodes_by_name: dict[str, NodeIR],
    *,
    max_input_tokens: int,
    redactor: LiteralRedactor | None,
) -> list[list[str]]:
    chunks: list[list[str]] = []
    current: list[str] = []

    for inst in ordered_nodes:
        candidate = [*current, inst]
        pruned = prune_mapping_ir(mapping, node_subset=set(candidate), redactor=redactor)
        toks = count_tokens(json.dumps(pruned, separators=(",", ":"), ensure_ascii=False))

        if current and toks > max_input_tokens:
            chunks.append(current)
            current = [inst]
            continue

        current = candidate
        node = nodes_by_name.get(inst)
        if (
            node is not None
            and node.node_type in _BOUNDARY_NODE_TYPES
            and toks >= int(max_input_tokens * 0.6)
        ):
            chunks.append(current)
            current = []

    if current:
        chunks.append(current)
    return chunks


def chunk_mapping_ir(
    mapping: MappingIR,
    *,
    max_input_tokens: int = 16000,
    redact_literals: bool = False,
    subgraph: str | None = None,
) -> TokenBudgetResult:
    """Prune, optionally redact, count tokens, and topologically chunk MappingIR if oversized."""
    redactor = LiteralRedactor()
    active_redactor = redactor if redact_literals else None

    full_pruned = prune_mapping_ir(
        mapping,
        subgraph=subgraph,
        redactor=active_redactor,
    )
    full_json = json.dumps(full_pruned, separators=(",", ":"), ensure_ascii=False)
    total_tokens = count_tokens(full_json)

    if total_tokens <= max_input_tokens:
        chunk = IrChunk(
            chunk_id=f"{mapping.mapping_name}__chunk_1",
            mapping_name=mapping.mapping_name,
            folder_name=mapping.folder_name,
            node_names=[n["instance"] for n in full_pruned["nodes"]],
            pruned_ir=full_pruned,
            token_count=total_tokens,
            upstream_contracts={},
        )
        return TokenBudgetResult(
            mapping_name=mapping.mapping_name,
            total_tokens=total_tokens,
            max_input_tokens=max_input_tokens,
            was_chunked=False,
            chunks=[chunk],
            redactor=redactor,
            diagnostics=[],
        )

    graph = MappingGraph.from_mapping(mapping)
    topo_order, _ = graph.topological_order()
    if subgraph is not None:
        allowed = _select_subgraph_nodes(mapping, subgraph)
        topo_order = [n for n in topo_order if n in allowed]

    nodes_by_name = {n.instance_name: n for n in mapping.nodes}
    partitions = _partition_topologically(
        mapping,
        topo_order,
        nodes_by_name,
        max_input_tokens=max_input_tokens,
        redactor=active_redactor,
    )

    chunks: list[IrChunk] = []
    for idx, node_list in enumerate(partitions, start=1):
        sub_pruned = prune_mapping_ir(
            mapping,
            node_subset=set(node_list),
            redactor=active_redactor,
        )
        sub_json = json.dumps(sub_pruned, separators=(",", ":"), ensure_ascii=False)
        contracts = _upstream_output_contracts(mapping, set(node_list))
        chunks.append(
            IrChunk(
                chunk_id=f"{mapping.mapping_name}__chunk_{idx}",
                mapping_name=mapping.mapping_name,
                folder_name=mapping.folder_name,
                node_names=node_list,
                pruned_ir=sub_pruned,
                token_count=count_tokens(sub_json),
                upstream_contracts=contracts,
            )
        )

    diag = ConversionDiagnostic.from_code(
        "INF-ANA-001",
        source_artifact=mapping.artifact_id,
        message=(
            f"Pruned IR ({total_tokens} tokens) exceeded max_input_tokens ({max_input_tokens}); "
            f"split topologically into {len(chunks)} subgraph chunk(s)."
        ),
    )
    return TokenBudgetResult(
        mapping_name=mapping.mapping_name,
        total_tokens=total_tokens,
        max_input_tokens=max_input_tokens,
        was_chunked=True,
        chunks=chunks,
        redactor=redactor,
        diagnostics=[diag],
    )
