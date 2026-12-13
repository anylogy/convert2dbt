"""Complexity scoring rubric and migration routing engine for MappingIR objects."""

from __future__ import annotations

import json
import math
import re
from collections import Counter

from inf2dbt.analyze.graph import MappingGraph, detect_stateful_local_variables
from inf2dbt.models.diagnostics import ConversionDiagnostic
from inf2dbt.models.ir import (
    ComplexityAssessment,
    ComplexityMetrics,
    ComplexityTier,
    MappingIR,
    NodeIR,
    RouteTarget,
)

_STRING_LITERAL_RE = re.compile(r"'(?:''|[^'])*'")
_LINE_COMMENT_RE = re.compile(r"--[^\n]*")
_BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
_FUNC_CALL_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\s*\(")
_UNCONNECTED_LKP_RE = re.compile(r":LKP\.[A-Za-z_][A-Za-z0-9_]*", re.IGNORECASE)

_SQL_NON_FUNCTIONS = {
    "AND",
    "OR",
    "NOT",
    "IN",
    "EXISTS",
    "CASE",
    "WHEN",
    "THEN",
    "ELSE",
    "END",
    "SELECT",
    "FROM",
    "WHERE",
    "ON",
    "AS",
    "BETWEEN",
    "LIKE",
    "IS",
    "VALUES",
    "OVER",
    "PARTITION",
    "ORDER",
    "BY",
    "GROUP",
    "HAVING",
    "UNION",
    "ALL",
    "DISTINCT",
}

_OFFLOAD_MEDIATION_NODE_TYPES = {
    "XML Source Qualifier",
    "Application Source Qualifier",
    "HTTP Transformation",
    "Web Services Consumer",
    "XML Parser",
    "XML Generator",
    "Unstructured Data",
    "Unstructured Data Transformation",
}

_MANUAL_REDESIGN_NODE_TYPES = {
    "Java Transformation": "JAVA_TRANSFORMATION",
    "Custom Transformation": "CUSTOM_TRANSFORMATION",
    "Stored Procedure": "STORED_PROCEDURE",
    "SQL Transformation": "SQL_TRANSFORMATION",
    "Data Masking": "DATA_MASKING_TRANSFORMATION",
    "Data Masking Transformation": "DATA_MASKING_TRANSFORMATION",
}

_BOILERPLATE_ATTR_KEYS = {
    "Tracing Level",
    "Cache Directory",
    "Output is deterministic",
    "Output is repeatable",
    "Is Partitionable",
}


def count_function_calls(expression: str | None) -> int:
    """Count Informatica/SQL function calls in a single expression."""
    if not expression:
        return 0
    cleaned = _BLOCK_COMMENT_RE.sub(" ", expression)
    cleaned = _LINE_COMMENT_RE.sub(" ", cleaned)
    cleaned = _STRING_LITERAL_RE.sub("''", cleaned)
    count = 0
    for match in _FUNC_CALL_RE.finditer(cleaned):
        func_name = match.group(1).upper()
        if func_name not in _SQL_NON_FUNCTIONS:
            count += 1
    return count


def estimate_pruned_tokens(mapping: MappingIR) -> int:
    """Estimate LLM input token count on a pruned view of MappingIR (~3.4 chars/token)."""
    pruned_nodes = []
    for node in mapping.nodes:
        kept_attrs = {
            k: v
            for k, v in node.attributes.items()
            if v != "" and k not in _BOILERPLATE_ATTR_KEYS
        }
        kept_ports = []
        for p in node.ports:
            entry: dict[str, object] = {
                "name": p.name,
                "datatype": p.datatype,
                "port_type": p.port_type,
            }
            if p.expression and p.expression != p.name:
                entry["expression"] = p.expression
            if p.expression_type and p.expression_type != "GENERAL":
                entry["expression_type"] = p.expression_type
            if p.default_value and p.default_value != "ERROR('transformation error')":
                entry["default_value"] = p.default_value
            if p.group_name:
                entry["group_name"] = p.group_name
            kept_ports.append(entry)
        pruned_nodes.append(
            {
                "instance": node.instance_name,
                "type": node.node_type,
                "ports": kept_ports,
                "attributes": kept_attrs,
            }
        )
    pruned_payload = {
        "mapping": mapping.mapping_name,
        "folder": mapping.folder_name,
        "nodes": pruned_nodes,
        "connectors": [
            [c.from_instance, c.from_field, c.to_instance, c.to_field]
            for c in mapping.connectors
        ],
        "variables": [
            {"name": v.name, "datatype": v.datatype, "default": v.default_value}
            for v in mapping.variables
        ],
        "target_load_order": mapping.target_load_order,
    }
    serialized = json.dumps(pruned_payload, separators=(",", ":"), ensure_ascii=False)
    return max(1, math.ceil(len(serialized) / 3.4))


def _has_sql_override(node: NodeIR) -> bool:
    for key in ("Sql Query", "User Defined Join", "Lookup Sql Override"):
        if node.attributes.get(key, "").strip():
            return True
    return False


def _is_fixed_width_node(node: NodeIR) -> bool:
    if node.node_type not in ("Source Definition", "Target Definition"):
        return False
    db_type = node.attributes.get("database_type", "").strip().upper()
    if db_type == "VSAM":
        return True
    delimited = node.attributes.get("flatfile_delimited", "").strip().upper()
    if delimited == "NO":
        return True
    return False


def assess_mapping(
    mapping: MappingIR,
    *,
    max_tokens: int = 16000,
    shared_sequences: set[str] | None = None,
) -> tuple[ComplexityAssessment, list[ConversionDiagnostic]]:
    """Score a single MappingIR against the complexity rubric and routing matrix."""
    diagnostics: list[ConversionDiagnostic] = []
    graph = MappingGraph.from_mapping(mapping)
    _, has_cycle = graph.topological_order()
    fan_out = graph.fan_out_nodes()
    stateful_vars = detect_stateful_local_variables(mapping)

    source_count = 0
    target_count = 0
    transformation_count = 0
    joiner_count = 0
    lookup_count = 0
    function_call_count = 0
    dense_expression_count = 0

    has_router = False
    has_union = False
    has_rank = False
    has_sql_override = False
    has_update_strategy = False
    has_dynamic_lookup = False
    has_multi_match_any = False
    has_shared_sequence = False
    has_unconnected_lookup = False
    has_normalizer = False
    has_transaction_control = False
    has_fixed_width = False
    has_xml_http_mediation = False
    manual_triggers: list[str] = []

    shared_seq_lower = {s.lower() for s in (shared_sequences or set())}

    sess_meta = mapping.session_overrides.get("__session__", {})
    if sess_meta.get("Treat source rows as", "").strip().lower() == "data driven":
        has_update_strategy = True

    for node in mapping.nodes:
        ntype = node.node_type
        if ntype == "Source Definition":
            source_count += 1
            if _is_fixed_width_node(node):
                has_fixed_width = True
            continue
        if ntype == "Target Definition":
            target_count += 1
            if _is_fixed_width_node(node):
                has_fixed_width = True
            continue

        transformation_count += 1

        if ntype == "Joiner":
            joiner_count += 1
        elif ntype == "Lookup Procedure":
            lookup_count += 1
            if node.attributes.get("Dynamic Lookup Cache", "").strip().upper() == "YES":
                has_dynamic_lookup = True
            match_policy = node.attributes.get(
                "Lookup policy on multiple match", ""
            ).strip().lower()
            if match_policy == "use any value":
                has_multi_match_any = True
                diagnostics.append(
                    ConversionDiagnostic.from_code(
                        "INF-GEN-004",
                        source_artifact=mapping.artifact_id,
                        node_name=node.instance_name,
                        message=(
                            f"Lookup '{node.instance_name}' uses non-deterministic "
                            "'Use Any Value' multiple-match policy; explicit tie-breaker required."
                        ),
                    )
                )
        elif ntype == "Router":
            has_router = True
        elif ntype in ("Union", "Union Transformation"):
            has_union = True
        elif ntype == "Rank":
            has_rank = True
        elif ntype == "Update Strategy":
            has_update_strategy = True
        elif ntype == "Normalizer":
            has_normalizer = True
        elif ntype == "Transaction Control":
            has_transaction_control = True
        elif ntype in ("Sequence", "Sequence Generator"):
            if node.reusable or node.transformation_name.lower() in shared_seq_lower:
                has_shared_sequence = True
                diagnostics.append(
                    ConversionDiagnostic.from_code(
                        "INF-GEN-005",
                        source_artifact=mapping.artifact_id,
                        node_name=node.instance_name,
                        message=(
                            f"Shared/reusable Sequence Generator '{node.transformation_name}' "
                            "carries cross-pipeline surrogate key collision risk."
                        ),
                    )
                )
        elif ntype in _OFFLOAD_MEDIATION_NODE_TYPES:
            has_xml_http_mediation = True
        elif ntype in _MANUAL_REDESIGN_NODE_TYPES:
            trig = _MANUAL_REDESIGN_NODE_TYPES[ntype]
            if trig not in manual_triggers:
                manual_triggers.append(trig)
            diagnostics.append(
                ConversionDiagnostic.from_code(
                    "INF-GEN-001",
                    source_artifact=mapping.artifact_id,
                    node_name=node.instance_name,
                    message=(
                        f"Unsupported procedural transformation '{ntype}' "
                        f"('{node.instance_name}') requires manual redesign or offload."
                    ),
                )
            )

        if _has_sql_override(node):
            has_sql_override = True

        exprs_to_scan: list[str] = []
        for port in node.ports:
            if port.expression and port.expression.strip() != port.name:
                exprs_to_scan.append(port.expression)
        for attr_key, attr_val in node.attributes.items():
            if not attr_val:
                continue
            is_expr_attr = attr_key in (
                "Filter Condition",
                "Update Strategy Expression",
            ) or attr_key.startswith("group_expression:")
            if is_expr_attr:
                exprs_to_scan.append(attr_val)

        for expr in exprs_to_scan:
            calls = count_function_calls(expr)
            function_call_count += calls
            if calls >= 5:
                dense_expression_count += 1
            if _UNCONNECTED_LKP_RE.search(expr):
                has_unconnected_lookup = True

    if stateful_vars:
        var_desc = ", ".join(f"{inst}.{var}" for inst, var in stateful_vars[:5])
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-003",
                source_artifact=mapping.artifact_id,
                node_name=stateful_vars[0][0],
                message=(
                    f"Detected {len(stateful_vars)} stateful prior-row LOCAL VARIABLE port(s) "
                    f"({var_desc}); escalate for SQL window-function refactor."
                ),
            )
        )

    is_extreme_expr = dense_expression_count > 7
    is_very_complex_expr = (not is_extreme_expr) and (
        function_call_count >= 20 or (5 <= dense_expression_count <= 7)
    )
    is_complex_expr = (not is_extreme_expr) and (not is_very_complex_expr) and (
        function_call_count >= 10 or (2 <= dense_expression_count <= 4)
    )

    medium_triggers: list[str] = []
    if source_count > 1:
        medium_triggers.append("MULTI_SOURCE")
    if target_count > 1:
        medium_triggers.append("MULTI_TARGET")
    if joiner_count >= 1:
        medium_triggers.append("JOINER")
    if 2 <= lookup_count <= 5:
        medium_triggers.append("LOOKUPS_2_TO_5")
    if 10 <= transformation_count <= 19:
        medium_triggers.append("NODES_10_TO_19")
    if is_complex_expr:
        medium_triggers.append("COMPLEX_EXPRESSIONS")
    if has_router:
        medium_triggers.append("ROUTER")
    if has_union:
        medium_triggers.append("UNION")
    if has_rank:
        medium_triggers.append("RANK")
    if has_sql_override:
        medium_triggers.append("SESSION_SQL_OVERRIDE")

    high_triggers: list[str] = []
    if len(medium_triggers) >= 3:
        high_triggers.append("THREE_PLUS_MEDIUM_TRIGGERS")
    if 20 <= transformation_count < 50:
        high_triggers.append("NODES_20_PLUS")
    if 6 <= lookup_count <= 14:
        high_triggers.append("LOOKUPS_6_TO_14")
    if is_very_complex_expr:
        high_triggers.append("VERY_COMPLEX_EXPRESSIONS")
    if has_update_strategy:
        high_triggers.append("UPDATE_STRATEGY")
    if has_dynamic_lookup:
        high_triggers.append("DYNAMIC_LOOKUP")
    if has_multi_match_any:
        high_triggers.append("MULTI_MATCH_ANY_VALUE")
    if has_shared_sequence:
        high_triggers.append("SHARED_SEQUENCE_GENERATOR")
    if has_unconnected_lookup:
        high_triggers.append("UNCONNECTED_LOOKUP")
    if stateful_vars:
        high_triggers.append("STATEFUL_LOCAL_VARIABLE")
    if has_normalizer:
        high_triggers.append("NORMALIZER")
    if has_transaction_control:
        high_triggers.append("TRANSACTION_CONTROL")

    very_high_triggers: list[str] = []
    if len(high_triggers) >= 3:
        very_high_triggers.append("THREE_PLUS_HIGH_TRIGGERS")
    if transformation_count >= 50:
        very_high_triggers.append("NODES_50_PLUS")
    if lookup_count >= 15:
        very_high_triggers.append("LOOKUPS_15_PLUS")
    if is_extreme_expr:
        very_high_triggers.append("EXTREME_EXPRESSIONS")

    offload_triggers: list[str] = []
    if has_fixed_width:
        offload_triggers.append("FIXED_WIDTH_FLAT_FILE")
    if has_xml_http_mediation:
        offload_triggers.append("XML_OR_HTTP_MEDIATION")

    complexity: ComplexityTier = "LOW"
    if very_high_triggers or offload_triggers or manual_triggers:
        complexity = "VERY_HIGH"
    elif high_triggers:
        complexity = "HIGH"
    elif medium_triggers:
        complexity = "MEDIUM"

    all_triggers: list[str] = []
    if mapping.activity_status == "DORMANT":
        route: RouteTarget = "SKIP_DORMANT"
        all_triggers.append("ZERO_RUNS_12M")
    elif offload_triggers:
        route = "OFFLOAD_ETL"
        all_triggers.extend(offload_triggers)
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-ANA-003",
                source_artifact=mapping.artifact_id,
                message=(
                    f"Mapping '{mapping.mapping_name}' routed to OFFLOAD_ETL "
                    f"due to {', '.join(offload_triggers)}."
                ),
            )
        )
    elif manual_triggers:
        route = "MANUAL_REDESIGN"
        all_triggers.extend(manual_triggers)
    elif complexity in ("HIGH", "VERY_HIGH"):
        route = "HYBRID_LLM"
    else:
        route = "DETERMINISTIC"

    if mapping.activity_status != "DORMANT":
        for group in (very_high_triggers, high_triggers, medium_triggers):
            for trig in group:
                if trig not in all_triggers:
                    all_triggers.append(trig)

    token_estimate = estimate_pruned_tokens(mapping)
    exceeds_budget = token_estimate > max_tokens
    if exceeds_budget:
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-ANA-001",
                source_artifact=mapping.artifact_id,
                message=(
                    f"Pruned IR token estimate ({token_estimate}) exceeds "
                    f"max_tokens ({max_tokens}); topological subgraph chunking required."
                ),
            )
        )

    metrics = ComplexityMetrics(
        source_count=source_count,
        target_count=target_count,
        transformation_count=transformation_count,
        joiner_count=joiner_count,
        lookup_count=lookup_count,
        function_call_count=function_call_count,
        dense_expression_count=dense_expression_count,
        stateful_variable_count=len(stateful_vars),
        has_cycle=has_cycle,
        fan_out_count=len(fan_out),
    )

    assessment = ComplexityAssessment(
        artifact_id=mapping.artifact_id,
        folder_name=mapping.folder_name,
        mapping_name=mapping.mapping_name,
        session_name=mapping.session_name,
        activity_status=mapping.activity_status,
        complexity=complexity,
        route=route,
        triggers=all_triggers,
        token_estimate=token_estimate,
        exceeds_token_budget=exceeds_budget,
        metrics=metrics,
        execution_count_12m=mapping.execution_count_12m,
        last_executed_at=mapping.last_executed_at,
    )
    return assessment, diagnostics


def assess_corpus(
    mappings: list[MappingIR],
    *,
    max_tokens: int = 16000,
) -> tuple[list[ComplexityAssessment], list[ConversionDiagnostic]]:
    """Assess a list of MappingIR objects, detecting cross-mapping shared sequences."""
    seq_usage: Counter[str] = Counter()
    for mapping in mappings:
        seen_in_mapping: set[str] = set()
        for node in mapping.nodes:
            if node.node_type in ("Sequence", "Sequence Generator"):
                key = node.transformation_name.lower()
                if key not in seen_in_mapping:
                    seen_in_mapping.add(key)
                    seq_usage[key] += 1

    shared_sequences = {name for name, cnt in seq_usage.items() if cnt >= 2}

    assessments: list[ComplexityAssessment] = []
    diagnostics: list[ConversionDiagnostic] = []
    for mapping in mappings:
        assessment, diags = assess_mapping(
            mapping,
            max_tokens=max_tokens,
            shared_sequences=shared_sequences,
        )
        assessments.append(assessment)
        diagnostics.extend(diags)

    return assessments, diagnostics
