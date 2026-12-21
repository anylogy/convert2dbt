"""IR pruning, reversible literal redaction, token counting, and topological subgraph chunking."""

from __future__ import annotations

import functools
import json
import math
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from odi2dbt.analyze.graph import build_component_graph
from odi2dbt.core.redaction import LiteralRedactor as SharedLiteralRedactor
from odi2dbt.core.redaction import format_leak_counts, redact_secrets, unmasked_literal_counts
from odi2dbt.models.diagnostics import ConversionDiagnostic
from odi2dbt.models.ir import MappingIR

_TIKTOKEN_ENCODING = "o200k_base"
# Precomputed tiktoken cache filename for the o200k_base.tiktoken encoding blob.
_TIKTOKEN_CACHE_KEY = "fb374d419588a4632f3f557e76b4b70aebbca790"


@functools.lru_cache(maxsize=1)
def _offline_encoder() -> Any:
    """Return a tiktoken encoder only if its file is already in $TIKTOKEN_CACHE_DIR.

    tiktoken downloads missing encodings from the internet; in an air gap that would hang or
    leak, so without a pre-seeded cache the conservative character heuristic is used.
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


def estimate_tokens(text: str) -> int:
    """Count tokens with a pre-cached tiktoken encoder, else a conservative estimate."""
    if not text:
        return 0
    enc = _offline_encoder()
    if enc is not None:
        return len(enc.encode(text))
    return max(1, math.ceil(len(text) / 3.0))


class LiteralRedactor(SharedLiteralRedactor):
    """Reversible literal masker for odi2dbt prompts; tokens look like __ODI_LIT_001__."""

    def __init__(self) -> None:
        super().__init__(token_prefix="ODI")


def find_sensitive_literals(text: str) -> list[str]:
    """Kinds of unmasked data literals and credential or PII shapes (values never returned)."""
    return sorted(unmasked_literal_counts(text or ""))


def find_sensitive_literal_counts(text: str) -> dict[str, int]:
    """Return {kind: count} of unmasked literals and shapes (values are never returned)."""
    return unmasked_literal_counts(text or "")


def scrub_pii_for_diagnostics(text: str) -> str:
    """Replace credential and PII shapes in diagnostic or error text irreversibly."""
    return redact_secrets(text)


def detect_unredacted_sensitive_literals(
    text: str, *, source_artifact: str = "-"
) -> list[ConversionDiagnostic]:
    """ODI-SEC-002 when text still carries anything LiteralRedactor would mask."""
    counts = find_sensitive_literal_counts(text)
    if not counts:
        return []
    total = sum(counts.values())
    return [
        ConversionDiagnostic.from_code(
            "ODI-SEC-002",
            source_artifact=source_artifact,
            message=(
                f"Detected {total} unredacted sensitive literal(s) in the LLM prompt payload "
                f"({format_leak_counts(counts)}); the request is blocked (keep --redact-literals on)."
            ),
        )
    ]


def prune_mapping_ir(mapping: MappingIR, *, redactor: LiteralRedactor | None = None) -> dict[str, Any]:
    """Produce a compact IR dictionary preserving SQL & KM semantics, literals redacted."""

    def _text(value: str | None) -> str | None:
        return redactor.redact_text(value) if (redactor and value) else value

    pruned: dict[str, Any] = {
        "mapping_name": mapping.mapping_name,
        "package_name": mapping.package_name,
        "folder_name": mapping.folder_name,
        "source_technologies": mapping.source_technologies,
        "target_technologies": mapping.target_technologies,
        "resolved_vars": {
            k: (redactor.redact_value(str(v)) if redactor else v) for k, v in mapping.resolved_vars.items()
        },
        "components": [],
        "connections": [
            f"{c.from_comp}.{c.from_cp} -> {c.to_comp}.{c.to_cp}" for c in mapping.connections
        ],
    }
    for comp in mapping.components:
        c_dict: dict[str, Any] = {
            "name": comp.name,
            "type": comp.comp_type,
            "role": comp.role,
            "table": comp.table_name,
            "model": comp.model_name,
            "technology": comp.technology,
        }
        if comp.properties:
            c_dict["properties"] = (
                redactor.redact_obj(comp.properties) if redactor else dict(comp.properties)
            )
        if comp.knowledge_modules:
            c_dict["kms"] = [
                {
                    "type": km.km_type,
                    "name": km.name,
                    "integration_type": km.integration_type,
                    "options": (
                        redactor.redact_obj(km.options) if redactor else dict(km.options)
                    ),
                }
                for km in comp.knowledge_modules
            ]
        if comp.constraints:
            c_dict["constraints"] = redactor.redact_obj(comp.constraints) if redactor else comp.constraints
        c_dict["attributes"] = [
            {
                "name": a.name,
                "datatype": a.datatype,
                "nullable": a.nullable,
                "is_pk": a.is_pk,
                "scd": a.scd_behavior,
                "expr": _text(a.expression),
                "refs": a.expr_refs or None,
            }
            for a in comp.attributes
        ]
        pruned["components"].append(c_dict)
    return pruned


@dataclass
class ChunkedIR:
    chunks: list[dict[str, Any]]
    estimated_tokens: int
    was_chunked: bool
    over_budget: bool = False
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)


def chunk_mapping_ir(
    mapping: MappingIR,
    *,
    max_input_tokens: int = 12000,
    redactor: LiteralRedactor | None = None,
) -> ChunkedIR:
    """Prune MappingIR and topologically partition components when over the token budget.

    Any IR over the budget is partitioned (also with one or two components); a chunk that
    still exceeds the budget sets over_budget. Callers must not send a partial IR as if it
    were complete.
    """
    pruned = prune_mapping_ir(mapping, redactor=redactor)
    est = estimate_tokens(json.dumps(pruned, separators=(",", ":")))
    if est <= max_input_tokens:
        return ChunkedIR(chunks=[pruned], estimated_tokens=est, was_chunked=False)

    graph = build_component_graph(mapping)
    comps_by_name = {c["name"]: c for c in pruned["components"]}
    ordered = [comps_by_name[n] for n in graph.topo_order if n in comps_by_name]
    ordered += [c for c in pruned["components"] if c not in ordered]

    chunks: list[dict[str, Any]] = []
    cur: list[dict[str, Any]] = []
    base_tokens = estimate_tokens(
        json.dumps({k: v for k, v in pruned.items() if k != "components"}, separators=(",", ":"))
    )
    cur_tokens = base_tokens
    over_budget = base_tokens > max_input_tokens
    for comp in ordered:
        c_tok = estimate_tokens(json.dumps(comp, separators=(",", ":")))
        if base_tokens + c_tok > max_input_tokens:
            over_budget = True
        if cur and cur_tokens + c_tok > max_input_tokens:
            chunks.append({**pruned, "components": cur, "chunk_index": len(chunks) + 1})
            cur = []
            cur_tokens = base_tokens
        cur.append(comp)
        cur_tokens += c_tok
    if cur or not chunks:
        chunks.append({**pruned, "components": cur, "chunk_index": len(chunks) + 1})

    diag = ConversionDiagnostic.from_code(
        "ODI-ANA-001",
        source_artifact=mapping.artifact_id,
        message=(
            f"Pruned IR (~{est} tokens) exceeded max_input_tokens={max_input_tokens}; "
            f"topologically partitioned into {len(chunks)} chunk(s)"
            + (" and at least one component alone exceeds the budget." if over_budget else ".")
        ),
    )
    return ChunkedIR(
        chunks=chunks, estimated_tokens=est, was_chunked=True, over_budget=over_budget, diagnostics=[diag]
    )
