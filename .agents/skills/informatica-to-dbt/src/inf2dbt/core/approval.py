"""Proposal approval sealing, signature verification, and guarded proposal persistence.

Unified proposal status semantics (inf2dbt + odi2dbt):
- ``PROPOSED``: unreviewed (refused by ``convert``).
- ``MODIFIED``: edited after generation, pending re-approval (refused by ``convert``).
- ``APPROVED``: sealed with ``source_sha256`` + ``ir_sha256`` + ``plan_sha256`` +
  ``overrides_sha256`` and signed by a person (``approval_signature``, an SSH signature over
  the approval request in namespace ``2dbt-approval``). ``convert`` allows it ONLY when every
  seal matches and the signature verifies against the operator's ``allowed_signers`` (#72).
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import yaml

from inf2dbt.core.human_signature import (
    APPROVAL_NAMESPACE,
    TOOL_NAME,
    SignatureError,
    TrustAnchor,
    canonical_payload,
    text_sha256,
    verify_signature,
)
from inf2dbt.core.io_safety import atomic_write_text
from inf2dbt.core.naming import NameRegistry, stable_stem
from inf2dbt.core.strict_yaml import load_yaml_strict
from inf2dbt.models.config import OverridesConfig
from inf2dbt.models.ir import MappingIR, MappletIR, WorkflowIR
from inf2dbt.models.proposal import HierarchyProposal

REVIEWED_STATUSES: frozenset[str] = frozenset({"APPROVED", "MODIFIED"})

_PLAN_EXCLUDED_FIELDS: frozenset[str] = frozenset(
    {
        "approval_status",
        "source_sha256",
        "ir_sha256",
        "plan_sha256",
        "overrides_sha256",
        "approved_by",
        "approved_at",
        "approval_note",
        "approval_signature",
    }
)
APPROVAL_REQUEST_SUFFIX = ".approval.json"


@dataclass(frozen=True)
class ApprovalSeal:
    """Three-part seal binding an APPROVED proposal to source IR, plan, and overrides."""

    source_sha256: str
    plan_sha256: str
    overrides_sha256: str

    def is_complete(self) -> bool:
        return bool(
            self.source_sha256.strip()
            and self.plan_sha256.strip()
            and self.overrides_sha256.strip()
        )


def _serialize_proposal_yaml(proposal: HierarchyProposal) -> str:
    raw = proposal.model_dump(mode="json")
    return yaml.safe_dump(raw, sort_keys=False, allow_unicode=True)


def referenced_mapplets(
    mappings: Sequence[MappingIR],
    mapplets: Sequence[MappletIR],
) -> list[MappletIR]:
    """Return sorted ``MappletIR`` objects referenced (reused or inlined) by ``mappings``."""
    if not mappings or not mapplets:
        return []
    from inf2dbt.convert.mapplets import find_mapplet_ir, resolve_mapplet_lookup

    lookup = resolve_mapplet_lookup(list(mapplets))
    found: dict[tuple[str, str], MappletIR] = {}
    for m in mappings:
        for mp_name in m.reused_mapplets:
            mp_node = next(
                (
                    n
                    for n in m.nodes
                    if n.node_type == "Mapplet"
                    and n.transformation_name.lower() == mp_name.lower()
                ),
                None,
            )
            mp_folder = (
                mp_node.attributes.get("mapplet_folder", m.folder_name)
                if mp_node is not None
                else m.folder_name
            )
            mp_ir = find_mapplet_ir(mp_name, mp_folder, lookup)
            if mp_ir is not None:
                found[(mp_ir.folder_name, mp_ir.mapplet_name)] = mp_ir
        for node in m.nodes:
            inlined_name = node.attributes.get("inlined_from_mapplet", "").strip()
            if not inlined_name:
                continue
            mp_folder = node.attributes.get("mapplet_folder", m.folder_name)
            mp_ir = find_mapplet_ir(inlined_name, mp_folder, lookup)
            if mp_ir is not None:
                found[(mp_ir.folder_name, mp_ir.mapplet_name)] = mp_ir
    return [found[k] for k in sorted(found)]


def compute_source_sha256(
    *,
    workflow: WorkflowIR | None = None,
    mappings: Sequence[MappingIR] = (),
    mapplets: Sequence[MappletIR] = (),
) -> str:
    """Compute a deterministic SHA-256 over the source IR hashes backing one proposal."""
    records: list[tuple[str, str, str]] = []
    has_non_empty = False
    if workflow is not None:
        sha = (workflow.source_sha256 or "").strip()
        if sha:
            has_non_empty = True
        records.append(("workflow", workflow.artifact_id, sha))

    seen_mappings: set[str] = set()
    for m in sorted(mappings, key=lambda item: (item.artifact_id, item.source_sha256)):
        if m.artifact_id in seen_mappings:
            continue
        seen_mappings.add(m.artifact_id)
        sha = (m.source_sha256 or "").strip()
        if sha:
            has_non_empty = True
        records.append(("mapping", m.artifact_id, sha))

    seen_mapplets: set[tuple[str, str]] = set()
    for mp in sorted(
        mapplets, key=lambda item: (item.folder_name, item.mapplet_name, item.source_sha256)
    ):
        key = (mp.folder_name, mp.mapplet_name)
        if key in seen_mapplets:
            continue
        seen_mapplets.add(key)
        sha = (mp.source_sha256 or "").strip()
        if sha:
            has_non_empty = True
        records.append(("mapplet", f"{mp.folder_name}/{mp.mapplet_name}", sha))

    if not records or not has_non_empty:
        return ""
    canonical = json.dumps(records, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def index_workflows_by_key(
    workflows: Sequence[WorkflowIR],
) -> dict[tuple[str, str], WorkflowIR]:
    """Index workflows strictly by ``(folder_name, workflow_name)``; fail closed on duplicates."""
    reg = NameRegistry(namespace="workflow", case_sensitive=True)
    indexed: dict[tuple[str, str], WorkflowIR] = {}
    for idx, wf in enumerate(workflows):
        key = (wf.folder_name, wf.workflow_name)
        reg.register(f"{wf.folder_name}/{wf.workflow_name}", f"workflow[{idx}]:{wf.source_file}")
        indexed[key] = wf
    return indexed


def find_workflow_for_proposal(
    proposal: HierarchyProposal,
    workflows: Sequence[WorkflowIR],
    *,
    workflows_by_key: Mapping[tuple[str, str], WorkflowIR] | None = None,
) -> WorkflowIR | None:
    """Resolve the ``WorkflowIR`` for ``proposal`` without colliding across folders."""
    if workflows_by_key is not None:
        exact_wf = workflows_by_key.get((proposal.folder_name, proposal.workflow_name))
        if exact_wf is not None:
            return exact_wf
        if not proposal.folder_name:
            by_name = [
                w for (_f, wn), w in workflows_by_key.items() if wn == proposal.workflow_name
            ]
            if len(by_name) == 1:
                return by_name[0]
        return None
    exact = [
        w
        for w in workflows
        if w.folder_name == proposal.folder_name and w.workflow_name == proposal.workflow_name
    ]
    if len(exact) == 1:
        return exact[0]
    if not proposal.folder_name:
        by_name = [w for w in workflows if w.workflow_name == proposal.workflow_name]
        if len(by_name) == 1:
            return by_name[0]
    return None


def _proposal_ir_objects(
    proposal: HierarchyProposal,
    mappings: Sequence[MappingIR],
    workflows: Sequence[WorkflowIR],
    mapplets: Sequence[MappletIR] = (),
) -> tuple[WorkflowIR | None, list[MappingIR], list[MappletIR]]:
    """The workflow, mappings and mapplets of loaded IR that back ``proposal``."""
    mappings_by_key: dict[tuple[str, str], list[MappingIR]] = {}
    for m in mappings:
        mappings_by_key.setdefault((m.folder_name, m.mapping_name), []).append(m)

    wf = find_workflow_for_proposal(proposal, workflows)
    wf_mappings: list[MappingIR] = []
    seen_ids: set[str] = set()

    if wf is not None:
        for task in wf.tasks:
            if not task.mapping_name:
                continue
            for m in mappings_by_key.get((wf.folder_name, task.mapping_name), []):
                if m.artifact_id not in seen_ids:
                    seen_ids.add(m.artifact_id)
                    wf_mappings.append(m)
        if not wf_mappings:
            for m in mappings:
                if m.folder_name == wf.folder_name and m.artifact_id not in seen_ids:
                    seen_ids.add(m.artifact_id)
                    wf_mappings.append(m)
    else:
        assigned_ids: set[str] = set()
        for other_wf in workflows:
            other_seen: set[str] = set()
            for task in other_wf.tasks:
                if not task.mapping_name:
                    continue
                for m in mappings_by_key.get((other_wf.folder_name, task.mapping_name), []):
                    if m.artifact_id not in other_seen:
                        other_seen.add(m.artifact_id)
                        assigned_ids.add(m.artifact_id)
            if not other_seen:
                for m in mappings:
                    if m.folder_name == other_wf.folder_name:
                        assigned_ids.add(m.artifact_id)
        for m in mappings:
            if m.folder_name == proposal.folder_name and m.artifact_id not in assigned_ids:
                if m.artifact_id not in seen_ids:
                    seen_ids.add(m.artifact_id)
                    wf_mappings.append(m)

    if not wf_mappings:
        referenced_names = list(
            dict.fromkeys(
                [pm.source_mapping for pm in proposal.models] + list(proposal.offload_tasks)
            )
        )
        for mname in referenced_names:
            cands = mappings_by_key.get((proposal.folder_name, mname), [])
            if not cands:
                elsewhere = [m for m in mappings if m.mapping_name == mname]
                if len({m.folder_name for m in elsewhere}) == 1:
                    cands = elsewhere
            for m in cands:
                if m.artifact_id not in seen_ids:
                    seen_ids.add(m.artifact_id)
                    wf_mappings.append(m)

    return wf, wf_mappings, referenced_mapplets(wf_mappings, mapplets)


def compute_proposal_source_sha256(
    proposal: HierarchyProposal,
    mappings: Sequence[MappingIR],
    workflows: Sequence[WorkflowIR],
    mapplets: Sequence[MappletIR] = (),
) -> str:
    """Compute the expected ``source_sha256`` for ``proposal`` against loaded IR."""
    wf, wf_mappings, used_mapplets = _proposal_ir_objects(
        proposal, mappings, workflows, mapplets
    )
    return compute_source_sha256(
        workflow=wf,
        mappings=wf_mappings,
        mapplets=used_mapplets,
    )


_IR_LOCATION_FIELDS: frozenset[str] = frozenset({"source_file"})


def compute_ir_sha256(
    *,
    workflow: WorkflowIR | None = None,
    mappings: Sequence[MappingIR] = (),
    mapplets: Sequence[MappletIR] = (),
) -> str:
    """SHA-256 over the full IR content that backs one proposal (#75).

    ``source_sha256`` only covers the export file; this hash also changes when someone edits
    the IR JSON under ``.inf2dbt/ir`` after approval.
    """
    records: list[tuple[str, str, Any]] = []
    if workflow is not None:
        records.append(
            (
                "workflow",
                workflow.artifact_id,
                workflow.model_dump(mode="json", exclude=set(_IR_LOCATION_FIELDS)),
            )
        )
    for m in sorted(mappings, key=lambda item: item.artifact_id):
        records.append(
            ("mapping", m.artifact_id, m.model_dump(mode="json", exclude=set(_IR_LOCATION_FIELDS)))
        )
    for mp in sorted(mapplets, key=lambda item: (item.folder_name, item.mapplet_name)):
        records.append(
            (
                "mapplet",
                f"{mp.folder_name}/{mp.mapplet_name}",
                mp.model_dump(mode="json", exclude=set(_IR_LOCATION_FIELDS)),
            )
        )
    if not records:
        return ""
    canonical = json.dumps(records, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class IrBinding:
    """What an approval binds to in the current IR: export hash, IR hash, mapping ids."""

    source_sha256: str
    ir_sha256: str
    artifacts: tuple[str, ...]


def proposal_ir_binding(
    proposal: HierarchyProposal,
    mappings: Sequence[MappingIR],
    workflows: Sequence[WorkflowIR],
    mapplets: Sequence[MappletIR] = (),
) -> IrBinding:
    """Compute the IR binding of ``proposal`` against loaded IR."""
    wf, wf_mappings, used_mapplets = _proposal_ir_objects(
        proposal, mappings, workflows, mapplets
    )
    return IrBinding(
        source_sha256=compute_source_sha256(
            workflow=wf, mappings=wf_mappings, mapplets=used_mapplets
        ),
        ir_sha256=compute_ir_sha256(workflow=wf, mappings=wf_mappings, mapplets=used_mapplets),
        artifacts=tuple(sorted({m.artifact_id for m in wf_mappings})),
    )


def compute_plan_sha256(proposal: HierarchyProposal | Mapping[str, Any]) -> str:
    """Return a canonical SHA-256 hash of ``proposal``'s executable plan fields."""
    plan_data = _plan_data(proposal)
    canonical = json.dumps(plan_data, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _plan_data(proposal: HierarchyProposal | Mapping[str, Any]) -> dict[str, Any]:
    prop = (
        proposal
        if isinstance(proposal, HierarchyProposal)
        else HierarchyProposal.model_validate(dict(proposal))
    )
    return prop.model_dump(mode="json", exclude=set(_PLAN_EXCLUDED_FIELDS))


def compute_overrides_sha256(
    overrides: OverridesConfig | Mapping[str, Any] | None,
) -> str:
    """Return a canonical SHA-256 hash of ``overrides`` (``None`` == empty overrides)."""
    if overrides is None:
        cfg = OverridesConfig()
    elif isinstance(overrides, OverridesConfig):
        cfg = overrides
    elif isinstance(overrides, Mapping):
        cfg = OverridesConfig.model_validate(dict(overrides))
    else:
        raise TypeError(
            "Expected OverridesConfig, mapping, or None for overrides, "
            f"got {type(overrides).__name__}"
        )
    data = cfg.model_dump(mode="json")
    canonical = json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


_CLEARED_APPROVAL_FIELDS: dict[str, Any] = {
    "ir_sha256": "",
    "plan_sha256": "",
    "overrides_sha256": "",
    "approval_signature": None,
}


def reset_proposal_approval(proposal: HierarchyProposal) -> HierarchyProposal:
    """Reset approval status to ``PROPOSED`` and clear approval/seal/signature metadata."""
    return proposal.model_copy(
        update={
            "approval_status": "PROPOSED",
            **_CLEARED_APPROVAL_FIELDS,
            "approved_by": None,
            "approved_at": None,
            "approval_note": None,
        }
    )


def seal_proposal(
    proposal: HierarchyProposal,
    *,
    overrides: OverridesConfig | Mapping[str, Any] | None = None,
    source_sha256: str | None = None,
    approved_by: str | None = None,
    approved_at: str | None = None,
    approval_note: str | None = None,
) -> tuple[HierarchyProposal, ApprovalSeal]:
    """Return an ``APPROVED`` copy of ``proposal`` stamped with its hash seals only.

    The copy carries no signature, so ``convert`` refuses it; use ``apply_signed_approval``
    for a proposal that a person signed.
    """
    src_sha = (
        source_sha256.strip()
        if source_sha256 is not None
        else (proposal.source_sha256 or "").strip()
    )
    if not src_sha:
        pid = proposal.proposal_id or proposal.workflow_name
        raise ValueError(
            f"Proposal '{pid}' has no source_sha256; run 'inf2dbt propose' before approving."
        )
    seal = ApprovalSeal(
        source_sha256=src_sha,
        plan_sha256=compute_plan_sha256(proposal),
        overrides_sha256=compute_overrides_sha256(overrides),
    )
    updates: dict[str, Any] = {
        "approval_status": "APPROVED",
        "source_sha256": seal.source_sha256,
        "plan_sha256": seal.plan_sha256,
        "overrides_sha256": seal.overrides_sha256,
    }
    if approved_by is not None:
        updates["approved_by"] = approved_by
    if approved_at is not None:
        updates["approved_at"] = approved_at
    if approval_note is not None:
        updates["approval_note"] = approval_note
    return proposal.model_copy(update=updates), seal


def mark_proposal_modified(
    proposal: HierarchyProposal,
    *,
    approved_by: str | None = None,
    approved_at: str | None = None,
    approval_note: str | None = None,
) -> HierarchyProposal:
    """Mark ``proposal`` as ``MODIFIED`` (pending re-approval) with no seal or signature."""
    updates: dict[str, Any] = {
        "approval_status": "MODIFIED",
        **_CLEARED_APPROVAL_FIELDS,
        "approved_by": approved_by,
        "approved_at": approved_at,
    }
    if approval_note is not None:
        updates["approval_note"] = approval_note
    return proposal.model_copy(update=updates)


def verify_approval(
    proposal: HierarchyProposal,
    *,
    expected_source_sha256: str,
    overrides: OverridesConfig | Mapping[str, Any] | None = None,
) -> str | None:
    """Verify ``proposal`` is ``APPROVED`` with matching source, plan, and overrides seals.

    Returns ``None`` when the hash seals match, or a human-readable refusal reason.
    The seals alone prove nothing about who approved: ``verify_signed_approval`` also checks
    the IR content seal and the person's signature.
    """
    pid = proposal.proposal_id or proposal.workflow_name

    if proposal.approval_status == "MODIFIED":
        return (
            f"Proposal '{pid}' has approval_status=MODIFIED (edited after generation, "
            "pending re-approval). Run 'inf2dbt approve' before convert runs."
        )
    if proposal.approval_status != "APPROVED":
        return (
            f"Proposal '{pid}' has approval_status={proposal.approval_status}. "
            "A reviewer must approve it with 'inf2dbt approve' before convert runs."
        )

    actual_source = (proposal.source_sha256 or "").strip()
    expected_source = (expected_source_sha256 or "").strip()
    if not actual_source:
        return (
            f"Proposal '{pid}' has no source_sha256 seal; "
            "run 'inf2dbt propose' and 'inf2dbt approve' before convert runs."
        )
    if not expected_source:
        return (
            f"Cannot verify source_sha256 for proposal '{pid}': "
            "source IR contains no source_sha256 fingerprint."
        )
    if actual_source != expected_source:
        return (
            f"Proposal '{pid}' source_sha256 mismatch "
            f"(proposal={actual_source[:12]}, current_ir={expected_source[:12]}): "
            "PowerCenter export changed after approval; re-run 'inf2dbt propose --force' "
            "and re-approve."
        )

    actual_plan = (proposal.plan_sha256 or "").strip()
    expected_plan = compute_plan_sha256(proposal)
    if not actual_plan:
        return (
            f"Proposal '{pid}' is missing plan_sha256 seal; "
            "run 'inf2dbt approve' to seal the reviewed proposal before convert runs."
        )
    if actual_plan != expected_plan:
        return (
            f"Proposal '{pid}' plan_sha256 mismatch "
            f"(sealed={actual_plan[:12]}, current={expected_plan[:12]}): "
            "proposal plan was edited after approval; mark MODIFIED or re-approve "
            "with 'inf2dbt approve'."
        )

    actual_overrides = (proposal.overrides_sha256 or "").strip()
    expected_overrides = compute_overrides_sha256(overrides)
    if not actual_overrides:
        return (
            f"Proposal '{pid}' is missing overrides_sha256 seal; "
            "run 'inf2dbt approve' (with --overrides if used) before convert runs."
        )
    if actual_overrides != expected_overrides:
        return (
            f"Proposal '{pid}' overrides_sha256 mismatch "
            f"(sealed={actual_overrides[:12]}, current={expected_overrides[:12]}): "
            "overrides.yml changed after approval; re-run 'inf2dbt approve --overrides ...' "
            "before convert runs."
        )

    return None


def proposal_identity(proposal: HierarchyProposal) -> str:
    """Stable proposal id used in the ledger and in approval requests."""
    if proposal.proposal_id:
        return proposal.proposal_id
    if proposal.folder_name:
        return f"prop_{stable_stem(proposal.folder_name, proposal.workflow_name)}"
    return f"prop_{proposal.workflow_name}"


@dataclass(frozen=True)
class ApprovalRequest:
    """The exact text a person signs to approve one proposal."""

    proposal_id: str
    text: str
    sha256: str
    artifacts: tuple[str, ...]


@dataclass(frozen=True)
class VerifiedApproval:
    """An approval whose signature verified against the operator's allowed signers."""

    request: ApprovalRequest
    signature: str
    principal: str


class ApprovalRefusedError(ValueError):
    """``convert`` must refuse this proposal; the message says why."""


def approval_request_path(proposal_path: Path) -> Path:
    """Where ``approve`` writes the request for ``proposal_path`` (signature: ``+ .sig``)."""
    return proposal_path.with_name(proposal_path.stem + APPROVAL_REQUEST_SUFFIX)


def build_approval_request(
    proposal: HierarchyProposal,
    *,
    binding: IrBinding,
    overrides: OverridesConfig | Mapping[str, Any] | None,
    note: str | None,
) -> ApprovalRequest:
    """Build the approval request for ``proposal`` against the current IR and overrides.

    The request holds the whole reviewed plan, so the person signs what they read, plus the
    hashes of the export, the IR content and the overrides it was reviewed against.
    """
    pid = proposal_identity(proposal)
    doc = {
        "kind": "approval",
        "tool": TOOL_NAME,
        "version": 1,
        "decision": "APPROVED",
        "proposal_id": pid,
        "folder": proposal.folder_name,
        "workflow": proposal.workflow_name,
        "artifacts": list(binding.artifacts),
        "source_sha256": binding.source_sha256,
        "ir_sha256": binding.ir_sha256,
        "plan_sha256": compute_plan_sha256(proposal),
        "overrides_sha256": compute_overrides_sha256(overrides),
        "note": note,
        "plan": _plan_data(proposal),
    }
    text = canonical_payload(doc)
    return ApprovalRequest(
        proposal_id=pid, text=text, sha256=text_sha256(text), artifacts=binding.artifacts
    )


def apply_signed_approval(
    proposal: HierarchyProposal,
    *,
    binding: IrBinding,
    overrides: OverridesConfig | Mapping[str, Any] | None,
    signature: str,
    principal: str,
    approved_at: str,
    note: str | None,
) -> HierarchyProposal:
    """Return the ``APPROVED`` copy of ``proposal`` that carries the person's signature."""
    if not binding.source_sha256 or not binding.ir_sha256:
        pid = proposal_identity(proposal)
        raise ValueError(f"Proposal '{pid}' has no IR to approve against; run 'inf2dbt ingest'.")
    return proposal.model_copy(
        update={
            "approval_status": "APPROVED",
            "source_sha256": binding.source_sha256,
            "ir_sha256": binding.ir_sha256,
            "plan_sha256": compute_plan_sha256(proposal),
            "overrides_sha256": compute_overrides_sha256(overrides),
            "approved_by": principal,
            "approved_at": approved_at,
            "approval_note": note,
            "approval_signature": signature.strip(),
        }
    )


def verify_signed_approval(
    proposal: HierarchyProposal,
    *,
    binding: IrBinding,
    overrides: OverridesConfig | Mapping[str, Any] | None,
    anchor: TrustAnchor,
) -> VerifiedApproval:
    """Check every seal and the person's signature; raise ``ApprovalRefusedError`` if not.

    A proposal YAML written by anything but ``inf2dbt approve`` with a valid signature, a
    recomputed seal, or an IR edited after approval are all refused here.
    """
    pid = proposal_identity(proposal)
    reason = verify_approval(
        proposal, expected_source_sha256=binding.source_sha256, overrides=overrides
    )
    if reason is not None:
        raise ApprovalRefusedError(reason)
    sealed_ir = (proposal.ir_sha256 or "").strip()
    if not sealed_ir:
        raise ApprovalRefusedError(
            f"Proposal '{pid}' has no ir_sha256 seal; approve it again with 'inf2dbt approve'."
        )
    if sealed_ir != binding.ir_sha256:
        raise ApprovalRefusedError(
            f"Proposal '{pid}' ir_sha256 mismatch (sealed={sealed_ir[:12]}, "
            f"current={binding.ir_sha256[:12]}): the IR under the IR directory changed after "
            "approval; re-run 'inf2dbt ingest', 'inf2dbt propose --force' and re-approve."
        )
    signature = (proposal.approval_signature or "").strip()
    if not signature:
        raise ApprovalRefusedError(
            f"Proposal '{pid}' carries no approval signature: a person must sign the approval "
            "request and 'inf2dbt approve' must record it."
        )
    request = build_approval_request(
        proposal, binding=binding, overrides=overrides, note=proposal.approval_note
    )
    try:
        principal = verify_signature(
            request.text, signature, namespace=APPROVAL_NAMESPACE, anchor=anchor
        )
    except SignatureError as exc:
        raise ApprovalRefusedError(f"Proposal '{pid}' approval signature refused: {exc}") from exc
    if principal != (proposal.approved_by or "").strip():
        raise ApprovalRefusedError(
            f"Proposal '{pid}' approved_by '{proposal.approved_by}' does not match the "
            f"signer '{principal}'."
        )
    return VerifiedApproval(request=request, signature=signature, principal=principal)


def write_proposal_guarded(
    proposal: HierarchyProposal,
    path: Path,
    *,
    force: bool = False,
) -> Literal["WRITTEN", "PRESERVED_REVIEWED"]:
    """Write ``proposal`` to ``path``, preserving existing ``APPROVED``/``MODIFIED`` files.

    When ``force=False`` and ``path`` already exists with ``approval_status`` in
    ``{"APPROVED", "MODIFIED"}``, the file is left untouched and
    ``"PRESERVED_REVIEWED"`` is returned.
    When ``force=True``, approval status is reset to ``PROPOSED`` and all approval/seal
    metadata (``approved_by``, ``approved_at``, ``approval_note``, ``ir_sha256``,
    ``plan_sha256``, ``overrides_sha256``, ``approval_signature``) is cleared before writing.
    """
    target = path.expanduser().resolve()
    if target.exists() and not force:
        raw = load_yaml_strict(target)
        if not isinstance(raw, dict):
            raise ValueError(f"Existing proposal YAML '{target}' must be a mapping.")
        existing = HierarchyProposal.model_validate(raw)
        if existing.approval_status in REVIEWED_STATUSES:
            return "PRESERVED_REVIEWED"

    to_write = reset_proposal_approval(proposal) if force else proposal
    atomic_write_text(target, _serialize_proposal_yaml(to_write))
    return "WRITTEN"


def write_approved_proposal(proposal: HierarchyProposal, path: Path) -> None:
    """Atomically write an explicitly approved/modified proposal from ``inf2dbt approve``."""
    atomic_write_text(path.expanduser().resolve(), _serialize_proposal_yaml(proposal))
