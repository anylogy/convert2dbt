"""Proposal approval sealing, verification, and guarded proposal writes (#44)."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel

from odi2dbt.analyze.reusable import ReusableMappingIndex, is_reusable_component
from odi2dbt.core.human_signature import (
    APPROVAL_NAMESPACE,
    TOOL_NAME,
    SignatureError,
    TrustAnchor,
    canonical_payload,
    text_sha256,
    verify_signature,
)
from odi2dbt.core.io_safety import atomic_write_text
from odi2dbt.core.naming import NameCollisionError
from odi2dbt.core.strict_yaml import normalize_dialect
from odi2dbt.models.config import OverridesConfig
from odi2dbt.models.ir import MappingIR, PackageIR, package_mapping_keys
from odi2dbt.models.proposal import HierarchyProposal
from odi2dbt.propose.hierarchy_planner import mapping_package_key

APPROVAL_META_FIELDS: frozenset[str] = frozenset(
    {
        "status",
        "approval_status",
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

REVIEWED_STATUSES: frozenset[str] = frozenset({"APPROVED", "MODIFIED"})

_PROPOSAL_REQUIRED_KEYS: frozenset[str] = frozenset(
    {"proposal_id", "artifact_id", "mapping_name", "folder_name", "cosmos_dag_path"}
)


@dataclass(frozen=True)
class ApprovalSeal:
    """Cryptographic hashes binding an APPROVED proposal to its export, plan, and overrides."""

    source_sha256: str
    plan_sha256: str
    overrides_sha256: str

    def is_complete(self) -> bool:
        return bool(
            self.source_sha256.strip()
            and self.plan_sha256.strip()
            and self.overrides_sha256.strip()
        )

    @classmethod
    def compute(
        cls,
        proposal: HierarchyProposal | Mapping[str, Any],
        overrides: OverridesConfig | Mapping[str, Any] | Path | None = None,
        *,
        source_sha256: str | None = None,
    ) -> ApprovalSeal:
        """Compute the 3-hash seal for ``proposal`` and ``overrides``."""
        if source_sha256 is not None:
            resolved_source = source_sha256.strip()
            if isinstance(proposal, HierarchyProposal):
                target: HierarchyProposal | Mapping[str, Any] = proposal.model_copy(
                    update={"source_sha256": resolved_source}
                )
            else:
                target = {**dict(proposal), "source_sha256": resolved_source}
        else:
            if isinstance(proposal, HierarchyProposal):
                resolved_source = (proposal.source_sha256 or "").strip()
            else:
                resolved_source = str(proposal.get("source_sha256") or "").strip()
            target = proposal

        return cls(
            source_sha256=resolved_source,
            plan_sha256=compute_plan_sha256(target),
            overrides_sha256=compute_overrides_sha256(overrides),
        )


def _normalize_for_hash(value: Any) -> Any:
    if isinstance(value, BaseModel):
        return _normalize_for_hash(value.model_dump(mode="json"))
    if isinstance(value, Path):
        return value.as_posix()
    if isinstance(value, Mapping):
        return {str(k): _normalize_for_hash(v) for k, v in sorted(value.items(), key=lambda kv: str(kv[0]))}
    if isinstance(value, (list, tuple)):
        return [_normalize_for_hash(v) for v in value]
    if isinstance(value, (set, frozenset)):
        return sorted(_normalize_for_hash(v) for v in value)
    return value


def _canonical_sha256(payload: Any) -> str:
    encoded = json.dumps(
        _normalize_for_hash(payload),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


# Fields added after proposals were first signed. They are left out of the hash while unset, so
# an approval given before the upgrade stays valid.
_UNSET_PLAN_FIELDS = frozenset({"package_dag_path", "package_steps"})


def _reviewed_plan(data: Mapping[str, Any]) -> dict[str, Any]:
    return {
        k: v
        for k, v in data.items()
        if k not in APPROVAL_META_FIELDS and (v or k not in _UNSET_PLAN_FIELDS)
    }


def compute_plan_sha256(proposal: HierarchyProposal | Mapping[str, Any]) -> str:
    """Compute the canonical SHA-256 of the reviewed proposal plan (excluding approval metadata)."""
    if isinstance(proposal, HierarchyProposal):
        data = proposal.model_dump(mode="json")
    elif isinstance(proposal, Mapping):
        raw = dict(proposal)
        if _PROPOSAL_REQUIRED_KEYS <= set(raw.keys()):
            data = HierarchyProposal.model_validate(raw).model_dump(mode="json")
        else:
            data = raw
    else:
        raise TypeError(f"Unsupported proposal value: {type(proposal).__name__}")

    return _canonical_sha256(_reviewed_plan(data))


def compute_overrides_sha256(
    overrides: OverridesConfig | Mapping[str, Any] | Path | None = None,
) -> str:
    """Compute the canonical SHA-256 of the reviewed overrides configuration."""
    if overrides is None:
        normalized = OverridesConfig().model_dump(mode="json")
    elif isinstance(overrides, Path):
        normalized = OverridesConfig.load(overrides, required=True).model_dump(mode="json")
    elif isinstance(overrides, OverridesConfig):
        normalized = overrides.model_dump(mode="json")
    elif isinstance(overrides, Mapping):
        normalized = OverridesConfig.model_validate(dict(overrides)).model_dump(mode="json")
    else:
        raise TypeError(f"Unsupported overrides value: {type(overrides).__name__}")
    return _canonical_sha256(normalized)


def reset_proposal_approval(proposal: HierarchyProposal) -> HierarchyProposal:
    """Return a copy reset to status=PROPOSED with all approval and seal metadata cleared."""
    return proposal.model_copy(
        update={
            "status": "PROPOSED",
            "ir_sha256": "",
            "plan_sha256": "",
            "overrides_sha256": "",
            "approved_by": None,
            "approved_at": None,
            "approval_note": None,
            "approval_signature": None,
        }
    )


def mark_proposal_modified(
    proposal: HierarchyProposal,
    *,
    note: str | None = None,
) -> HierarchyProposal:
    """Return a copy marked MODIFIED (edited, pending re-approval) with seals and signature cleared."""
    return proposal.model_copy(
        update={
            "status": "MODIFIED",
            "ir_sha256": "",
            "plan_sha256": "",
            "overrides_sha256": "",
            "approved_by": None,
            "approved_at": None,
            "approval_note": note,
            "approval_signature": None,
        }
    )


def seal_proposal(
    proposal: HierarchyProposal,
    *,
    overrides: OverridesConfig | Mapping[str, Any] | Path | None = None,
    approved_by: str | None = None,
    approved_at: str | None = None,
    approval_note: str | None = None,
    source_sha256: str | None = None,
) -> HierarchyProposal:
    """Stamp status=APPROVED and the 3-hash approval seal onto a copy of ``proposal``.

    The copy carries no signature, so ``convert`` refuses it; use ``apply_signed_approval``
    for a proposal that a person signed.
    """
    base = (
        proposal.model_copy(update={"source_sha256": source_sha256.strip()})
        if source_sha256 is not None
        else proposal
    )
    if not (base.source_sha256 or "").strip():
        raise ValueError(
            f"Proposal '{base.proposal_id}' has no source_sha256; run odi2dbt propose again before approving."
        )
    seal = ApprovalSeal.compute(base, overrides)
    updates: dict[str, Any] = {
        "status": "APPROVED",
        "source_sha256": seal.source_sha256,
        "plan_sha256": seal.plan_sha256,
        "overrides_sha256": seal.overrides_sha256,
    }
    if approved_by is not None:
        updates["approved_by"] = approved_by.strip() or None
    if approved_at is not None:
        updates["approved_at"] = approved_at.strip() or None
    if approval_note is not None:
        updates["approval_note"] = approval_note
    return base.model_copy(update=updates)


def verify_approval(
    proposal: HierarchyProposal,
    *,
    expected_source_sha256: str,
    overrides: OverridesConfig | Mapping[str, Any] | Path | None = None,
    expected_target_dialect: str | None = None,
) -> str | None:
    """Return why convert must refuse ``proposal``, or ``None`` when its approval seal is valid.

    Unified status rules:
    - ``PROPOSED``: unreviewed (refused).
    - ``MODIFIED``: edited after generation, pending re-approval (refused).
    - ``APPROVED``: allowed ONLY when ``source_sha256``, ``plan_sha256``, and
      ``overrides_sha256`` are all present and match the current export, proposal plan,
      and overrides (and ``target_dialect`` matches when supplied).
    """
    if proposal.status == "PROPOSED":
        return (
            "proposal status is PROPOSED (unreviewed); a reviewer must approve it with "
            "`odi2dbt approve` (status: APPROVED)"
        )
    if proposal.status == "MODIFIED":
        return (
            "proposal status is MODIFIED (edited after generation, pending re-approval); "
            "run `odi2dbt approve` to re-approve (status: APPROVED)"
        )
    if proposal.status != "APPROVED":
        return (
            f"proposal status is {proposal.status}; a reviewer must approve it with "
            "`odi2dbt approve` (status: APPROVED)"
        )

    prop_source = (proposal.source_sha256 or "").strip()
    if not prop_source:
        return "proposal has no source_sha256; run odi2dbt propose again and re-approve"
    exp_source = (expected_source_sha256 or "").strip()
    if not exp_source:
        return "expected source_sha256 is empty; re-ingest the ODI export before converting"
    if prop_source != exp_source:
        return (
            "the ODI export changed after the proposal was approved (source_sha256 differs); "
            "re-propose and re-approve"
        )

    prop_plan = (proposal.plan_sha256 or "").strip()
    if not prop_plan:
        return (
            "proposal is missing plan_sha256 approval seal; run `odi2dbt approve` to seal "
            "the proposal before converting"
        )
    actual_plan = compute_plan_sha256(proposal)
    if prop_plan != actual_plan:
        return (
            "the proposal plan was edited after approval (plan_sha256 differs); "
            "re-approve with `odi2dbt approve`"
        )

    prop_overrides = (proposal.overrides_sha256 or "").strip()
    if not prop_overrides:
        return (
            "proposal is missing overrides_sha256 approval seal; run `odi2dbt approve` "
            "(with `--overrides` if used) to seal the proposal before converting"
        )
    actual_overrides = compute_overrides_sha256(overrides)
    if prop_overrides != actual_overrides:
        return (
            "overrides changed after approval (overrides_sha256 differs); "
            "re-approve with `odi2dbt approve --overrides ...`"
        )

    if expected_target_dialect is not None:
        cli_d = normalize_dialect(expected_target_dialect)
        prop_d = normalize_dialect(proposal.target_dialect)
        if cli_d != prop_d:
            return (
                f"--target-dialect '{cli_d}' does not match proposal target_dialect '{prop_d}'; "
                f"re-propose for '{cli_d}' or pass --target-dialect {prop_d}"
            )
    return None


_IR_LOCATION_FIELDS: frozenset[str] = frozenset({"source_file"})


def _reachable_reusables(mapping: MappingIR, index: ReusableMappingIndex) -> list[MappingIR]:
    """Reusable mappings that ``mapping`` calls, directly or through other reusables."""
    found: dict[str, MappingIR] = {}
    stack = [mapping]
    while stack:
        current = stack.pop()
        for comp in current.components:
            if not is_reusable_component(comp):
                continue
            res = index.resolve(comp, caller_mapping=current)
            if res.mapping is None:
                continue
            key = res.mapping.artifact_id.upper()
            if key not in found:
                found[key] = res.mapping
                stack.append(res.mapping)
    return [found[k] for k in sorted(found)]


def _package_record(pkg: PackageIR) -> dict[str, Any]:
    """Hashed content of a package; a single-mapping package hashes as it did before
    ``multi_mapping`` existed, so an approval given before the upgrade stays valid."""
    data = pkg.model_dump(mode="json", exclude=set(_IR_LOCATION_FIELDS))
    if not pkg.multi_mapping:
        del data["multi_mapping"]
        for step in (*data["steps"], *data["aux_steps"]):
            if step["mapping_folder_name"] is None:
                del step["mapping_folder_name"]
    return data


def compute_ir_sha256(
    mapping: MappingIR,
    *,
    packages: Sequence[PackageIR] = (),
    reusable_mappings: Sequence[MappingIR] = (),
) -> str:
    """SHA-256 over the full IR content that backs one proposal (#75).

    ``source_sha256`` only covers the export file; this hash also changes when someone edits
    the mapping, package or reusable mapping JSON under ``.odi2dbt/ir`` after approval.
    """
    exclude = set(_IR_LOCATION_FIELDS)
    records: list[tuple[str, str, Any]] = [
        ("mapping", mapping.artifact_id, mapping.model_dump(mode="json", exclude=exclude))
    ]
    for pkg in sorted(packages, key=lambda p: (p.folder_name or "", p.package_name)):
        records.append(
            (
                "package",
                f"{pkg.folder_name or ''}/{pkg.package_name}",
                _package_record(pkg),
            )
        )
    for rm in sorted(reusable_mappings, key=lambda m: m.artifact_id):
        records.append(
            ("reusable_mapping", rm.artifact_id, rm.model_dump(mode="json", exclude=exclude))
        )
    return _canonical_sha256(records)


@dataclass(frozen=True)
class IrBinding:
    """What an approval binds to in the current IR: export hash, IR hash, mapping ids."""

    source_sha256: str
    ir_sha256: str
    artifacts: tuple[str, ...]


def proposal_ir_binding(
    mapping: MappingIR,
    packages: Sequence[PackageIR],
    reusable_mappings: Sequence[MappingIR],
) -> IrBinding:
    """Bind a proposal to its mapping IR, the packages that run it and the reusables it calls."""
    want = mapping_package_key(mapping)
    own_packages = [p for p in packages if want in package_mapping_keys(p)]
    reusables = _reachable_reusables(mapping, ReusableMappingIndex(reusable_mappings))
    return IrBinding(
        source_sha256=(mapping.source_sha256 or "").strip(),
        ir_sha256=compute_ir_sha256(
            mapping, packages=own_packages, reusable_mappings=reusables
        ),
        artifacts=(mapping.artifact_id,),
    )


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


def _plan_data(proposal: HierarchyProposal) -> dict[str, Any]:
    return _reviewed_plan(proposal.model_dump(mode="json"))


def build_approval_request(
    proposal: HierarchyProposal,
    *,
    binding: IrBinding,
    overrides: OverridesConfig | Mapping[str, Any] | Path | None,
    note: str | None,
) -> ApprovalRequest:
    """Build the approval request for ``proposal`` against the current IR and overrides.

    The request holds the whole reviewed plan, so the person signs what they read, plus the
    hashes of the export, the IR content and the overrides it was reviewed against.
    """
    doc = {
        "kind": "approval",
        "tool": TOOL_NAME,
        "version": 1,
        "decision": "APPROVED",
        "proposal_id": proposal.proposal_id,
        "folder": proposal.folder_name,
        "mapping": proposal.mapping_name,
        "artifacts": list(binding.artifacts),
        "source_sha256": binding.source_sha256,
        "ir_sha256": binding.ir_sha256,
        "plan_sha256": compute_plan_sha256(proposal),
        "overrides_sha256": compute_overrides_sha256(overrides),
        "note": note,
        "plan": _normalize_for_hash(_plan_data(proposal)),
    }
    text = canonical_payload(doc)
    return ApprovalRequest(
        proposal_id=proposal.proposal_id,
        text=text,
        sha256=text_sha256(text),
        artifacts=binding.artifacts,
    )


def apply_signed_approval(
    proposal: HierarchyProposal,
    *,
    binding: IrBinding,
    overrides: OverridesConfig | Mapping[str, Any] | Path | None,
    signature: str,
    principal: str,
    approved_at: str,
    note: str | None,
) -> HierarchyProposal:
    """Return the ``APPROVED`` copy of ``proposal`` that carries the person's signature."""
    if not binding.source_sha256 or not binding.ir_sha256:
        raise ValueError(
            f"Proposal '{proposal.proposal_id}' has no IR to approve against; run odi2dbt ingest."
        )
    return proposal.model_copy(
        update={
            "status": "APPROVED",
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
    overrides: OverridesConfig | Mapping[str, Any] | Path | None,
    anchor: TrustAnchor,
    expected_target_dialect: str | None = None,
) -> VerifiedApproval:
    """Check every seal and the person's signature; raise ``ApprovalRefusedError`` if not.

    A proposal YAML written by anything but ``odi2dbt approve`` with a valid signature, a
    recomputed seal, or an IR edited after approval are all refused here.
    """
    pid = proposal.proposal_id
    reason = verify_approval(
        proposal,
        expected_source_sha256=binding.source_sha256,
        overrides=overrides,
        expected_target_dialect=expected_target_dialect,
    )
    if reason is not None:
        raise ApprovalRefusedError(reason)
    sealed_ir = (proposal.ir_sha256 or "").strip()
    if not sealed_ir:
        raise ApprovalRefusedError(
            "proposal has no ir_sha256 seal; approve it again with `odi2dbt approve`"
        )
    if sealed_ir != binding.ir_sha256:
        raise ApprovalRefusedError(
            f"ir_sha256 mismatch (sealed={sealed_ir[:12]}, current={binding.ir_sha256[:12]}): "
            "the IR under the IR directory changed after approval; re-run odi2dbt ingest, "
            "odi2dbt propose --force and re-approve"
        )
    signature = (proposal.approval_signature or "").strip()
    if not signature:
        raise ApprovalRefusedError(
            "proposal carries no approval signature: a person must sign the approval request "
            "and `odi2dbt approve` must record it"
        )
    request = build_approval_request(
        proposal, binding=binding, overrides=overrides, note=proposal.approval_note
    )
    try:
        principal = verify_signature(
            request.text, signature, namespace=APPROVAL_NAMESPACE, anchor=anchor
        )
    except SignatureError as exc:
        raise ApprovalRefusedError(f"approval signature refused for '{pid}': {exc}") from exc
    if principal != (proposal.approved_by or "").strip():
        raise ApprovalRefusedError(
            f"approved_by '{proposal.approved_by}' does not match the signer '{principal}'"
        )
    return VerifiedApproval(request=request, signature=signature, principal=principal)


def write_yaml_atomic(path: Path, content: str) -> None:
    """Write UTF-8 text atomically into ``path`` via ``atomic_write_text``."""
    atomic_write_text(path, content, encoding="utf-8")


def write_proposal_guarded(
    proposal: HierarchyProposal,
    path: Path,
    *,
    force: bool = False,
) -> Literal["WRITTEN", "PRESERVED_REVIEWED"]:
    """Write ``proposal`` to ``path`` without silently discarding reviewed proposals.

    - Always raises ``NameCollisionError`` if ``path`` already exists and belongs to a
      different ``artifact_id`` (even when ``force=True``).
    - If ``path`` exists and ``force=False``:
      - Leaves the file untouched and returns ``"PRESERVED_REVIEWED"`` when the existing
        proposal has status ``APPROVED`` or ``MODIFIED``.
      - Overwrites the file and returns ``"WRITTEN"`` when the existing status is ``PROPOSED``.
    - If ``force=True``: resets ``status="PROPOSED"`` and clears all approval/seal metadata
      before overwriting ``path``, returning ``"WRITTEN"``.
    """
    if path.exists():
        existing = HierarchyProposal.from_yaml(path)
        if existing.artifact_id and proposal.artifact_id and existing.artifact_id != proposal.artifact_id:
            raise NameCollisionError(
                f"Proposal path '{path}' already belongs to '{existing.artifact_id}', "
                f"cannot overwrite with '{proposal.artifact_id}'."
            )
        if not force and existing.status in REVIEWED_STATUSES:
            return "PRESERVED_REVIEWED"

    to_write = reset_proposal_approval(proposal) if force else proposal
    write_yaml_atomic(path, to_write.to_yaml())
    return "WRITTEN"
