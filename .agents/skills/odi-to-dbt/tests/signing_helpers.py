from __future__ import annotations

import atexit
import io
import json
import shutil
import tempfile
from collections.abc import Callable, Sequence
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any

import pytest
from ssh_test_signer import SshTestSigner

import odi2dbt.cli as odi_cli
from odi2dbt.core import human_signature
from odi2dbt.core.approval import (
    IrBinding,
    apply_signed_approval,
    approval_request_path,
    build_approval_request,
    proposal_ir_binding,
    write_yaml_atomic,
)
from odi2dbt.core.human_signature import (
    APPROVAL_NAMESPACE,
    SIGNOFF_NAMESPACE,
    TOOL_NAME,
    TRUST_DIR_ENV,
    canonical_payload,
)
from odi2dbt.models.config import OverridesConfig
from odi2dbt.models.ir import MappingIR, PackageIR
from odi2dbt.models.proposal import HierarchyProposal
from odi2dbt.state.ledger import StateLedger, hash_relative_files

APPROVER = "approver@test"
SIGNER_PRINCIPAL = "signer@test"
OUTSIDER = "outsider@test"

_ROOT = Path(tempfile.mkdtemp(prefix="odi2dbt-signers-"))
atexit.register(shutil.rmtree, _ROOT, ignore_errors=True)
SIGNER = SshTestSigner(_ROOT, trusted=[APPROVER, SIGNER_PRINCIPAL], untrusted=[OUTSIDER])
_BASE_TRUSTED = list(SIGNER.trusted)
REAL_CHECK_PROTECTED = human_signature.check_protected


def _key_for(principal: str) -> str:
    SIGNER.add_principal(principal, trusted=principal != OUTSIDER)
    return principal


def enable_test_trust(monkeypatch: pytest.MonkeyPatch) -> None:
    SIGNER.trusted[:] = list(_BASE_TRUSTED)
    SIGNER.write_allowed_signers(SIGNER.trusted)
    SIGNER.write_policy(None)
    monkeypatch.setenv(TRUST_DIR_ENV, str(SIGNER.trust_dir))
    monkeypatch.setattr(human_signature, "check_protected", lambda path: None)


def ir_binding(
    prop: HierarchyProposal,
    *,
    mapping: MappingIR | None = None,
    ir_dir: Path | None = None,
    packages: Sequence[PackageIR] = (),
    reusables: Sequence[MappingIR] = (),
) -> IrBinding:
    if mapping is None:
        root = Path(ir_dir or ".odi2dbt/ir")
        mappings, packages = odi_cli._load_mappings_and_packages(
            root, artifact_ids={prop.artifact_id}
        )
        reusables = odi_cli._load_reusable_mappings(root)
        mapping = next(m for m in mappings if m.artifact_id == prop.artifact_id)
    return proposal_ir_binding(mapping, packages, reusables)


def sign_proposal(
    prop: HierarchyProposal,
    *,
    mapping: MappingIR | None = None,
    ir_dir: Path | None = None,
    packages: Sequence[PackageIR] = (),
    reusables: Sequence[MappingIR] = (),
    overrides: OverridesConfig | None = None,
    principal: str = APPROVER,
    note: str | None = None,
    approved_at: str = "2026-01-01T00:00:00+00:00",
) -> HierarchyProposal:
    binding = ir_binding(
        prop, mapping=mapping, ir_dir=ir_dir, packages=packages, reusables=reusables
    )
    eff_note = note if note is not None else prop.approval_note
    request = build_approval_request(prop, binding=binding, overrides=overrides, note=eff_note)
    signature = SIGNER.sign_text(request.text, APPROVAL_NAMESPACE, _key_for(principal))
    return apply_signed_approval(
        prop,
        binding=binding,
        overrides=overrides,
        signature=signature,
        principal=principal,
        approved_at=approved_at,
        note=eff_note,
    )


def approve_proposal_file(
    path: Path,
    *,
    ir_dir: Path | None = None,
    mapping: MappingIR | None = None,
    overrides: OverridesConfig | None = None,
    principal: str = APPROVER,
    note: str | None = None,
) -> HierarchyProposal:
    sealed = sign_proposal(
        HierarchyProposal.from_yaml(path),
        mapping=mapping,
        ir_dir=ir_dir,
        overrides=overrides,
        principal=principal,
        note=note,
    )
    write_yaml_atomic(path, sealed.to_yaml())
    return sealed


def _option(argv: Sequence[str], flag: str) -> str | None:
    found = None
    for i, arg in enumerate(argv):
        if arg == flag and i + 1 < len(argv):
            found = argv[i + 1]
        elif arg.startswith(flag + "="):
            found = arg.split("=", 1)[1]
    return found


def presigned_approve(argv: Sequence[str], *, principal: str = APPROVER) -> list[str]:
    with redirect_stdout(io.StringIO()):
        odi_cli.main(list(argv))
    sign_approval_requests(Path(str(_option(argv, "--proposal"))), principal=principal)
    return list(argv)


def sign_approval_requests(target: Path, *, principal: str = APPROVER) -> list[Path]:
    files = [target] if target.is_file() else sorted(target.glob("*.yml"))
    signed: list[Path] = []
    for pf in files:
        req = approval_request_path(pf)
        if req.is_file():
            SIGNER.sign_file(req, APPROVAL_NAMESPACE, _key_for(principal))
            signed.append(req)
    return signed


def cli_approve(
    main: Callable[[list[str]], int], argv: Sequence[str], *, principal: str = APPROVER
) -> int:
    return main(presigned_approve(argv, principal=principal))


def cli_signoff(
    main: Callable[[list[str]], int], argv: Sequence[str], *, principal: str = SIGNER_PRINCIPAL
) -> int:
    buf = io.StringIO()
    with redirect_stdout(buf):
        main([*argv, "--format", "json"])
    text = buf.getvalue().strip()
    out = json.loads(text) if text.startswith("{") else {}
    if out.get("status") == "SIGNATURE_REQUIRED":
        SIGNER.sign_file(Path(out["request"]), SIGNOFF_NAMESPACE, _key_for(principal))
    return main(list(argv))


def record_signed_approval(
    ledger: StateLedger,
    artifact_ids: Sequence[str],
    *,
    principal: str = APPROVER,
    proposal_id: str = "prop_test",
) -> str:
    payload = canonical_payload(
        {
            "kind": "approval",
            "tool": TOOL_NAME,
            "version": 1,
            "decision": "APPROVED",
            "proposal_id": proposal_id,
            "artifacts": sorted(artifact_ids),
        }
    )
    signature = SIGNER.sign_text(payload, APPROVAL_NAMESPACE, _key_for(principal))
    return ledger.record_approval_decision(
        proposal_id=proposal_id, payload=payload, signature=signature
    )


TEST_RECONCILE_CONFIG_JSON = '{"tables":[]}'


def record_evidence(
    ledger: StateLedger,
    run_id: str,
    *,
    command: str,
    dbt_dir: Path,
    config_json: str | None = None,
) -> None:
    ledger.record_run_evidence(
        run_id,
        command=command,
        dbt_dir=dbt_dir,
        files=hash_relative_files(dbt_dir, ledger.generated_files_for_dbt_dir(dbt_dir)),
    )
    if command == "reconcile" and config_json is not None:
        ledger.record_reconcile_config(run_id, config_json=config_json)


def signed_sign_off(
    ledger: StateLedger,
    models: str | Sequence[str],
    *,
    principal: str = SIGNER_PRINCIPAL,
    **kwargs: Any,
) -> list[dict[str, Any]]:
    prepare_kwargs = {k: v for k, v in kwargs.items() if k != "run_id"}
    request = ledger.prepare_sign_off(models, **prepare_kwargs)
    signature = SIGNER.sign_text(request.text, SIGNOFF_NAMESPACE, _key_for(principal))
    return ledger.sign_off(models, signature=signature, **kwargs)


def ledger_dbt_dir(ledger: StateLedger) -> Path:
    return ledger.db_path.parent / "dbt"


def record_signed_conversion(
    ledger: StateLedger,
    model: str,
    *,
    status: str = "CONVERTED",
    artifact_id: str | None = None,
    files: Sequence[str] | None = None,
    content: str = "select 1 as id\n",
    dbt_dir: Path | None = None,
    approver: str = APPROVER,
    signed: bool = True,
    run_id: str | None = None,
) -> str:
    root = dbt_dir or ledger_dbt_dir(ledger)
    aid = artifact_id or f"FIN/m_{model}"
    rels = list(files) if files is not None else [f"models/marts/fin/{model}.sql"]
    for rel in rels:
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(content, encoding="utf-8")
    approval = (
        record_signed_approval(ledger, [aid], principal=approver, proposal_id=f"prop_{aid}")
        if signed
        else None
    )
    rid = run_id or ledger.start_run("convert")
    ledger.record_conversion(
        rid,
        artifact_id=aid,
        attempt=1,
        engine_name="deterministic",
        status=status,
        files=rels,
        dbt_dir=root,
        approval_sha256=approval,
    )
    ledger.finish_run(rid, status="COMPLETED" if status == "CONVERTED" else "FAILED")
    return rid


def record_ledger_evidence(
    ledger: StateLedger,
    run_id: str,
    command: str,
    *,
    dbt_dir: Path | None = None,
    config_json: str = TEST_RECONCILE_CONFIG_JSON,
) -> None:
    record_evidence(
        ledger,
        run_id,
        command=command,
        dbt_dir=dbt_dir or ledger_dbt_dir(ledger),
        config_json=config_json,
    )
