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

from inf2dbt.core import human_signature
from inf2dbt.core.approval import (
    apply_signed_approval,
    approval_request_path,
    build_approval_request,
    proposal_ir_binding,
    write_approved_proposal,
)
from inf2dbt.core.human_signature import (
    APPROVAL_NAMESPACE,
    SIGNOFF_NAMESPACE,
    TOOL_NAME,
    TRUST_DIR_ENV,
    canonical_payload,
)
from inf2dbt.core.strict_yaml import load_yaml_strict
from inf2dbt.ingest.splitter import load_ir_directory, load_ir_mapplets
from inf2dbt.models.config import OverridesConfig
from inf2dbt.models.proposal import HierarchyProposal
from inf2dbt.state.ledger import StateLedger, hash_relative_files

APPROVER = "approver@test"
SIGNER_PRINCIPAL = "signer@test"
OUTSIDER = "outsider@test"

_ROOT = Path(tempfile.mkdtemp(prefix="inf2dbt-signers-"))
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


def approve_proposal_file(
    path: Path,
    *,
    overrides: OverridesConfig | None = None,
    ir_dir: Path | None = None,
    principal: str = APPROVER,
    note: str | None = None,
) -> HierarchyProposal:
    raw = load_yaml_strict(path)
    prop = HierarchyProposal.model_validate(raw)
    ir_path = Path(ir_dir or prop.ir_dir or ".inf2dbt/ir")
    mappings, workflows = load_ir_directory(ir_path)
    binding = proposal_ir_binding(prop, mappings, workflows, load_ir_mapplets(ir_path))
    request = build_approval_request(prop, binding=binding, overrides=overrides, note=note)
    signature = SIGNER.sign_text(request.text, APPROVAL_NAMESPACE, _key_for(principal))
    sealed = apply_signed_approval(
        prop,
        binding=binding,
        overrides=overrides,
        signature=signature,
        principal=principal,
        approved_at="2026-01-01T00:00:00+00:00",
        note=note,
    )
    write_approved_proposal(sealed, path)
    return sealed


def _option(argv: Sequence[str], flag: str) -> str | None:
    found = None
    for i, arg in enumerate(argv):
        if arg == flag and i + 1 < len(argv):
            found = argv[i + 1]
        elif arg.startswith(flag + "="):
            found = arg.split("=", 1)[1]
    return found


def sign_approval_requests(target: Path, *, principal: str = APPROVER) -> list[Path]:
    files = [target] if target.is_file() else sorted(target.glob("*.y*ml"))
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
    with redirect_stdout(io.StringIO()):
        main(list(argv))
    sign_approval_requests(Path(str(_option(argv, "--proposal"))), principal=principal)
    return main(list(argv))


def cli_signoff(
    main: Callable[[list[str]], int], argv: Sequence[str], *, principal: str = SIGNER_PRINCIPAL
) -> int:
    buf = io.StringIO()
    with redirect_stdout(buf):
        main([*argv, "--format", "json"])
    out = json.loads(buf.getvalue() or "{}")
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
) -> str:
    from inf2dbt.models.diagnostics import ConversionResult, EmittedFile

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
    run_id = ledger.start_run("convert")
    ledger.record_conversion(
        run_id,
        ConversionResult(
            artifact_id=aid,
            engine_name="deterministic",
            status=status,
            files=[
                EmittedFile(relative_path=Path(rel), content=content, file_kind="sql_model")
                for rel in rels
            ],
        ),
        dbt_dir=root,
        approval_sha256=approval,
    )
    ledger.finish_run(run_id, status="COMPLETED" if status == "CONVERTED" else "FAILED")
    return run_id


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
