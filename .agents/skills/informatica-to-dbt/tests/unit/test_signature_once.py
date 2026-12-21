"""ssh-keygen checks a signature once per process, and a reused result never hides a change."""

from __future__ import annotations

import pytest
from signing_helpers import APPROVER, OUTSIDER, SIGNER

from inf2dbt.core import human_signature as hs

PAYLOAD = hs.canonical_payload({"kind": "approval", "proposal": "p1"})


@pytest.fixture
def ssh_calls(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    calls: list[str] = []
    real = hs._run_ssh_keygen

    def _counting(anchor: hs.TrustAnchor, args: list[str], **kwargs: str | None):
        calls.append(args[1])
        return real(anchor, args, **kwargs)

    monkeypatch.setattr(hs, "_run_ssh_keygen", _counting)
    monkeypatch.setattr(hs, "_VERIFIED", {})
    return calls


def _verify(signature: str, payload: str = PAYLOAD, namespace: str = hs.APPROVAL_NAMESPACE) -> str:
    return hs.verify_signature(
        payload, signature, namespace=namespace, anchor=hs.load_trust_anchor()
    )


def test_same_signature_runs_ssh_keygen_once(ssh_calls: list[str]) -> None:
    signature = SIGNER.sign_text(PAYLOAD, hs.APPROVAL_NAMESPACE, APPROVER)
    assert [_verify(signature), _verify(signature + "\n")] == [APPROVER, APPROVER]
    assert ssh_calls == ["find-principals", "verify"]


def test_changed_payload_namespace_or_signature_is_checked_and_refused(
    ssh_calls: list[str],
) -> None:
    signature = SIGNER.sign_text(PAYLOAD, hs.APPROVAL_NAMESPACE, APPROVER)
    outsider = SIGNER.sign_text(PAYLOAD, hs.APPROVAL_NAMESPACE, OUTSIDER)
    assert _verify(signature) == APPROVER
    for bad in (
        {"signature": signature, "payload": PAYLOAD + " "},
        {"signature": signature, "namespace": hs.SIGNOFF_NAMESPACE},
        {"signature": outsider},
    ):
        before = len(ssh_calls)
        for _ in range(2):  # a failure is not kept: the second try runs ssh-keygen again
            with pytest.raises(hs.SignatureError):
                _verify(**bad)
        assert len(ssh_calls) >= before + 2


def test_key_removed_from_allowed_signers_is_refused_at_once(ssh_calls: list[str]) -> None:
    signature = SIGNER.sign_text(PAYLOAD, hs.APPROVAL_NAMESPACE, APPROVER)
    original = SIGNER.allowed_signers.read_text(encoding="utf-8")
    assert _verify(signature) == APPROVER
    try:
        SIGNER.write_allowed_signers([p for p in SIGNER.trusted if p != APPROVER])
        with pytest.raises(hs.SignatureError, match="not listed in allowed_signers"):
            _verify(signature)
    finally:
        SIGNER.allowed_signers.write_text(original, encoding="utf-8")


def test_result_is_not_kept_when_allowed_signers_changes_during_the_check(
    ssh_calls: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    signature = SIGNER.sign_text(PAYLOAD, hs.APPROVAL_NAMESPACE, APPROVER)
    contents = iter([b"old", b"new"])
    monkeypatch.setattr(hs, "_read_allowed_signers", lambda _anchor: next(contents))
    assert _verify(signature) == APPROVER
    assert hs._VERIFIED == {}
