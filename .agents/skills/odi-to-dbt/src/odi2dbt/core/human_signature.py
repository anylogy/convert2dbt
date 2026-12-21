"""Verify a person's SSH signature on an approval or a sign-off (#72).

A person signs each decision offline with ``ssh-keygen -Y sign``.
The CLI verifies the signature with ``ssh-keygen -Y verify`` against an ``allowed_signers``
file in the operator's trust directory.
The trust directory comes from ``ODI2DBT_TRUST_DIR`` (default ``/etc/2dbt``) and must not be
writable by the user that runs the CLI, so the agent that drives the CLI cannot add its own key.
No CLI flag can change the trust directory or turn verification off.

Trust directory layout:

- ``allowed_signers``: one ``<principal> <key-type> <base64-key>`` line per person
  (OpenSSH ALLOWED SIGNERS format; ``namespaces="2dbt-approval"`` and similar options apply).
- ``policy.yml`` (optional): ``allow_same_signer: true`` lets one principal approve and sign
  off the same model; ``ssh_keygen: <path>`` names a protected ``ssh-keygen`` binary.
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
import subprocess
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

TOOL_NAME = "odi2dbt"
TRUST_DIR_ENV = "ODI2DBT_TRUST_DIR"
DEFAULT_TRUST_DIR = Path("/etc/2dbt")
ALLOWED_SIGNERS_FILE = "allowed_signers"
POLICY_FILE = "policy.yml"
APPROVAL_NAMESPACE = "2dbt-approval"
SIGNOFF_NAMESPACE = "2dbt-signoff"
SIGNATURE_BEGIN = "-----BEGIN SSH SIGNATURE-----"
_SSH_KEYGEN_CANDIDATES = (
    Path("/usr/bin/ssh-keygen"),
    Path("/bin/ssh-keygen"),
    Path("/usr/local/bin/ssh-keygen"),
)
_PRINCIPAL_FORBIDDEN = frozenset("*?,!\"' \t")
_SSH_TIMEOUT_S = 30.0
_VERIFIED: dict[tuple[str, str, str, str, bytes], str] = {}


class SignatureError(ValueError):
    """A signature, the trust directory, or ssh-keygen failed a check (fail closed)."""


@dataclass(frozen=True)
class TrustAnchor:
    """Operator trust configuration read from the protected trust directory."""

    trust_dir: Path
    allowed_signers: Path
    ssh_keygen: Path
    allow_same_signer: bool


def canonical_payload(doc: Mapping[str, Any]) -> str:
    """Return the exact text a person signs: sorted, indented JSON plus a final newline."""
    return json.dumps(doc, sort_keys=True, indent=2, ensure_ascii=False) + "\n"


def text_sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sign_command(request_path: Path, namespace: str) -> str:
    """The command a person runs to sign ``request_path`` (writes ``<request>.sig``)."""
    return f"ssh-keygen -Y sign -f <your private key> -n {namespace} {request_path}"


def check_protected(path: Path) -> None:
    """Fail unless ``path`` and every parent directory are safe from the current user.

    Each component must be owned by root or by another user, and must not be group- or
    world-writable (a world-writable directory is accepted only with the sticky bit).
    Running as root is refused because root can write every file.
    """
    euid = os.geteuid()
    if euid == 0:
        raise SignatureError(
            "refusing to trust signatures while running as root: root can rewrite the "
            "trust directory; run the CLI as an unprivileged user"
        )
    resolved = path.resolve(strict=False)
    if not resolved.exists():
        raise SignatureError(f"trust file not found: {resolved}")
    current = resolved
    while True:
        st = current.lstat()
        if st.st_uid == euid:
            raise SignatureError(
                f"'{current}' is owned by the user that runs the CLI, so the agent could "
                "change it; install it as root (or another user) with mode 0644/0755"
            )
        writable_by_others = st.st_mode & (stat.S_IWGRP | stat.S_IWOTH)
        sticky_dir = stat.S_ISDIR(st.st_mode) and st.st_mode & stat.S_ISVTX
        if writable_by_others and not sticky_dir:
            raise SignatureError(
                f"'{current}' is group- or world-writable; remove the write bits "
                "(chmod go-w) so the agent cannot change it"
            )
        if current.parent == current:
            break
        current = current.parent


def _read_policy(policy_path: Path) -> dict[str, Any]:
    if not policy_path.exists():
        return {}
    check_protected(policy_path)
    try:
        raw = yaml.safe_load(policy_path.read_text(encoding="utf-8")) or {}
    except (OSError, yaml.YAMLError) as exc:
        raise SignatureError(f"cannot read trust policy '{policy_path}': {exc}") from exc
    if not isinstance(raw, dict):
        raise SignatureError(f"trust policy '{policy_path}' must be a mapping")
    unknown = sorted(set(raw) - {"allow_same_signer", "ssh_keygen"})
    if unknown:
        raise SignatureError(f"trust policy '{policy_path}' has unknown key(s): {unknown}")
    if not isinstance(raw.get("allow_same_signer", False), bool):
        raise SignatureError(f"trust policy '{policy_path}': allow_same_signer must be a bool")
    return raw


def _resolve_ssh_keygen(policy: Mapping[str, Any]) -> Path:
    configured = policy.get("ssh_keygen")
    candidates = [Path(str(configured))] if configured else list(_SSH_KEYGEN_CANDIDATES)
    for cand in candidates:
        if cand.is_file() and os.access(cand, os.X_OK):
            check_protected(cand)
            return cand.resolve()
    raise SignatureError(
        "ssh-keygen (OpenSSH with '-Y verify' and '-Y find-principals') was not found at "
        + ", ".join(str(c) for c in candidates)
        + "; install OpenSSH or set ssh_keygen in the trust policy"
    )


def load_trust_anchor() -> TrustAnchor:
    """Read the operator trust directory named by ``ODI2DBT_TRUST_DIR`` (fail closed)."""
    raw_dir = os.environ.get(TRUST_DIR_ENV, "").strip()
    trust_dir = Path(raw_dir).expanduser() if raw_dir else DEFAULT_TRUST_DIR
    allowed = trust_dir / ALLOWED_SIGNERS_FILE
    if not allowed.is_file():
        raise SignatureError(
            f"no allowed_signers file at '{allowed}'; an operator must install the reviewers' "
            f"public keys there (set {TRUST_DIR_ENV} in the air-gap env file to move it)"
        )
    check_protected(allowed)
    policy = _read_policy(trust_dir / POLICY_FILE)
    return TrustAnchor(
        trust_dir=trust_dir.resolve(),
        allowed_signers=allowed.resolve(),
        ssh_keygen=_resolve_ssh_keygen(policy),
        allow_same_signer=bool(policy.get("allow_same_signer", False)),
    )


def _run_ssh_keygen(
    anchor: TrustAnchor, args: list[str], *, stdin_text: str | None = None
) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(
            [str(anchor.ssh_keygen), *args],
            input=stdin_text if stdin_text is not None else "",
            capture_output=True,
            text=True,
            timeout=_SSH_TIMEOUT_S,
            check=False,
            env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"},
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise SignatureError(f"ssh-keygen could not run: {exc}") from exc


def verify_signature(
    payload: str,
    signature: str,
    *,
    namespace: str,
    anchor: TrustAnchor,
) -> str:
    """Return the principal whose allowed key signed ``payload`` in ``namespace``.

    Raises ``SignatureError`` when the signature is missing, malformed, made by a key that is
    not in ``allowed_signers``, made for another namespace, or does not match ``payload``.

    ssh-keygen checks each signature once per process. A verified result is used again only
    for the same payload, signature, namespace, ssh-keygen and ``allowed_signers`` content.
    Failures are never kept, and nothing is written to disk.
    """
    sig = (signature or "").strip()
    if not sig.startswith(SIGNATURE_BEGIN):
        raise SignatureError("no SSH signature (expected an 'ssh-keygen -Y sign' .sig file)")
    signers = _read_allowed_signers(anchor)
    key = (payload, sig, namespace, str(anchor.ssh_keygen), signers)
    known = _VERIFIED.get(key)
    if known is not None:
        return known
    principal = _verify_with_ssh_keygen(payload, sig, namespace=namespace, anchor=anchor)
    # Keep the result only if ssh-keygen read the same allowed_signers as the key names.
    if _read_allowed_signers(anchor) == signers:
        _VERIFIED[key] = principal
    return principal


def _read_allowed_signers(anchor: TrustAnchor) -> bytes:
    try:
        return anchor.allowed_signers.read_bytes()
    except OSError as exc:
        raise SignatureError(f"cannot read '{anchor.allowed_signers}': {exc}") from exc


def _verify_with_ssh_keygen(
    payload: str, sig: str, *, namespace: str, anchor: TrustAnchor
) -> str:
    with tempfile.TemporaryDirectory(prefix="2dbt-sig-") as tmp:
        sig_path = Path(tmp) / "payload.sig"
        sig_path.write_text(sig + "\n", encoding="utf-8")
        found = _run_ssh_keygen(
            anchor,
            ["-Y", "find-principals", "-s", str(sig_path), "-f", str(anchor.allowed_signers)],
        )
        principals = [p.strip() for p in found.stdout.splitlines() if p.strip()]
        if found.returncode != 0 or not principals:
            raise SignatureError(
                "the signing key is not listed in allowed_signers "
                f"({anchor.allowed_signers})"
            )
        if len(principals) != 1:
            raise SignatureError(
                f"the signing key maps to several principals {principals}; list each key once"
            )
        principal = principals[0]
        if any(ch in _PRINCIPAL_FORBIDDEN for ch in principal):
            raise SignatureError(
                f"principal '{principal}' uses a pattern; allowed_signers must name one "
                "person per line"
            )
        verified = _run_ssh_keygen(
            anchor,
            [
                "-Y",
                "verify",
                "-f",
                str(anchor.allowed_signers),
                "-I",
                principal,
                "-n",
                namespace,
                "-s",
                str(sig_path),
            ],
            stdin_text=payload,
        )
    if verified.returncode != 0:
        detail = (verified.stderr or verified.stdout).strip().splitlines()
        reason = detail[0] if detail else f"exit {verified.returncode}"
        raise SignatureError(
            f"signature by '{principal}' does not verify for namespace '{namespace}' "
            f"against this content ({reason})"
        )
    return principal
