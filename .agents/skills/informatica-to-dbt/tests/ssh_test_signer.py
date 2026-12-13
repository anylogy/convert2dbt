"""Throwaway SSH keys that sign approvals and sign-offs in tests (#72).

Production verifies a person's ``ssh-keygen -Y sign`` signature against the operator's
``allowed_signers``. Tests create keys in a temporary trust directory, list some of them in
``allowed_signers``, and sign with ``ssh-keygen -Y sign`` exactly as a person would.

Both skills keep an identical copy of this file (check_shared_files.py keeps the copies in
step); the skill-specific helpers live in ``tests/signing_helpers.py``.
"""

from __future__ import annotations

import shutil
import subprocess
from collections.abc import Iterable
from pathlib import Path

SSH_KEYGEN = shutil.which("ssh-keygen") or "/usr/bin/ssh-keygen"


def _run(args: list[str], *, stdin_text: str | None = None) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        [SSH_KEYGEN, *args],
        input=stdin_text if stdin_text is not None else "",
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"ssh-keygen {' '.join(args)} failed: {proc.stderr.strip()}")
    return proc


class SshTestSigner:
    """Ed25519 keys per principal plus a trust directory listing the trusted ones."""

    def __init__(self, root: Path, trusted: Iterable[str], untrusted: Iterable[str] = ()) -> None:
        self.root = Path(root)
        self.keys_dir = self.root / "keys"
        self.trust_dir = self.root / "trust"
        self.keys_dir.mkdir(parents=True, exist_ok=True)
        self.trust_dir.mkdir(parents=True, exist_ok=True)
        self._keys: dict[str, Path] = {}
        self.trusted = list(trusted)
        for principal in [*self.trusted, *untrusted]:
            self._keys[principal] = self._make_key(principal)
        self.write_allowed_signers(self.trusted)

    def add_principal(self, principal: str, *, trusted: bool = True) -> None:
        """Create a key for ``principal`` (once) and list it in allowed_signers if trusted."""
        if principal not in self._keys:
            self._keys[principal] = self._make_key(principal)
        if trusted and principal not in self.trusted:
            self.trusted.append(principal)
            self.write_allowed_signers(self.trusted)

    def _make_key(self, principal: str) -> Path:
        key = self.keys_dir / principal.replace("@", "_at_")
        if not key.exists():
            _run(["-q", "-t", "ed25519", "-N", "", "-C", principal, "-f", str(key)])
        return key

    @property
    def allowed_signers(self) -> Path:
        return self.trust_dir / "allowed_signers"

    def public_key(self, principal: str) -> str:
        key_type, key_b64 = (
            Path(f"{self._keys[principal]}.pub").read_text(encoding="utf-8").split()[:2]
        )
        return f"{key_type} {key_b64}"

    def write_allowed_signers(self, principals: Iterable[str]) -> None:
        lines = [f"{p} {self.public_key(p)}" for p in principals]
        self.allowed_signers.write_text("".join(f"{ln}\n" for ln in lines), encoding="utf-8")

    def write_policy(self, text: str | None) -> None:
        policy = self.trust_dir / "policy.yml"
        if text is None:
            policy.unlink(missing_ok=True)
        else:
            policy.write_text(text, encoding="utf-8")

    def sign_text(self, text: str, namespace: str, principal: str) -> str:
        """Return the armored SSH signature of ``text`` by ``principal`` in ``namespace``."""
        proc = _run(
            ["-Y", "sign", "-f", str(self._keys[principal]), "-n", namespace],
            stdin_text=text,
        )
        return proc.stdout

    def sign_file(self, path: Path, namespace: str, principal: str) -> Path:
        """Write ``<path>.sig`` the way ``ssh-keygen -Y sign -f key -n ns <path>`` does."""
        sig_path = path.with_name(path.name + ".sig")
        sig_path.write_text(
            self.sign_text(path.read_text(encoding="utf-8"), namespace, principal),
            encoding="utf-8",
        )
        return sig_path
