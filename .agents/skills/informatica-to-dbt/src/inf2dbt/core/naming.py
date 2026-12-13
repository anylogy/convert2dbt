"""Collision-safe deterministic naming helpers and fail-closed name registry."""

from __future__ import annotations

import hashlib
import re

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_MAX_PREFIX_LEN = 120


class NameCollisionError(ValueError):
    """Raised when two distinct logical keys claim the same emitted name."""


def _slug_part(raw: str) -> str:
    return _NON_ALNUM_RE.sub("_", raw.strip().lower()).strip("_")


def stable_stem(*parts: str, hash_len: int = 8) -> str:
    """Return a deterministic, filesystem-safe stem ``<slug>__<hash>`` for ``parts``.

    Hashing the exact un-slugified tuple (delimited with NUL bytes) guarantees that:
    - Same-named objects in different folders produce distinct stems.
    - Punctuation, separator, or case differences that collapse under slugification
      never collide silently.
    - Output is strictly lowercase ``[a-z0-9_]`` and bounded in length.
    """
    if not parts:
        raise ValueError("stable_stem requires at least one part.")
    if hash_len < 1 or hash_len > 64:
        raise ValueError(f"hash_len must be between 1 and 64, got {hash_len}.")

    raw_parts = [str(p) for p in parts]
    slugged = [s for s in (_slug_part(p) for p in raw_parts) if s]
    prefix = "__".join(slugged) if slugged else "unnamed"
    if len(prefix) > _MAX_PREFIX_LEN:
        prefix = prefix[:_MAX_PREFIX_LEN].rstrip("_") or "unnamed"

    digest = hashlib.sha256("\x00".join(raw_parts).encode("utf-8")).hexdigest()[:hash_len]
    return f"{prefix}__{digest}"


class NameRegistry:
    """Fail-closed registry preventing distinct logical keys from claiming one name."""

    def __init__(self, *, namespace: str = "name", case_sensitive: bool = False) -> None:
        self.namespace = namespace
        self.case_sensitive = case_sensitive
        self._owners: dict[str, tuple[str, str]] = {}

    def _normalize(self, name: str) -> str:
        return name if self.case_sensitive else name.lower()

    def register(self, name: str, owner: str) -> str:
        """Claim ``name`` for ``owner``; idempotent for same owner, raises on collision."""
        if not name:
            raise ValueError(f"{self.namespace} name must be non-empty.")
        norm = self._normalize(name)
        existing = self._owners.get(norm)
        if existing is not None:
            prev_name, prev_owner = existing
            if prev_owner != owner:
                raise NameCollisionError(
                    f"{self.namespace} collision on '{name}' (matches '{prev_name}'): "
                    f"already claimed by '{prev_owner}', cannot assign to '{owner}'."
                )
            return prev_name
        self._owners[norm] = (name, owner)
        return name

    def claim(self, name: str, owner: str) -> str:
        """Alias for ``register``."""
        return self.register(name, owner)

    def owner_of(self, name: str) -> str | None:
        existing = self._owners.get(self._normalize(name))
        return existing[1] if existing is not None else None

    def items(self) -> list[tuple[str, str]]:
        return [(raw_name, owner) for raw_name, owner in self._owners.values()]

    def __contains__(self, name: object) -> bool:
        if not isinstance(name, str):
            return False
        return self._normalize(name) in self._owners

    def __len__(self) -> int:
        return len(self._owners)
